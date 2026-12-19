# coding=utf-8
# Copyright 2024 XiaHan
#
# Use of this source code is governed by an MIT-style
# license that can be found in the LICENSE file or at
# https://opensource.org/licenses/MIT.

"""Integrity and path-safety validation for the BT subsystem.

Everything a torrent advertises is untrusted. Before libtorrent ever sees a
torrent, every non-pad file entry is validated; after
download completes, whole-file SHA-256 and per-Olah-block digests are computed
and persisted in a verified manifest. Serving only ever happens from a
manifest that still validates against the on-disk file.
"""

import hashlib
import json
import os
import re
from typing import Any, Dict, List, Optional, Tuple

from olah.utils.logging import build_logger

logger = build_logger("olah", "olah.log", logger_dir=os.environ.get("OLAH_LOG_PATH", "./logs"))

# Windows-invalid filename characters (portable set, > 0x1F controls excluded).
_WINDOWS_INVALID_CHARS = '<>:"|?*'
# Reserved DOS device names (any extension).
_WINDOWS_RESERVED = {
    "con", "prn", "aux", "nul",
    "com1", "com2", "com3", "com4", "com5", "com6", "com7", "com8", "com9",
    "lpt1", "lpt2", "lpt3", "lpt4", "lpt5", "lpt6", "lpt7", "lpt8", "lpt9",
}

# libtorrent file flags bit for a pad file (BEP-47).
LT_FLAG_PAD_FILE = 1

# BEP-47 pad basename: bare `<len>` or indexed `<n>-<len>` (both all digits).
_PAD_NAME_RE = re.compile(r"^(?:\d+-)?\d+$")


class PathSafetyError(Exception):
    """A torrent entry failed path-safety validation."""


def validate_relative_path(rel_path: str) -> str:
    """Validate one torrent-relative path and return it (posix, forward slashes).

    Raises PathSafetyError on any unsafe variant. No filesystem access: pure
    string checks first, containment is checked separately against save_path.
    """
    if not isinstance(rel_path, str) or rel_path == "":
        raise PathSafetyError("empty path")
    # Must be valid UTF-8 (libtorrent gives str, but bytes-tainted paths can
    # still carry surrogates from os/lt decoding).
    try:
        rel_path.encode("utf-8")
    except UnicodeEncodeError:
        raise PathSafetyError(f"not valid UTF-8: {rel_path!r}")
    if "\\" in rel_path:
        raise PathSafetyError(f"backslash in path: {rel_path!r}")
    if rel_path.startswith("/") or rel_path.startswith("\\"):
        raise PathSafetyError(f"absolute path: {rel_path!r}")
    # Windows drive prefix.
    if len(rel_path) >= 2 and rel_path[1] == ":":
        raise PathSafetyError(f"drive prefix: {rel_path!r}")
    parts = rel_path.split("/")
    for part in parts:
        if part == "":
            raise PathSafetyError(f"empty segment: {rel_path!r}")
        if part in (".", ".."):
            raise PathSafetyError(f"dot segment {part!r} in path: {rel_path!r}")
        lowered = part.lower()
        stem = lowered.split(".")[0] if lowered != "." else ""
        if stem in _WINDOWS_RESERVED:
            raise PathSafetyError(f"reserved device name {part!r}: {rel_path!r}")
        if any(c in _WINDOWS_INVALID_CHARS for c in part):
            raise PathSafetyError(f"windows-invalid char in {part!r}: {rel_path!r}")
        if any(ord(c) < 0x20 for c in part):
            raise PathSafetyError(f"control char in {part!r}: {rel_path!r}")
        if part.endswith(".") or part.endswith(" "):
            raise PathSafetyError(f"trailing dot/space in {part!r}: {rel_path!r}")
    return "/".join(parts)


def is_pad_entry(path: str, flags: int) -> bool:
    """True for BEP-47 pad entries, matched from the end of the path.

    Real libtorrent ``fs.file_path(i)`` paths carry the torrent root dir
    (``<root>/.pad/252105``), and pad basenames are bare ``<len>`` or
    indexed ``<n>-<len>`` (some creators omit the 'p' attribute, so the
    path shape decides, not the flag). Anything else — normal files,
    ``.pad`` lookalikes like ``.pad/weird`` or ``x/.pad/weird`` — is not a
    pad and keeps going through strict path-safety validation.
    """
    parts = path.split("/")
    if len(parts) < 2 or parts[-2] != ".pad":
        return False
    return _PAD_NAME_RE.match(parts[-1]) is not None


def hf_relative_path(torrent_path: str, root_name: str) -> str:
    """HF-relative path for one torrent entry.

    libtorrent's ``fs.file_path(i)`` is the DISK-relative path under
    save_path: ``<info.name>/<file>`` for multi-file torrents, the bare file
    name for single-file torrents. The Olah cache is keyed by HF-relative
    paths (``ctx.file_path``), so strip the torrent's root dir name when the
    entry lives under it; a single-file entry (path == info.name) is already
    HF-relative and is returned unchanged.
    """
    prefix = root_name + "/"
    if torrent_path.startswith(prefix):
        return torrent_path[len(prefix):]
    return torrent_path


def file_entries(fs) -> List[Tuple[str, int, int]]:
    """File storage -> [(path, size, flags), ...] in libtorrent index order.

    The getattr(.value) fallback must stay: test fakes raise on int(),
    real libtorrent returns plain ints.
    """
    entries = []
    for i in range(fs.num_files()):
        try:
            flags = int(fs.file_flags(i))
        except Exception:
            flags = int(getattr(fs.file_flags(i), "value", 0))
        entries.append((fs.file_path(i), fs.file_size(i), flags))
    return entries


def validate_torrent_entries(entries: List[Tuple[str, int, int]], save_path: str) -> List[str]:
    """Validate every torrent file entry; return validated relative paths.

    ``entries`` is a list of ``(path, size, flags)`` in torrent file-index
    order. Pad entries are allowed only in the standard BEP-47 shape. All
    non-pad entries must be safe, unique (including case-folded), and not
    collide with another entry as a directory prefix (file-vs-folder).
    Finally every path must resolve inside ``save_path`` (realpath containment).
    """
    validated: List[str] = []
    seen: Dict[str, str] = {}  # case-folded full path -> original
    for rel_path, _size, flags in entries:
        if is_pad_entry(rel_path, flags):
            continue
        v = validate_relative_path(rel_path)
        folded = "/".join(p.lower() for p in v.split("/"))
        if folded in seen:
            raise PathSafetyError(f"case-folded duplicate: {v!r} vs {seen[folded]!r}")
        # File-vs-folder collision: one path must not be a directory prefix of
        # another (compare full paths in both directions).
        for prev_folded, prev in seen.items():
            prefix = prev_folded + "/"
            if folded.startswith(prefix) or prev_folded.startswith(folded + "/"):
                raise PathSafetyError(f"file/folder collision: {prev!r} vs {v!r}")
        seen[folded] = v
        # Realpath containment: resolve against save_path and require the
        # resolved location to stay inside it.
        target = os.path.join(save_path, *v.split("/"))
        real_target = os.path.realpath(target)
        real_root = os.path.realpath(save_path)
        if real_target != real_root and not real_target.startswith(real_root + os.sep):
            raise PathSafetyError(f"path escapes save_path: {v!r}")
        validated.append(v)
    return validated


# ---------------------------------------------------------------------------
# Verified manifests
# ---------------------------------------------------------------------------

MANIFEST_VERSION = 1


def manifest_dir(bt_data_path: str, infohash_v1: str) -> str:
    return os.path.join(bt_data_path, "verified", infohash_v1)


def safe_file_key(rel_path: str) -> str:
    """A flat, filesystem-safe manifest key for a validated relative path."""
    digest = hashlib.sha256(rel_path.encode("utf-8")).hexdigest()[:16]
    tail = rel_path.replace("/", "_")
    if len(tail) > 80:
        tail = tail[-80:]
    return f"{tail}.{digest}.json"


class ManifestWriteError(OSError):
    """Manifest could not be written; the file itself is already SHA-verified."""


def write_manifest_atomic(path: str, manifest: Dict[str, Any]) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp_path = f"{path}.tmp.{os.getpid()}"
    with open(tmp_path, "w", encoding="utf-8") as f:
        json.dump(manifest, f, indent=2)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp_path, path)


def load_manifest(path: str) -> Optional[Dict[str, Any]]:
    try:
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)
    except (OSError, json.JSONDecodeError):
        return None
    if not isinstance(data, dict) or data.get("version") != MANIFEST_VERSION:
        return None
    return data


def manifest_stat_ok(manifest: Dict[str, Any], file_path: str) -> bool:
    """Fresh stat of the materialized file vs the manifest's recorded identity."""
    try:
        st = os.stat(file_path)
    except OSError:
        return False
    return (
        st.st_size == manifest.get("file_size")
        and st.st_mtime_ns == manifest.get("file_mtime_ns")
        and st.st_ino == manifest.get("file_inode")
    )


def compute_file_digests(
    file_path: str,
    file_size: int,
    block_size: int,
) -> Tuple[str, List[str]]:
    """Whole-file SHA-256 + per-block SHA-256 of real (unpadded) bytes.

    Synchronous, bounded-I/O; call from the executor thread. Returns
    ``(whole_sha256, block_digests)``.
    """
    whole = hashlib.sha256()
    block_digests: List[str] = []
    cur_block = hashlib.sha256()
    cur_len = 0
    with open(file_path, "rb") as f:
        remaining = file_size
        while remaining > 0:
            chunk = f.read(min(1024 * 1024, remaining))
            if not chunk:
                raise OSError(f"short read on {file_path}")
            remaining -= len(chunk)
            whole.update(chunk)
            view = memoryview(chunk)
            off = 0
            while off < len(view):
                take = min(block_size - cur_len, len(view) - off)
                cur_block.update(view[off:off + take])
                cur_len += take
                off += take
                if cur_len == block_size:
                    block_digests.append(cur_block.hexdigest())
                    cur_block = hashlib.sha256()
                    cur_len = 0
    if cur_len > 0:
        block_digests.append(cur_block.hexdigest())
    return whole.hexdigest(), block_digests


def build_manifest(
    *,
    repo_type: str,
    repo_id: str,
    commit: str,
    file_path: str,
    expected_sha256: str,
    infohash_v1: str,
    torrent_file_index: int,
    validated_relative_path: str,
    file_path_on_disk: str,
    file_size: int,
    block_size: int,
) -> Dict[str, Any]:
    """Hash the downloaded file and produce the verified manifest dict.

    Raises on SHA mismatch or short file; the caller deletes the staging file
    and negative-caches the tuple.
    """
    whole, block_digests = compute_file_digests(file_path_on_disk, file_size, block_size)
    if whole != expected_sha256:
        raise ValueError(
            f"BT SHA mismatch for {file_path}: expected {expected_sha256}, got {whole}"
        )
    st = os.stat(file_path_on_disk)
    return {
        "version": MANIFEST_VERSION,
        "repo_type": repo_type,
        "repo_id": repo_id,
        "commit": commit,
        "file_path": file_path,
        "expected_sha256": expected_sha256,
        "infohash_v1": infohash_v1,
        "torrent_file_index": torrent_file_index,
        "validated_relative_path": validated_relative_path,
        "file_size": file_size,
        "block_size": block_size,
        "file_mtime_ns": st.st_mtime_ns,
        "file_inode": st.st_ino,
        "whole_sha256": whole,
        "block_digests": block_digests,
    }
