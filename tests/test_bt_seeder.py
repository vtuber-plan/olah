# coding=utf-8
# Copyright 2024 XiaHan
#
# Use of this source code is governed by an MIT-style
# license that can be found in the LICENSE file or at
# https://opensource.org/licenses/MIT.

"""Seeding tests: scanner layout, completeness, zero-byte, materialization
with SHA streaming, complete-torrent-only rule, state persistence, budget.

Deterministic: the engine-facing calls are faked; OlahCache (no libtorrent)
provides the real cache behavior.
"""

import asyncio
import concurrent.futures
import hashlib
import json
import os
import sys
import threading
import time
import zlib
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from olah.bt.seeder import Seeder, _cache_complete, _cache_sha256_from_meta, _stat_sync  # noqa: E402
from olah.bt.engine import BtManager  # noqa: E402
from olah.cache.olah_cache import OlahCache  # noqa: E402
from olah.configs import OlahConfig  # noqa: E402
from olah.bt.models import BtFileContext, TorrentFile, TorrentListing  # noqa: E402
from bt_fakes import real_hybrid_torrent_bytes  # noqa: E402

COMMIT = "a" * 40
SHA = hashlib.sha256(b"hello world payload").hexdigest()
BLOCK = 512
CHUNK = 256


def _write_complete_cache(cache_dir: str, payload: bytes, sha: str) -> None:
    """A fully cached entry: meta.bin (with the etag stored as files.py does:
    a quoted HTTP etag around the LFS oid) + every block present."""
    os.makedirs(cache_dir, exist_ok=True)
    cache = OlahCache(
        cache_dir,
        file_size=len(payload),
        block_size=BLOCK,
        chunk_size=CHUNK,
        expected_etag=f'"{sha}"',
    )
    try:
        n = cache._get_block_number()
        for blk in range(n):
            start = blk * BLOCK
            real = payload[start:start + BLOCK]
            _write_block_sync(cache, blk, real)
    finally:
        cache.close()


def _write_block_sync(cache, blk, real_payload):
    """Synchronously publish one uncompressed block (fixture helper).

    Mirrors OlahCache.write_block for algo=0: the block file holds the real
    (unpadded) payload and chunks.crc holds per-chunk CRC32s.
    """
    real_len = cache._block_real_len(blk)
    payload = real_payload[:real_len]
    crcs = [
        zlib.crc32(payload[off:off + length]) & 0xFFFFFFFF
        for off, length in cache._iter_chunk_spans(blk, real_len)
    ]
    with open(cache.get_block_path(blk), "wb") as f:
        f.write(payload)
    cache._write_chunk_crcs(blk, crcs)


class FakeManager:
    def __init__(self, tmp_path, use_bt=True, seed_ratio=1):
        config = OlahConfig()
        config.repos_path = str(tmp_path / "repos")
        config.bt_data_path = str(tmp_path / "bt-data")
        config.offline = False
        config.bt_max_size = None
        config.bt_sources = "pirateface"
        self._config = config
        self.bt_data_path = str(tmp_path / "bt-data")
        self.settings = SimpleNamespace(effective=lambda: (use_bt, seed_ratio, {}))
        self._available = True
        self.seeded = []
        self.removed = []
        self.prepared = None  # (infohash, -1) or raising
        # Fakes: infohashes with live engine state (fetch job/child,
        # seed handle, verified manifest) and the add_seed_torrent result.
        self.live_state: set = set()
        self.add_seed_result = 0

    def is_available(self):
        return self._available

    def torrents_dir(self, infohash):
        return os.path.join(self.bt_data_path, "torrents", infohash)

    def infohash_has_live_state(self, infohash):
        return infohash in self.live_state

    def _prepare_torrent(self, listing, torrent_bytes, ctx):
        if self.prepared is None:
            raise ValueError("rejected")
        return self.prepared

    async def add_seed_torrent(self, infohash, torrent_bytes):
        self.seeded.append(infohash)
        return self.add_seed_result

    async def remove_seed_torrent(self, infohash, cleanup):
        self.removed.append((infohash, cleanup))
        return infohash in self.seeded


def make_listing(infohash="1" * 40, files=None):
    return TorrentListing(
        source="pirateface", repo_type="models", repo_id="org/repo", revision=COMMIT,
        infohash_v1=infohash,
        magnet="magnet:?xt=urn:btih:" + infohash,
        torrent_url="https://pirateface.co/api/torrents/" + infohash + ".torrent",
        files=files or [TorrentFile(path="model.bin", size=len(b"hello world payload"), sha256=SHA)],
    )


def _seeder(manager):
    s = Seeder(manager)
    return s


# ---------------------------------------------------------------------------
# Scanner
# ---------------------------------------------------------------------------

def test_scanner_namespaced_and_canonical(tmp_path):
    payload = b"hello world payload"
    # Namespaced org/repo.
    cache_dir = tmp_path / "repos" / "files" / "models" / "org" / "repo" / "resolve" / COMMIT / "model.bin"
    _write_complete_cache(str(cache_dir), payload, SHA)
    # Canonical single-segment repo.
    cache_dir2 = tmp_path / "repos" / "files" / "models" / "bert-base" / "resolve" / COMMIT / "config.json"
    _write_complete_cache(str(cache_dir2), b"{}", hashlib.sha256(b"{}").hexdigest())

    manager = FakeManager(tmp_path)
    seeder = _seeder(manager)
    grouped = seeder._collect_candidates_sync()
    keys = {(k[0], k[1], k[2]) for k in grouped}
    assert ("models", "org/repo", COMMIT) in keys
    assert ("models", "bert-base", COMMIT) in keys
    ctxs = grouped[("models", "org/repo", COMMIT)]
    assert ctxs[0].file_path == "model.bin"
    assert ctxs[0].file_size == len(payload)
    assert ctxs[0].expected_sha256 == SHA


def test_zero_byte_cache_counts_complete(tmp_path):
    cache_dir = tmp_path / "repos" / "files" / "models" / "org" / "repo" / "resolve" / COMMIT / "empty.bin"
    _write_complete_cache(str(cache_dir), b"", hashlib.sha256(b"").hexdigest())
    size, complete = _cache_complete(str(cache_dir))
    assert size == 0
    assert complete is True


def test_incomplete_cache_not_candidate(tmp_path):
    cache_dir = tmp_path / "repos" / "files" / "models" / "org" / "repo" / "resolve" / COMMIT / "big.bin"
    # 2 blocks but only the first written.
    os.makedirs(cache_dir, exist_ok=True)
    cache = OlahCache(str(cache_dir), file_size=1000, block_size=BLOCK, chunk_size=CHUNK)
    try:
        import asyncio

        asyncio.run(cache.write_block(0, b"\x01" * BLOCK))
    finally:
        cache.close()
    size, complete = _cache_complete(str(cache_dir))
    assert size == 1000
    assert complete is False


def test_non_40hex_commit_skipped(tmp_path):
    cache_dir = tmp_path / "repos" / "files" / "models" / "org" / "repo" / "resolve" / "HEAD" / "x.bin"
    _write_complete_cache(str(cache_dir), b"x", hashlib.sha256(b"x").hexdigest())
    manager = FakeManager(tmp_path)
    grouped = _seeder(manager)._collect_candidates_sync()
    assert grouped == {}


# ---------------------------------------------------------------------------
# Materialization
# ---------------------------------------------------------------------------

def _materialize_ctx(tmp_path, payload, sha, file_path="model.bin"):
    _write_complete_cache(
        str(tmp_path / "repos" / "files" / "models" / "org" / "repo" / "resolve" / COMMIT / file_path),
        payload,
        sha,
    )
    return BtFileContext(
        repo_type="models", org="org", repo="repo", commit=COMMIT,
        file_path=file_path, file_size=len(payload), expected_sha256=sha,
    )


def test_materialize_streams_sha_and_writes_file(tmp_path):
    payload = b"hello world payload"
    ctx = _materialize_ctx(tmp_path, payload, SHA)
    manager = FakeManager(tmp_path)
    seeder = _seeder(manager)
    infohash = "1" * 40
    ok = seeder._materialize_from_cache_sync(ctx, infohash, "model.bin", len(payload))
    assert ok is True
    out = Path(manager.torrents_dir(infohash)) / "model.bin"
    assert out.read_bytes() == payload
    # Idempotent: second call short-circuits on size match.
    assert seeder._materialize_from_cache_sync(ctx, infohash, "model.bin", len(payload)) is True


def test_materialize_sha_mismatch_discards(tmp_path):
    payload = b"hello world payload"
    wrong_sha = "0" * 64
    ctx = _materialize_ctx(tmp_path, payload, wrong_sha)  # meta etag carries wrong sha? no:
    # _materialize_ctx wrote the cache with etag=wrong_sha so the scanner path
    # is consistent; materialization must compare CONTENT sha (payload) and
    # reject since content != wrong_sha.
    manager = FakeManager(tmp_path)
    seeder = _seeder(manager)
    ok = seeder._materialize_from_cache_sync(ctx, "2" * 40, "model.bin", len(payload))
    assert ok is False
    # No staging file left behind.
    leftover = list(Path(manager.torrents_dir("2" * 40)).glob("*.staging.*"))
    assert leftover == []


def test_materialize_zero_byte(tmp_path):
    empty_sha = hashlib.sha256(b"").hexdigest()
    ctx = _materialize_ctx(tmp_path, b"", empty_sha, file_path="empty.bin")
    manager = FakeManager(tmp_path)
    seeder = _seeder(manager)
    ok = seeder._materialize_from_cache_sync(ctx, "3" * 40, "empty.bin", 0)
    assert ok is True
    out = Path(manager.torrents_dir("3" * 40)) / "empty.bin"
    assert out.exists() and out.read_bytes() == b""


# ---------------------------------------------------------------------------
# SHA verification is mandatory (quoted etags are the on-disk reality)
# ---------------------------------------------------------------------------

def test_cache_sha_from_meta_recognizes_quoted_etag(tmp_path):
    """Real caches store the LFS oid as a quoted HTTP etag; that must yield
    the digest, while non-digest pseudo etags must not."""
    payload = b"hello world payload"
    cache_dir = str(tmp_path / "repos" / "files" / "models" / "org" / "repo" / "resolve" / COMMIT / "model.bin")
    _write_complete_cache(cache_dir, payload, SHA)
    assert _cache_sha256_from_meta(cache_dir) == SHA
    # A URL-derived pseudo etag is never a trusted digest.
    pseudo_dir = str(tmp_path / "repos" / "files" / "models" / "org" / "repo" / "resolve" / COMMIT / "plain.bin")
    _write_complete_cache(pseudo_dir, payload, "deadbeef-10")
    assert _cache_sha256_from_meta(pseudo_dir) == ""


def test_materialize_without_trusted_digest_refuses(tmp_path):
    """No trusted digest -> nothing is materialized, nothing is seeded."""
    payload = b"hello world payload"
    infohash = "5" * 40
    cache_dir = str(tmp_path / "repos" / "files" / "models" / "org" / "repo" / "resolve" / COMMIT / "model.bin")
    # Complete cache whose etag is a URL pseudo etag: no trusted digest.
    _write_complete_cache(cache_dir, payload, "deadbeef-10")
    ctx = BtFileContext(
        repo_type="models", org="org", repo="repo", commit=COMMIT,
        file_path="model.bin", file_size=len(payload), expected_sha256="",
    )
    manager = FakeManager(tmp_path)
    seeder = _seeder(manager)
    ok = seeder._materialize_from_cache_sync(ctx, infohash, "model.bin", len(payload))
    assert ok is False
    out = Path(manager.torrents_dir(infohash)) / "model.bin"
    assert not out.exists()
    assert list(Path(manager.torrents_dir(infohash)).glob("*.staging.*")) == []


def test_materialize_zero_byte_wrong_digest_refuses(tmp_path):
    """Zero-byte files are verified too (sha256 of empty bytes)."""
    ctx = _materialize_ctx(tmp_path, b"", "f" * 64, file_path="empty.bin")
    manager = FakeManager(tmp_path)
    seeder = _seeder(manager)
    ok = seeder._materialize_from_cache_sync(ctx, "6" * 40, "empty.bin", 0)
    assert ok is False
    assert not (Path(manager.torrents_dir("6" * 40)) / "empty.bin").exists()


def test_materialize_reverifies_pre_existing_file(tmp_path):
    """A same-size file from a prior (possibly pre-fix) run is
    re-verified; a corrupt copy is replaced with verified cache bytes."""
    payload = b"hello world payload"
    infohash = "7" * 40
    ctx = _materialize_ctx(tmp_path, payload, SHA)
    manager = FakeManager(tmp_path)
    seeder = _seeder(manager)
    assert seeder._materialize_from_cache_sync(ctx, infohash, "model.bin", len(payload)) is True
    out = Path(manager.torrents_dir(infohash)) / "model.bin"
    # Corrupt in place, same size.
    out.write_bytes(b"x" * len(payload))
    assert seeder._materialize_from_cache_sync(ctx, infohash, "model.bin", len(payload)) is True
    assert out.read_bytes() == payload


@pytest.mark.asyncio
async def test_maybe_seed_refuses_when_no_trusted_digest(tmp_path):
    """Cache oid unusable and the listing carries no sha256 -> the
    torrent is never seeded."""
    payload = b"hello world payload"
    cache_dir = str(tmp_path / "repos" / "files" / "models" / "org" / "repo" / "resolve" / COMMIT / "model.bin")
    _write_complete_cache(cache_dir, payload, "deadbeef-10")
    ctx = BtFileContext(
        repo_type="models", org="org", repo="repo", commit=COMMIT,
        file_path="model.bin", file_size=len(payload), expected_sha256="",
    )
    manager = FakeManager(tmp_path)
    manager.prepared = ("1" * 40, -1, None)
    seeder = _seeder(manager)
    seeder._torrent_paths = lambda engine, tb: (
        [("model.bin", len(payload), 0)],
        manager.torrents_dir("1" * 40),
        "model.bin",
    )
    listing = make_listing(files=[TorrentFile(path="model.bin", size=len(payload), sha256=None)])
    seeded = await seeder._maybe_seed(listing, b"t", [ctx])
    assert seeded is False
    assert manager.seeded == []
    assert not (Path(manager.torrents_dir("1" * 40)) / "model.bin").exists()


@pytest.mark.asyncio
async def test_maybe_seed_falls_back_to_listing_sha256(tmp_path):
    """When the cache etag is not a digest, the listing's file sha256
    is the trusted expected digest and materialization verifies against it."""
    payload = b"hello world payload"
    cache_dir = str(tmp_path / "repos" / "files" / "models" / "org" / "repo" / "resolve" / COMMIT / "model.bin")
    _write_complete_cache(cache_dir, payload, "deadbeef-10")
    ctx = BtFileContext(
        repo_type="models", org="org", repo="repo", commit=COMMIT,
        file_path="model.bin", file_size=len(payload), expected_sha256="",
    )
    manager = FakeManager(tmp_path)
    manager.prepared = ("1" * 40, -1, None)
    seeder = _seeder(manager)
    seeder._torrent_paths = lambda engine, tb: (
        [("model.bin", len(payload), 0)],
        manager.torrents_dir("1" * 40),
        "model.bin",
    )
    listing = make_listing(files=[TorrentFile(path="model.bin", size=len(payload), sha256=SHA)])
    seeded = await seeder._maybe_seed(listing, b"t", [ctx])
    assert seeded is True
    assert manager.seeded == ["1" * 40]
    assert (Path(manager.torrents_dir("1" * 40)) / "model.bin").read_bytes() == payload


# ---------------------------------------------------------------------------
# Complete-torrent-only + state
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_maybe_seed_requires_every_file(tmp_path):
    payload = b"hello world payload"
    ctx = _materialize_ctx(tmp_path, payload, SHA, file_path="model.bin")
    manager = FakeManager(tmp_path)
    manager.prepared = ("1" * 40, -1, None)
    seeder = _seeder(manager)
    listing = make_listing(files=[
        TorrentFile(path="model.bin", size=len(payload), sha256=SHA),
        TorrentFile(path="other.bin", size=5, sha256="e" * 64),  # missing on disk
    ])
    # Engine enforces path validation; simulate torrent entries via the fake:
    # _maybe_seed walks listing entries through engine._prepare_torrent only
    # for the gate, then checks each listed file exists/materializes.
    seeded = await seeder._maybe_seed(listing, b"t", [ctx])
    assert seeded is False
    assert manager.seeded == []


@pytest.mark.asyncio
async def test_maybe_seed_matches_hf_relative_under_root_dir(tmp_path):
    """Multi-file torrent: entries are root-name-prefixed on disk; the cache
    is keyed HF-relative. Lookup must strip the root and materialization must
    write the full disk path."""
    payload = b"hello world payload"
    other = b"other payload"
    other_sha = hashlib.sha256(other).hexdigest()
    ctx1 = _materialize_ctx(tmp_path, payload, SHA, file_path="model.bin")
    ctx2 = _materialize_ctx(tmp_path, other, other_sha, file_path="other.bin")
    manager = FakeManager(tmp_path)
    manager.prepared = ("1" * 40, -1, None)
    seeder = _seeder(manager)
    root = "org--repo@abc123def4"
    seeder._torrent_paths = lambda engine, tb: (
        [
            (root + "/model.bin", len(payload), 0),
            (root + "/other.bin", len(other), 0),
        ],
        manager.torrents_dir("1" * 40),
        root,
    )
    listing = make_listing()
    seeded = await seeder._maybe_seed(listing, b"t", [ctx1, ctx2])
    assert seeded is True
    assert manager.seeded == ["1" * 40]
    # Files written at the full disk path libtorrent expects.
    base = Path(manager.torrents_dir("1" * 40)) / root
    assert (base / "model.bin").read_bytes() == payload
    assert (base / "other.bin").read_bytes() == other


@pytest.mark.asyncio
async def test_maybe_seed_single_file_adds_seed_and_state(tmp_path):
    payload = b"hello world payload"
    ctx = _materialize_ctx(tmp_path, payload, SHA, file_path="model.bin")
    manager = FakeManager(tmp_path)
    manager.prepared = ("1" * 40, -1, None)
    seeder = _seeder(manager)
    # Patch the torrent parser (real one needs libtorrent): the torrent has
    # exactly one non-pad file, model.bin (single-file: no root-dir prefix).
    seeder._torrent_paths = lambda engine, tb: (
        [("model.bin", len(payload), 0)],
        manager.torrents_dir("1" * 40),
        "model.bin",
    )
    listing = make_listing()
    # The torrent's single file is materialized from the complete cache.
    seeded = await seeder._maybe_seed(listing, b"t", [ctx])
    assert seeded is True
    assert manager.seeded == ["1" * 40]
    assert seeder._state["1" * 40]["origin"] == "hf"
    assert "upload_at_seed_start" in seeder._state["1" * 40]
    # State persisted.
    data = json.loads(Path(seeder.state_path).read_text())
    assert data["seeds"]["1" * 40]["origin"] == "hf"


@pytest.mark.asyncio
async def test_maybe_seed_skips_root_prefixed_pad_entries(tmp_path):
    """Live-style multi-file torrent (BEP-47 pads as <root>/.pad/<len>, bare
    or indexed, with the pad attribute set or not): pads are neither
    materialized nor required; only real files are, and seeding completes."""
    payload = b"hello world payload"
    other = b"other payload"
    other_sha = hashlib.sha256(other).hexdigest()
    ctx1 = _materialize_ctx(tmp_path, payload, SHA, file_path="README.md")
    ctx2 = _materialize_ctx(tmp_path, other, other_sha, file_path="model.bin")
    manager = FakeManager(tmp_path)
    manager.prepared = ("1" * 40, -1, None)
    seeder = _seeder(manager)
    root = "org--repo@abc123def4"
    seeder._torrent_paths = lambda engine, tb: (
        [
            (root + "/README.md", len(payload), 0),
            (root + "/.pad/252105", 252105, 1),
            (root + "/model.bin", len(other), 0),
            (root + "/.pad/1-189600", 189600, 1),
            (root + "/.pad/180424", 180424, 0),
        ],
        manager.torrents_dir("1" * 40),
        root,
    )
    listing = make_listing()
    seeded = await seeder._maybe_seed(listing, b"t", [ctx1, ctx2])
    assert seeded is True
    assert manager.seeded == ["1" * 40]
    base = Path(manager.torrents_dir("1" * 40)) / root
    # Only real files materialized, at the full disk paths libtorrent expects.
    assert (base / "README.md").read_bytes() == payload
    assert (base / "model.bin").read_bytes() == other
    # Pad entries never materialized: no .pad directory at all.
    assert not (base / ".pad").exists()


# ---------------------------------------------------------------------------
# Pre-existing (non-cache) files are trusted only when verified
# ---------------------------------------------------------------------------

def _swarm_torrent(manager, infohash, entries, root):
    """Seeder with a parsed torrent whose files are NOT in the Olah cache."""
    manager.prepared = (infohash, -1, None)
    seeder = _seeder(manager)
    seeder._torrent_paths = lambda engine, tb: (
        entries, manager.torrents_dir(infohash), root,
    )
    return seeder


def _write_preexisting(manager, infohash, rel, data):
    path = Path(manager.torrents_dir(infohash)) / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)
    return path


@pytest.mark.asyncio
async def test_preexisting_file_correct_size_and_sha_accepted(tmp_path):
    """A pre-existing file with exact size + matching trusted SHA is seeded."""
    payload = b"hello world payload"
    manager = FakeManager(tmp_path)
    seeder = _swarm_torrent(manager, "1" * 40, [("model.bin", len(payload), 0)], "model.bin")
    _write_preexisting(manager, "1" * 40, "model.bin", payload)
    seeded = await seeder._maybe_seed(make_listing(), b"t", [])
    assert seeded is True
    assert manager.seeded == ["1" * 40]
    assert seeder._state["1" * 40]["origin"] == "swarm"


@pytest.mark.asyncio
async def test_preexisting_partial_file_rejected_and_preserved(tmp_path):
    """A partial file from a timed-out fetch has the wrong size: no seed
    handle, and the pre-existing file is preserved untouched."""
    payload = b"hello world payload"
    manager = FakeManager(tmp_path)
    seeder = _swarm_torrent(manager, "1" * 40, [("model.bin", len(payload), 0)], "model.bin")
    partial = _write_preexisting(manager, "1" * 40, "model.bin", payload[:7])
    seeded = await seeder._maybe_seed(make_listing(), b"t", [])
    assert seeded is False
    assert manager.seeded == []  # no seed handle, seed_mode never used
    assert partial.read_bytes() == payload[:7]


@pytest.mark.asyncio
async def test_preexisting_same_size_corrupt_rejected(tmp_path):
    """Same size but wrong bytes (SHA mismatch): rejected, file preserved."""
    payload = b"hello world payload"
    manager = FakeManager(tmp_path)
    seeder = _swarm_torrent(manager, "1" * 40, [("model.bin", len(payload), 0)], "model.bin")
    corrupt = _write_preexisting(manager, "1" * 40, "model.bin", b"x" * len(payload))
    seeded = await seeder._maybe_seed(make_listing(), b"t", [])
    assert seeded is False
    assert manager.seeded == []
    assert corrupt.read_bytes() == b"x" * len(payload)


@pytest.mark.asyncio
async def test_preexisting_no_trusted_digest_rejected(tmp_path):
    """No trusted expected SHA anywhere (listing sha256=None, no manifest):
    the file is never trusted, even with the correct size."""
    payload = b"hello world payload"
    manager = FakeManager(tmp_path)
    seeder = _swarm_torrent(manager, "1" * 40, [("model.bin", len(payload), 0)], "model.bin")
    file_path = _write_preexisting(manager, "1" * 40, "model.bin", payload)
    listing = make_listing(files=[TorrentFile(path="model.bin", size=len(payload), sha256=None)])
    seeded = await seeder._maybe_seed(listing, b"t", [])
    assert seeded is False
    assert manager.seeded == []
    assert file_path.read_bytes() == payload


@pytest.mark.asyncio
async def test_preexisting_zero_byte_verified(tmp_path):
    """Zero-byte pre-existing file: accepted with the empty sha, rejected
    against a non-empty expected digest."""
    empty_sha = hashlib.sha256(b"").hexdigest()
    manager = FakeManager(tmp_path)
    seeder = _swarm_torrent(manager, "2" * 40, [("empty.bin", 0, 0)], "empty.bin")
    _write_preexisting(manager, "2" * 40, "empty.bin", b"")
    listing = make_listing(infohash="2" * 40, files=[TorrentFile(path="empty.bin", size=0, sha256=empty_sha)])
    assert await seeder._maybe_seed(listing, b"t", []) is True
    assert manager.seeded == ["2" * 40]

    # Wrong expected digest: same empty file must be rejected.
    manager2 = FakeManager(tmp_path)
    seeder2 = _swarm_torrent(manager2, "3" * 40, [("empty.bin", 0, 0)], "empty.bin")
    _write_preexisting(manager2, "3" * 40, "empty.bin", b"")
    bad = make_listing(infohash="3" * 40, files=[TorrentFile(path="empty.bin", size=0, sha256=SHA)])
    assert await seeder2._maybe_seed(bad, b"t", []) is False
    assert manager2.seeded == []


@pytest.mark.asyncio
async def test_preexisting_fresh_manifest_accepted_without_listing_sha(tmp_path):
    """A fresh verified manifest for the exact infohash/path is trusted even
    when the listing carries no sha256."""
    from olah.bt import verify as bt_verify

    payload = b"hello world payload"
    manager = FakeManager(tmp_path)
    seeder = _swarm_torrent(manager, "1" * 40, [("model.bin", len(payload), 0)], "model.bin")
    file_path = _write_preexisting(manager, "1" * 40, "model.bin", payload)
    st = os.stat(file_path)
    manifest_path = os.path.join(
        bt_verify.manifest_dir(manager.bt_data_path, "1" * 40),
        bt_verify.safe_file_key("model.bin"),
    )
    bt_verify.write_manifest_atomic(manifest_path, {
        "version": bt_verify.MANIFEST_VERSION,
        "expected_sha256": SHA,
        "file_size": len(payload),
        "file_mtime_ns": st.st_mtime_ns,
        "file_inode": st.st_ino,
        "validated_relative_path": "model.bin",
        "block_digests": [],
    })
    listing = make_listing(files=[TorrentFile(path="model.bin", size=len(payload), sha256=None)])
    seeded = await seeder._maybe_seed(listing, b"t", [])
    assert seeded is True
    assert manager.seeded == ["1" * 40]


@pytest.mark.asyncio
async def test_preexisting_stale_manifest_rehash_rejects_corrupt(tmp_path):
    """A manifest exists but the file changed since (stat mismatch): the
    fallback re-hash against the manifest digest must reject corrupt bytes."""
    from olah.bt import verify as bt_verify

    payload = b"hello world payload"
    manager = FakeManager(tmp_path)
    seeder = _swarm_torrent(manager, "1" * 40, [("model.bin", len(payload), 0)], "model.bin")
    file_path = _write_preexisting(manager, "1" * 40, "model.bin", payload)
    st = os.stat(file_path)
    manifest_path = os.path.join(
        bt_verify.manifest_dir(manager.bt_data_path, "1" * 40),
        bt_verify.safe_file_key("model.bin"),
    )
    bt_verify.write_manifest_atomic(manifest_path, {
        "version": bt_verify.MANIFEST_VERSION,
        "expected_sha256": SHA,
        "file_size": len(payload),
        "file_mtime_ns": st.st_mtime_ns,
        "file_inode": st.st_ino,
        "validated_relative_path": "model.bin",
        "block_digests": [],
    })
    # The file is replaced after verification: the manifest's stat identity no
    # longer matches, so the fallback re-hash must reject the corrupt bytes.
    file_path.write_bytes(b"x" * len(payload))
    listing = make_listing(files=[TorrentFile(path="model.bin", size=len(payload), sha256=None)])
    seeded = await seeder._maybe_seed(listing, b"t", [])
    assert seeded is False
    assert manager.seeded == []
    assert file_path.read_bytes() == b"x" * len(payload)


# ---------------------------------------------------------------------------
# Failure paths must never delete live/shared BT data
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_failure_preserves_data_when_fetch_active(tmp_path):
    """Shard 2 mid-fetch (live engine state) + shard 1 complete in
    cache: a failed seed attempt must not delete partial/verified siblings."""
    payload = b"hello world payload"
    ctx = _materialize_ctx(tmp_path, payload, SHA, file_path="model.bin")
    manager = FakeManager(tmp_path)
    manager.prepared = ("1" * 40, -1, None)
    manager.live_state = {"1" * 40}  # fetch job active for this infohash
    seeder = _seeder(manager)
    root = "org--repo@abc123def4"
    seeder._torrent_paths = lambda engine, tb: (
        [(root + "/model.bin", len(payload), 0), (root + "/missing.bin", 5, 0)],
        manager.torrents_dir("1" * 40),
        root,
    )
    base = Path(manager.torrents_dir("1" * 40)) / root
    base.mkdir(parents=True)
    (base / "keep.bin").write_bytes(b"partial-fetch-data")
    seeded = await seeder._maybe_seed(make_listing(), b"t", [ctx])
    assert seeded is False
    assert manager.seeded == []
    # Live sibling data preserved; even this attempt's file is kept.
    assert (base / "keep.bin").read_bytes() == b"partial-fetch-data"
    assert (base / "model.bin").exists()


@pytest.mark.asyncio
async def test_already_seeding_deferral_preserves_files(tmp_path):
    """Engine defers the seed (already seeding) after materialization:
    the materialized files must survive."""
    payload = b"hello world payload"
    ctx = _materialize_ctx(tmp_path, payload, SHA, file_path="model.bin")
    manager = FakeManager(tmp_path)
    manager.prepared = ("1" * 40, -1, None)
    manager.live_state = {"1" * 40}  # seed handle already active
    manager.add_seed_result = None   # engine defers: already seeding
    seeder = _seeder(manager)
    seeder._torrent_paths = lambda engine, tb: (
        [("model.bin", len(payload), 0)],
        manager.torrents_dir("1" * 40),
        "model.bin",
    )
    seeded = await seeder._maybe_seed(make_listing(), b"t", [ctx])
    assert seeded is False
    assert manager.seeded == ["1" * 40]  # add was attempted
    assert (Path(manager.torrents_dir("1" * 40)) / "model.bin").read_bytes() == payload
    assert seeder._state == {}


@pytest.mark.asyncio
async def test_materialization_failure_removes_only_created(tmp_path):
    """True materialization failure with no engine state removes only
    this attempt's files; pre-existing data and staging temps are handled."""
    payload = b"hello world payload"
    ctx_ok = _materialize_ctx(tmp_path, payload, SHA, file_path="model.bin")
    ctx_bad = _materialize_ctx(tmp_path, payload, "0" * 64, file_path="bad.bin")  # sha mismatch
    manager = FakeManager(tmp_path)
    manager.prepared = ("1" * 40, -1, None)
    seeder = _seeder(manager)
    root = "org--repo@abc123def4"
    seeder._torrent_paths = lambda engine, tb: (
        [(root + "/model.bin", len(payload), 0), (root + "/bad.bin", len(payload), 0)],
        manager.torrents_dir("1" * 40),
        root,
    )
    base = Path(manager.torrents_dir("1" * 40)) / root
    base.mkdir(parents=True)
    (base / "pre.bin").write_bytes(b"pre-existing")
    seeded = await seeder._maybe_seed(make_listing(), b"t", [ctx_ok, ctx_bad])
    assert seeded is False
    # Only this attempt's file removed; pre-existing data and its dirs intact.
    assert not (base / "model.bin").exists()
    assert (base / "pre.bin").read_bytes() == b"pre-existing"
    assert list(base.glob("*.staging.*")) == []


@pytest.mark.asyncio
async def test_verified_manifest_state_preserves_verified_files(tmp_path):
    """Verified manifest state for the infohash preserves verified
    sibling files through a failed seed attempt."""
    payload = b"hello world payload"
    ctx = _materialize_ctx(tmp_path, payload, SHA, file_path="model.bin")
    manager = FakeManager(tmp_path)
    manager.prepared = ("1" * 40, -1, None)
    manager.live_state = {"1" * 40}  # verified manifest exists for infohash
    seeder = _seeder(manager)
    root = "org--repo@abc123def4"
    seeder._torrent_paths = lambda engine, tb: (
        [(root + "/model.bin", len(payload), 0), (root + "/missing.bin", 5, 0)],
        manager.torrents_dir("1" * 40),
        root,
    )
    base = Path(manager.torrents_dir("1" * 40)) / root
    base.mkdir(parents=True)
    (base / "verified.bin").write_bytes(b"verified-swarm-copy")
    seeded = await seeder._maybe_seed(make_listing(), b"t", [ctx])
    assert seeded is False
    assert (base / "verified.bin").read_bytes() == b"verified-swarm-copy"


@pytest.mark.asyncio
async def test_stop_all_and_settings_off(tmp_path):
    manager = FakeManager(tmp_path)
    manager.seeded = ["1" * 40]
    seeder = _seeder(manager)
    seeder._state = {"1" * 40: {"origin": "hf", "upload_at_seed_start": 0}}
    await seeder.stop_all_seeds(cleanup=False)
    assert manager.removed == [("1" * 40, False)]
    assert seeder._state == {}


@pytest.mark.asyncio
async def test_on_settings_changed_stops_when_off(tmp_path):
    manager = FakeManager(tmp_path, use_bt=False)
    manager.seeded = ["1" * 40]
    seeder = _seeder(manager)
    seeder._state = {"1" * 40: {"origin": "hf", "upload_at_seed_start": 0}}
    await seeder.on_settings_changed()
    assert manager.removed == [("1" * 40, False)]


@pytest.mark.asyncio
async def test_budget_evicts_oldest_seeds_first(tmp_path):
    manager = FakeManager(tmp_path)
    manager._config.bt_max_size = 1  # force over-budget
    manager.seeded = ["1" * 40, "2" * 40]
    # Over budget from the start: an empty bt-data dir would be 0 bytes.
    os.makedirs(manager.bt_data_path, exist_ok=True)
    (Path(manager.bt_data_path) / "blob.bin").write_bytes(b"0" * 16)
    seeder = _seeder(manager)
    seeder._state = {
        "1" * 40: {"origin": "hf", "upload_at_seed_start": 0},
        "2" * 40: {"origin": "hf", "upload_at_seed_start": 0},
    }
    ok = await seeder._budget_ok()
    # Both seeds evicted (fake always "removes") but size never drops below
    # the impossible budget -> False after exhausting candidates.
    assert ok is False
    assert len(manager.removed) == 2
    assert seeder._state == {}


def test_forget_removes_state_entry(tmp_path):
    manager = FakeManager(tmp_path)
    seeder = _seeder(manager)
    seeder._state = {"1" * 40: {"origin": "hf", "upload_at_seed_start": 7}}
    seeder.forget("1" * 40)
    assert seeder._state == {}


def test_cache_eviction_never_touches_bt_dir(tmp_path):
    """Eviction scans repos_path only; the BT dir is disjoint by config."""
    manager = FakeManager(tmp_path)
    from olah.bt.engine import BtManager

    BtManager.validate_paths(manager._config)  # would raise if nested
    (tmp_path / "bt-data" / "torrents").mkdir(parents=True)
    (tmp_path / "bt-data" / "torrents" / "keep.bin").write_bytes(b"x")
    from olah.utils.disk_utils import evict_cache_to_limit

    evict_cache_to_limit(manager._config.repos_path, 0, "LRU")
    assert (tmp_path / "bt-data" / "torrents" / "keep.bin").exists()


# ---------------------------------------------------------------------------
# Seeding resumes after restart (state rehydration)
# ---------------------------------------------------------------------------

class FakeProvider:
    def __init__(self, torrent_bytes=b"t"):
        self._bytes = torrent_bytes
        self.fetches = 0

    async def resolve_repo(self, client, repo_type, repo_id, commit):
        return []

    async def fetch_torrent_bytes(self, client, listing):
        self.fetches += 1
        return self._bytes


def _seed_entry(infohash="1" * 40, baseline=7):
    """A v2 state entry as _maybe_seed persists it (listing identity included)."""
    return {
        infohash: {
            "origin": "swarm",
            "upload_at_seed_start": baseline,
            "source": "pirateface",
            "torrent_url": "https://pirateface.co/api/torrents/" + infohash + ".torrent",
            "repo_type": "models",
            "repo_id": "org/repo",
            "revision": COMMIT,
        }
    }


def _intact_seed_file(manager, infohash="1" * 40, size=10):
    """One intact non-pad file in the torrent dir + matching parsed entries."""
    root = "root"
    base = Path(manager.torrents_dir(infohash)) / root
    base.mkdir(parents=True, exist_ok=True)
    (base / "model.bin").write_bytes(b"0" * size)
    return [(root + "/model.bin", size, 0)], manager.torrents_dir(infohash), root


@pytest.mark.asyncio
async def test_restart_restores_seed_handle_and_baseline(tmp_path):
    """After a restart the persisted entry rehydrates: the seed handle is
    re-added and the baseline is refreshed from the engine's post-add value
    (restart-consistent via resume data), not left stale."""
    manager = FakeManager(tmp_path)
    manager.prepared = ("1" * 40, -1, None)
    manager.add_seed_result = 4242
    provider = FakeProvider()
    manager.providers = {"pirateface": provider}
    seeder = _seeder(manager)
    seeder._state = _seed_entry()
    seeder._torrent_paths = lambda engine, tb: _intact_seed_file(manager)
    await seeder.scan()
    assert manager.seeded == ["1" * 40]
    assert seeder._state["1" * 40]["upload_at_seed_start"] == 4242
    assert "1" * 40 in seeder._active_seeds
    data = json.loads(Path(seeder.state_path).read_text())
    assert data["version"] == 2
    assert data["seeds"]["1" * 40]["torrent_url"].endswith(".torrent")
    # Second scan: no duplicate handle, no second torrent fetch.
    await seeder.scan()
    assert manager.seeded == ["1" * 40]
    assert provider.fetches == 1


@pytest.mark.asyncio
async def test_stale_entry_cleared_when_files_missing(tmp_path):
    """Missing data on disk clears the entry so normal scanning can
    re-materialize/re-seed; the seed add must not run on stale data."""
    manager = FakeManager(tmp_path)
    manager.prepared = ("1" * 40, -1, None)
    provider = FakeProvider()
    manager.providers = {"pirateface": provider}
    seeder = _seeder(manager)
    seeder._state = _seed_entry()
    # Torrent parses, but no file was materialized on disk.
    seeder._torrent_paths = lambda engine, tb: (
        [("model.bin", 10, 0)], manager.torrents_dir("1" * 40), "model.bin",
    )
    await seeder.scan()
    assert provider.fetches == 1
    assert manager.seeded == []
    assert seeder._state == {}


@pytest.mark.asyncio
async def test_fetch_failure_clears_stale_entry(tmp_path):
    manager = FakeManager(tmp_path)
    provider = FakeProvider(torrent_bytes=None)  # fetch fails
    manager.providers = {"pirateface": provider}
    seeder = _seeder(manager)
    seeder._state = _seed_entry()
    await seeder.scan()
    assert seeder._state == {}
    assert manager.seeded == []


@pytest.mark.asyncio
async def test_add_pending_keeps_entry_for_retry(tmp_path):
    """Engine defers the re-add (fetch work pending / engine down): the entry
    is kept for a later scan, not cleared and not marked active."""
    manager = FakeManager(tmp_path)
    manager.prepared = ("1" * 40, -1, None)
    manager.add_seed_result = None
    provider = FakeProvider()
    manager.providers = {"pirateface": provider}
    seeder = _seeder(manager)
    seeder._state = _seed_entry()
    seeder._torrent_paths = lambda engine, tb: _intact_seed_file(manager)
    await seeder.scan()
    assert provider.fetches == 1
    assert manager.seeded == ["1" * 40]  # add attempted once; engine deferred
    assert "1" * 40 in seeder._state  # kept for retry, not blocking later scans
    assert "1" * 40 not in seeder._active_seeds


@pytest.mark.parametrize("use_bt,seed_ratio", [(False, 1), (True, 0)])
@pytest.mark.asyncio
async def test_no_restore_when_disabled(tmp_path, use_bt, seed_ratio):
    """No rehydration/seeding when use_bt=false or seed_ratio=0."""
    manager = FakeManager(tmp_path, use_bt=use_bt, seed_ratio=seed_ratio)
    provider = FakeProvider()
    manager.providers = {"pirateface": provider}
    seeder = _seeder(manager)
    seeder._state = _seed_entry()
    seeder._torrent_paths = lambda engine, tb: _intact_seed_file(manager)
    await seeder.scan()
    assert provider.fetches == 0
    assert manager.seeded == []


def test_v1_state_still_loads(tmp_path):
    """Backward-safe: v1 entries load; they re-seed via the scan path."""
    manager = FakeManager(tmp_path)
    os.makedirs(manager.bt_data_path, exist_ok=True)
    with open(os.path.join(manager.bt_data_path, "state.json"), "w") as f:
        json.dump({"version": 1, "seeds": {"1" * 40: {"origin": "hf", "upload_at_seed_start": 3}}}, f)
    seeder = Seeder(manager)
    assert seeder._state["1" * 40]["upload_at_seed_start"] == 3


@pytest.mark.asyncio
async def test_unrestored_entry_does_not_block_scanning(tmp_path):
    """A state entry without an active handle must not permanently
    block the scan from re-seeding that torrent."""
    payload = b"hello world payload"
    ctx = _materialize_ctx(tmp_path, payload, SHA, file_path="model.bin")
    manager = FakeManager(tmp_path)
    manager.prepared = ("1" * 40, -1, None)
    provider = FakeProvider()
    listing = make_listing()

    async def resolve_repo(client, repo_type, repo_id, commit):
        return [listing]

    provider.resolve_repo = resolve_repo
    manager.providers = {"pirateface": provider}
    seeder = _seeder(manager)
    seeder._state = _seed_entry()  # stale: no active handle this run
    seeder._torrent_paths = lambda engine, tb: (
        [("model.bin", len(payload), 0)], manager.torrents_dir("1" * 40), "model.bin",
    )
    await seeder._seed_candidates({("models", "org/repo", COMMIT): [ctx]})
    assert manager.seeded == ["1" * 40]
    assert "1" * 40 in seeder._active_seeds
    assert seeder._state["1" * 40]["source"] == "pirateface"


# ---------------------------------------------------------------------------
# Provider wiring (regression: per-scan factory raised ImportError)
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_seed_candidates_uses_manager_providers(tmp_path):
    """The scan must use the providers built once in BtManager.start(), never
    a per-scan factory (which previously raised ImportError, silently)."""

    class FakeProvider:
        def __init__(self):
            self.calls = []

        async def resolve_repo(self, client, repo_type, repo_id, commit):
            self.calls.append((repo_type, repo_id, commit))
            return []

    provider = FakeProvider()
    manager = FakeManager(tmp_path)
    manager.providers = {"pirateface": provider}
    seeder = _seeder(manager)
    ctx = BtFileContext(
        repo_type="models", org="org", repo="repo", commit=COMMIT,
        file_path="model.bin", file_size=100, expected_sha256=SHA,
    )
    await seeder._seed_candidates({("models", "org/repo", COMMIT): [ctx]})
    assert provider.calls == [("models", "org/repo", COMMIT)]


# ---------------------------------------------------------------------------
# Blocking walk/materialization must not starve the event loop
# ---------------------------------------------------------------------------

async def _run_with_heartbeat(coro):
    """Run `coro` alongside a 10ms heartbeat; return (result, beat timestamps)."""
    beats = []
    done = asyncio.Event()

    async def heartbeat():
        while not done.is_set():
            beats.append(time.monotonic())
            await asyncio.sleep(0.01)

    hb = asyncio.create_task(heartbeat())
    try:
        result = await coro
    finally:
        done.set()
        await hb
    return result, beats


@pytest.mark.asyncio
async def test_scan_walk_does_not_starve_event_loop(tmp_path):
    """A 0.5s blocking cache-tree walk (no manager executor: FastAPI
    threadpool fallback) must not stop a concurrent coroutine."""
    def slow_walk():
        time.sleep(0.5)
        return {}

    manager = FakeManager(tmp_path)
    seeder = _seeder(manager)
    seeder._collect_candidates_sync = slow_walk
    (result, beats) = await _run_with_heartbeat(seeder.scan())
    assert result is None
    # Heartbeat kept ticking while the walk blocked a worker thread.
    assert len(beats) >= 5


@pytest.mark.asyncio
async def test_materialize_does_not_starve_event_loop(tmp_path):
    """A 0.5s blocking materialization/SHA stream must not stop the loop and
    must still materialize the file correctly."""
    payload = b"hello world payload"
    ctx = _materialize_ctx(tmp_path, payload, SHA)
    manager = FakeManager(tmp_path)
    seeder = _seeder(manager)
    original = seeder._materialize_from_cache_sync

    def slow(ctx_, infohash, rel_path, size, expected_sha=""):
        time.sleep(0.5)
        return original(ctx_, infohash, rel_path, size, expected_sha)

    seeder._materialize_from_cache_sync = slow
    infohash = "4" * 40
    (ok, beats) = await _run_with_heartbeat(
        seeder._materialize_from_cache(ctx, infohash, "model.bin", len(payload))
    )
    assert ok is True
    assert len(beats) >= 5
    out = Path(manager.torrents_dir(infohash)) / "model.bin"
    assert out.read_bytes() == payload


@pytest.mark.asyncio
async def test_scan_prefers_manager_io_executor(tmp_path):
    """When the manager owns its bounded I/O executor, the walk runs there."""
    import concurrent.futures

    manager = FakeManager(tmp_path)
    executor = concurrent.futures.ThreadPoolExecutor(
        max_workers=1, thread_name_prefix="olah-bt-io"
    )
    manager._io_executor = executor
    seeder = _seeder(manager)
    seen = {}

    def walk():
        seen["thread"] = threading.current_thread().name
        return {}

    seeder._collect_candidates_sync = walk
    try:
        await seeder.scan()
    finally:
        executor.shutdown(wait=True)
    assert seen["thread"].startswith("olah-bt-io")


# ---------------------------------------------------------------------------
# All heavy seeder work (prepare/parse/stats/cleanup) off the loop
# ---------------------------------------------------------------------------

class RecordingExecutor(concurrent.futures.ThreadPoolExecutor):
    """Records every fn submitted, to prove _run_io routes through it."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.submitted = []

    def submit(self, fn, *args, **kwargs):
        self.submitted.append(fn)
        return super().submit(fn, *args, **kwargs)


@pytest.mark.asyncio
async def test_maybe_seed_prepare_does_not_starve_event_loop(tmp_path):
    """A blocking engine._prepare_torrent must run off-loop."""
    manager = FakeManager(tmp_path)

    def slow_prepare(listing, torrent_bytes, ctx):
        time.sleep(0.5)
        return None

    manager._prepare_torrent = slow_prepare
    seeder = _seeder(manager)
    (result, beats) = await _run_with_heartbeat(
        seeder._maybe_seed(make_listing(), b"t", [])
    )
    assert result is False
    # Heartbeat kept ticking while prepare blocked a worker thread.
    assert len(beats) >= 5


@pytest.mark.asyncio
async def test_maybe_seed_torrent_parse_does_not_starve_event_loop(tmp_path):
    """A blocking torrent parse must run off-loop via _run_io; no
    per-call executor may block the loop on .result()."""
    manager = FakeManager(tmp_path)
    manager.prepared = ("1" * 40, -1, None)
    seeder = _seeder(manager)

    def slow_parse(engine, tb):
        time.sleep(0.5)
        return None

    seeder._torrent_paths = slow_parse
    (result, beats) = await _run_with_heartbeat(
        seeder._maybe_seed(make_listing(), b"t", [])
    )
    assert result is False
    assert len(beats) >= 5


@pytest.mark.asyncio
async def test_rehydrate_files_intact_does_not_starve_event_loop(tmp_path):
    """A blocking _files_intact stat walk must run off-loop."""
    manager = FakeManager(tmp_path)
    manager.prepared = ("1" * 40, -1, None)
    manager.providers = {"pirateface": FakeProvider()}
    seeder = _seeder(manager)
    seeder._state = _seed_entry()
    seeder._torrent_paths = lambda engine, tb: _intact_seed_file(manager)
    original = seeder._files_intact

    def slow(entries, save_path):
        time.sleep(0.5)
        return original(entries, save_path)

    seeder._files_intact = slow
    (result, beats) = await _run_with_heartbeat(seeder.scan())
    assert result is None
    assert len(beats) >= 5
    # Rehydration still completed on the slow path.
    assert manager.seeded == ["1" * 40]


@pytest.mark.asyncio
async def test_cleanup_failed_attempt_does_not_starve_event_loop(tmp_path, monkeypatch):
    """Blocking created-files cleanup (os.remove/rmdir walk) must run
    off-loop. Patches the blocking syscall itself, so a sync cleanup
    on the loop stalls the heartbeat while a dispatched one cannot."""
    payload = b"hello world payload"
    ctx = _materialize_ctx(tmp_path, payload, SHA)
    manager = FakeManager(tmp_path)
    manager.prepared = ("1" * 40, -1, None)
    manager.add_seed_result = None  # engine defers -> cleanup path
    seeder = _seeder(manager)
    seeder._torrent_paths = lambda engine, tb: (
        [("model.bin", len(payload), 0)], manager.torrents_dir("1" * 40), "model.bin",
    )

    real_remove = os.remove

    def slow_remove(path, *args, **kwargs):
        time.sleep(0.5)
        return real_remove(path, *args, **kwargs)

    monkeypatch.setattr(os, "remove", slow_remove)
    (result, beats) = await _run_with_heartbeat(
        seeder._maybe_seed(make_listing(), b"t", [ctx])
    )
    assert result is False
    assert len(beats) >= 5
    assert not (Path(manager.torrents_dir("1" * 40)) / "model.bin").exists()


@pytest.mark.asyncio
async def test_maybe_seed_heavy_work_uses_manager_io_executor(tmp_path):
    """Prepare/parse/stats/materialize run on the manager's bounded
    I/O executor (no per-call ThreadPoolExecutor anywhere)."""
    payload = b"hello world payload"
    ctx = _materialize_ctx(tmp_path, payload, SHA)
    manager = FakeManager(tmp_path)
    manager.prepared = ("1" * 40, -1, None)
    manager.add_seed_result = 1
    executor = RecordingExecutor(max_workers=1)
    manager._io_executor = executor
    seeder = _seeder(manager)
    seeder._torrent_paths = lambda engine, tb: (
        [("model.bin", len(payload), 0)], manager.torrents_dir("1" * 40), "model.bin",
    )
    try:
        seeded = await seeder._maybe_seed(make_listing(), b"t", [ctx])
    finally:
        executor.shutdown(wait=True)
    assert seeded is True
    assert manager._prepare_torrent in executor.submitted
    assert seeder._torrent_paths in executor.submitted
    assert _stat_sync in executor.submitted
    assert seeder._materialize_from_cache_sync in executor.submitted


# ---------------------------------------------------------------------------
# Swarm-origin seeding from verified manifests under the BT dir
# ---------------------------------------------------------------------------

SWARM_IH = "1" * 40


class SwarmProvider:
    """Provider fake: resolve returns canned listings; every call is recorded."""

    def __init__(self, listings=()):
        self._listings = list(listings)
        self.resolves = []
        self.fetched = []

    async def resolve_repo(self, client, repo_type, repo_id, commit):
        self.resolves.append((repo_type, repo_id, commit))
        return list(self._listings)

    async def fetch_torrent_bytes(self, client, listing):
        self.fetched.append(listing.infohash_v1)
        return b"t"


def _write_swarm_artifacts(manager, infohash, files, repo_id="org/repo", repo_type="models", commit=COMMIT):
    """A verified manifest + on-disk copy for each (disk_rel, payload, sha).

    Mirrors what the engine writes after a BT fetch is SHA-verified: one
    manifest per non-pad file under bt_data_path/verified/<infohash_v1>/.
    """
    from olah.bt import verify as bt_verify

    for disk_rel, payload, sha in files:
        disk = Path(manager.torrents_dir(infohash)) / disk_rel
        disk.parent.mkdir(parents=True, exist_ok=True)
        disk.write_bytes(payload)
        st = os.stat(disk)
        manifest_path = os.path.join(
            bt_verify.manifest_dir(manager.bt_data_path, infohash),
            bt_verify.safe_file_key(disk_rel),
        )
        bt_verify.write_manifest_atomic(manifest_path, {
            "version": bt_verify.MANIFEST_VERSION,
            "repo_type": repo_type,
            "repo_id": repo_id,
            "commit": commit,
            "file_path": disk_rel,
            "expected_sha256": sha,
            "infohash_v1": infohash,
            "validated_relative_path": disk_rel,
            "file_size": len(payload),
            "file_mtime_ns": st.st_mtime_ns,
            "file_inode": st.st_ino,
        })


def test_swarm_candidates_from_verified_manifests(tmp_path):
    payload = b"hello world payload"
    manager = FakeManager(tmp_path)
    _write_swarm_artifacts(manager, SWARM_IH, [("model.bin", payload, SHA)])
    grouped, prefer = _seeder(manager)._collect_swarm_candidates_sync()
    assert ("models", "org/repo", COMMIT) in grouped
    ctx = grouped[("models", "org/repo", COMMIT)][0]
    assert (ctx.file_path, ctx.file_size, ctx.expected_sha256) == ("model.bin", len(payload), SHA)
    assert prefer[("models", "org/repo", COMMIT)] == {SWARM_IH}


@pytest.mark.asyncio
async def test_scan_seeds_swarm_origin_after_manifest_appears(tmp_path):
    """No HF cache at all: the verified manifest appearing between scan
    passes causes the next pass to discover, verify and seed the torrent."""
    payload = b"hello world payload"
    manager = FakeManager(tmp_path)
    manager.prepared = (SWARM_IH, -1, None)
    provider = SwarmProvider([make_listing()])
    manager.providers = {"pirateface": provider}
    seeder = _seeder(manager)
    seeder._torrent_paths = lambda engine, tb: (
        [("model.bin", len(payload), 0)], manager.torrents_dir(SWARM_IH), "model.bin",
    )
    await seeder.scan()  # no verified manifests yet: nothing to seed
    assert manager.seeded == []
    _write_swarm_artifacts(manager, SWARM_IH, [("model.bin", payload, SHA)])
    await seeder.scan()  # next periodic pass discovers and seeds it
    assert manager.seeded == [SWARM_IH]
    assert seeder._state[SWARM_IH]["origin"] == "swarm"
    # Third pass: no duplicate handle, no second torrent fetch.
    await seeder.scan()
    assert manager.seeded == [SWARM_IH]
    assert provider.fetched == [SWARM_IH]


@pytest.mark.asyncio
async def test_swarm_incomplete_sibling_skipped_and_preserved(tmp_path):
    """One verified file + one corrupt same-size sibling without a manifest:
    the torrent is skipped and the sibling data is preserved untouched."""
    payload = b"hello world payload"
    other_sha = hashlib.sha256(b"other payload").hexdigest()
    manager = FakeManager(tmp_path)
    manager.prepared = (SWARM_IH, -1, None)
    provider = SwarmProvider([make_listing(files=[
        TorrentFile(path="model.bin", size=len(payload), sha256=SHA),
        TorrentFile(path="other.bin", size=13, sha256=other_sha),
    ])])
    manager.providers = {"pirateface": provider}
    seeder = _seeder(manager)
    seeder._torrent_paths = lambda engine, tb: (
        [("model.bin", len(payload), 0), ("other.bin", 13, 0)],
        manager.torrents_dir(SWARM_IH),
        "model.bin",
    )
    _write_swarm_artifacts(manager, SWARM_IH, [("model.bin", payload, SHA)])
    sibling = Path(manager.torrents_dir(SWARM_IH)) / "other.bin"
    sibling.write_bytes(b"x" * 13)  # same size, wrong bytes, no manifest
    await seeder.scan()
    assert manager.seeded == []
    assert sibling.read_bytes() == b"x" * 13


@pytest.mark.asyncio
async def test_swarm_manifest_wrong_repo_commit_ignored(tmp_path):
    """A manifest claiming another repo/commit groups under that identity
    only: the real repo's torrent is never seeded from it, and resolution
    for the claimed (unknown) identity simply finds nothing."""
    payload = b"hello world payload"
    manager = FakeManager(tmp_path)
    manager.prepared = (SWARM_IH, -1, None)
    provider = SwarmProvider()  # resolves to [] for whatever it is asked
    manager.providers = {"pirateface": provider}
    seeder = _seeder(manager)
    seeder._torrent_paths = lambda engine, tb: (
        [("model.bin", len(payload), 0)], manager.torrents_dir(SWARM_IH), "model.bin",
    )
    _write_swarm_artifacts(
        manager, SWARM_IH, [("model.bin", payload, SHA)],
        repo_id="other/repo", commit="b" * 40,
    )
    await seeder.scan()
    assert provider.resolves == [("models", "other/repo", "b" * 40)]
    assert provider.fetched == []
    assert manager.seeded == []
    # Skipped without deleting the verified data.
    assert (Path(manager.torrents_dir(SWARM_IH)) / "model.bin").read_bytes() == payload


@pytest.mark.parametrize("mode", ["bt-off", "ratio-zero", "offline"])
@pytest.mark.asyncio
async def test_swarm_no_seed_when_disabled(tmp_path, mode):
    payload = b"hello world payload"
    manager = FakeManager(
        tmp_path,
        use_bt=(mode != "bt-off"),
        seed_ratio=(0 if mode == "ratio-zero" else 1),
    )
    if mode == "offline":
        manager._config.offline = True
    manager.prepared = (SWARM_IH, -1, None)
    provider = SwarmProvider([make_listing()])
    manager.providers = {"pirateface": provider}
    seeder = _seeder(manager)
    seeder._torrent_paths = lambda engine, tb: (
        [("model.bin", len(payload), 0)], manager.torrents_dir(SWARM_IH), "model.bin",
    )
    _write_swarm_artifacts(manager, SWARM_IH, [("model.bin", payload, SHA)])
    await seeder.scan()
    assert provider.resolves == []
    assert provider.fetched == []
    assert manager.seeded == []


@pytest.mark.asyncio
async def test_swarm_multi_file_with_zero_byte(tmp_path):
    """Multi-file swarm torrent incl. a zero-byte file: every non-pad file
    manifest-verified on disk -> one seed handle, swarm origin."""
    payload = b"hello world payload"
    empty_sha = hashlib.sha256(b"").hexdigest()
    root = "org--repo@abc123def4"
    manager = FakeManager(tmp_path)
    manager.prepared = (SWARM_IH, -1, None)
    provider = SwarmProvider([make_listing(files=[
        TorrentFile(path="model.bin", size=len(payload), sha256=SHA),
        TorrentFile(path="empty.bin", size=0, sha256=empty_sha),
    ])])
    manager.providers = {"pirateface": provider}
    seeder = _seeder(manager)
    seeder._torrent_paths = lambda engine, tb: (
        [(root + "/model.bin", len(payload), 0), (root + "/empty.bin", 0, 0)],
        manager.torrents_dir(SWARM_IH),
        root,
    )
    _write_swarm_artifacts(manager, SWARM_IH, [
        (root + "/model.bin", payload, SHA),
        (root + "/empty.bin", b"", empty_sha),
    ])
    await seeder.scan()
    assert manager.seeded == [SWARM_IH]
    assert seeder._state[SWARM_IH]["origin"] == "swarm"


@pytest.mark.asyncio
async def test_swarm_prefers_listing_matching_verified_infohash(tmp_path):
    """Multiple listings for one group: the torrent whose infohash matches
    the verified data is fetched (and seeded) first; others are not tried."""
    payload = b"hello world payload"
    manager = FakeManager(tmp_path)
    wrong = make_listing(infohash="9" * 40)
    provider = SwarmProvider([wrong, make_listing()])  # right = SWARM_IH
    manager.providers = {"pirateface": provider}
    # Prepared infohash comes from the listing actually being tried.
    manager._prepare_torrent = lambda listing_, tb, ctx: (listing_.infohash_v1, -1, None)
    seeder = _seeder(manager)
    seeder._torrent_paths = lambda engine, tb: (
        [("model.bin", len(payload), 0)], manager.torrents_dir(SWARM_IH), "model.bin",
    )
    _write_swarm_artifacts(manager, SWARM_IH, [("model.bin", payload, SHA)])
    await seeder.scan()
    assert provider.fetched == [SWARM_IH]
    assert manager.seeded == [SWARM_IH]


# ---------------------------------------------------------------------------
# Seeding visibility in manager status
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_status_entries_track_materializing(tmp_path):
    payload = b"hello world payload"
    ctx = _materialize_ctx(tmp_path, payload, SHA, file_path="model.bin")
    manager = FakeManager(tmp_path)
    manager.prepared = ("1" * 40, -1, None)
    seeder = _seeder(manager)
    seeder._torrent_paths = lambda engine, tb: (
        [("model.bin", len(payload), 0)],
        manager.torrents_dir("1" * 40),
        "model.bin",
    )
    listing = make_listing()
    seen = {}

    async def fake_add(infohash, tb):
        seen["entries"] = seeder.status_entries()
        return 0

    manager.add_seed_torrent = fake_add
    seeded = await seeder._maybe_seed(listing, b"t", [ctx])
    assert seeded is True
    assert seen["entries"] == [
        {"infohash": "1" * 40, "state": "materializing_seed", "files": ["model.bin"], "origin": "hf"}
    ]
    assert seeder.status_entries() == []  # popped after the attempt
    assert seeder.seed_origin("1" * 40) == "hf"


@pytest.mark.asyncio
async def test_status_entries_cleared_on_refusal(tmp_path):
    payload = b"hello world payload"
    cache_dir = str(tmp_path / "repos" / "files" / "models" / "org" / "repo" / "resolve" / COMMIT / "model.bin")
    _write_complete_cache(cache_dir, payload, "deadbeef-10")
    ctx = BtFileContext(
        repo_type="models", org="org", repo="repo", commit=COMMIT,
        file_path="model.bin", file_size=len(payload), expected_sha256="",
    )
    manager = FakeManager(tmp_path)
    manager.prepared = ("1" * 40, -1, None)
    seeder = _seeder(manager)
    seeder._torrent_paths = lambda engine, tb: (
        [("model.bin", len(payload), 0)],
        manager.torrents_dir("1" * 40),
        "model.bin",
    )
    listing = make_listing(files=[TorrentFile(path="model.bin", size=len(payload), sha256=None)])
    seeded = await seeder._maybe_seed(listing, b"t", [ctx])
    assert seeded is False
    assert seeder.status_entries() == []


def test_manager_status_merges_seeder_entries(tmp_path):
    config = OlahConfig()
    config.repos_path = str(tmp_path / "repos")
    config.bt_data_path = str(tmp_path / "bt-data")
    manager = BtManager(config)
    seeder = Seeder(manager)
    manager.seeder = seeder

    with seeder._mat_lock:
        seeder._materializing["1" * 40] = {"origin": "hf", "files": ["a.bin"]}
    st = manager.status()
    entry = next(j for j in st["jobs"] if j["infohash"] == "1" * 40)
    assert entry["state"] == "materializing_seed"
    assert entry["files"] == ["a.bin"]
    assert entry["origin"] == "hf"
    assert st["torrents_active"] == 1

    with manager._state_lock:
        manager._seed_status["2" * 40] = {
            "infohash": "2" * 40, "state": "seeding", "files": [],
            "uploaded_bytes": 0, "downloaded_bytes": 0, "ratio": 0.0,
        }
    seeder._state["2" * 40] = {"origin": "swarm"}
    st = manager.status()
    seed_entry = next(j for j in st["jobs"] if j["infohash"] == "2" * 40)
    assert seed_entry["state"] == "seeding"
    assert seed_entry["origin"] == "swarm"

    # No duplicate when a materializing infohash already has a job entry.
    with seeder._mat_lock:
        seeder._materializing["2" * 40] = {"origin": "swarm", "files": []}
    st = manager.status()
    assert sum(1 for j in st["jobs"] if j["infohash"] == "2" * 40) == 1
    assert st["torrents_active"] == len(st["jobs"])


# ---------------------------------------------------------------------------
# Hybrid torrent v1 infohash (real libtorrent): _torrent_paths must key the
# save dir by info_hashes().v1, not the v2-derived info_hash().
# ---------------------------------------------------------------------------

def test_torrent_paths_keys_save_dir_by_v1_infohash(tmp_path):
    torrent_bytes = real_hybrid_torrent_bytes(tmp_path)
    lt = pytest.importorskip("libtorrent")
    ti = lt.torrent_info(torrent_bytes)
    v1 = str(ti.info_hashes().v1).lower()
    # Premise: on a hybrid torrent info_hash() is NOT the v1 infohash.
    assert str(ti.info_hash()).lower() != v1
    manager = FakeManager(tmp_path)
    seeder = _seeder(manager)

    result = seeder._torrent_paths(manager, torrent_bytes)

    assert result is not None
    entries, save_path, root_name = result
    assert save_path == manager.torrents_dir(v1)
    assert entries == [("hybrid-payload/model.safetensors", 100, 0)]
    assert root_name == "hybrid-payload"
