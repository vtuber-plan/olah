# coding=utf-8
# Copyright 2024 XiaHan
#
# Use of this source code is governed by an MIT-style
# license that can be found in the LICENSE file or at
# https://opensource.org/licenses/MIT.

"""Path-safety, digest, and manifest tests for the BT subsystem."""

import hashlib
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from olah.bt import verify as bt_verify  # noqa: E402
from olah.bt.verify import PathSafetyError, validate_relative_path, validate_torrent_entries  # noqa: E402


SAFE = "models--org--repo@abcdef12/snapshots/abcdef12/file.safetensors"


@pytest.mark.parametrize(
    "bad",
    [
        "",
        "a\\b.bin",  # backslash
        "/abs/path.bin",  # absolute
        "./rel.bin",
        "../escape.bin",
        "a/../../escape.bin",
        "dir/./x.bin",
        "C:/x.bin",  # drive prefix
        "//server/share",  # UNC
        "con.bin",
        "COM1.txt",
        "lpt9.log",
        "aux/x.bin",  # reserved as directory component
        "trailing..bin"[:-1] + ".",  # trailing dot on final component? handled below
        "name.",
        "name ",
        "a<b.bin",
        'a>b.bin',
        'a:b.bin',
        'a|b.bin',
        'a?b.bin',
        'a*b.bin',
        "a\nb.bin",
    ],
)
def test_validate_relative_path_rejects_unsafe(bad):
    with pytest.raises(PathSafetyError):
        validate_relative_path(bad)


def test_validate_relative_path_accepts_safe():
    good = "models--org--repo@abcdef12/snapshots/abcdef12/model.safetensors"
    assert validate_relative_path(good) == good
    # A path containing a dot as part of a name (not a segment) is fine.
    assert validate_relative_path("a.b/c.d.txt") == "a.b/c.d.txt"


def test_reserved_names_checked_case_insensitively():
    with pytest.raises(PathSafetyError):
        validate_relative_path("Con.txt")
    with pytest.raises(PathSafetyError):
        validate_relative_path("cOn/x")


def test_pad_entries_accept_bep47_shapes_with_or_without_root():
    # BEP-47 canonical: .pad/<n>-<len>. Also bare .pad/<len>, with or without
    # the torrent root dir prefix (real libtorrent fs.file_path(i) form).
    assert bt_verify.is_pad_entry(".pad/0-1234", bt_verify.LT_FLAG_PAD_FILE)
    assert bt_verify.is_pad_entry(".pad/252105", 0)
    assert bt_verify.is_pad_entry("root/.pad/252105", 1)
    assert bt_verify.is_pad_entry("root/.pad/1-252105", 0)
    assert bt_verify.is_pad_entry("a/b/.pad/64", 0)
    # Lookalikes are not pads: strict validation still applies to them.
    assert not bt_verify.is_pad_entry(".pad/weird", bt_verify.LT_FLAG_PAD_FILE)
    assert not bt_verify.is_pad_entry("x/.pad/weird", 0)
    assert not bt_verify.is_pad_entry("foo/bar", 0)
    assert not bt_verify.is_pad_entry(".padfoo/123", 0)
    assert not bt_verify.is_pad_entry(".pad/123/x", 0)
    assert not bt_verify.is_pad_entry(".PAD/123", 0)
    assert not bt_verify.is_pad_entry("x/.pad/-1", 0)
    # A flagged non-pad-shaped path must not bypass strict path validation.
    assert not bt_verify.is_pad_entry("../evil", bt_verify.LT_FLAG_PAD_FILE)


def test_validate_torrent_entries_duplicates_and_collisions(tmp_path):
    save = tmp_path / "t"
    save.mkdir()
    ok = [
        ("dir/file1.bin", 10, 0),
        ("dir/file2.bin", 10, 0),
        (".pad/0-64", 64, bt_verify.LT_FLAG_PAD_FILE),
    ]
    assert validate_torrent_entries(ok, str(save)) == ["dir/file1.bin", "dir/file2.bin"]

    # Case-folded duplicate.
    with pytest.raises(PathSafetyError):
        validate_torrent_entries([("Dir/File.bin", 1, 0), ("dir/file.bin", 1, 0)], str(save))

    # Exact duplicate.
    with pytest.raises(PathSafetyError):
        validate_torrent_entries([("a.bin", 1, 0), ("a.bin", 1, 0)], str(save))

    # File vs folder collision.
    with pytest.raises(PathSafetyError):
        validate_torrent_entries([("a/b.bin", 1, 0), ("a", 1, 0)], str(save))


def test_validate_torrent_entries_skips_root_prefixed_pads(tmp_path):
    save = tmp_path / "t"
    save.mkdir()
    entries = [
        ("root/README.md", 10, 0),
        ("root/.pad/252105", 252105, bt_verify.LT_FLAG_PAD_FILE),
        ("root/.pad/1-252105", 252105, 0),
        ("root/model.bin", 10, 0),
    ]
    assert validate_torrent_entries(entries, str(save)) == ["root/README.md", "root/model.bin"]
    # A flagged traversal path is never a pad: strict rejection preserved.
    with pytest.raises(PathSafetyError):
        validate_torrent_entries([("../evil", 1, bt_verify.LT_FLAG_PAD_FILE)], str(save))


def test_validate_torrent_entries_containment(tmp_path):
    real_outside = tmp_path / "outside"
    real_outside.mkdir()
    save = tmp_path / "save"
    save.mkdir()
    # os.path.realpath containment catches escapes via symlinked components;
    # a plain traversal already fails the dot-segment check, so just assert a
    # normal entry passes and containment holds on real dirs.
    assert validate_torrent_entries([("x.bin", 1, 0)], str(save)) == ["x.bin"]


# ---------------------------------------------------------------------------
# Manifests
# ---------------------------------------------------------------------------

def test_compute_file_digests_and_manifest_roundtrip(tmp_path):
    block_size = 8
    data = b"0123456789abcdef"  # 16 bytes -> 2 blocks
    f = tmp_path / "file.bin"
    f.write_bytes(data)

    whole, digests = bt_verify.compute_file_digests(str(f), len(data), block_size)
    assert whole == hashlib.sha256(data).hexdigest()
    assert digests == [
        hashlib.sha256(data[:8]).hexdigest(),
        hashlib.sha256(data[8:]).hexdigest(),
    ]

    manifest = bt_verify.build_manifest(
        repo_type="models",
        repo_id="org/repo",
        commit="a" * 40,
        file_path="file.bin",
        expected_sha256=whole,
        infohash_v1="b" * 40,
        torrent_file_index=0,
        validated_relative_path="file.bin",
        file_path_on_disk=str(f),
        file_size=len(data),
        block_size=block_size,
    )
    assert manifest["block_size"] == block_size
    assert manifest["block_digests"] == digests

    path = tmp_path / "m.json"
    bt_verify.write_manifest_atomic(str(path), manifest)
    loaded = bt_verify.load_manifest(str(path))
    assert loaded == manifest
    assert bt_verify.manifest_stat_ok(loaded, str(f))

    # Mutating the file invalidates stat.
    f.write_bytes(data + b"X")
    assert not bt_verify.manifest_stat_ok(loaded, str(f))


def test_build_manifest_rejects_sha_mismatch(tmp_path):
    f = tmp_path / "file.bin"
    f.write_bytes(b"actual bytes")
    with pytest.raises(ValueError):
        bt_verify.build_manifest(
            repo_type="models",
            repo_id="org/repo",
            commit="a" * 40,
            file_path="file.bin",
            expected_sha256="0" * 64,
            infohash_v1="b" * 40,
            torrent_file_index=0,
            validated_relative_path="file.bin",
            file_path_on_disk=str(f),
            file_size=12,
            block_size=64,
        )


def test_safe_file_key_flat_and_stable():
    k1 = bt_verify.safe_file_key("a/b/c.bin")
    k2 = bt_verify.safe_file_key("a/b/c.bin")
    k3 = bt_verify.safe_file_key("a/b/other.bin")
    assert k1 == k2
    assert k1 != k3
    assert "/" not in k1
