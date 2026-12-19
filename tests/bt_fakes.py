# coding=utf-8
# Copyright 2024 XiaHan
#
# Use of this source code is governed by an MIT-style
# license that can be found in the LICENSE file or at
# https://opensource.org/licenses/MIT.

"""Shared fake-libtorrent test harness for the BT suite.

Hosts the fake session / lt-module / handle shapes several test files
hand-rolled separately, plus the context/listing/manager fixtures built on
them. Per-test scenario overrides stay in the test files ( subclasses,
constructor args, or attribute assignment on these bases).
"""

import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from olah.bt.engine import BtManager  # noqa: E402
from olah.bt.models import BtFileContext, TorrentFile, TorrentListing  # noqa: E402
from olah.configs import OlahConfig  # noqa: E402

COMMIT = "a" * 40
SHA = "f" * 64


def make_ctx(path="model.safetensors", sha=SHA):
    """BtFileContext fixture: one file under org/repo at COMMIT."""
    return BtFileContext(
        repo_type="models", org="org", repo="repo", commit=COMMIT,
        file_path=path, file_size=100, expected_sha256=sha,
    )


def make_listing(infohash="1" * 40):
    """TorrentListing fixture whose single file matches make_ctx."""
    return TorrentListing(
        source="pirateface", repo_type="models", repo_id="org/repo", revision=COMMIT,
        infohash_v1=infohash,
        magnet="magnet:?xt=urn:btih:" + infohash,
        torrent_url="https://pirateface.co/api/torrents/" + infohash + ".torrent",
        files=[TorrentFile(path="model.safetensors", size=100, sha256=SHA)],
    )


def make_manager(tmp_path, grace=0):
    """BtManager on a tmp_path-backed config; zero worker grace by default."""
    config = OlahConfig()
    config.repos_path = str(tmp_path / "repos")
    config.bt_data_path = str(tmp_path / "bt-data")
    config.bt_worker_grace = grace
    return BtManager(config)


class FakeInfoHash:
    """libtorrent info-hash wrapper; engines str() it to key jobs."""

    def __init__(self, value):
        self._value = value

    def __str__(self):
        return self._value


class FakeFileStorage:
    """torrent files() storage: (path, size, flags) tuples in index order."""

    def __init__(self, files):
        self._files = files

    def num_files(self):
        return len(self._files)

    def file_path(self, i):
        return self._files[i][0]

    def file_size(self, i):
        return self._files[i][1]

    def file_flags(self, i):
        return self._files[i][2]


class FakeTorrentInfo:
    """torrent_info: v1 infohash "1"*40, a name, and a file table."""

    def __init__(self, name, files):
        self._name = name
        self._fs = FakeFileStorage(files)

    def info_hash(self):
        return "1" * 40

    def info_hashes(self):
        return SimpleNamespace(v1="1" * 40)

    def files(self):
        return self._fs

    def name(self):
        return self._name


def fake_torrent_info(monkeypatch, name, files):
    """Point the real libtorrent module's torrent_info() at a FakeTorrentInfo."""
    lt = pytest.importorskip("libtorrent")
    monkeypatch.setattr(lt, "torrent_info", lambda data: FakeTorrentInfo(name, files))


class FakeHandle:
    """fetch torrent_handle: fresh wrappers never match by identity; records calls."""

    # shortcut: .calls is class-level shared state; members assert membership only, never order
    calls = []  # shared: alerts act on fresh wrappers, not the stored one

    def __init__(self, infohash="a" * 40, downloaded=0):
        self._infohash = FakeInfoHash(infohash)
        self.downloaded = downloaded

    def info_hash(self):
        return self._infohash

    def info_hashes(self):
        return SimpleNamespace(v1=self._infohash)

    def torrent_file(self):
        raise RuntimeError("no metadata")

    def file_priority(self, index, priority):
        FakeHandle.calls.append(("priority", index, priority))

    def pause(self):
        FakeHandle.calls.append(("pause",))

    def resume(self):
        FakeHandle.calls.append(("resume",))

    def flush_cache(self):
        FakeHandle.calls.append(("flush",))

    def save_resume_data(self):
        FakeHandle.calls.append(("save_resume",))

    def status(self):
        return SimpleNamespace(
            total_payload_download=self.downloaded,
            all_time_upload=0,
            all_time_download=0,
        )


class FakeSeedHandle:
    """seed torrent_handle: metadata file table plus mutable upload/download counters."""

    def __init__(self, upload=700, download=25):
        self.upload = upload
        self.download = download

    def torrent_file(self):
        return SimpleNamespace(
            files=lambda: FakeFileStorage([("model.bin", 200, 0), (".pad/0", 10, 1)])
        )

    def resume(self):
        pass

    def status(self):
        return SimpleNamespace(all_time_upload=self.upload, all_time_download=self.download)


class FakeSession:
    """session stand-in: records adds/removes; returns handle (a fresh
    FakeHandle when None); raises like a duplicate add when fail."""

    def __init__(self, handle=None, fail=False):
        self.handle = handle
        self.fail = fail
        self.added = []
        self.removed = []

    def add_torrent(self, atp):
        if self.fail:
            raise RuntimeError("torrent already exists in session")
        self.added.append(atp)
        return FakeHandle() if self.handle is None else self.handle

    def remove_torrent(self, handle):
        self.removed.append(handle)

    def pause(self):
        pass

    def abort(self):
        pass


class FakeLt:
    """libtorrent module stand-in: torrent_flags, add_torrent_params, and
    torrent_info with a num_files-wide (pathless) file table."""

    torrent_flags = SimpleNamespace(paused=1, auto_managed=2, seed_mode=4)

    def __init__(self, num_files=2):
        self._num_files = num_files

    @staticmethod
    def add_torrent_params():
        return SimpleNamespace(ti=None, save_path=None, flags=0)

    def torrent_info(self, data):
        n = self._num_files
        return SimpleNamespace(files=lambda: SimpleNamespace(num_files=lambda: n))

    @staticmethod
    def write_resume_data(params):
        # Real libtorrent (2.1.3) returns a dict-like entry, not bytes.
        return {b"name": b"resume-entry"}

    @staticmethod
    def write_resume_data_buf(params):
        return b"resume-bytes"


def counting_provider(resolves, fetches=None, listing=None):
    """Provider fake recording resolves (and optionally fetches) into lists."""
    class FakeProvider:
        async def resolve(self, client, c):
            resolves.append(c)
            return listing

        async def fetch_torrent_bytes(self, client, l):
            if fetches is not None:
                fetches.append(l)
            return b"torrent-bytes"

    return FakeProvider()


def real_hybrid_torrent_bytes(tmp_path):
    """Real hybrid v1+v2 torrent bytes via libtorrent (skips the test without it)."""
    # 100-byte deterministic hybrid v1+v2 torrent (payload under a root dir).
    lt = pytest.importorskip("libtorrent")
    payload = tmp_path / "hybrid-payload"
    payload.mkdir()
    (payload / "model.safetensors").write_bytes(b"x" * 100)
    fs = lt.file_storage()
    lt.add_files(fs, str(payload))
    t = lt.create_torrent(fs, piece_size=16384)
    lt.set_piece_hashes(t, str(tmp_path))
    return bytes(lt.bencode(t.generate()))
