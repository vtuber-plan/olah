# coding=utf-8
# Copyright 2024 XiaHan
#
# Use of this source code is governed by an MIT-style
# license that can be found in the LICENSE file or at
# https://opensource.org/licenses/MIT.

"""build_bt_source eligibility gating + verified-block fallback tests."""

import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from olah.bt.source import BtRequestSource, build_bt_source  # noqa: E402
from olah.configs import OlahConfig  # noqa: E402


class FakeManager:
    def __init__(self, available=True, use_bt=True):
        self._available = available
        self._use_bt = use_bt
        self.settings = SimpleNamespace(effective=lambda: (self._use_bt, 0, {}))
        self.triggered = []
        self.notified = []
        self.reads = []

    def is_available(self):
        return self._available

    def trigger_acquisition(self, ctx):
        self.triggered.append(ctx)

    def notify_cache_complete(self, ctx):
        self.notified.append(ctx)

    async def read_verified_block(self, ctx, block_index, block_start, block_end):
        self.reads.append((block_index, block_start, block_end))
        return b"verified-bytes"


def _app(use_bt=True, available=True, offline=False):
    config = OlahConfig()
    config.offline = offline
    manager = FakeManager(available=available, use_bt=use_bt)
    return SimpleNamespace(state=SimpleNamespace(app_settings=SimpleNamespace(config=config), bt_manager=manager)), manager


GOOD = dict(
    repo_type="models",
    org="org",
    repo="repo",
    commit="a" * 40,
    file_path="models--x--y/snapshots/abc/file.safetensors",
    file_size=1000,
    lfs_oid="f" * 64,
    allow_cache=True,
    method="GET",
)


def test_build_source_ok_triggers():
    app, manager = _app()
    source = build_bt_source(app, **GOOD)
    assert source is not None
    assert isinstance(source, BtRequestSource)
    source.trigger_acquisition()
    assert len(manager.triggered) == 1
    assert manager.triggered[0].repo_id == "org/repo"
    assert manager.triggered[0].expected_sha256 == "f" * 64


def test_head_not_eligible():
    app, manager = _app()
    assert build_bt_source(app, **{**GOOD, "method": "HEAD"}) is None
    assert manager.triggered == []


def test_non_lfs_not_eligible():
    app, _ = _app()
    assert build_bt_source(app, **{**GOOD, "lfs_oid": None}) is None
    assert build_bt_source(app, **{**GOOD, "lfs_oid": '"' + "f" * 64 + '"'}) is None
    assert build_bt_source(app, **{**GOOD, "lfs_oid": "short"}) is None


def test_bad_commit_not_eligible():
    app, _ = _app()
    assert build_bt_source(app, **{**GOOD, "commit": "HEAD"}) is None
    assert build_bt_source(app, **{**GOOD, "commit": "A" * 40}) is None  # uppercase
    assert build_bt_source(app, **{**GOOD, "commit": None}) is None


def test_allow_cache_false_skipped():
    app, _ = _app()
    assert build_bt_source(app, **{**GOOD, "allow_cache": False}) is None


def test_offline_skipped():
    app, _ = _app(offline=True)
    assert build_bt_source(app, **GOOD) is None


def test_bt_disabled_skipped():
    app, _ = _app(use_bt=False)
    assert build_bt_source(app, **GOOD) is None


def test_manager_unavailable_skipped():
    app, _ = _app(available=False)
    assert build_bt_source(app, **GOOD) is None


def test_no_manager_skipped():
    config = OlahConfig()
    app = SimpleNamespace(state=SimpleNamespace(app_settings=SimpleNamespace(config=config)))
    assert build_bt_source(app, **GOOD) is None


@pytest.mark.asyncio
async def test_read_verified_block_passthrough_and_failure():
    app, manager = _app()
    source = build_bt_source(app, **GOOD)
    data = await source.read_verified_block(0, 0, 10)
    assert data == b"verified-bytes"
    assert manager.reads == [(0, 0, 10)]

    async def boom(*a, **k):
        raise RuntimeError("disk exploded")

    manager.read_verified_block = boom
    # Never raises: falls back to None -> HTTP.
    assert await source.read_verified_block(0, 0, 10) is None
