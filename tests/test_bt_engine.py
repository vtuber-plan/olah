# coding=utf-8
# Copyright 2024 XiaHan
#
# Use of this source code is governed by an MIT-style
# license that can be found in the LICENSE file or at
# https://opensource.org/licenses/MIT.

"""Engine state-machine tests with fakes (no libtorrent needed).

Covers: availability gating (missing extra, OLAH_BT_DISABLED), worker
registry, owner lock between two managers, per-infohash child serialization
(FIFO activate_next), interest refcounts, queued-child cancellation,
stale-generation discard, and status payload shapes.
"""

import asyncio
import hashlib
import os
import queue
import sys
import threading
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

import olah.bt.engine as bt_engine  # noqa: E402
from olah.bt.engine import BtManager, FetchChild, TorrentJob, TorrentJobState  # noqa: E402
from olah.bt.models import BtFileContext  # noqa: E402
from olah.bt import verify as bt_verify  # noqa: E402
from bt_fakes import (  # noqa: E402
    COMMIT, FakeHandle, FakeLt, FakeSeedHandle, FakeSession, counting_provider,
    fake_torrent_info, make_ctx, make_listing, make_manager, real_hybrid_torrent_bytes,
)


# ---------------------------------------------------------------------------
# Availability gating
# ---------------------------------------------------------------------------

def test_start_without_libtorrent_reports_missing(tmp_path, monkeypatch):
    # Hermetic: force the availability check False even when libtorrent is
    # installed, so the missing-extra path is exercised deterministically.
    monkeypatch.setattr(bt_engine, "libtorrent_available", lambda: False)
    manager = make_manager(tmp_path)

    async def run():
        await manager.start()
        try:
            assert manager.is_available() is False
            assert manager.unavailable_reason() == "libtorrent_missing"
            # No session thread, no owner lock taken.
            assert manager._thread is None
            assert manager._owner_fh is None
        finally:
            await manager.shutdown()

    asyncio.run(run())


def test_start_invalid_use_bt_fails_before_resources(tmp_path, monkeypatch):
    monkeypatch.setenv("USE_BT", "garbage")
    monkeypatch.delenv("BT_SEED_RATIO", raising=False)
    manager = make_manager(tmp_path)

    async def run():
        with pytest.raises(ValueError, match="USE_BT"):
            await manager.start()
        # Nothing created before validation: no bt-data dir, no worker file,
        # no thread, no owner lock.
        assert not (tmp_path / "bt-data").exists()
        assert manager._thread is None
        assert manager._owner_fh is None
        assert manager._started is False

    asyncio.run(run())


def test_start_invalid_seed_ratio_fails_before_resources(tmp_path, monkeypatch):
    """BT_SEED_RATIO is enforced, so an invalid value must fail startup
    with a clear error before any resource is created."""
    monkeypatch.setenv("USE_BT", "true")
    monkeypatch.setenv("BT_SEED_RATIO", "garbage")
    manager = make_manager(tmp_path)

    async def run():
        with pytest.raises(ValueError, match="BT_SEED_RATIO"):
            await manager.start()
        # Nothing created before validation: no bt-data dir, no worker file,
        # no thread, no owner lock.
        assert not (tmp_path / "bt-data").exists()
        assert manager._thread is None
        assert manager._owner_fh is None
        assert manager._started is False

    asyncio.run(run())


def test_start_valid_env_passes_and_api_reflects_it(tmp_path, monkeypatch):
    monkeypatch.setenv("USE_BT", "true")
    monkeypatch.setenv("BT_SEED_RATIO", "5")
    import olah.bt.engine as eng

    monkeypatch.setattr(eng, "libtorrent_available", lambda: True)
    monkeypatch.setattr(eng.BtManager, "_session_main", lambda self: None)
    manager = make_manager(tmp_path)

    async def run():
        await manager.start()
        try:
            assert manager.is_available() is True
            # GET /api/settings/bt must reflect the validated env, never 500.
            status = manager.api_status()
            assert status["effective"] == {"use_bt": True, "seed_ratio": 5}
            assert status["env_overrides"] == {"USE_BT": True, "BT_SEED_RATIO": True}
        finally:
            await manager.shutdown()

    asyncio.run(run())


def test_start_disabled_env_reports_multi_worker(tmp_path, monkeypatch):
    monkeypatch.setenv("OLAH_BT_DISABLED", "1")
    import olah.bt.engine as eng

    orig = eng.libtorrent_available
    eng.libtorrent_available = lambda: True
    try:
        manager = make_manager(tmp_path)

        async def run():
            await manager.start()
            try:
                assert manager.unavailable_reason() == "multi_worker"
            finally:
                await manager.shutdown()

        asyncio.run(run())
    finally:
        eng.libtorrent_available = orig


def test_start_default_off_creates_no_resources(tmp_path, monkeypatch):
    """Default-off startup must not create any BT resource, delay
    startup, or open a session; reading GET /api/settings/bt must not start it."""
    monkeypatch.delenv("USE_BT", raising=False)
    monkeypatch.delenv("BT_SEED_RATIO", raising=False)
    monkeypatch.setattr(bt_engine, "libtorrent_available", lambda: True)
    # Safety net if the idle gate regresses: never open a real session.
    monkeypatch.setattr(BtManager, "_session_main", _fake_session_main)
    manager = make_manager(tmp_path, grace=5)

    async def run():
        before = {t.name for t in threading.enumerate()}
        t0 = time.monotonic()
        await manager.start()
        elapsed = time.monotonic() - t0
        try:
            assert manager.is_available() is False
            # Deliberately idle, distinct from fault reasons.
            assert manager.unavailable_reason() == "disabled"
            assert manager._started is False
            assert manager._thread is None
            assert manager._owner_fh is None
            assert manager._loop is None
            assert manager.providers == {}
            assert manager.seeder is None
            assert not (tmp_path / "bt-data").exists()
            new_bt_threads = [
                t.name for t in threading.enumerate()
                if t.name.startswith("olah-bt-") and t.name not in before
            ]
            assert not new_bt_threads, new_bt_threads
            # No bt_worker_grace sleep on the default-off path.
            assert elapsed < 2.0
            # GET /api/settings/bt payload must not spawn the engine.
            status = manager.api_status()
            assert status["available"] is False
            assert status["unavailable_reason"] == "disabled"
            assert manager._started is False
            assert not (tmp_path / "bt-data").exists()
        finally:
            await manager.shutdown()

    asyncio.run(run())


def test_enable_after_default_off_lazily_starts_and_acquires(tmp_path, monkeypatch):
    """Enabling via the settings POST after a default-off startup must
    lazily run the full init path (dirs, providers, worker registry, owner
    lock, session) and make acquisition work; disable/enable again still works."""
    monkeypatch.delenv("USE_BT", raising=False)
    monkeypatch.delenv("BT_SEED_RATIO", raising=False)
    monkeypatch.setattr(bt_engine, "libtorrent_available", lambda: True)
    monkeypatch.setattr(BtManager, "_session_main", _fake_session_main)
    manager = make_manager(tmp_path, grace=0)

    async def run():
        await manager.start()
        assert manager.unavailable_reason() == "disabled"
        assert not (tmp_path / "bt-data").exists()

        ctx = make_ctx()
        calls = []

        status = await manager.apply_settings(True, None)
        try:
            assert status["available"] is True
            assert status["unavailable_reason"] is None
            assert manager._started is True
            assert manager._engine_alive() is True
            assert set(manager.providers) == {"pirateface", "openface"}
            assert (tmp_path / "bt-data" / "workers").is_dir()
            assert manager._owner_fh is not None

            # Acquisition path is live: trigger_acquisition reaches providers.
            manager._providers = {"pirateface": counting_provider(calls)}
            manager.trigger_acquisition(ctx)
            await asyncio.sleep(0.2)
            assert calls == [ctx]

            # Toggle off, then on again.
            status = await manager.apply_settings(False, None)
            assert status["unavailable_reason"] == "disabled"
            assert manager._engine_alive() is False

            status = await manager.apply_settings(True, None)
            assert status["available"] is True
            assert manager._engine_alive() is True
        finally:
            await manager.shutdown()

    asyncio.run(run())


def test_start_use_bt_true_ratio_zero_still_starts(tmp_path, monkeypatch):
    """Seed ratio 0 with use_bt=true still uses BT fetches (only
    seeding stays off), so the engine must start."""
    monkeypatch.setenv("USE_BT", "true")
    monkeypatch.setenv("BT_SEED_RATIO", "0")
    monkeypatch.setattr(bt_engine, "libtorrent_available", lambda: True)
    monkeypatch.setattr(BtManager, "_session_main", _fake_session_main)
    manager = make_manager(tmp_path, grace=0)

    async def run():
        await manager.start()
        try:
            assert manager.is_available() is True
            assert (tmp_path / "bt-data").is_dir()
            assert manager._engine_alive() is True
        finally:
            await manager.shutdown()

    asyncio.run(run())


def test_start_invalid_ratio_fails_even_when_bt_disabled(tmp_path, monkeypatch):
    """Env validation is strict, so an invalid
    BT_SEED_RATIO must fail startup even when BT would stay idle
    (USE_BT=false) -- before the default-off gate and before any resource."""
    monkeypatch.setenv("USE_BT", "false")
    monkeypatch.setenv("BT_SEED_RATIO", "garbage")
    monkeypatch.setattr(bt_engine, "libtorrent_available", lambda: True)
    monkeypatch.setattr(BtManager, "_session_main", _fake_session_main)
    manager = make_manager(tmp_path)

    async def run():
        with pytest.raises(ValueError, match="BT_SEED_RATIO"):
            await manager.start()
        assert not (tmp_path / "bt-data").exists()
        assert manager._started is False
        assert manager._thread is None

    asyncio.run(run())


# ---------------------------------------------------------------------------
# Provider wiring (regression: per-call factory raised ImportError)
# ---------------------------------------------------------------------------

def test_start_builds_providers_once(tmp_path, monkeypatch):
    import olah.bt.engine as eng
    from olah.bt.catalogs import OpenFaceProvider, PirateFaceProvider

    monkeypatch.setenv("USE_BT", "true")
    monkeypatch.setattr(eng, "libtorrent_available", lambda: True)
    # No real libtorrent session in tests: the thread body is irrelevant here.
    monkeypatch.setattr(eng.BtManager, "_session_main", lambda self: None)
    manager = make_manager(tmp_path)

    async def run():
        await manager.start()
        try:
            assert manager.is_available() is True
            assert set(manager.providers) == {"pirateface", "openface"}
            assert isinstance(manager.providers["pirateface"], PirateFaceProvider)
            assert isinstance(manager.providers["openface"], OpenFaceProvider)
        finally:
            await manager.shutdown()

    asyncio.run(run())


def test_enqueue_fetch_uses_manager_providers(tmp_path):
    manager = make_manager(tmp_path)
    ctx = make_ctx()
    calls = []

    manager._providers = {"pirateface": counting_provider(calls)}

    async def run():
        manager._loop = asyncio.get_running_loop()
        manager._http = object()  # only asserted non-None; fake provider ignores it
        # Previously raised ImportError (build_providers did not exist).
        await manager._enqueue_fetch(ctx, generation=1)

    asyncio.run(run())
    assert calls == [ctx]


# ---------------------------------------------------------------------------
# Worker registry + owner lock
# ---------------------------------------------------------------------------

def test_fresh_worker_counting(tmp_path):
    bt_dir = tmp_path / "bt-data"
    workers = bt_dir / "workers"
    workers.mkdir(parents=True)
    # No workers registered.
    assert BtManager._fresh_workers(str(bt_dir)) == 0
    # Fresh file.
    (workers / "w1.json").write_text("{}")
    assert BtManager._fresh_workers(str(bt_dir)) == 1
    # Stale file (aged > 300s) is removed, not counted.
    old = workers / "old.json"
    old.write_text("{}")
    stale_ts = __import__("time").time() - 400
    os.utime(old, (stale_ts, stale_ts))
    assert BtManager._fresh_workers(str(bt_dir)) == 1
    assert not old.exists()


def test_owner_lock_second_manager_refused(tmp_path, monkeypatch):
    import olah.bt.engine as eng

    monkeypatch.setenv("USE_BT", "true")
    orig = eng.libtorrent_available
    eng.libtorrent_available = lambda: True
    try:
        first = make_manager(tmp_path)

        async def run():
            await first.start()
            try:
                assert first.is_available() is True
                second = make_manager(tmp_path)
                # Isolate the owner lock: the registry check runs first and
                # this manager's own registration makes 2 fresh workers.
                second._only_fresh_worker = lambda: True
                await second.start()
                try:
                    assert second.unavailable_reason() == "owner_lock"
                    assert second._owner_fh is None
                finally:
                    await second.shutdown()
            finally:
                await first.shutdown()
            # Owner lock released: a fresh manager can take it now.
            third = make_manager(tmp_path)

            async def r2():
                await third.start()
                try:
                    assert third.is_available() is True
                finally:
                    await third.shutdown()

            await r2()

        asyncio.run(run())
    finally:
        eng.libtorrent_available = orig


# ---------------------------------------------------------------------------
# Child lifecycle (pure state, fakes for the libtorrent parts)
# ---------------------------------------------------------------------------

def _job_with_children(infohash="1" * 40):
    job = TorrentJob(infohash, make_listing(infohash), b"torrent-bytes")
    c1 = FetchChild(make_ctx("one.bin"), job.listing, b"", generation=0)
    c2 = FetchChild(make_ctx("two.bin"), job.listing, b"", generation=0)
    c1.file_index = 0
    c2.file_index = 1
    job.children.append(c1)
    job.children.append(c2)
    return job, c1, c2


def test_finish_child_refcounts_and_fifo_enqueue(tmp_path):
    manager = make_manager(tmp_path)
    job, c1, c2 = _job_with_children()
    manager._torrent_jobs[job.infohash_v1] = job
    manager._interest[c1.ctx.dedup_key()] = 1

    job.active = c1
    manager._finish_child(job, c1, ok=True)

    assert job.active is None
    assert c1.ctx.dedup_key() not in manager._interest
    assert job.state == TorrentJobState.ADDING
    # FIFO: an activate_next command was enqueued for the next child.
    kind, infohash = manager._cmd_queue.get_nowait()
    assert (kind, infohash) == ("activate_next", job.infohash_v1)


def test_finish_child_last_interest_removed(tmp_path):
    manager = make_manager(tmp_path)
    job = TorrentJob("2" * 40, make_listing("2" * 40), b"")
    child = FetchChild(make_ctx(), job.listing, b"", generation=0)
    job.active = child
    manager._interest[child.ctx.dedup_key()] = 2  # two clients interested
    manager._finish_child(job, child, ok=False)
    assert manager._interest[child.ctx.dedup_key()] == 1
    manager._finish_child(job, child, ok=False)  # idempotent per child
    assert child.ctx.dedup_key() not in manager._interest


def test_cancel_child_by_key_removes_queued_child(tmp_path):
    manager = make_manager(tmp_path)
    job, c1, c2 = _job_with_children()
    manager._torrent_jobs[job.infohash_v1] = job
    manager._interest[c1.ctx.dedup_key()] = 1
    manager._interest[c2.ctx.dedup_key()] = 1

    # Queued (not active) child cancelled: removed from queue + interest.
    manager._cancel_child_by_key(None, c2.ctx.dedup_key(), 0)
    assert len(job.children) == 1
    assert c2.ctx.dedup_key() not in manager._interest


def test_child_done_retires_finished_job(tmp_path):
    """The last child's success must retire the job, not leak it.

    The activate_next-idle retirement path never fires for the final child
    (no wake is queued), so success must retire the job itself or
    _torrent_jobs grows unboundedly and status inflates.
    """
    manager = make_manager(tmp_path)
    job = TorrentJob("3" * 40, make_listing("3" * 40), b"")
    child = FetchChild(make_ctx(), job.listing, b"", generation=0)
    job.active = child
    manager._torrent_jobs[job.infohash_v1] = job
    manager._interest[child.ctx.dedup_key()] = 1

    assert manager._handle_command(None, None, ("child_done", job.infohash_v1, child)) is True

    assert job.infohash_v1 not in manager._torrent_jobs
    assert manager.status()["torrents_active"] == 0
    assert manager.status()["jobs"] == []


def test_failed_child_retires_empty_job(tmp_path):
    """Timeout/error failure of the last child retires the job and
    leaves no stale handle in the session."""
    manager = make_manager(tmp_path)
    job = TorrentJob("4" * 40, make_listing("4" * 40), b"")
    child = FetchChild(make_ctx(), job.listing, b"", generation=0)
    job.active = child
    handle = object()  # live fetch handle
    job.handle = handle
    manager._torrent_jobs[job.infohash_v1] = job
    manager._interest[child.ctx.dedup_key()] = 1
    session = FakeSession()

    manager._fail_child(session, job, child)

    assert session.removed == [handle]  # handle removed, none left stale
    assert job.handle is None
    assert job.infohash_v1 not in manager._torrent_jobs
    assert manager.status()["torrents_active"] == 0


def test_sha_mismatch_child_retires_empty_job(tmp_path):
    """A SHA-mismatched last child leaves no empty job behind."""
    manager = make_manager(tmp_path)
    job = TorrentJob("5" * 40, make_listing("5" * 40), b"")
    child = FetchChild(make_ctx(), job.listing, b"", generation=0)
    job.active = child
    manager._torrent_jobs[job.infohash_v1] = job
    manager._interest[child.ctx.dedup_key()] = 1

    manager._handle_sha_mismatch(job, child, "sha mismatch")

    assert job.infohash_v1 not in manager._torrent_jobs
    assert child.ctx.dedup_key() not in manager._interest
    assert manager.status()["torrents_active"] == 0


def _verified_entry(manager, infohash, ctx):
    """A verified manifest on disk plus the matching _verified entry."""
    path = manager.verified_manifest_path(infohash, ctx)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as f:
        f.write("{}")
    return {"manifest_path": path, "infohash_v1": infohash, "manifest": {}}


def test_sha_mismatch_keeps_verified_sibling(tmp_path):
    """One bad file must not delete a verified sibling's data."""
    manager = make_manager(tmp_path)
    ih = "5" * 40
    job = TorrentJob(ih, make_listing(ih), b"")
    bad = FetchChild(make_ctx("a.bin"), job.listing, b"", generation=0)
    good = FetchChild(make_ctx("b.bin"), job.listing, b"", generation=0)
    job.active = bad
    manager._torrent_jobs[ih] = job
    manager._interest[bad.ctx.dedup_key()] = 1
    data_dir = manager.torrents_dir(ih)
    os.makedirs(data_dir, exist_ok=True)
    open(os.path.join(data_dir, "a.bin"), "w").close()
    open(os.path.join(data_dir, "b.bin"), "w").close()
    manager._verified[good.ctx.dedup_key()] = _verified_entry(manager, ih, good.ctx)

    manager._handle_sha_mismatch(job, bad, "sha mismatch")

    # Offending file + its manifest are gone; sibling file, manifest and
    # verified entry survive.
    assert not os.path.exists(os.path.join(data_dir, "a.bin"))
    assert not os.path.exists(manager.verified_manifest_path(ih, bad.ctx))
    assert os.path.exists(os.path.join(data_dir, "b.bin"))
    assert os.path.exists(manager.verified_manifest_path(ih, good.ctx))
    assert manager._verified[good.ctx.dedup_key()]["infohash_v1"] == ih
    assert bad.ctx.dedup_key() not in manager._interest


def test_sha_mismatch_prunes_only_empty_dirs(tmp_path):
    """The failed file's empty dirs go; sibling data stays."""
    manager = make_manager(tmp_path)
    ih = "5" * 40
    job = TorrentJob(ih, make_listing(ih), b"")
    bad = FetchChild(make_ctx("sub/dir/a.bin"), job.listing, b"", generation=0)
    good = FetchChild(make_ctx("b.bin"), job.listing, b"", generation=0)
    job.active = bad
    manager._torrent_jobs[ih] = job
    manager._interest[bad.ctx.dedup_key()] = 1
    data_dir = manager.torrents_dir(ih)
    os.makedirs(os.path.join(data_dir, "sub", "dir"), exist_ok=True)
    open(os.path.join(data_dir, "sub", "dir", "a.bin"), "w").close()
    open(os.path.join(data_dir, "b.bin"), "w").close()
    manager._verified[good.ctx.dedup_key()] = _verified_entry(manager, ih, good.ctx)

    manager._handle_sha_mismatch(job, bad, "sha mismatch")

    assert not os.path.exists(os.path.join(data_dir, "sub"))
    assert os.path.exists(os.path.join(data_dir, "b.bin"))
    assert os.path.exists(data_dir)


def test_sha_mismatch_cleans_dir_without_live_state(tmp_path):
    """With no verified siblings, whole-dir cleanup still happens."""
    manager = make_manager(tmp_path)
    ih = "5" * 40
    job = TorrentJob(ih, make_listing(ih), b"")
    child = FetchChild(make_ctx("a.bin"), job.listing, b"", generation=0)
    job.active = child
    manager._torrent_jobs[ih] = job
    manager._interest[child.ctx.dedup_key()] = 1
    data_dir = manager.torrents_dir(ih)
    os.makedirs(data_dir, exist_ok=True)
    open(os.path.join(data_dir, "a.bin"), "w").close()

    manager._handle_sha_mismatch(job, child, "sha mismatch")

    assert not os.path.exists(data_dir)
    assert ih not in manager._torrent_jobs


def test_sha_mismatch_live_handle_prevents_dir_removal(tmp_path):
    """A live job handle (seeding) keeps the torrent data dir alive."""
    manager = make_manager(tmp_path)
    ih = "5" * 40
    job = TorrentJob(ih, make_listing(ih), b"")
    child = FetchChild(make_ctx("a.bin"), job.listing, b"", generation=0)
    job.active = child
    job.handle = SimpleNamespace()  # live seed/fetch handle
    manager._torrent_jobs[ih] = job
    manager._interest[child.ctx.dedup_key()] = 1
    data_dir = manager.torrents_dir(ih)
    os.makedirs(data_dir, exist_ok=True)
    open(os.path.join(data_dir, "a.bin"), "w").close()

    manager._handle_sha_mismatch(job, child, "sha mismatch")

    # Offending file still deleted, but the data dir and the live job
    # (handle attached) survive instead of being torn down.
    assert not os.path.exists(os.path.join(data_dir, "a.bin"))
    assert os.path.exists(data_dir)
    assert ih in manager._torrent_jobs
    assert child.ctx.dedup_key() not in manager._interest


def test_sha_mismatch_seed_handle_only_prevents_dir_removal(tmp_path):
    """A registered seed handle alone keeps the data dir alive."""
    manager = make_manager(tmp_path)
    ih = "5" * 40
    job = TorrentJob(ih, make_listing(ih), b"")
    child = FetchChild(make_ctx("a.bin"), job.listing, b"", generation=0)
    job.active = child
    manager._torrent_jobs[ih] = job
    manager._seed_handles[ih] = SimpleNamespace()
    manager._interest[child.ctx.dedup_key()] = 1
    data_dir = manager.torrents_dir(ih)
    os.makedirs(data_dir, exist_ok=True)
    open(os.path.join(data_dir, "a.bin"), "w").close()

    manager._handle_sha_mismatch(job, child, "sha mismatch")

    assert not os.path.exists(os.path.join(data_dir, "a.bin"))
    assert os.path.exists(data_dir)


def test_job_with_queued_sibling_not_retired(tmp_path):
    """Retirement must not fire while queued work remains."""
    manager = make_manager(tmp_path)
    job, c1, c2 = _job_with_children()
    manager._torrent_jobs[job.infohash_v1] = job
    manager._interest[c1.ctx.dedup_key()] = 1
    manager._interest[c2.ctx.dedup_key()] = 1
    job.children.remove(c1)  # c1 is active, not queued
    job.active = c1

    manager._finish_child(job, c1, ok=True)

    assert manager._torrent_jobs.get(job.infohash_v1) is job
    assert job.state == TorrentJobState.ADDING
    assert list(job.children) == [c2]


def test_deferred_children_behind_seed_handle_not_retired(tmp_path):
    """Activating a queued child behind a live seed handle evicts
    the seed (cleanup=False) and runs the child; siblings stay queued with
    their interest held and the job is not retired mid-queue."""
    manager = make_manager(tmp_path)
    job, c1, c2 = _job_with_children()
    manager._torrent_jobs[job.infohash_v1] = job
    manager._interest[c1.ctx.dedup_key()] = 1
    manager._interest[c2.ctx.dedup_key()] = 1
    manager._seed_handles[job.infohash_v1] = object()  # live seed handle owns the slot
    session = FakeSession()

    manager._handle_command(session, FakeLt(), ("activate_next", job.infohash_v1))

    assert manager._seed_handles == {}  # seed evicted so the fetch can proceed
    assert session.removed  # seed handle removed, not leaked
    assert manager._torrent_jobs.get(job.infohash_v1) is job
    assert job.active is c1
    assert len(job.children) == 1  # c2 still queued
    assert c1.ctx.dedup_key() in manager._interest
    assert c2.ctx.dedup_key() in manager._interest


def test_repeated_cycles_do_not_grow_job_registry(tmp_path):
    """Repeated fetch/verify cycles must not accumulate empty jobs."""
    manager = make_manager(tmp_path)
    session, lt = FakeSession(), FakeLt(num_files=1)
    infohash = "6" * 40
    for _ in range(3):
        ctx = make_ctx()
        manager._start_child(
            session, lt, infohash, make_listing(infohash), b"t", ctx, 0, "model.safetensors", 0
        )
        job = manager._torrent_jobs.get(infohash)
        assert job is not None and job.handle is not None
        # Faithful success tail: the handle is removed (as _on_resume_data
        # does) before verification completes with child_done.
        session.remove_torrent(job.handle)
        job.handle = None
        assert manager._handle_command(session, lt, ("child_done", infohash, job.active)) is True
        assert infohash not in manager._torrent_jobs

    assert manager._torrent_jobs == {}
    assert manager._interest == {}
    assert manager.status()["torrents_active"] == 0


def test_enqueue_command_generation_mismatch_discards(tmp_path):
    manager = make_manager(tmp_path)
    manager._loop = asyncio.new_event_loop()
    try:
        future = manager._loop.create_future()
        listing = make_listing()
        ctx = make_ctx()
        cmd = ("enqueue", 999, "1" * 40, listing, b"t", ctx, 0, None, future)
        # Stale generation: future resolves None, no child started.
        started = []
        manager._start_child = lambda *a, **k: started.append(a)
        assert manager._handle_command(None, None, cmd) is True
        # Resolve the future via the loop to inspect it.
        manager._loop.run_until_complete(asyncio.sleep(0))
        assert started == []
    finally:
        manager._loop.close()


def test_enqueue_command_active_child_starts(tmp_path):
    manager = make_manager(tmp_path)
    manager._loop = asyncio.new_event_loop()
    try:
        future = manager._loop.create_future()
        listing = make_listing()
        ctx = make_ctx()
        cmd = ("enqueue", 0, "1" * 40, listing, b"t", ctx, 0, "org--repo@abc/model.safetensors", future)
        started = []
        manager._start_child = lambda *a, **k: started.append(a)
        manager._handle_command(None, None, cmd)
        assert len(started) == 1
    finally:
        manager._loop.close()


def test_status_shape(tmp_path):
    manager = make_manager(tmp_path)
    job, c1, _ = _job_with_children()
    job.children.remove(c1)
    job.active = c1
    manager._torrent_jobs[job.infohash_v1] = job
    status = manager.status()
    assert status["torrents_active"] == 1
    assert status["jobs"][0]["infohash"] == "1" * 40
    assert status["jobs"][0]["files"] == ["one.bin", "two.bin"]
    api = manager.api_status()
    assert api["status"]["torrents_active"] == 1
    assert api["valid_seed_ratios"] == [0, 1, 2, 5, 10, -1]
    assert "writable" in api and "available" in api


def test_status_normalizes_job_states(tmp_path):
    manager = make_manager(tmp_path)
    job, c1, _ = _job_with_children()
    job.children.remove(c1)
    job.active = c1
    manager._torrent_jobs[job.infohash_v1] = job
    cases = {
        TorrentJobState.ADDING: "fetching",
        TorrentJobState.FETCHING: "fetching",
        TorrentJobState.VERIFYING: "verifying",
        TorrentJobState.FLUSHING: "verifying",
        TorrentJobState.SAVING_RESUME: "verifying",
        TorrentJobState.REMOVING: "verifying",
        TorrentJobState.DONE: "verified_warm",
        TorrentJobState.FAILED: "failed",
    }
    for internal, api_name in cases.items():
        job.state = internal
        assert manager.status()["jobs"][0]["state"] == api_name


def test_status_does_not_walk_filesystem(tmp_path, monkeypatch):
    """GET /api/settings/bt stays a pure in-memory read (no folder walk)."""
    manager = make_manager(tmp_path)

    def boom(self):
        raise AssertionError("status() must not walk the filesystem")

    monkeypatch.setattr(BtManager, "_bt_data_size", boom)
    with manager._state_lock:
        manager._bt_data_bytes = 12345
    assert manager.status()["bt_data_bytes"] == 12345
    assert manager.api_status()["status"]["bt_data_bytes"] == 12345


def test_refresh_bt_data_bytes_reads_disk(tmp_path):
    """The session-thread helper caches the walked size for status()."""
    manager = make_manager(tmp_path)
    data_dir = Path(manager.bt_data_path) / "torrents" / ("1" * 40)
    data_dir.mkdir(parents=True)
    (data_dir / "model.bin").write_bytes(b"x" * 4096)
    manager._refresh_bt_data_bytes()
    assert manager.status()["bt_data_bytes"] == 4096


def test_start_seed_populates_status_snapshot(tmp_path):
    manager = make_manager(tmp_path)
    ih = "3" * 40
    Path(manager.torrents_dir(ih)).mkdir(parents=True)
    handle = FakeSeedHandle()

    manager._start_seed(FakeSession(handle=handle), FakeLt(), ih, b"t")
    entry = [j for j in manager.status()["jobs"] if j["infohash"] == ih][0]
    assert entry["state"] == "seeding"
    assert entry["files"] == ["model.bin"]  # pad file excluded
    assert entry["uploaded_bytes"] == 0
    assert entry["ratio"] == 0.0


def test_seed_tick_updates_ratio_snapshot(tmp_path):
    manager = make_manager(tmp_path)
    manager.settings.set(use_bt=True)
    manager.settings.set(seed_ratio=2)
    ih = "2" * 40
    Path(manager.torrents_dir(ih)).mkdir(parents=True)
    handle = FakeSeedHandle(upload=900, download=25)

    manager._start_seed(FakeSession(handle=handle), FakeLt(), ih, b"t")
    handle.upload = 1100  # 200 non-pad bytes uploaded since add
    manager._seed_tick(None)
    entry = [j for j in manager.status()["jobs"] if j["infohash"] == ih][0]
    assert entry["uploaded_bytes"] == 200
    assert entry["downloaded_bytes"] == 25
    assert entry["ratio"] == 1.0


def test_seed_tick_stops_at_target_and_drops_snapshot(tmp_path):
    manager = make_manager(tmp_path)
    manager.settings.set(use_bt=True)
    manager.settings.set(seed_ratio=2)
    ih = "2" * 40
    Path(manager.torrents_dir(ih)).mkdir(parents=True)
    handle = FakeSeedHandle(upload=700, download=0)

    manager._start_seed(FakeSession(handle=handle), FakeLt(), ih, b"t")
    handle.upload = 3300  # (3300-700)/200 = 13 >= seed_ratio 2
    manager._loop = asyncio.new_event_loop()
    try:
        manager._seed_tick(None)
    finally:
        manager._loop.close()
    with manager._state_lock:
        assert manager._seed_handles == {}
        assert manager._seed_status == {}
    assert all(j["state"] != "seeding" for j in manager.status()["jobs"])


def test_seed_cleanup_drops_stale_verified_entries(tmp_path):
    """cleanup=True pops the torrent's _verified entries (data is gone);
    cleanup=False keeps entry/manifest/data for resume/serving; siblings are
    unaffected either way."""
    manager = make_manager(tmp_path)
    ih = "4" * 40
    sibling = "5" * 40
    Path(manager.torrents_dir(ih)).mkdir(parents=True)
    (Path(manager.torrents_dir(ih)) / "model.bin").write_bytes(b"x" * 100)
    ctx = make_ctx()
    sib_ctx = make_ctx("sibling.safetensors")
    manager._verified[ctx.dedup_key()] = _verified_entry(manager, ih, ctx)
    manager._verified[sib_ctx.dedup_key()] = _verified_entry(manager, sibling, sib_ctx)

    manager._start_seed(FakeSession(FakeSeedHandle()), FakeLt(), ih, b"t")

    # cleanup=False: entry, manifest and data survive for resume/serving.
    assert manager._remove_seed_handle(FakeSession(), ih, cleanup=False)
    assert manager._verified[ctx.dedup_key()]["infohash_v1"] == ih
    assert os.path.exists(manager.verified_manifest_path(ih, ctx))
    assert os.path.exists(manager.torrents_dir(ih))

    # cleanup=True: verified entries for this infohash are popped.
    manager._start_seed(FakeSession(FakeSeedHandle()), FakeLt(), ih, b"t")
    assert manager._remove_seed_handle(FakeSession(), ih, cleanup=True)
    assert ctx.dedup_key() not in manager._verified
    assert manager.get_verified(ctx) is None
    assert not os.path.exists(manager.verified_manifest_path(ih, ctx))
    assert not os.path.exists(manager.torrents_dir(ih))

    # Sibling infohash entries are untouched.
    assert manager._verified[sib_ctx.dedup_key()]["infohash_v1"] == sibling
    assert os.path.exists(manager.verified_manifest_path(sibling, sib_ctx))


def test_negative_cache_exact_key(tmp_path):
    manager = make_manager(tmp_path)
    listing = make_listing()
    ctx = make_ctx()

    async def run():
        await manager._negative_cache_exact(listing, ctx)
        from olah.bt.catalogs import NegativeCache

        key = NegativeCache.key(listing.source, listing.infohash_v1, ctx)
        assert await manager._exact_negative.get(key) is True

    asyncio.run(run())


# ---------------------------------------------------------------------------
# Torrent path conventions: fs.file_path is root-name-prefixed for
# multi-file torrents; HF-relative paths strip the root dir)
# ---------------------------------------------------------------------------

ROOT_NAME = "org--repo@abc123def4"  # PirateFace/OpenFace multi-file layout


def test_prepare_torrent_matches_target_under_root_dir(tmp_path, monkeypatch):
    # Multi-file torrent: file_path(i) is "<info.name>/<file>"; pads skipped.
    fake_torrent_info(
        monkeypatch,
        ROOT_NAME,
        [
            (".pad/0-524288", 524288, 1),
            (ROOT_NAME + "/model.safetensors", 100, 0),
        ],
    )
    manager = make_manager(tmp_path)
    listing = make_listing()
    ctx = make_ctx()

    result = manager._prepare_torrent(listing, b"t", ctx)

    assert result == ("1" * 40, 1, ROOT_NAME + "/model.safetensors")


def test_prepare_torrent_single_file_no_strip(tmp_path, monkeypatch):
    # Single-file torrent: file_path(i) == info.name is already HF-relative.
    fake_torrent_info(monkeypatch, "model.safetensors", [("model.safetensors", 100, 0)])
    manager = make_manager(tmp_path)

    result = manager._prepare_torrent(make_listing(), b"t", make_ctx())

    assert result == ("1" * 40, 0, "model.safetensors")


# ---------------------------------------------------------------------------
# Hybrid torrent v1 infohash (real libtorrent): libtorrent 2.x info_hash() on
# a hybrid v1+v2 torrent is v2-derived, not the v1 infohash the listing uses.
# ---------------------------------------------------------------------------

def test_prepare_torrent_hybrid_accepts_v1_infohash(tmp_path):
    torrent_bytes = real_hybrid_torrent_bytes(tmp_path)
    lt = pytest.importorskip("libtorrent")
    ti = lt.torrent_info(torrent_bytes)
    v1 = str(ti.info_hashes().v1).lower()
    # Premise: on a hybrid torrent info_hash() is NOT the v1 infohash.
    assert str(ti.info_hash()).lower() != v1
    manager = make_manager(tmp_path)

    result = manager._prepare_torrent(make_listing(infohash=v1), torrent_bytes, make_ctx())

    assert result == (v1, 0, "hybrid-payload/model.safetensors")


def test_prepare_torrent_hybrid_mismatch_still_rejected(tmp_path):
    torrent_bytes = real_hybrid_torrent_bytes(tmp_path)
    manager = make_manager(tmp_path)

    with pytest.raises(ValueError, match="infohash mismatch"):
        manager._prepare_torrent(make_listing(infohash="0" * 40), torrent_bytes, make_ctx())


def test_job_key_from_handle_uses_v1_infohash(tmp_path):
    torrent_bytes = real_hybrid_torrent_bytes(tmp_path)
    lt = pytest.importorskip("libtorrent")
    ti = lt.torrent_info(torrent_bytes)
    v1 = str(ti.info_hashes().v1).lower()
    # torrent_info duck-types the handle surface used here (info_hash/info_hashes).
    assert BtManager._job_key_from_handle(ti) == v1


def test_hash_child_file_uses_torrent_root_disk_path(tmp_path):
    manager = make_manager(tmp_path)
    infohash = "1" * 40
    payload = b"real-payload"
    sha = hashlib.sha256(payload).hexdigest()
    # libtorrent writes under the torrent root dir; a stale file at the bare
    # HF-relative path must NOT be the one hashed.
    real = Path(manager.torrents_dir(infohash)) / ROOT_NAME / "model.safetensors"
    real.parent.mkdir(parents=True)
    real.write_bytes(payload)
    decoy = Path(manager.torrents_dir(infohash)) / "model.safetensors"
    decoy.write_bytes(b"decoy")

    job = TorrentJob(infohash, make_listing(infohash), b"t")
    ctx = BtFileContext(
        repo_type="models", org="org", repo="repo", commit=COMMIT,
        file_path="model.safetensors", file_size=len(payload), expected_sha256=sha,
    )
    child = FetchChild(ctx, job.listing, b"t", generation=0)
    child.file_index = 1
    child.torrent_rel_path = ROOT_NAME + "/model.safetensors"

    manifest = manager._hash_child_file(job, child)

    assert manifest["validated_relative_path"] == ROOT_NAME + "/model.safetensors"
    assert manifest["file_path"] == "model.safetensors"
    assert manifest["whole_sha256"] == sha
    assert manifest["file_size"] == len(payload)


# ---------------------------------------------------------------------------
# Verified downloads must survive verification (manifest write off-loop)
# ---------------------------------------------------------------------------

def _make_verified_child(tmp_path, infohash="1" * 40, payload=b"real-payload"):
    """Manager + job + child whose on-disk file matches the expected SHA-256."""
    manager = make_manager(tmp_path)
    sha = hashlib.sha256(payload).hexdigest()
    data_file = Path(manager.torrents_dir(infohash)) / ROOT_NAME / "model.safetensors"
    data_file.parent.mkdir(parents=True)
    data_file.write_bytes(payload)

    job = TorrentJob(infohash, make_listing(infohash), b"t")
    ctx = BtFileContext(
        repo_type="models", org="org", repo="repo", commit=COMMIT,
        file_path="model.safetensors", file_size=len(payload), expected_sha256=sha,
    )
    child = FetchChild(ctx, job.listing, b"t", generation=0)
    child.file_index = 1
    child.torrent_rel_path = ROOT_NAME + "/model.safetensors"
    job.active = child
    return manager, job, child, ctx, data_file


def _run_with_loop(manager):
    """Wire a real running event loop like a started manager does."""
    loop = asyncio.new_event_loop()
    thread = threading.Thread(target=loop.run_forever, daemon=True)
    thread.start()
    manager._loop = loop
    manager._thread = thread
    return loop, thread


def _stop_loop(loop, thread):
    loop.call_soon_threadsafe(loop.stop)
    thread.join(timeout=2)
    loop.close()


def test_verified_child_survives_verification(tmp_path):
    manager, job, child, ctx, data_file = _make_verified_child(tmp_path)
    loop, thread = _run_with_loop(manager)
    try:
        manager._finalize_child(job)
        kind = manager._cmd_queue.get(timeout=5)[0]
        assert kind == "child_done"
    finally:
        _stop_loop(loop, thread)

    # Data file and manifest survive; _verified is indexed.
    assert data_file.exists()
    manifest_path = Path(manager.verified_manifest_path(job.infohash_v1, ctx))
    assert manifest_path.exists()
    entry = manager._verified[ctx.dedup_key()]
    assert entry["manifest"]["whole_sha256"] == hashlib.sha256(b"real-payload").hexdigest()
    assert entry["infohash_v1"] == job.infohash_v1
    # No deletion / negative-cache command was ever queued.
    kinds = []
    while True:
        try:
            kinds.append(manager._cmd_queue.get_nowait()[0])
        except queue.Empty:
            break
    assert "sha_mismatch" not in kinds


def test_verification_does_not_block_event_loop(tmp_path, monkeypatch):
    manager, job, child, ctx, data_file = _make_verified_child(tmp_path)
    release = threading.Event()
    write_started = threading.Event()
    real_write = bt_verify.write_manifest_atomic

    def slow_write(path, manifest):
        write_started.set()
        release.wait(timeout=10)
        return real_write(path, manifest)

    monkeypatch.setattr(bt_verify, "write_manifest_atomic", slow_write)
    loop, thread = _run_with_loop(manager)
    try:
        manager._finalize_child(job)
        assert write_started.wait(timeout=5)  # manifest write in flight
        fired = threading.Event()
        loop.call_soon_threadsafe(fired.set)
        assert fired.wait(timeout=1.0), "event loop blocked while manifest write pending"
        release.set()
        kind = manager._cmd_queue.get(timeout=5)[0]
        assert kind == "child_done"
    finally:
        _stop_loop(loop, thread)
    assert ctx.dedup_key() in manager._verified


def test_manifest_write_failure_keeps_verified_data(tmp_path, monkeypatch):
    """A failed manifest write is transient: keep the SHA-verified data, no
    delete, no negative cache."""
    manager, job, child, ctx, data_file = _make_verified_child(tmp_path)

    def broken_write(path, manifest):
        raise OSError("disk full")

    monkeypatch.setattr(bt_verify, "write_manifest_atomic", broken_write)
    loop, thread = _run_with_loop(manager)
    try:
        manager._finalize_child(job)
        kind = manager._cmd_queue.get(timeout=5)[0]
        assert kind == "child_failed"
    finally:
        _stop_loop(loop, thread)

    assert data_file.exists()
    assert not Path(manager.verified_manifest_path(job.infohash_v1, ctx)).exists()
    assert ctx.dedup_key() not in manager._verified


# ---------------------------------------------------------------------------
# Repeated GETs must not re-resolve / re-hash; negative cache consulted
# ---------------------------------------------------------------------------

def _make_available(manager):
    """Eligible _acquire context without starting a session."""
    manager._set_available()
    manager.settings.set(use_bt=True)


def _seed_verified(manager, ctx, payload=b"x" * 100, infohash="2" * 40):
    """Install a verified manifest + matching on-disk BT copy for ctx.

    ``payload`` must hash to ``ctx.expected_sha256`` and match its size.
    """
    rel = "bundle/" + ctx.file_path
    file_path = os.path.join(manager.torrents_dir(infohash), *rel.split("/"))
    os.makedirs(os.path.dirname(file_path), exist_ok=True)
    with open(file_path, "wb") as f:
        f.write(payload)
    manifest = bt_verify.build_manifest(
        repo_type=ctx.repo_type,
        repo_id=ctx.repo_id,
        commit=ctx.commit,
        file_path=ctx.file_path,
        expected_sha256=ctx.expected_sha256,
        infohash_v1=infohash,
        torrent_file_index=0,
        validated_relative_path=rel,
        file_path_on_disk=file_path,
        file_size=ctx.file_size,
        block_size=64 * 1024 * 1024,
    )
    with manager._state_lock:
        manager._verified[ctx.dedup_key()] = {
            "manifest_path": "memory",
            "infohash_v1": infohash,
            "manifest": manifest,
        }


def test_acquire_short_circuits_on_verified_manifest(tmp_path):
    manager = make_manager(tmp_path)
    _make_available(manager)
    payload = b"x" * 100
    ctx = make_ctx(sha=hashlib.sha256(payload).hexdigest())
    _seed_verified(manager, ctx, payload=payload)
    resolves = []
    manager._providers = {"pirateface": counting_provider(resolves)}

    async def run():
        manager._loop = asyncio.get_running_loop()
        manager._http = object()
        await manager._acquire(ctx)
        await manager._acquire(ctx)

    asyncio.run(run())
    # Previously fired catalog resolve (and a full re-hash warm) per GET.
    assert resolves == []
    assert ctx.dedup_key() not in manager._interest


def test_acquire_returns_while_interest_active(tmp_path):
    manager = make_manager(tmp_path)
    _make_available(manager)
    ctx = make_ctx()
    resolves = []
    manager._providers = {"pirateface": counting_provider(resolves)}
    manager._interest[ctx.dedup_key()] = 1

    async def run():
        manager._loop = asyncio.get_running_loop()
        manager._http = object()
        await manager._acquire(ctx)

    asyncio.run(run())
    assert resolves == []
    # Refcount untouched: additional requests add no double-counted work.
    assert manager._interest[ctx.dedup_key()] == 1


def test_start_child_collapses_duplicate_children(tmp_path):
    manager = make_manager(tmp_path)
    listing = make_listing()
    ctx = make_ctx()
    job = TorrentJob(listing.infohash_v1, listing, b"torrent")
    active = FetchChild(ctx, listing, b"torrent", generation=0)
    active.file_index = 0
    active.torrent_rel_path = ctx.file_path
    job.active = active
    manager._torrent_jobs[job.infohash_v1] = job
    manager._interest[ctx.dedup_key()] = 1

    # Duplicate enqueue for the same file (second racing GET): collapsed.
    manager._start_child(
        None, None, job.infohash_v1, listing, b"torrent", ctx, 0, ctx.file_path, generation=0
    )
    assert manager._interest[ctx.dedup_key()] == 1  # previously 2: stuck refcount
    assert not job.children

    # Queued duplicate (different file active) also collapses, no re-hash.
    other = FetchChild(make_ctx("other.bin"), listing, b"torrent", generation=0)
    other.file_index = 1
    job.active = other
    job.children.append(active)
    manager._start_child(
        None, None, job.infohash_v1, listing, b"torrent", ctx, 0, ctx.file_path, generation=0
    )
    assert len(job.children) == 1  # previously 2: duplicate child re-hashes


def test_enqueue_fetch_skips_negative_cached_exact(tmp_path):
    manager = make_manager(tmp_path)
    ctx = make_ctx()
    listing = make_listing()
    resolves = []
    fetches = []
    manager._providers = {"pirateface": counting_provider(resolves, fetches, listing)}

    def _reject(*_a, **_k):
        raise ValueError("infohash mismatch")

    manager._prepare_torrent = _reject

    async def run():
        manager._loop = asyncio.get_running_loop()
        manager._http = object()
        # First call: prepare rejects -> exact tuple negative-cached.
        await manager._enqueue_fetch(ctx, generation=1)
        key = bt_engine.NegativeCache.key("pirateface", listing.infohash_v1, ctx)
        assert await manager._exact_negative.get(key) is True
        # Second call: resolve may run, but fetch/verify work must be skipped.
        await manager._enqueue_fetch(ctx, generation=1)

    asyncio.run(run())
    assert resolves == [ctx, ctx]
    # Previously fetched (and re-prepared) the torrent on every trigger.
    assert fetches == [listing]


# ---------------------------------------------------------------------------
# Alert-handle matching: alerts carry fresh libtorrent wrapper objects, so
# handle identity (``is``) never matches a stored handle. Jobs must be found
# by infohash key instead (no libtorrent needed).
# ---------------------------------------------------------------------------

def make_fetch_job(manager, infohash="a" * 40):
    job = TorrentJob(infohash, make_listing(infohash), b"torrent-bytes")
    job.state = TorrentJobState.FETCHING
    job.active = FetchChild(make_ctx(), job.listing, b"torrent-bytes", 1)
    manager._torrent_jobs[infohash] = job
    return job


def test_find_job_by_handle_matches_fresh_wrapper(tmp_path):
    manager = make_manager(tmp_path)
    job = make_fetch_job(manager)
    job.handle = FakeHandle("A" * 40)  # stored under mixed case, key is lower

    # Same infohash, different wrapper object: must match (identity never does).
    assert manager._find_job_by_handle(FakeHandle("a" * 40)) is job
    assert manager._find_job_by_handle(job.handle) is job
    assert manager._find_job_by_handle(FakeHandle("b" * 40)) is None
    assert manager._find_job_by_handle(None) is None


def test_alert_chain_advances_fetching_to_removed(tmp_path):
    manager = make_manager(tmp_path)
    job = make_fetch_job(manager)
    finalized = []
    manager._finalize_child = lambda j: finalized.append(j)
    session = FakeSession()
    job.handle = FakeHandle("a" * 40)
    FakeHandle.calls = []

    # Each alert delivers a fresh wrapper object with equal infohash.
    manager._on_torrent_finished(FakeHandle("a" * 40))
    assert job.state == TorrentJobState.FLUSHING
    assert ("pause",) in FakeHandle.calls
    assert ("flush",) in FakeHandle.calls

    manager._on_cache_flushed(FakeHandle("a" * 40))
    assert job.state == TorrentJobState.SAVING_RESUME
    assert ("save_resume",) in FakeHandle.calls

    manager._on_resume_data(session, FakeLt(), FakeHandle("a" * 40), None)
    assert job.state == TorrentJobState.REMOVING
    assert session.removed and job.handle is None
    assert finalized == [job]
    assert os.path.exists(manager.resume_path(job.infohash_v1))

    # torrent_removed after the explicit removal: no crash, stays cleared.
    manager._on_torrent_removed(FakeHandle("a" * 40))
    assert job.handle is None


def test_on_resume_data_serializes_real_libtorrent_params(tmp_path):
    # Regression: libtorrent 2.x write_resume_data returns a dict-like entry;
    # bytes(entry) raised TypeError and killed resume persistence.
    pytest.importorskip("libtorrent")
    import libtorrent as lt

    manager = make_manager(tmp_path)
    job = make_fetch_job(manager)
    job.state = TorrentJobState.SAVING_RESUME
    finalized = []
    manager._finalize_child = lambda j: finalized.append(j)
    session = FakeSession()
    job.handle = FakeHandle("a" * 40)

    # Real add_torrent_params from a real torrent_info, like alert.params.
    info = {
        b"name": b"f.bin",
        b"piece length": 16384,
        b"length": 16384,
        b"pieces": hashlib.sha1(b"x" * 16384).digest(),
    }
    tor = {b"announce": b"http://tracker.invalid/ann", b"info": info}
    params = lt.add_torrent_params()
    params.ti = lt.torrent_info(lt.bencode(tor))

    manager._on_resume_data(session, lt, FakeHandle("a" * 40), params)

    assert finalized == [job]
    assert session.removed
    data = Path(manager.resume_path(job.infohash_v1)).read_bytes()
    assert data
    restored = lt.read_resume_data(data)
    assert str(restored.ti.info_hashes().v1) == str(params.ti.info_hashes().v1)


def test_torrent_error_fails_active_child(tmp_path):
    manager = make_manager(tmp_path)
    job = make_fetch_job(manager)
    job.handle = FakeHandle("a" * 40)
    session = FakeSession()

    manager._on_torrent_error(session, FakeHandle("a" * 40), "boom")

    assert job.error == "boom"
    assert job.state == TorrentJobState.FAILED
    assert job.active is None
    assert job.handle is None
    assert session.removed == [job.handle] or len(session.removed) == 1


# ---------------------------------------------------------------------------
# Seed handle + fetch for the same infohash must not wedge the queue
# ---------------------------------------------------------------------------

def test_fetch_child_evicts_forever_seed_and_proceeds(tmp_path):
    manager = make_manager(tmp_path)
    infohash = "a" * 40
    listing = make_listing(infohash)
    ctx = make_ctx()
    job = TorrentJob(infohash, listing, b"torrent-bytes")
    manager._torrent_jobs[infohash] = job
    seed_handle = FakeHandle(infohash)
    manager._seed_handles[infohash] = seed_handle
    manager._seed_totals[infohash] = 100
    manager._seed_baselines[infohash] = 5
    manager._seed_status[infohash] = {"infohash": infohash}
    # Materialized seed data must survive the eviction.
    data_file = os.path.join(manager.torrents_dir(infohash), "model.safetensors")
    os.makedirs(manager.torrents_dir(infohash), exist_ok=True)
    with open(data_file, "wb") as f:
        f.write(b"seeded-data")

    # Ordered event log: the seed removal must complete before the fetch add
    # (duplicate add is only safe after the handle is gone).
    session = FakeSession()
    events = []
    real_remove, real_add = session.remove_torrent, session.add_torrent
    session.remove_torrent = lambda h: (events.append("remove"), real_remove(h))
    session.add_torrent = lambda atp: (events.append("add"), real_add(atp))[1]

    # GET for another file of a torrent that is currently Forever-seeding:
    # the seed handle is evicted (cleanup=False) and the child runs.
    manager._start_child(
        session, FakeLt(), infohash, listing, b"torrent-bytes", ctx, 0, None, generation=1
    )
    assert manager._seed_handles == {}  # seed slot freed before add
    assert manager._seed_totals == {} and manager._seed_baselines == {}
    assert manager._seed_status == {}
    assert events == ["remove", "add"]  # no duplicate add while seed present
    assert session.removed == [seed_handle]
    assert len(session.added) == 1
    assert job.active is not None  # child proceeded through activation
    assert job.state == TorrentJobState.FETCHING
    assert job.handle is not None
    assert manager._interest[ctx.dedup_key()] == 1  # owned by the live child
    assert os.path.exists(data_file)  # cleanup=False: data preserved


def test_fetch_child_completes_and_leaves_no_orphans(tmp_path):
    manager = make_manager(tmp_path)
    infohash = "a" * 40
    listing = make_listing(infohash)
    ctx = make_ctx()
    job = TorrentJob(infohash, listing, b"torrent-bytes")
    child = FetchChild(ctx, listing, b"torrent-bytes", generation=1)
    child.file_index = 0
    job.children.append(child)
    manager._torrent_jobs[infohash] = job
    manager._interest[ctx.dedup_key()] = 1
    seed_handle = FakeHandle(infohash)
    manager._seed_handles[infohash] = seed_handle
    session = FakeSession()

    manager._activate_next_child(session, FakeLt(), job)
    assert job.active is child
    assert len(session.added) == 1

    # Child finishes: interest released, nothing orphaned. The fetch handle
    # is dropped first, as the alert chain does before retirement.
    job.handle = None
    manager._finish_child(job, child, ok=True)
    assert manager._interest == {}
    assert manager._torrent_jobs.get(infohash) is None
    assert manager._seed_handles == {}
    with pytest.raises(queue.Empty):
        manager._cmd_queue.get_nowait()


def test_forever_seed_keeps_running_without_fetch(tmp_path):
    manager = make_manager(tmp_path)
    infohash = "a" * 40
    seed_handle = FakeHandle(infohash)
    manager._seed_handles[infohash] = seed_handle
    session = FakeSession()

    # Session-loop sweep with no queued children anywhere: the Forever seed
    # must not be touched.
    manager._wake_deferred_children()
    assert manager._cmd_queue.qsize() == 0
    assert manager._seed_handles == {infohash: seed_handle}
    assert session.removed == []
    assert session.added == []

    # A fetch for an unrelated infohash must not stop this seed either.
    other = "b" * 40
    other_listing = make_listing(other)
    other_ctx = make_ctx()
    other_job = TorrentJob(other, other_listing, b"torrent-bytes")
    manager._torrent_jobs[other] = other_job
    manager._start_child(
        session, FakeLt(), other, other_listing, b"torrent-bytes",
        other_ctx, 0, None, generation=1
    )
    assert manager._seed_handles == {infohash: seed_handle}
    assert session.removed == []


def test_deferred_child_activates_after_seed_handle_removed(tmp_path):
    manager = make_manager(tmp_path)
    infohash = "a" * 40
    listing = make_listing(infohash)
    ctx = make_ctx()
    job = TorrentJob(infohash, listing, b"torrent-bytes")
    child = FetchChild(ctx, listing, b"torrent-bytes", generation=1)
    child.file_index = 0
    job.children.append(child)
    manager._torrent_jobs[infohash] = job
    manager._interest[ctx.dedup_key()] = 1
    manager._seed_handles[infohash] = FakeHandle(infohash)
    session = FakeSession()

    # Still seeding: deferred, nothing scheduled.
    manager._wake_deferred_children()
    assert manager._cmd_queue.qsize() == 0

    # Seed handle removed (manual stop / ratio / toggle): the session-loop
    # sweep wakes the deferred child via an activate_next command.
    manager._seed_handles.clear()
    manager._wake_deferred_children()
    assert manager._cmd_queue.get_nowait() == ("activate_next", infohash)
    manager._handle_command(session, FakeLt(), ("activate_next", infohash))
    assert job.active is child
    assert job.state == TorrentJobState.FETCHING
    assert job.handle is not None
    assert len(session.added) == 1
    assert manager._interest[ctx.dedup_key()] == 1  # still owned by the child


def test_add_torrent_exception_does_not_wedge_queue(tmp_path):
    manager = make_manager(tmp_path)
    infohash = "a" * 40
    listing = make_listing(infohash)
    ctx1 = make_ctx("a.bin")
    ctx2 = make_ctx("b.bin")
    job = TorrentJob(infohash, listing, b"torrent-bytes")
    child1 = FetchChild(ctx1, listing, b"torrent-bytes", generation=1)
    child1.file_index = 0
    child2 = FetchChild(ctx2, listing, b"torrent-bytes", generation=1)
    child2.file_index = 1
    job.children.extend([child1, child2])
    manager._torrent_jobs[infohash] = job
    manager._interest[ctx1.dedup_key()] = 1
    manager._interest[ctx2.dedup_key()] = 1
    session = FakeSession(fail=True)

    # First activation raises duplicate-torrent: must not stay active/handleless.
    manager._activate_next_child(session, FakeLt(), job)
    assert job.active is None
    assert job.handle is None
    assert ctx1.dedup_key() not in manager._interest  # failed child released
    assert manager._cmd_queue.get_nowait() == ("activate_next", infohash)  # sibling scheduled

    # Sibling runs on the next activate command even while adds keep failing.
    manager._handle_command(session, FakeLt(), ("activate_next", infohash))
    assert job.active is None
    assert job.handle is None
    assert not job.children
    assert manager._interest == {}
    assert job.state == TorrentJobState.FAILED
    with pytest.raises(queue.Empty):
        manager._cmd_queue.get_nowait()


# ---------------------------------------------------------------------------
# Disable/enable toggle lifecycle (off must not kill the engine forever)
# ---------------------------------------------------------------------------

def _fake_session_main(self) -> None:
    """Command-consuming stand-in for the real libtorrent session loop.

    Consumes commands, resolves the disable future and exits on
    disable/shutdown; other command futures are deliberately left
    unresolved (the dead-consumer case the toggle fix must drain).
    """
    while True:
        try:
            cmd = self._cmd_queue.get(timeout=0.02)
        except queue.Empty:
            continue
        if cmd[0] == "disable":
            self._resolve_future(cmd[2], None)
            return
        if cmd[0] == "shutdown":
            return


def _toggle_manager(tmp_path, monkeypatch):
    monkeypatch.setenv("USE_BT", "true")
    monkeypatch.setattr(bt_engine, "libtorrent_available", lambda: True)
    monkeypatch.setattr(BtManager, "_session_main", _fake_session_main)
    return make_manager(tmp_path)


def test_apply_settings_off_then_on_restores_engine(tmp_path, monkeypatch):
    manager = _toggle_manager(tmp_path, monkeypatch)

    async def run():
        await manager.start()
        try:
            assert manager.is_available() is True
            assert manager._engine_alive() is True

            status = await manager.apply_settings(False, None)
            assert status["available"] is False
            assert status["unavailable_reason"] == "disabled"
            assert manager._thread is None
            assert manager._engine_alive() is False

            status = await manager.apply_settings(True, None)
            assert status["available"] is True
            assert status["unavailable_reason"] is None
            assert manager._engine_alive() is True
        finally:
            await manager.shutdown()

    asyncio.run(run())


def test_disable_resolves_pending_enqueue_future(tmp_path, monkeypatch):
    manager = _toggle_manager(tmp_path, monkeypatch)

    async def run():
        await manager.start()
        try:
            loop = asyncio.get_running_loop()
            future = loop.create_future()
            assert manager._register_future(future) is True
            manager._cmd_queue.put(
                (
                    "enqueue", manager._generation, "a" * 40, make_listing(), b"x",
                    make_ctx(), 0, "model.safetensors", future,
                )
            )
            await asyncio.sleep(0.1)  # the (fake) thread consumes and ignores it
            await asyncio.wait_for(manager.apply_settings(False, None), 5)
            # The pending request must resolve, not hang on the dead engine.
            await asyncio.wait_for(future, 5)
            assert future.exception() is None
        finally:
            await manager.shutdown()

    asyncio.run(run())


def test_register_future_resolves_when_engine_dead(tmp_path):
    manager = make_manager(tmp_path)  # never started: no engine thread

    async def run():
        loop = asyncio.get_running_loop()
        manager._loop = loop
        future = loop.create_future()
        assert manager._register_future(future) is False
        await asyncio.wait_for(future, 1)
        assert future.exception() is None

    asyncio.run(run())


def test_enable_does_not_override_other_unavailability(tmp_path, monkeypatch):
    manager = _toggle_manager(tmp_path, monkeypatch)

    async def run():
        await manager.start()
        try:
            dead = threading.Thread(target=lambda: None)
            dead.start()
            dead.join()
            manager._thread = dead
            manager._set_unavailable("multi_worker")

            await manager.apply_settings(True, None)

            assert manager.is_available() is False
            assert manager.unavailable_reason() == "multi_worker"
        finally:
            await manager.shutdown()

    asyncio.run(run())


def test_add_seed_torrent_no_hang_when_engine_dead(tmp_path):
    manager = make_manager(tmp_path)
    dead = threading.Thread(target=lambda: None)
    dead.start()
    dead.join()
    manager._thread = dead

    async def run():
        manager._loop = asyncio.get_running_loop()
        baseline = await asyncio.wait_for(
            manager.add_seed_torrent("a" * 40, b"x"), 2
        )
        assert baseline is None
        removed = await asyncio.wait_for(
            manager.remove_seed_torrent("a" * 40, cleanup=False), 2
        )
        assert removed is False

    asyncio.run(run())


def test_teardown_clears_seed_handles_and_forgets(tmp_path):
    manager = make_manager(tmp_path)

    class _FakeSeeder:
        def __init__(self):
            self.forgotten = []

        def forget(self, infohash):
            self.forgotten.append(infohash)

    async def run():
        manager._loop = asyncio.get_running_loop()
        manager.seeder = _FakeSeeder()
        manager._seed_handles["a" * 40] = object()
        manager._seed_totals["a" * 40] = 100
        manager._seed_baselines["a" * 40] = 0
        session = FakeSession()

        manager._teardown_session(session)
        await asyncio.sleep(0)  # let call_soon_threadsafe callbacks run

        assert manager._seed_handles == {}
        assert manager._seed_totals == {}
        assert manager._seed_baselines == {}
        assert manager.seeder.forgotten == ["a" * 40]

    asyncio.run(run())
