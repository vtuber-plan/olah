# coding=utf-8
# Copyright 2024 XiaHan
#
# Use of this source code is governed by an MIT-style
# license that can be found in the LICENSE file or at
# https://opensource.org/licenses/MIT.

"""Deterministic multithreaded regression tests.

The engine/session thread mutates ``_torrent_jobs``/``_interest``/job fields
and the seed-handle dicts; request threads read/iterate the same state under
``_state_lock`` (status/get_verified/is_fetching/infohash_has_live_state).
These tests hammer both sides concurrently with fakes (no libtorrent, no
network): before the locking fix the readers raised
"dictionary changed size during iteration"; after it they must never see a
RuntimeError or a corrupt snapshot, and nothing may deadlock (bounded joins).
"""

import sys
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from bt_fakes import FakeLt, FakeSession, make_ctx, make_listing, make_manager  # noqa: E402

# Bounded so a regression can never hang the suite.
POOL = 40          # concurrent jobs, so readers iterate a large dict
CHILDREN_PER_JOB = 3  # queued children per job, so readers iterate deques
CHURN_SECONDS = 0.8  # mutator wall-clock budget (a round count lets it
                     # finish before the readers iterate enough to collide)
READER_DEADLINE = 6.0
JOIN_TIMEOUT = 8.0


def _mutator(manager, stop, errors):
    """Stands in for the engine/session thread: drives the real mutating
    methods (registry insert/pop, children, interest, seed dicts, teardown)."""
    session, lt = FakeSession(), FakeLt(num_files=1)
    try:
        # Pool dirs must exist before _start_seed (it gates on isdir).
        for p in range(POOL):
            Path(manager.torrents_dir(f"{p:040x}")).mkdir(parents=True, exist_ok=True)
            Path(manager.torrents_dir(f"{1000 + p:040x}")).mkdir(parents=True, exist_ok=True)
        # Build a pool of jobs, each with several children: readers then
        # iterate a 40-entry dict and 2-3-entry deques while this thread
        # keeps mutating them (the pre-fix race window).
        for p in range(POOL):
            infohash = f"{p:040x}"
            for k in range(CHILDREN_PER_JOB):
                manager._start_child(
                    session, lt, infohash, make_listing(infohash), b"t",
                    make_ctx(path=f"f{p}-{k}.bin"), 0, f"root/f{p}-{k}.bin", 1,
                )
        # Hot churn, rotating over the pool, for a fixed WALL-CLOCK budget:
        # retire (dict pop) then re-create (dict insert + child
        # append/popleft) back-to-back. Pre-fix these engine methods never
        # touch _state_lock, so their mutations interleave freely with the
        # readers' locked iterations. Leaked interest refs and all
        # registry/seed state are cleared by the final teardown.
        deadline = time.monotonic() + CHURN_SECONDS
        i = 0
        while not stop.is_set() and time.monotonic() < deadline:
            i += 1
            infohash = f"{i % POOL:040x}"
            job = manager._torrent_jobs.get(infohash)
            if job is not None:
                manager._retire_job(job)
            manager._start_child(
                session, lt, infohash, make_listing(infohash), b"t",
                make_ctx(path=f"churn{i}.bin"), 0, f"root/churn{i}.bin", 1,
            )
            # Seed-handle churn on dedicated infohashes (no fetch job, so
            # the drain rule passes and handles are really added/removed).
            seed_ih = f"{1000 + (i % POOL):040x}"
            manager._start_seed(session, lt, seed_ih, b"t")
            manager._remove_seed_handle(session, seed_ih, False)
        manager._teardown_session(session)
    except Exception as e:  # pragma: no cover - failure path
        errors.append(("mutator", e))
    finally:
        stop.set()  # mutator finished (cleanly or not): release the readers


def _reader(manager, stop, errors):
    probe_ctx = make_ctx(path="probe.bin")
    deadline = time.monotonic() + READER_DEADLINE
    while not stop.is_set():
        try:
            snapshot = manager.status()
            assert isinstance(snapshot["torrents_active"], int)
            assert isinstance(snapshot["jobs"], list)
            for entry in snapshot["jobs"]:
                assert isinstance(entry["infohash"], str)
                assert isinstance(entry["state"], str)
                assert isinstance(entry["files"], list)
                for name in entry["files"]:
                    assert isinstance(name, str)
            assert manager.is_fetching(probe_ctx) is False
            assert isinstance(manager.infohash_has_live_state("0" * 40), bool)
            assert manager.get_verified(probe_ctx) is None
            if time.monotonic() > deadline:
                errors.append(("reader", TimeoutError("reader deadline exceeded")))
                stop.set()
                return
        except Exception as e:
            errors.append(("reader", e))
            stop.set()
            return


def test_shared_state_reads_survive_concurrent_engine_mutation(tmp_path):
    """Engine-thread mutations must never race the locked readers.

    Before the fix this raised "dictionary changed size during
    iteration" in status() while the engine thread added/removed jobs.
    """
    manager = make_manager(tmp_path)
    Path(manager.torrents_dir("base")).mkdir(parents=True, exist_ok=True)

    # Tiny GIL switch interval: forces thread switches every few bytecodes,
    # so an unlocked engine-thread mutation lands mid-iteration in the
    # readers almost deterministically (default 5ms almost never does).
    old_interval = sys.getswitchinterval()
    sys.setswitchinterval(1e-6)
    try:
        _run_threads(manager)
    finally:
        sys.setswitchinterval(old_interval)


def _run_threads(manager):
    stop = threading.Event()
    errors = []
    threads = [threading.Thread(target=_mutator, args=(manager, stop, errors), name="mutator")]
    threads += [
        threading.Thread(target=_reader, args=(manager, stop, errors), name=f"reader-{n}")
        for n in range(3)
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=JOIN_TIMEOUT)
    stop.set()
    for thread in threads:
        thread.join(timeout=2.0)

    assert not errors, f"concurrent access failures: {errors!r}"
    assert all(not thread.is_alive() for thread in threads), "deadlock: threads still running"

    # Final state is consistent: every child released its interest refcount
    # and every job/seed handle was retired.
    with manager._state_lock:
        assert manager._torrent_jobs == {}
        assert manager._interest == {}
        assert manager._seed_handles == {}
