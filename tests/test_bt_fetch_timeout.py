# coding=utf-8
# Copyright 2024 XiaHan
#
# Use of this source code is governed by an MIT-style
# license that can be found in the LICENSE file or at
# https://opensource.org/licenses/MIT.

"""Bounded stall timeout for active fetch children (fakes only, no
libtorrent, no network).

Covers: a stalled active child times out (tiny bt_fetch_timeout), releases
interest and lets queued siblings proceed; download progress resets the
window; completing a child clears its timer; timeout never deletes data or
negative-caches; non-FETCHING states and teardown/disable never fire it.
"""

import os
import queue
import sys
import time
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from olah.bt.engine import FetchChild, TorrentJob, TorrentJobState  # noqa: E402
import bt_fakes
from bt_fakes import FakeLt, FakeSession, make_ctx  # noqa: E402

INFOHASH = "a" * 40


def make_listing(infohash=INFOHASH):
    return bt_fakes.make_listing(infohash)


def make_manager(tmp_path):
    manager = bt_fakes.make_manager(tmp_path)
    manager._config.bt_fetch_timeout = 1  # tiny stall window for deterministic tests
    return manager


def make_job(manager, n_children=1):
    listing = make_listing()
    job = TorrentJob(INFOHASH, listing, b"torrent-bytes")
    children = []
    for i in range(n_children):
        child = FetchChild(make_ctx(f"f{i}.bin"), listing, b"torrent-bytes", generation=1)
        child.file_index = i
        children.append(child)
    manager._torrent_jobs[INFOHASH] = job
    return job, children


def _activate(manager, session, job, child):
    job.children.append(child)
    manager._interest[child.ctx.dedup_key()] = 1
    manager._activate_next_child(session, FakeLt(), job)


# ---------------------------------------------------------------------------
# Stall timeout
# ---------------------------------------------------------------------------

def test_stalled_active_child_times_out_and_schedules_sibling(tmp_path):
    manager = make_manager(tmp_path)
    job, (c1, c2) = make_job(manager, n_children=2)
    session = FakeSession()
    _activate(manager, session, job, c1)
    # Sibling c2 queued FIFO behind the active c1.
    job.children.append(c2)
    manager._interest[c2.ctx.dedup_key()] = 1
    assert job.active is c1 and job.state == TorrentJobState.FETCHING
    assert job.active_since is not None  # timer started on activation

    # First tick records the progress baseline (no stall yet).
    manager._fetch_timeout_tick(session)
    assert job.active_progress == 0

    # Dead swarm: rewind the timer past the (tiny) window; no progress comes.
    job.active_since = time.monotonic() - 3600
    manager._fetch_timeout_tick(session)

    assert job.active is None  # failed transiently, no zombie handle
    assert job.handle is None
    assert job.state == TorrentJobState.ADDING  # sibling pending
    assert len(session.removed) == 1  # handle removed, files kept
    assert c1.ctx.dedup_key() not in manager._interest  # refcount released
    assert manager._interest.get(c2.ctx.dedup_key()) == 1  # sibling still held
    assert manager._cmd_queue.get_nowait() == ("activate_next", INFOHASH)

    # Queue progress resumes: the sibling activates with a fresh timer.
    manager._handle_command(session, FakeLt(), ("activate_next", INFOHASH))
    assert job.active is c2
    assert job.state == TorrentJobState.FETCHING
    assert job.active_since is not None


def test_progress_resets_stall_timer(tmp_path):
    manager = make_manager(tmp_path)
    job, (c1,) = make_job(manager)
    session = FakeSession()
    _activate(manager, session, job, c1)
    handle = job.handle
    # Stale clock, but the first tick records a fresh progress baseline.
    job.active_since = time.monotonic() - 3600
    handle.downloaded = 100
    manager._fetch_timeout_tick(session)
    assert job.active is c1  # progress rescued the child
    assert job.active_progress == 100
    assert job.active_since > time.monotonic() - 5  # window restarted

    # No new progress inside the fresh window: no failure.
    manager._fetch_timeout_tick(session)
    assert job.active is c1
    with pytest.raises(queue.Empty):
        manager._cmd_queue.get_nowait()


def test_completed_child_clears_timer_before_deadline(tmp_path):
    manager = make_manager(tmp_path)
    job, (c1,) = make_job(manager)
    session = FakeSession()
    _activate(manager, session, job, c1)
    manager._finish_child(job, c1, ok=True)
    assert job.active_since is None and job.active_progress is None  # cleared
    # Even a bogus stale timestamp cannot fire: no active child to time out.
    job.active_since = time.monotonic() - 3600
    manager._fetch_timeout_tick(session)
    assert manager._cmd_queue.qsize() == 0


def test_timeout_ignores_non_fetching_states(tmp_path):
    manager = make_manager(tmp_path)
    job, (c1,) = make_job(manager)
    session = FakeSession()
    _activate(manager, session, job, c1)
    # Alert-driven tail (flush/resume/remove/verify) is never a stall.
    job.state = TorrentJobState.FLUSHING
    job.active_since = time.monotonic() - 3600
    manager._fetch_timeout_tick(session)
    assert job.active is c1  # untouched
    assert manager._cmd_queue.qsize() == 0


def test_timeout_keeps_data_and_never_negative_caches(tmp_path):
    manager = make_manager(tmp_path)
    job, (c1,) = make_job(manager)
    session = FakeSession()
    _activate(manager, session, job, c1)
    data_file = os.path.join(manager.torrents_dir(INFOHASH), "partial.bin")
    os.makedirs(os.path.dirname(data_file), exist_ok=True)
    with open(data_file, "wb") as f:
        f.write(b"partial")
    manager._fetch_timeout_tick(session)  # baseline recorded
    job.active_since = time.monotonic() - 3600
    manager._fetch_timeout_tick(session)  # stall fires

    assert job.active is None  # sanity: the stall actually fired
    assert os.path.exists(data_file)  # verified/partial data preserved
    commands = []
    while True:
        try:
            commands.append(manager._cmd_queue.get_nowait())
        except queue.Empty:
            break
    # No sha_mismatch command: a stall is transient, never permanent-cached.
    assert commands == []


def test_timeout_disabled_when_zero(tmp_path):
    manager = make_manager(tmp_path)
    manager._config.bt_fetch_timeout = 0
    job, (c1,) = make_job(manager)
    session = FakeSession()
    _activate(manager, session, job, c1)
    job.active_since = time.monotonic() - 3600
    manager._fetch_timeout_tick(session)
    assert job.active is c1  # 0 disables the stall timeout
    assert manager._cmd_queue.qsize() == 0


def test_teardown_cancels_overdue_timers(tmp_path):
    manager = make_manager(tmp_path)
    job, (c1,) = make_job(manager)
    session = FakeSession()
    _activate(manager, session, job, c1)
    job.active_since = time.monotonic() - 3600  # overdue when disable/shutdown hits
    manager._teardown_session(session)

    assert manager._torrent_jobs == {}
    assert manager._interest == {}
    # The overdue timer can never fire afterwards: the tick finds no jobs.
    manager._fetch_timeout_tick(session)
    assert manager._cmd_queue.qsize() == 0
