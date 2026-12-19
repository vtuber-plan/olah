# coding=utf-8
# Copyright 2024 XiaHan
#
# Use of this source code is governed by an MIT-style
# license that can be found in the LICENSE file or at
# https://opensource.org/licenses/MIT.

"""BT engine manager: one optional libtorrent session per process.

Everything libtorrent-related runs on a dedicated daemon thread; async callers
talk to it through a command queue resolved via ``loop.call_soon_threadsafe``.
Hashing / block reads / materialization never happen on the session thread --
they run on a bounded I/O executor and report back with generation tokens so
stale results are discarded.

Handle ownership invariants:
* ONE fetch handle per ``infohash_v1`` at a time; file children run FIFO,
  one active per torrent.
* A fetch handle is paused, flushed, resume-saved, then REMOVED (files kept)
  before its file is hashed -- verified manifests stay suspended while any
  handle for the infohash exists.
* Re-adding for the next child restores resume data with ALL priorities zero
  and only the active file enabled, paused + non-auto-managed.
* Seed handles exist only after every fetch child is drained AND every
  non-pad file is verified.
"""

import asyncio
import concurrent.futures
import json
import os
import queue
import threading
import time
import uuid
from collections import deque
from typing import Any, Dict, List, Optional, Tuple

import portalocker

from olah.bt import libtorrent_available
from olah.bt.catalogs import NegativeCache
from olah.bt.models import BtFileContext, TorrentListing
from olah.bt import verify as bt_verify
from olah.utils.logging import build_logger

logger = build_logger("olah", "olah.log", logger_dir=os.environ.get("OLAH_LOG_PATH", "./logs"))


class TorrentJobState:
    ADDING = "adding"
    FETCHING = "fetching"
    FLUSHING = "flushing"
    SAVING_RESUME = "saving_resume"
    REMOVING = "removing"
    VERIFYING = "verifying"
    DONE = "done"
    FAILED = "failed"


# API-facing job state names. FLUSHING/SAVING_RESUME/REMOVING are
# sub-second post-verification finalization steps, reported as "verifying".
_API_JOB_STATES = {
    TorrentJobState.ADDING: "fetching",
    TorrentJobState.FETCHING: "fetching",
    TorrentJobState.VERIFYING: "verifying",
    TorrentJobState.FLUSHING: "verifying",
    TorrentJobState.SAVING_RESUME: "verifying",
    TorrentJobState.REMOVING: "verifying",
    TorrentJobState.DONE: "verified_warm",
    TorrentJobState.FAILED: "failed",
}


class FetchChild:
    def __init__(self, ctx: BtFileContext, listing: TorrentListing, torrent_bytes: bytes, generation: int) -> None:
        self.ctx = ctx
        self.listing = listing
        self.torrent_bytes = torrent_bytes
        self.generation = generation
        self.file_index = -1
        # Full torrent-relative path of the target file as libtorrent writes
        # it under save_path: "<info.name>/<file>" for multi-file torrents,
        # the bare file name for single-file ones. None until the target is
        # matched in _prepare_torrent.
        self.torrent_rel_path: Optional[str] = None
        self.resume_bytes: Optional[bytes] = None
        self.manifest: Optional[Dict[str, Any]] = None


class TorrentJob:
    def __init__(self, infohash_v1: str, listing: TorrentListing, torrent_bytes: bytes) -> None:
        self.infohash_v1 = infohash_v1
        self.listing = listing
        self.torrent_bytes = torrent_bytes
        self.children: deque = deque()
        self.active: Optional[FetchChild] = None
        self.state = TorrentJobState.ADDING
        self.handle = None  # libtorrent torrent_handle while a fetch handle exists
        self.resume_bytes: Optional[bytes] = None
        self.error: Optional[str] = None
        self.generation = 0
        # Stall timer for the active fetch child (engine thread only):
        # monotonic timestamp of the last observed download progress, and the
        # progress snapshot itself (None = no baseline yet). Cleared whenever
        # the child leaves the active slot.
        self.active_since: Optional[float] = None
        self.active_progress: Optional[int] = None


def _session_settings(listen: str, user_agent: str, enable_dht: bool) -> dict:
    """Build session settings for libtorrent 2.x bindings, which expose
    settings as plain dicts (lt.settings_pack no longer exists there)."""
    import libtorrent as lt

    settings = lt.default_settings()
    settings["listen_interfaces"] = listen
    settings["user_agent"] = user_agent
    settings["enable_dht"] = enable_dht
    settings["alert_mask"] = int(
        lt.alert_category.status
        | lt.alert_category.error
        | lt.alert_category.storage
    )
    return settings


class BtManager:
    """Owns the libtorrent session thread, the handle registry, and manifests.

    Importable (and constructible) without libtorrent: without the extra the
    manager reports ``available=False`` with reason ``libtorrent_missing`` and
    never starts a session.
    """

    def __init__(self, config) -> None:
        self._config = config
        self._bt_data_path = os.path.realpath(config.bt_data_path)
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._cmd_queue: "queue.Queue" = queue.Queue()
        self._thread: Optional[threading.Thread] = None
        self._started = False
        self._generation = 0

        # Settings (persisted + env precedence).
        from olah.bt.settings import BtSettings

        self.settings = BtSettings(self._bt_data_path)

        # Handle registry keyed by infohash_v1 (engine thread only).
        self._torrent_jobs: Dict[str, TorrentJob] = {}
        # Per-file interest refcounts (engine thread only).
        self._interest: Dict[str, int] = {}

        # Verified manifest index: dedup_key -> info (request thread safe via _state_lock).
        self._state_lock = threading.Lock()
        self._verified: Dict[str, Dict[str, Any]] = {}
        # Futures awaiting an engine-thread command; drained on disable so a
        # dead session thread can never leave a request handler hanging.
        self._pending_futures: set = set()

        # Availability.
        self._available = False
        self._unavailable_reason: Optional[str] = None

        # Counters.
        self._uploaded_bytes = 0
        self._downloaded_bytes = 0
        # Cached bt-data folder size, refreshed by the session thread (the
        # synchronous walk must never run on the event loop for status()).
        self._bt_data_bytes = 0

        # Worker registry / owner lock.
        self._worker_id = str(uuid.uuid4())
        self._worker_path: Optional[str] = None
        self._owner_fh = None
        self._heartbeat_stop = threading.Event()

        # Bounded I/O executor for hashing/manifest work (never on session thread).
        self._io_executor = concurrent.futures.ThreadPoolExecutor(
            max_workers=2, thread_name_prefix="olah-bt-io"
        )

        # Providers (created in start(); catalog dir under bt_data_path).
        self._providers: Dict[str, Any] = {}
        self._http: Optional[Any] = None
        # Crypto-rejected (provider, infohash, file) tuples, consulted before
        # any fetch/verify work is repeated for the same exact tuple.
        self._exact_negative = NegativeCache()

        # Seeder hook; None until seeding starts.
        self.seeder = None
        # Seed handles (engine thread only): infohash -> handle; totals for
        # ratio math (verified non-pad torrent bytes); baselines persisted by
        # the seeder's state.json.
        self._seed_handles: Dict[str, Any] = {}
        self._seed_totals: Dict[str, int] = {}
        self._seed_baselines: Dict[str, int] = {}
        # API-facing seed snapshot (engine thread writes, status() reads;
        # guarded by _state_lock): infohash -> {infohash, state, files,
        # uploaded_bytes, downloaded_bytes, ratio}.
        self._seed_status: Dict[str, Dict[str, Any]] = {}
        self._last_seed_tick = 0.0

    # ------------------------------------------------------------------ paths

    @property
    def bt_data_path(self) -> str:
        return self._bt_data_path

    @property
    def providers(self) -> Dict[str, Any]:
        """Configured catalog providers (empty until start())."""
        return self._providers

    def torrents_dir(self, infohash: str) -> str:
        return os.path.join(self._bt_data_path, "torrents", infohash)

    def resume_path(self, infohash: str) -> str:
        return os.path.join(self._bt_data_path, "resume", f"{infohash}.resume")

    def verified_manifest_path(self, infohash: str, ctx: BtFileContext) -> str:
        key = bt_verify.safe_file_key(ctx.file_path)
        return os.path.join(bt_verify.manifest_dir(self._bt_data_path, infohash), key)

    def _verified_file_on_disk(self, infohash: str, rel_path: str) -> str:
        return os.path.join(self.torrents_dir(infohash), *rel_path.split("/"))

    # ------------------------------------------------------------ lifecycle

    @staticmethod
    def validate_paths(config) -> None:
        """bt_data_path and repos_path must not be nested either way."""
        repos = os.path.realpath(config.repos_path)
        btd = os.path.realpath(config.bt_data_path)
        if btd == repos:
            raise ValueError("bt-data-path must differ from repos-path")
        if btd.startswith(repos + os.sep) or repos.startswith(btd + os.sep):
            raise ValueError(
                f"bt-data-path ({btd}) and repos_path ({repos}) must not be nested; "
                "cache eviction must never see BT data."
            )

    async def start(self) -> None:
        """Validate env/config, then fully initialize only when BT is enabled.

        Never raises for 'expected' unavailability (missing libtorrent, owner
        lock held, multi-worker): those set available=False with a reason.
        Config errors (nesting, invalid env) DO raise -- the operator must fix
        the config. Default-off: no bt-data dirs, providers, worker
        registry, heartbeat, owner lock, session/listen port/DHT, seeder, and
        no grace sleep; enabling later runs the same path lazily.
        """
        # Env validation first: a typo in USE_BT or BT_SEED_RATIO must fail
        # startup before any directory, worker file, lock or thread exists
        from olah.bt.settings import parse_use_bt_env, validate_startup_env

        validate_startup_env(strict_seed_ratio=True)  # seed ratio enforced
        self.validate_paths(self._config)
        if self._started:
            return
        if not libtorrent_available():
            self._set_unavailable("libtorrent_missing")
            return
        if os.environ.get("OLAH_BT_DISABLED") == "1":
            self._set_unavailable("multi_worker")
            return
        use_bt = parse_use_bt_env(os.environ.get("USE_BT"))
        if use_bt is None:
            use_bt = self.settings.stored().get("use_bt", False)
        if not use_bt:
            # Deliberately idle, not unavailable-by-fault; the dashboard
            # toggle can still enable BT later via _enable_engine().
            self._set_unavailable("disabled")
            return
        await self._initialize_engine()

    async def _initialize_engine(self) -> None:
        """Full BT init: dirs, providers, worker registry, grace, owner lock,
        session thread, seeder. Shared by startup and lazy enable.
        The libtorrent/OLAH_BT_DISABLED gates live in start(); a reason of
        "disabled" implies both already passed there."""
        self._loop = asyncio.get_running_loop()
        os.makedirs(self._bt_data_path, exist_ok=True)
        for sub in ("torrents", "verified", "catalog", "resume", "workers"):
            os.makedirs(os.path.join(self._bt_data_path, sub), exist_ok=True)

        # Catalog providers: built ONCE for the manager's lifetime (the
        # per-call factory previously raised ImportError and was swallowed).
        from olah.bt.catalogs import build_providers

        self._providers = build_providers(self._config, self._bt_data_path)

        # Worker registry: only one fresh worker may run BT.
        self._worker_path = os.path.join(self._bt_data_path, "workers", f"{self._worker_id}.json")
        self._write_worker_file()
        threading.Thread(target=self._heartbeat_loop, daemon=True, name="olah-bt-heartbeat").start()

        # Grace: give other starting workers time to register (direct uvicorn
        # workers all import this module around the same moment).
        grace = max(0, int(getattr(self._config, "bt_worker_grace", 5)))
        if grace:
            await asyncio.sleep(grace)
        if not self._only_fresh_worker():
            self._set_unavailable("multi_worker")
            self._remove_worker_file()
            return

        # Owner lock: two Olah instances sharing one bt-data-path is fatal.
        owner_path = os.path.join(self._bt_data_path, "owner.lock")
        self._owner_fh = open(owner_path, "a+")
        try:
            portalocker.lock(self._owner_fh, portalocker.LOCK_EX | portalocker.LOCK_NB)
        except portalocker.LockException:
            self._owner_fh.close()
            self._owner_fh = None
            self._set_unavailable("owner_lock")
            self._remove_worker_file()
            return

        self._load_verified_index()
        self._thread = threading.Thread(target=self._session_main, daemon=True, name="olah-bt-session")
        self._thread.start()
        self._started = True
        self._set_available()
        # Async HTTP client for catalog providers.
        import httpx

        self._http = httpx.AsyncClient(timeout=30)

        # Seeding scanner: exists only after full engine init.
        try:
            from olah.bt.seeder import Seeder

            self.seeder = Seeder(self)
            await self.seeder.start()
        except Exception:
            logger.exception("BT seeder startup failed")

    async def shutdown(self) -> None:
        """Stop jobs, remove handles, save state, close session, release guards."""
        if self.seeder is not None:
            try:
                await self.seeder.shutdown()
            except Exception:
                logger.exception("BT seeder shutdown failed")
        if self._http is not None:
            try:
                await self._http.aclose()
            except Exception:
                pass
            self._http = None
        if self._thread is not None:
            self._generation += 1
            self._cmd_queue.put(("shutdown", self._generation))
            self._thread.join(timeout=15)
            self._thread = None
        self._io_executor.shutdown(wait=False)
        if self._worker_path is not None:
            self._remove_worker_file()
        if self._owner_fh is not None:
            try:
                portalocker.unlock(self._owner_fh)
            except Exception:
                pass
            self._owner_fh.close()
            self._owner_fh = None
        self._started = False
        self._set_unavailable("shutdown")

    # ------------------------------------------------------- availability

    def _set_unavailable(self, reason: str) -> None:
        with self._state_lock:
            self._available = False
            self._unavailable_reason = reason

    def _set_available(self) -> None:
        with self._state_lock:
            self._available = True
            self._unavailable_reason = None

    def is_available(self) -> bool:
        with self._state_lock:
            return self._available

    def unavailable_reason(self) -> Optional[str]:
        with self._state_lock:
            return self._unavailable_reason

    def _engine_alive(self) -> bool:
        thread = self._thread
        return thread is not None and thread.is_alive()

    def _register_future(self, future: asyncio.Future) -> bool:
        """Track a command future; resolve it at once when no engine thread can
        consume its command (disable/enable toggling must never hang a caller).

        Returns True when the command may be enqueued.
        """
        with self._state_lock:
            self._pending_futures.add(future)
            alive = self._engine_alive()
        if not alive:
            self._resolve_future(future, None)
        return alive

    def _resolve_pending_futures(self) -> None:
        """Resolve everything still awaiting the (now stopped) engine thread."""
        with self._state_lock:
            pending = list(self._pending_futures)
            self._pending_futures.clear()
        for future in pending:
            if not future.done():
                future.set_result(None)

    async def _submit(self, kind: str, generation: int, *payload: Any) -> Any:
        """Enqueue (kind, generation, *payload, future) on the command queue
        and await the future; returns None at once when no engine thread is
        alive to consume the command."""
        future: asyncio.Future = self._loop.create_future()
        if not self._register_future(future):
            # Engine disabled/dead: nothing would consume the command and the
            # awaiting caller would hang forever.
            return None
        self._cmd_queue.put((kind, generation, *payload, future))
        return await future

    # ---------------------------------------------------- worker registry

    def _write_worker_file(self) -> None:
        if self._worker_path is None:
            return
        with open(self._worker_path, "w", encoding="utf-8") as f:
            json.dump({"uuid": self._worker_id, "pid": os.getpid(), "start_time": time.time()}, f)

    def _remove_worker_file(self) -> None:
        if self._worker_path is None:
            return
        try:
            os.remove(self._worker_path)
        except OSError:
            pass

    def _heartbeat_loop(self) -> None:
        while not self._heartbeat_stop.wait(timeout=2.0):
            if self._worker_path is not None:
                try:
                    os.utime(self._worker_path, None)
                except OSError:
                    return

    @staticmethod
    def _fresh_workers(bt_data_path: str, max_age: float = 6.0) -> int:
        workers_dir = os.path.join(bt_data_path, "workers")
        try:
            names = os.listdir(workers_dir)
        except OSError:
            return 0
        now = time.time()
        fresh = 0
        for name in names:
            if not name.endswith(".json"):
                continue
            path = os.path.join(workers_dir, name)
            try:
                if now - os.stat(path).st_mtime <= max_age:
                    fresh += 1
                elif now - os.stat(path).st_mtime > 300:
                    os.remove(path)  # stale
            except OSError:
                continue
        return fresh

    def _only_fresh_worker(self) -> bool:
        return self._fresh_workers(self._bt_data_path) <= 1

    # ---------------------------------------------------- verified index

    def _load_verified_index(self) -> None:
        verified_root = os.path.join(self._bt_data_path, "verified")
        index: Dict[str, Dict[str, Any]] = {}
        try:
            infohashes = os.listdir(verified_root)
        except OSError:
            infohashes = []
        for ih in infohashes:
            ih_dir = os.path.join(verified_root, ih)
            if not os.path.isdir(ih_dir):
                continue
            for name in os.listdir(ih_dir):
                path = os.path.join(ih_dir, name)
                manifest = bt_verify.load_manifest(path)
                if manifest is None:
                    continue
                key = self._dedup_key_from_manifest(manifest)
                if key:
                    index[key] = {
                        "manifest_path": path,
                        "infohash_v1": ih,
                        "manifest": manifest,
                    }
        with self._state_lock:
            self._verified = index

    @staticmethod
    def _dedup_key_from_manifest(manifest: Dict[str, Any]) -> Optional[str]:
        try:
            return "|".join(
                [
                    manifest["repo_type"],
                    manifest["repo_id"],
                    manifest["commit"],
                    manifest["file_path"],
                    manifest["expected_sha256"],
                ]
            )
        except KeyError:
            return None

    def get_verified(self, ctx: BtFileContext) -> Optional[Dict[str, Any]]:
        """Manifest info for ctx, or None. Suspended while any fetch handle
        for its infohash exists; stat must still match."""
        with self._state_lock:
            info = self._verified.get(ctx.dedup_key())
            if info is None:
                return None
            job = self._torrent_jobs.get(info["infohash_v1"])
            if job is not None and job.handle is not None:
                return None  # suspended: fetch handle active
        manifest = info["manifest"]
        file_path = self._verified_file_on_disk(info["infohash_v1"], manifest["validated_relative_path"])
        if not bt_verify.manifest_stat_ok(manifest, file_path):
            return None
        info = dict(info)
        info["file_path_on_disk"] = file_path
        return info

    # -------------------------------------------------------- triggering

    def trigger_acquisition(self, ctx: BtFileContext) -> None:
        """Fire-and-forget background acquisition for an eligible GET.

        Errors are logged; the HTTP response streaming is never affected.
        """
        if self._loop is None or not self._engine_alive():
            return
        asyncio.run_coroutine_threadsafe(self._acquire(ctx), self._loop)

    async def _acquire(self, ctx: BtFileContext) -> None:
        generation = self._generation
        try:
            use_bt, _seed_ratio, _ = self.settings.effective()
        except ValueError as e:
            logger.warning(f"BT settings invalid: {e}")
            return
        if not use_bt or not self.is_available():
            return
        if not self._eligible_size(ctx.file_size):
            return
        # Short-circuit: a valid verified manifest (stat-checked against the
        # BT copy on disk, unaffected by Olah cache eviction) or an in-flight
        # acquisition already covers this file. Re-warming would re-run the
        # catalog lookup, hash-check and full-file SHA-256 for nothing.
        if self.get_verified(ctx) is not None:
            return
        with self._state_lock:
            if self._interest.get(ctx.dedup_key(), 0) > 0:
                return
        await self._enqueue_fetch(ctx, generation)

    def _eligible_size(self, file_size: int) -> bool:
        max_size = self._config.bt_max_size
        return file_size >= 0 and (max_size is None or file_size <= max_size)

    async def _enqueue_fetch(self, ctx: BtFileContext, generation: int) -> None:
        assert self._loop is not None and self._http is not None
        providers = self._providers
        listing: Optional[TorrentListing] = None
        torrent_bytes: Optional[bytes] = None
        source_names = [s.strip() for s in self._config.bt_sources.split(",") if s.strip()]
        for name in source_names:
            provider = providers.get(name)
            if provider is None:
                continue
            try:
                listing = await provider.resolve(self._http, ctx)
            except Exception:
                logger.exception(f"BT provider {name} resolve failed")
                listing = None
            if listing is None:
                continue
            # Crypto-rejected tuples stay negative-cached for the TTL; skip
            # before any fetch/verify work is repeated for the same tuple.
            if await self._exact_negative.get(
                NegativeCache.key(listing.source, listing.infohash_v1, ctx)
            ):
                listing = None
                continue
            torrent_bytes = await provider.fetch_torrent_bytes(self._http, listing)
            if torrent_bytes is None:
                listing = None
                continue
            break
        if listing is None or torrent_bytes is None:
            return
        # Torrent-level pre-verification (uses libtorrent; must not run on the
        # request loop for large payloads, but torrent files are <=32MiB and
        # parsing is fast; still, run it in the executor).
        try:
            prepared = await self._loop.run_in_executor(
                self._io_executor,
                self._prepare_torrent,
                listing,
                torrent_bytes,
                ctx,
            )
        except Exception as e:
            logger.warning(f"BT torrent rejected for {ctx.repo_id}:{ctx.file_path}: {e}")
            await self._negative_cache_exact(listing, ctx)
            return
        if prepared is None:
            return
        infohash_v1, file_index, target_full_rel = prepared
        await self._submit("enqueue", generation, infohash_v1, listing, torrent_bytes, ctx, file_index, target_full_rel)

    async def _negative_cache_exact(self, listing: TorrentListing, ctx: BtFileContext) -> None:
        # Exact (provider, infohash, file identity) tuple; long/permanent.
        await self._exact_negative.set(
            NegativeCache.key(listing.source, listing.infohash_v1, ctx),
            ttl=float(self._config.bt_negative_ttl),
        )

    def _prepare_torrent(self, listing: TorrentListing, torrent_bytes: bytes, ctx: Optional[BtFileContext]) -> Optional[Tuple[str, int, Optional[str]]]:
        """Parse + validate torrent bytes before libtorrent ever adds them.

        Returns (infohash_v1, target_file_index, target_torrent_rel_path) or
        None to skip silently. The third element is the DISK-relative path
        libtorrent writes under save_path ("<info.name>/<file>" for multi-file
        torrents, the bare file name for single-file ones); None when ctx is
        None (seeding scan: no single target). Raises on hard rejection
        (negative-cache the exact tuple).
        """
        import libtorrent as lt

        ti = lt.torrent_info(bytes(torrent_bytes))
        # libtorrent 2.x: info_hash() on a hybrid v1+v2 torrent is v2-derived;
        # the v1 infohash (what listings are keyed by) is info_hashes().v1.
        sha = str(ti.info_hashes().v1).lower()
        if listing.infohash_v1 and sha.lower() != listing.infohash_v1.lower():
            raise ValueError(f"infohash mismatch: listing {listing.infohash_v1} vs torrent {sha}")
        fs = ti.files()
        entries = bt_verify.file_entries(fs)
        save_path = self.torrents_dir(sha.lower())
        validated = bt_verify.validate_torrent_entries(entries, save_path)
        target_index = -1
        target_full_rel: Optional[str] = None
        if ctx is None:
            # Seeding scan: no single target file; validation of every path
            # (above) is the gate.
            return sha.lower(), -1, None
        # Confirm the target file inside the torrent: path + size (+ sha when
        # the listing provides one for it). Entries are disk-relative (root
        # name prefixed for multi-file torrents); match HF-relative.
        root_name = str(ti.name())
        for i, (rel_path, _size, flags) in enumerate(entries):
            if bt_verify.is_pad_entry(rel_path, flags):
                continue
            v = validated.pop(0)
            if bt_verify.hf_relative_path(v, root_name) != ctx.file_path:
                continue
            if fs.file_size(i) != ctx.file_size:
                raise ValueError(
                    f"torrent size mismatch for {ctx.file_path}: {fs.file_size(i)} vs {ctx.file_size}"
                )
            for f in listing.files:
                if f.path == ctx.file_path and f.sha256 and f.sha256.lower() != ctx.expected_sha256:
                    raise ValueError(f"listing sha mismatch for {ctx.file_path}")
            target_index = i
            target_full_rel = v
            break
        if target_index < 0:
            raise ValueError(f"target file {ctx.file_path} not in torrent")
        return sha.lower(), target_index, target_full_rel

    # -------------------------------------------------- request-path API

    async def read_verified_block(
        self, ctx: BtFileContext, block_index: int, block_start: int, block_end: int
    ) -> Optional[bytes]:
        """Read a verified BT file's block slice, digest-checked, threadpool.

        Returns None on ANY problem (the caller falls back to HTTP). Never
        raises. Called under the per-block .dl.lock before HTTP.
        """
        info = self.get_verified(ctx)
        if info is None:
            return None
        manifest = info["manifest"]
        if block_index >= len(manifest.get("block_digests", [])):
            return None
        expected = manifest["block_digests"][block_index]
        file_path = info["file_path_on_disk"]
        loop = asyncio.get_running_loop()
        try:
            data = await loop.run_in_executor(
                self._io_executor,
                self._read_block_from_file,
                file_path,
                block_start,
                block_end,
                expected,
            )
        except Exception:
            return None
        return data

    @staticmethod
    def _read_block_from_file(file_path: str, start: int, end: int, expected_digest: str) -> bytes:
        import hashlib

        h = hashlib.sha256()
        out = bytearray()
        with open(file_path, "rb") as f:
            f.seek(start)
            remaining = end - start
            while remaining > 0:
                chunk = f.read(min(1024 * 1024, remaining))
                if not chunk:
                    raise OSError("short read")
                remaining -= len(chunk)
                h.update(chunk)
                out += chunk
        if h.hexdigest() != expected_digest:
            raise ValueError("block digest mismatch")
        return bytes(out)

    def notify_cache_complete(self, ctx: BtFileContext) -> None:
        """Olah cache fully covers the file: cancel any BT child (dedup bandwidth)."""
        if not self._engine_alive():
            return
        self._cmd_queue.put(("cache_complete", self._generation, ctx.dedup_key()))

    def is_fetching(self, ctx: BtFileContext) -> bool:
        with self._state_lock:
            return ctx.dedup_key() in self._interest

    def infohash_has_live_state(self, infohash: str) -> bool:
        """True when fetch/seed/verified state exists for the infohash.

        Seeder cleanup guard: torrent data shared with an active fetch
        job, a queued/active child, a seed handle, or a verified manifest must
        never be torn down. Engine-thread dicts are read under _state_lock,
        same as status()/get_verified().
        """
        with self._state_lock:
            job = self._torrent_jobs.get(infohash)
            if job is not None and (job.handle is not None or job.children or job.active is not None):
                return True
            if infohash in self._seed_handles:
                return True
            return any(v.get("infohash_v1") == infohash for v in self._verified.values())

    # ------------------------------------------------------------- status

    def status(self) -> Dict[str, Any]:
        # Pure in-memory snapshot: job states are normalized to the API-facing
        # names, seed snapshots are maintained by the session thread,
        # and bt_data_bytes is the session-thread-cached size, so a status read
        # never walks the filesystem (never blocks the loop).
        with self._state_lock:
            jobs = []
            for job in self._torrent_jobs.values():
                files = []
                child = job.active
                if child is not None:
                    files.append(child.ctx.file_path)
                for c in list(job.children):
                    files.append(c.ctx.file_path)
                jobs.append(
                    {
                        "infohash": job.infohash_v1,
                        "state": _API_JOB_STATES.get(job.state, job.state),
                        "files": files,
                    }
                )
            jobs.extend(dict(entry) for entry in self._seed_status.values())
            snapshot = {
                "uploaded_bytes": self._uploaded_bytes,
                "downloaded_bytes": self._downloaded_bytes,
                "bt_data_bytes": self._bt_data_bytes,
                "jobs": jobs,
            }
        # Seeder visibility: materializing entries and seed origins.
        # The seeder's dicts are event-loop-owned; read-only snapshot here.
        if self.seeder is not None:
            for entry in self.seeder.status_entries():
                if all(j["infohash"] != entry["infohash"] for j in jobs):
                    jobs.append(entry)
            for entry in jobs:
                if "origin" not in entry:
                    origin = self.seeder.seed_origin(entry["infohash"])
                    if origin:
                        entry["origin"] = origin
        # Count after the seeder merge so materializing entries are included.
        snapshot["torrents_active"] = len(jobs)
        return snapshot

    def _refresh_bt_data_bytes(self) -> None:
        """Folder walk on the session thread only (5s cadence, _session_main)."""
        try:
            size = self._bt_data_size()
        except Exception:
            logger.exception("BT data size refresh failed")
            return
        with self._state_lock:
            self._bt_data_bytes = size

    def _bt_data_size(self) -> int:
        from olah.utils.disk_utils import get_folder_size

        return get_folder_size(self._bt_data_path)

    def api_status(self) -> Dict[str, Any]:
        """Full GET /api/settings/bt payload shape (settings + status)."""
        stored = self.settings.stored()
        use_bt, seed_ratio, overrides = self.settings.effective()
        return {
            "stored": stored,
            "effective": {"use_bt": use_bt, "seed_ratio": seed_ratio},
            "env_overrides": overrides,
            "available": self.is_available(),
            "unavailable_reason": self.unavailable_reason(),
            "writable": bool(getattr(self._config, "bt_settings_writable", True)),
            "valid_seed_ratios": [0, 1, 2, 5, 10, -1],
            "status": self.status(),
        }

    async def apply_settings(self, use_bt: Optional[bool], seed_ratio: Optional[int]) -> Dict[str, Any]:
        """Persist + apply; env-locked fields are rejected by the route."""
        if use_bt is not None:
            self.settings.set(use_bt=use_bt)
        if seed_ratio is not None:
            self.settings.set(seed_ratio=seed_ratio)
        self.settings.save()
        if use_bt is False:
            await self._disable_engine()
        elif use_bt is True:
            await self._enable_engine()
        if self.seeder is not None:
            await self.seeder.on_settings_changed()
        return self.api_status()

    async def _disable_engine(self) -> None:
        """Toggle-off: stop the session thread cleanly, report disabled.

        Policy: abort queued/active jobs, remove handles, stop seed
        handles. Worker registration and the owner lock are KEPT so enable
        does not race a fresh worker/lock acquisition; a stale-generation
        bump discards in-flight verification results. All pending command
        futures are resolved so no request handler hangs on a dead thread.
        """
        self._generation += 1
        thread = self._thread
        if thread is not None:
            if thread.is_alive():
                await self._submit("disable", self._generation)
            thread.join(timeout=15)
            self._thread = None
        self._set_unavailable("disabled")
        self._resolve_pending_futures()

    async def _enable_engine(self) -> None:
        """Toggle-on: recreate the session thread after a disable, or
        lazily run the full init path when startup stayed idle."""
        if self._engine_alive():
            return
        # multi_worker / owner_lock / libtorrent_missing / shutdown are not
        # recoverable by toggling; only a clean disable (or the default-off
        # idle state) leaves the engine startable.
        if self.unavailable_reason() not in (None, "disabled"):
            return
        if not self._started:
            # Default-off idle: dirs, providers, worker registry, grace,
            # owner lock, session thread and seeder are created only now.
            await self._initialize_engine()
            return
        self._thread = threading.Thread(target=self._session_main, daemon=True, name="olah-bt-session")
        self._thread.start()
        self._set_available()

    # ================================================================ session thread

    def _session_main(self) -> None:
        import libtorrent as lt

        settings = _session_settings(
            listen=f"0.0.0.0:{int(self._config.bt_listen_port)}",
            user_agent=f"olah/{_olah_version()}",
            enable_dht=bool(self._config.bt_dht),
        )
        session = lt.session(settings)

        last_multi_check = 0.0
        last_size_check = 0.0
        while True:
            # Commands first (non-blocking).
            while True:
                try:
                    cmd = self._cmd_queue.get_nowait()
                except queue.Empty:
                    break
                try:
                    if not self._handle_command(session, lt, cmd):
                        return
                except Exception:
                    logger.exception("BT engine command failed")
            # Alerts (poll up to 1s).
            alert = session.wait_for_alert(1000)
            if alert is not None:
                for a in session.pop_alerts():
                    self._handle_alert(session, lt, a)
            self._fetch_timeout_tick(session)
            self._wake_deferred_children()
            now = time.monotonic()
            if now - last_size_check > 5.0:
                last_size_check = now
                self._refresh_bt_data_bytes()
            if now - self._last_seed_tick > 5.0:
                self._last_seed_tick = now
                try:
                    self._seed_tick(session)
                except Exception:
                    logger.exception("BT seed tick failed")
            if now - last_multi_check > 5.0:
                last_multi_check = now
                if not self._only_fresh_worker():
                    logger.warning("BT: another worker appeared; stopping BT in this process.")
                    self._teardown_session(session)
                    self._loop.call_soon_threadsafe(self._set_unavailable, "multi_worker")
                    return

    def _handle_command(self, session, lt, cmd) -> bool:
        """Returns False when the thread should exit."""
        kind = cmd[0]
        if kind == "shutdown":
            self._teardown_session(session)
            return False
        if kind == "disable":
            self._teardown_session(session)
            self._resolve_future(cmd[2], None)
            return False
        if kind == "enqueue":
            _, generation, infohash, listing, torrent_bytes, ctx, file_index, target_full_rel, future = cmd
            if generation != self._generation:
                self._resolve_future(future, None)
                return True
            try:
                self._start_child(session, lt, infohash, listing, torrent_bytes, ctx, file_index, target_full_rel, generation)
                self._resolve_future(future, None)
            except Exception as e:
                logger.exception("BT failed to start child")
                self._resolve_future(future, e)
            return True
        if kind == "cache_complete":
            _, generation, dedup_key = cmd
            self._cancel_child_by_key(session, dedup_key, generation)
            return True
        if kind == "activate_next":
            with self._state_lock:
                job = self._torrent_jobs.get(cmd[1])
                idle = job is not None and job.active is None
                queued = job is not None and bool(job.children)
            if job is not None and idle and queued:
                self._activate_next_child(session, lt, job)
            elif job is not None and idle and not queued:
                self._retire_job(job)
            return True
        if kind == "sha_mismatch":
            _, infohash, child, message = cmd
            with self._state_lock:
                job = self._torrent_jobs.get(infohash)
            if job is not None:
                self._handle_sha_mismatch(job, child, message)
            return True
        if kind == "child_done":
            _, infohash, child = cmd
            with self._state_lock:
                job = self._torrent_jobs.get(infohash)
            if job is not None:
                self._finish_child(job, child, ok=True)
            return True
        if kind == "child_failed":
            # Transient failure (e.g. manifest write): the file data is
            # SHA-verified, so keep it on disk. No delete, no negative cache;
            # the fetch can be retried later.
            _, infohash, child, message = cmd
            with self._state_lock:
                job = self._torrent_jobs.get(infohash)
            if job is not None:
                logger.warning(f"BT child failed (transient) {child.ctx.file_path}: {message}")
                self._finish_child(job, child, ok=False)
                if not job.children and job.active is None:
                    self._retire_job(job)
            return True
        if kind == "add_seed":
            _, generation, infohash, torrent_bytes, future = cmd
            if generation != self._generation:
                self._resolve_future(future, None)
                return True
            try:
                baseline = self._start_seed(session, lt, infohash, torrent_bytes)
                self._resolve_future(future, baseline)
            except Exception as e:
                logger.exception("BT failed to start seed handle")
                self._resolve_future(future, e)
            return True
        if kind == "remove_seed":
            _, generation, infohash, cleanup, future = cmd
            removed = self._remove_seed_handle(session, infohash, cleanup)
            self._resolve_future(future, removed)
            return True
        return True

    # ------------------------------------------------------ seed handles
    # Seed handles are strictly separate from fetch handles: one exists only
    # after every fetch child for the infohash is drained and its fetch handle
    # definitively removed, and every non-pad file is verified on disk.

    def _start_seed(self, session, lt, infohash: str, torrent_bytes: bytes) -> Optional[int]:
        with self._state_lock:
            if infohash in self._seed_handles:
                return None  # already seeding
            # Drain rule: no fetch handle / queued / active children for this infohash.
            job = self._torrent_jobs.get(infohash)
            if job is not None and (job.handle is not None or job.children or job.active is not None):
                blocked = True
            else:
                blocked = False
        if blocked:
            logger.info(f"BT seeding: fetch work pending for {infohash}; seed handle blocked")
            return None
        save_path = self.torrents_dir(infohash)
        if not os.path.isdir(save_path):
            return None  # nothing materialized to seed
        atp = lt.add_torrent_params()
        # Restore fastresume when present (restores all_time_upload baseline).
        resume_path = self.resume_path(infohash)
        if os.path.exists(resume_path):
            try:
                with open(resume_path, "rb") as f:
                    atp = lt.read_resume_data(f.read())
            except Exception:
                logger.warning("BT seeding: resume data unusable; fresh seed add")
                atp = lt.add_torrent_params()
        atp.ti = lt.torrent_info(bytes(torrent_bytes))
        atp.save_path = save_path
        # seed_mode flag goes on the add_torrent_params BEFORE add: all files
        # are complete and verified, libtorrent need not re-check pieces.
        atp.flags |= lt.torrent_flags.seed_mode
        atp.flags |= lt.torrent_flags.paused
        atp.flags &= ~lt.torrent_flags.auto_managed
        handle = session.add_torrent(atp)
        # Total non-pad bytes for ratio math + file paths for status().
        total = 0
        files: List[str] = []
        try:
            fs = handle.torrent_file().files()
            for rel_path, size, flags in bt_verify.file_entries(fs):
                if not bt_verify.is_pad_entry(rel_path, flags):
                    total += size
                    files.append(rel_path)
        except Exception:
            total = 0
            files = []
        handle.resume()
        # all_time_upload is cumulative for the handle's lifetime; with
        # restored resume data it carries the pre-restart count, so the
        # baseline taken right after add is restart-consistent.
        baseline = 0
        try:
            baseline = int(handle.status().all_time_upload)
        except Exception:
            pass
        with self._state_lock:
            self._seed_handles[infohash] = handle
            self._seed_totals[infohash] = total
            self._seed_baselines[infohash] = baseline
            self._seed_status[infohash] = {
                "infohash": infohash,
                "state": "seeding",
                "files": files,
                "uploaded_bytes": 0,
                "downloaded_bytes": 0,
                "ratio": 0.0,
            }
        return baseline

    def _remove_seed_handle(self, session, infohash: str, cleanup: bool) -> bool:
        with self._state_lock:
            handle = self._seed_handles.pop(infohash, None)
            if handle is None:
                return False
            self._seed_totals.pop(infohash, None)
            self._seed_baselines.pop(infohash, None)
            self._seed_status.pop(infohash, None)
        try:
            session.remove_torrent(handle)
        except Exception:
            pass
        if cleanup:
            import shutil

            shutil.rmtree(self.torrents_dir(infohash), ignore_errors=True)
            shutil.rmtree(
                bt_verify.manifest_dir(self._bt_data_path, infohash), ignore_errors=True
            )
            try:
                os.remove(self.resume_path(infohash))
            except OSError:
                pass
            # Drop verified index entries pointing at the deleted data/manifests
            # (cleanup=False keeps them for resume/serving).
            with self._state_lock:
                stale = [
                    key
                    for key, entry in self._verified.items()
                    if entry.get("infohash_v1") == infohash
                ]
                for key in stale:
                    self._verified.pop(key, None)
        return True

    def _wake_deferred_children(self) -> None:
        """Wake fetch children deferred behind a seed handle that is gone.

        Runs each session-loop pass (~1s). Children still behind a live seed
        handle stay deferred; once the handle is removed the sweep re-checks
        every pass, so a missed/racing removal alert cannot leave a job
        queued forever.
        """
        with self._state_lock:
            due = [
                job.infohash_v1
                for job in self._torrent_jobs.values()
                if job.active is None
                and job.children
                and job.infohash_v1 not in self._seed_handles
            ]
        for infohash in due:
            self._cmd_queue.put(("activate_next", infohash))

    def _seed_tick(self, session) -> None:
        """~5s monitor: ratio targets, toggle-off, manual/ratio stops."""
        with self._state_lock:
            pairs = list(self._seed_handles.items())
        if not pairs:
            return
        try:
            use_bt, seed_ratio, _ = self.settings.effective()
        except ValueError:
            return
        if not use_bt or seed_ratio == 0:
            for infohash, _handle in pairs:
                if self._remove_seed_handle(session, infohash, cleanup=False):
                    self._loop.call_soon_threadsafe(self._on_seed_stopped, infohash)
            return
        cleanup = bool(getattr(self._config, "bt_seed_cleanup", True))
        for infohash, handle in pairs:
            with self._state_lock:
                total = self._seed_totals.get(infohash, 0)
                baseline = self._seed_baselines.get(infohash, 0)
            if total <= 0:
                continue
            try:
                st = handle.status()
                uploaded = int(st.all_time_upload)
                downloaded = int(getattr(st, "all_time_download", 0))
            except Exception:
                continue
            ratio = (uploaded - baseline) / total
            with self._state_lock:
                entry = self._seed_status.get(infohash)
                if entry is not None:
                    entry["uploaded_bytes"] = uploaded - baseline
                    entry["downloaded_bytes"] = downloaded
                    entry["ratio"] = ratio
            if seed_ratio != -1 and ratio >= seed_ratio:
                logger.info(f"BT seeding: {infohash} reached ratio {ratio:.2f}; stopping")
                if self._remove_seed_handle(session, infohash, cleanup):
                    self._loop.call_soon_threadsafe(self._on_seed_stopped, infohash)

    def _on_seed_stopped(self, infohash: str) -> None:
        if self.seeder is not None:
            try:
                self.seeder.forget(infohash)
            except Exception:
                logger.exception("BT seeder state update failed")

    async def add_seed_torrent(self, infohash: str, torrent_bytes: bytes) -> Optional[int]:
        """Add a separate seed handle; returns its upload baseline, or None."""
        if self._loop is None:
            return None
        result = await self._submit("add_seed", self._generation, infohash, torrent_bytes)
        if isinstance(result, Exception):
            logger.warning(f"BT seeding add failed: {result}")
            return None
        return result

    async def remove_seed_torrent(self, infohash: str, cleanup: bool) -> bool:
        if self._loop is None:
            return False
        return bool(await self._submit("remove_seed", self._generation, infohash, cleanup))

    def _resolve_future(self, future: Optional[asyncio.Future], result: Any) -> None:
        if future is None:
            return
        with self._state_lock:
            self._pending_futures.discard(future)
        if future.done():
            return
        loop = future.get_loop()
        if isinstance(result, Exception):
            loop.call_soon_threadsafe(future.set_exception, result)
        else:
            loop.call_soon_threadsafe(future.set_result, result)

    def _teardown_session(self, session) -> None:
        # Snapshot under the lock; remove_torrent runs outside it.
        with self._state_lock:
            handles = [job.handle for job in self._torrent_jobs.values() if job.handle is not None]
        for handle in handles:
            try:
                session.remove_torrent(handle)
            except Exception:
                pass
        with self._state_lock:
            self._torrent_jobs.clear()
            self._interest.clear()
            # Seed handles die with the session; forget them so a later enable
            # re-scans and re-seeds from scratch instead of seeing stale handles.
            seed_stopped = list(self._seed_handles)
            self._seed_handles.clear()
            self._seed_totals.clear()
            self._seed_baselines.clear()
            self._seed_status.clear()
        for infohash in seed_stopped:
            if self._loop is not None:
                self._loop.call_soon_threadsafe(self._on_seed_stopped, infohash)
        try:
            session.pause()
        except Exception:
            pass
        # libtorrent 2.x has no session.abort(); the session is destroyed when
        # the thread drops its last reference after the command loop exits.

    # ------------------------------------------------------- child engine

    def _start_child(self, session, lt, infohash: str, listing: TorrentListing, torrent_bytes: bytes, ctx: BtFileContext, file_index: int, target_full_rel: Optional[str], generation: int) -> None:
        key = ctx.dedup_key()
        # One locked section for the registry/children/interest mutation: the
        # dedup check must not race a concurrent enqueue, and readers
        # (status/is_fetching) must never see a half-built child.
        with self._state_lock:
            job = self._torrent_jobs.get(infohash)
            if job is None:
                job = TorrentJob(infohash, listing, torrent_bytes)
                job.generation = generation
                self._torrent_jobs[infohash] = job
            # Collapse duplicate acquisitions: the same file already active or
            # queued for this infohash must not get a second child (it would
            # re-run the hash-check and full-file SHA-256), nor a second
            # interest refcount that would never be released.
            if (job.active is not None and job.active.ctx.dedup_key() == key) or any(
                c.ctx.dedup_key() == key for c in job.children
            ):
                return
            child = FetchChild(ctx, listing, torrent_bytes, generation)
            child.file_index = file_index
            child.torrent_rel_path = target_full_rel
            job.children.append(child)
            self._interest[key] = self._interest.get(key, 0) + 1
            idle = job.active is None
        if idle:
            self._activate_next_child(session, lt, job)

    def _activate_next_child(self, session, lt, job: TorrentJob) -> None:
        with self._state_lock:
            if not job.children:
                self._torrent_jobs.pop(job.infohash_v1, None)
                return
            # One libtorrent handle per infohash: a live seed handle owns the
            # slot. A queued fetch outranks seeding: evict the
            # seed handle instead of deferring forever behind an unstoppable
            # ratio=-1 Forever seed. cleanup=False keeps data and resume file;
            # the normal seed scan/rehydration re-adds it when allowed.
            stop_seed = job.infohash_v1 in self._seed_handles
            child = job.children.popleft()
            job.active = child
        if stop_seed:
            # Same thread as add_seed/_seed_tick: the pop under the lock is
            # synchronous, so the slot is free before add_torrent below.
            self._remove_seed_handle(session, job.infohash_v1, cleanup=False)
            if self._loop is not None:
                self._loop.call_soon_threadsafe(self._on_seed_stopped, job.infohash_v1)
        save_path = self.torrents_dir(job.infohash_v1)
        os.makedirs(save_path, exist_ok=True)
        try:
            atp = lt.add_torrent_params()
            atp.ti = lt.torrent_info(bytes(job.torrent_bytes))
            atp.save_path = save_path
            # Fetch handle: never seed_mode; paused + non-auto-managed so we can
            # set priorities before any piece is written.
            atp.flags |= lt.torrent_flags.paused
            atp.flags &= ~lt.torrent_flags.auto_managed
            if job.resume_bytes is not None:
                try:
                    atp = lt.read_resume_data(bytes(job.resume_bytes))
                    atp.ti = lt.torrent_info(bytes(job.torrent_bytes))
                    atp.save_path = save_path
                    atp.flags |= lt.torrent_flags.paused
                    atp.flags &= ~lt.torrent_flags.auto_managed
                except Exception:
                    logger.warning("BT resume data unusable; fresh add")
            handle = session.add_torrent(atp)
        except Exception as e:
            # A failed add must never leave the child marked active with no
            # handle (wedged job, siblings blocked forever): fail it like a
            # torrent error, which releases interest and schedules the next
            # child. Retrievable by a later GET (no negative cache here).
            logger.warning(f"BT fetch add failed for {job.infohash_v1}: {e}")
            self._fail_child(session, job, child)
            return
        # Force ALL priorities zero, enable only the active file, then resume.
        num_files = atp.ti.files().num_files() if atp.ti is not None else 0
        try:
            num_files = handle.torrent_file().files().num_files()
        except Exception:
            pass
        for i in range(num_files):
            handle.file_priority(i, 0)
        handle.file_priority(child.file_index, 4)
        handle.resume()
        with self._state_lock:
            job.handle = handle
            job.state = TorrentJobState.FETCHING
            # Stall timer starts now; the first tick records the progress baseline.
            job.active_since = time.monotonic()
            job.active_progress = None

    def _handle_alert(self, session, lt, alert) -> None:
        try:
            if isinstance(alert, lt.torrent_finished_alert):
                self._on_torrent_finished(alert.handle)
            elif isinstance(alert, lt.cache_flushed_alert):
                self._on_cache_flushed(alert.handle)
            elif isinstance(alert, lt.save_resume_data_alert):
                self._on_resume_data(session, lt, alert.handle, alert.params)
            elif isinstance(alert, lt.torrent_removed_alert):
                self._on_torrent_removed(alert.handle)
            elif isinstance(alert, lt.torrent_error_alert):
                self._on_torrent_error(session, alert.handle, str(alert.message()))
            else:
                # Track counters opportunistically from stats alerts' payloads.
                self._poll_counters(session)
        except Exception:
            logger.exception("BT alert handling failed")

    @staticmethod
    def _job_key_from_handle(handle) -> Optional[str]:
        # Alerts carry fresh wrapper objects each time, so handle identity (is)
        # never matches a stored handle; jobs are keyed by lowercase v1 infohash.
        if handle is None:
            return None
        try:
            # libtorrent 2.x: info_hash() is v2-derived on hybrid torrents;
            # jobs are keyed by the v1 infohash, which is info_hashes().v1.
            return str(handle.info_hashes().v1).lower()
        except Exception:
            return None

    def _find_job_by_handle(self, handle) -> Optional[TorrentJob]:
        key = self._job_key_from_handle(handle)
        if key is None:
            return None
        with self._state_lock:
            return self._torrent_jobs.get(key)

    def _on_torrent_finished(self, handle) -> None:
        job = self._find_job_by_handle(handle)
        if job is None:
            return
        with self._state_lock:
            if job.active is None or job.state != TorrentJobState.FETCHING:
                return
        # Target file pieces complete: clear priorities, pause, flush cache.
        try:
            fs = handle.torrent_file().files()
            for i in range(fs.num_files()):
                handle.file_priority(i, 0)
        except Exception:
            pass
        handle.pause()
        with self._state_lock:
            job.state = TorrentJobState.FLUSHING
        handle.flush_cache()

    def _on_cache_flushed(self, handle) -> None:
        job = self._find_job_by_handle(handle)
        if job is None:
            return
        with self._state_lock:
            if job.state != TorrentJobState.FLUSHING:
                return
            job.state = TorrentJobState.SAVING_RESUME
        handle.save_resume_data()

    def _on_resume_data(self, session, lt, handle, params) -> None:
        job = self._find_job_by_handle(handle)
        if job is None:
            return
        with self._state_lock:
            if job.state != TorrentJobState.SAVING_RESUME:
                return
        # libtorrent 2.x: write_resume_data_buf returns bencoded bytes; the
        # entry-returning write_resume_data raises under bytes() and must be
        # serialized with lt.bencode.
        to_bytes = getattr(lt, "write_resume_data_buf", None)
        if to_bytes is not None:
            resume_bytes = bytes(to_bytes(params))
        else:
            resume_bytes = lt.bencode(lt.write_resume_data(params))
        with self._state_lock:
            job.resume_bytes = resume_bytes
        try:
            os.makedirs(os.path.dirname(self.resume_path(job.infohash_v1)), exist_ok=True)
            tmp = self.resume_path(job.infohash_v1) + f".tmp.{os.getpid()}"
            with open(tmp, "wb") as f:
                f.write(resume_bytes)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, self.resume_path(job.infohash_v1))
        except OSError:
            logger.warning("BT: persisting resume data failed")
        # Remove the fetch handle completely WITHOUT deleting files; hashing
        # starts only after the handle is gone.
        with self._state_lock:
            job.state = TorrentJobState.REMOVING
        session.remove_torrent(handle)
        with self._state_lock:
            job.handle = None
        self._finalize_child(job)

    def _on_torrent_removed(self, handle) -> None:
        job = self._find_job_by_handle(handle)
        if job is not None:
            with self._state_lock:
                if job.state == TorrentJobState.REMOVING:
                    job.handle = None

    def _on_torrent_error(self, session, handle, message: str) -> None:
        job = self._find_job_by_handle(handle)
        if job is None:
            return
        logger.warning(f"BT torrent {job.infohash_v1} error: {message}")
        with self._state_lock:
            child = job.active
            job.error = message
        if child is not None:
            self._fail_child(session, job, child)

    def _fail_child(self, session, job: TorrentJob, child: FetchChild) -> None:
        """Engine-thread failure: drop the handle like cancel, fail the child.

        No negative cache: torrent errors (tracker/unreachable peer) are
        transient, unlike SHA mismatches.
        """
        with self._state_lock:
            handle = job.handle
        if handle is not None:
            try:
                session.remove_torrent(handle)
            except Exception:
                pass
        with self._state_lock:
            job.handle = None
            job.state = TorrentJobState.REMOVING
        self._finish_child(job, child, ok=False)

    def _fetch_timeout_tick(self, session) -> None:
        """Fail active fetch children stalled past bt_fetch_timeout seconds.

        A dead swarm would otherwise keep the child active forever: sibling
        children never progress and the interest refcount leaks. Download
        progress resets the window, so slow-but-alive swarms are never cut
        off. Runs each session-loop pass (~1s), never blocking. Failure is
        transient: _fail_child removes the handle (files kept), releases the
        interest refcount and schedules the next child; no negative cache.
        """
        timeout = int(getattr(self._config, "bt_fetch_timeout", 300))
        if timeout <= 0:
            return
        now = time.monotonic()
        with self._state_lock:
            jobs = list(self._torrent_jobs.values())
        for job in jobs:
            with self._state_lock:
                child = job.active
                handle = job.handle
                eligible = (
                    child is not None
                    and job.state == TorrentJobState.FETCHING
                    and handle is not None
                )
            if not eligible:
                continue
            try:
                progress = int(handle.status().total_payload_download)
            except Exception:
                continue  # status unreadable this pass; retry next tick
            with self._state_lock:
                if job.active_progress is None or progress > job.active_progress:
                    job.active_progress = progress
                    job.active_since = now
                    stalled = False
                else:
                    stalled = now - job.active_since > timeout
            if stalled:
                logger.warning(
                    f"BT fetch stalled for {job.infohash_v1}:{child.ctx.file_path}: "
                    f"no download progress for {timeout}s; failing child (transient)"
                )
                self._fail_child(session, job, child)

    def _hash_child_file(self, job: TorrentJob, child: FetchChild) -> Dict[str, Any]:
        """Hash the downloaded file from the exact disk path libtorrent wrote.

        ``child.torrent_rel_path`` is the DISK-relative path under the torrent
        dir ("<info.name>/<file>" for multi-file torrents, bare file name for
        single-file ones); ctx.file_path is only the HF-relative name and must
        never be used for disk lookups.
        """
        rel_disk = child.torrent_rel_path or child.ctx.file_path
        file_path = self._verified_file_on_disk(job.infohash_v1, rel_disk)
        block_size = int(getattr(self._config, "cache_block_size", 0) or 64 * 1024 * 1024)
        manifest = bt_verify.build_manifest(
            repo_type=child.ctx.repo_type,
            repo_id=child.ctx.repo_id,
            commit=child.ctx.commit,
            file_path=child.ctx.file_path,
            expected_sha256=child.ctx.expected_sha256,
            infohash_v1=job.infohash_v1,
            torrent_file_index=child.file_index,
            validated_relative_path=rel_disk,
            file_path_on_disk=file_path,
            file_size=child.ctx.file_size,
            block_size=block_size,
        )
        # Write the manifest here on the I/O executor so the event loop never
        # blocks on it; _child_verified_ok only indexes what is already on disk.
        try:
            bt_verify.write_manifest_atomic(
                self.verified_manifest_path(job.infohash_v1, child.ctx), manifest
            )
        except OSError as e:
            # Distinguishable so a failed write is not treated as a SHA mismatch
            # (the data is verified; it must not be deleted or negative-cached).
            raise bt_verify.ManifestWriteError(str(e)) from e
        return manifest

    def _finalize_child(self, job: TorrentJob) -> None:
        """Handle gone: verify the child's file on the I/O executor."""
        with self._state_lock:
            child = job.active
            if child is None:
                return
            job.state = TorrentJobState.VERIFYING
        generation = child.generation

        future = self._io_executor.submit(self._hash_child_file, job, child)
        future.add_done_callback(lambda f: self._on_child_verified(job, child, f, generation))

    def _on_child_verified(self, job: TorrentJob, child: FetchChild, future, generation: int) -> None:
        # Stale generation: discard (shutdown or settings flip happened).
        if generation != self._generation:
            return
        try:
            manifest = future.result()
        except bt_verify.ManifestWriteError as e:
            # Transient: data is SHA-verified, only the manifest write failed.
            # Keep the data; no delete, no negative cache (engine thread).
            self._cmd_queue.put(("child_failed", job.infohash_v1, child, str(e)))
            return
        except Exception as e:
            self._loop.call_soon_threadsafe(self._fail_child_checked, job, child, str(e))
            return
        self._loop.call_soon_threadsafe(self._child_verified_ok, job, child, manifest)

    def _fail_child_checked(self, job: TorrentJob, child: FetchChild, message: str) -> None:
        # Runs on event loop; push deletion + negative cache back to engine thread.
        if self._thread is not None:
            self._cmd_queue.put(("sha_mismatch", job.infohash_v1, child, message))

    def _child_verified_ok(self, job: TorrentJob, child: FetchChild, manifest: Dict[str, Any]) -> None:
        if self._thread is None:
            return
        # Manifest was already written on the I/O executor by _hash_child_file;
        # only index it and resume verified serving now that the handle is gone.
        path = self.verified_manifest_path(job.infohash_v1, child.ctx)
        child.manifest = manifest
        with self._state_lock:
            self._verified[child.ctx.dedup_key()] = {
                "manifest_path": path,
                "infohash_v1": job.infohash_v1,
                "manifest": manifest,
            }
        self._cmd_queue.put(("child_done", job.infohash_v1, child))

    def _handle_sha_mismatch(self, job: TorrentJob, child: FetchChild, message: str) -> None:
        """Crypto mismatch: delete offending data, permanent negative cache."""
        logger.warning(f"BT SHA mismatch {child.ctx.file_path}: {message}")
        try:
            file_path = self._verified_file_on_disk(
                job.infohash_v1, child.torrent_rel_path or child.ctx.file_path
            )
            os.remove(file_path)
        except OSError:
            pass
        try:
            os.remove(self.verified_manifest_path(job.infohash_v1, child.ctx))
        except OSError:
            pass
        with self._state_lock:
            self._verified.pop(child.ctx.dedup_key(), None)
        self._loop.call_soon_threadsafe(
            asyncio.create_task,
            self._negative_cache_exact(job.listing, child.ctx),
        ) if self._loop else None
        self._finish_child(job, child, ok=False)
        # Prune the offending file's now-empty dirs; remove the whole torrent
        # data dir only when no verified sibling or fetch state remains.
        self._prune_empty_dirs(job.infohash_v1, child.torrent_rel_path or child.ctx.file_path)
        if not self.infohash_has_live_state(job.infohash_v1):
            try:
                import shutil

                shutil.rmtree(self.torrents_dir(job.infohash_v1), ignore_errors=True)
            except Exception:
                pass
            self._retire_job(job)

    def _prune_empty_dirs(self, infohash: str, rel_path: str) -> None:
        """Remove dirs left empty by a deleted file, deepest first."""
        base = os.path.realpath(self.torrents_dir(infohash))
        d = os.path.dirname(os.path.join(base, *rel_path.split("/")))
        while d.startswith(base + os.sep):
            try:
                os.rmdir(d)
            except OSError:
                break
            d = os.path.dirname(d)

    def _finish_child(self, job: TorrentJob, child: FetchChild, ok: bool) -> None:
        key = child.ctx.dedup_key()
        with self._state_lock:
            count = self._interest.get(key, 0) - 1
            if count <= 0:
                self._interest.pop(key, None)
            else:
                self._interest[key] = count
            job.active = None
            job.active_since = None
            job.active_progress = None
            if job.children:
                # FIFO: the next file child activates on the engine thread, where
                # the libtorrent session lives.
                job.state = TorrentJobState.ADDING
                wake = True
            else:
                job.state = TorrentJobState.DONE if ok else TorrentJobState.FAILED
                wake = False
                # Last child finished and nothing else owns the job (no live
                # handle, so no flush/resume/remove is in flight): retire it
                # here — no activate_next fires for an empty job.
                if job.handle is None:
                    self._torrent_jobs.pop(job.infohash_v1, None)
        if wake:
            self._cmd_queue.put(("activate_next", job.infohash_v1))

    def _cancel_child_by_key(self, session, dedup_key: str, generation: int) -> None:
        with self._state_lock:
            jobs = list(self._torrent_jobs.values())
        for job in jobs:
            with self._state_lock:
                child = job.active
                active_match = (
                    child is not None
                    and child.ctx.dedup_key() == dedup_key
                    and child.generation == generation
                )
                if active_match:
                    handle = job.handle
                else:
                    handle = None
                    queued = None
                    for candidate in list(job.children):
                        if candidate.ctx.dedup_key() == dedup_key:
                            queued = candidate
                            break
            if active_match:
                if handle is not None:
                    try:
                        session.remove_torrent(handle)
                    except Exception:
                        pass
                with self._state_lock:
                    job.handle = None
                self._finish_child(job, child, ok=False)
                return
            if queued is not None:
                with self._state_lock:
                    job.children.remove(queued)
                    self._interest.pop(dedup_key, None)
                return

    def _retire_job(self, job: TorrentJob) -> None:
        with self._state_lock:
            self._torrent_jobs.pop(job.infohash_v1, None)

    def _poll_counters(self, session) -> None:
        try:
            stats = session.status()
            uploaded = int(stats.total_payload_upload)
            downloaded = int(stats.total_payload_download)
        except Exception:
            return
        with self._state_lock:
            self._uploaded_bytes = uploaded
            self._downloaded_bytes = downloaded


def _olah_version() -> str:
    try:
        from olah import __version__  # type: ignore
    except Exception:
        try:
            from importlib.metadata import version

            __version__ = version("olah")
        except Exception:
            __version__ = "0.0.0"
    return str(__version__)
