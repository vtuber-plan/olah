# coding=utf-8
# Copyright 2024 XiaHan
#
# Use of this source code is governed by an MIT-style
# license that can be found in the LICENSE file or at
# https://opensource.org/licenses/MIT.

"""Seeding: scan for complete torrents and seed them back at a ratio.

Complete-torrent-only rule (v1): a listing qualifies only if EVERY non-pad
file is present and complete — either in the Olah block cache (HF-origin) or
as a verified BT copy (swarm-origin). Partial torrents are never seeded.
Pre-existing files are only trusted when verified: a fresh verified
manifest for the exact infohash/path, or an exact-size + SHA-256 match
against a trusted digest; otherwise the torrent is skipped and the
pre-existing data is preserved untouched.

Materialization streams the real cache bytes (final-block padding trimmed)
through SHA-256 into the BT dir, so a seeded torrent always matches the
listing's published digests; any mismatch deletes the staging file and skips
the torrent. Verification is mandatory: a cache entry is only
seedable when a trusted 64-hex digest exists (the LFS oid from meta.bin,
HTTP quotes stripped, or the listing's file sha256) and the streamed bytes
match it; otherwise the torrent is skipped.

Seed handles are strictly separate from fetch handles: the engine adds one
only after every fetch child for the infohash is drained and its fetch handle
removed, with the seed_mode flag set on the add_torrent_params.
"""

import asyncio
import hashlib
import json
import os
import re
import threading
from typing import Any, Dict, List, Optional, Tuple

from fastapi.concurrency import run_in_threadpool

from olah.bt import verify as bt_verify
from olah.bt.models import BtFileContext, TorrentListing, is_sha256_hex
from olah.cache.olah_cache import OlahCache
from olah.utils.logging import build_logger

logger = build_logger("olah", "olah.log", logger_dir=os.environ.get("OLAH_LOG_PATH", "./logs"))

RESOLVE_SENTINEL = re.compile(r"^([0-9a-f]{40})$")
# v2 adds the listing identity (source/torrent_url/repo identity) per entry so
# a restarted process can rehydrate seed handles without the catalog scan.
SEED_STATE_VERSION = 2
_LOADABLE_STATE_VERSIONS = (1, 2)


class Seeder:
    """Runs the periodic seeding scan; owns seed-state persistence."""

    def __init__(self, manager) -> None:
        self._manager = manager
        self._config = manager._config
        self._task: Optional[asyncio.Task] = None
        self._stopped = False
        # infohash -> {"origin": "swarm"|"hf", "upload_at_seed_start": int,
        #              "source", "torrent_url", "repo_type", "repo_id", "revision"}
        self._state: Dict[str, Dict[str, Any]] = {}
        # Infohashes with a live seed handle this run (seeded or rehydrated);
        # state entries without it are stale/unrestored and must not block
        # scanning.
        self._active_seeds: set = set()
        # In-progress seed materializations (event loop mutates; guarded so
        # status() can snapshot from any thread): infohash -> {"origin", "files"}.
        self._materializing: Dict[str, Dict[str, Any]] = {}
        self._mat_lock = threading.Lock()
        self._load_state()

    # ------------------------------------------------------------- state

    @property
    def state_path(self) -> str:
        return os.path.join(self._manager.bt_data_path, "state.json")

    def _load_state(self) -> None:
        try:
            with open(self.state_path, "r", encoding="utf-8") as f:
                data = json.load(f)
        except (OSError, json.JSONDecodeError):
            return
        if isinstance(data, dict) and data.get("version") in _LOADABLE_STATE_VERSIONS:
            seeds = data.get("seeds")
            if isinstance(seeds, dict):
                self._state = seeds

    def _save_state(self) -> None:
        payload = {"version": SEED_STATE_VERSION, "seeds": self._state}
        tmp = f"{self.state_path}.tmp.{os.getpid()}"
        try:
            os.makedirs(os.path.dirname(self.state_path), exist_ok=True)
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(payload, f, indent=2)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, self.state_path)
        except OSError:
            logger.warning("BT seeder: persisting state.json failed")

    # ------------------------------------------------------------- status

    def status_entries(self) -> List[Dict[str, Any]]:
        """In-memory snapshot of in-progress seed materializations.

        Read from any thread (BtManager.status()); no filesystem access.
        """
        with self._mat_lock:
            items = [(ih, dict(entry)) for ih, entry in self._materializing.items()]
        return [
            {
                "infohash": ih,
                "state": "materializing_seed",
                "files": list(entry.get("files") or []),
                "origin": entry.get("origin"),
            }
            for ih, entry in items
        ]

    def seed_origin(self, infohash: str) -> Optional[str]:
        """Seed origin ('hf'/'swarm') from persisted state, if known."""
        entry = self._state.get(infohash)
        return entry.get("origin") if entry else None

    # ---------------------------------------------------------- lifecycle

    async def start(self) -> None:
        self._stopped = False
        interval = max(30, int(self._config.bt_seed_scan_interval))

        async def loop():
            while not self._stopped:
                try:
                    await self.scan()
                except asyncio.CancelledError:
                    raise
                except Exception:
                    logger.exception("BT seeding scan failed")
                try:
                    await asyncio.sleep(interval)
                except asyncio.CancelledError:
                    raise

        self._task = asyncio.create_task(loop())

    async def shutdown(self) -> None:
        self._stopped = True
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except (asyncio.CancelledError, Exception):
                pass
            self._task = None
        # Toggle-off/manual-stop semantics: stop all seeds immediately.
        await self.stop_all_seeds(cleanup=False)

    async def on_settings_changed(self) -> None:
        """use_bt=false or ratio 0 stops all seeds immediately."""
        try:
            use_bt, seed_ratio, _ = self._manager.settings.effective()
        except ValueError:
            return
        if not use_bt or seed_ratio == 0:
            await self.stop_all_seeds(cleanup=False)

    # ------------------------------------------------------------ scan

    async def scan(self) -> None:
        use_bt, seed_ratio, _ = self._manager.settings.effective()
        if not use_bt or seed_ratio == 0 or not self._manager.is_available():
            await self.stop_all_seeds(cleanup=False)
            return
        if is_offline_from_app(self._manager):
            await self.stop_all_seeds(cleanup=False)
            return

        # Rehydrate persisted seed handles first, before the cache walk
        # (whose candidates may no longer exist); only runs when seeding is
        # enabled/available/online.
        await self._rehydrate_state()

        grouped = await self._collect_candidates()
        if grouped:
            await self._seed_candidates(grouped)

        # Swarm-origin candidates — verified manifests under the BT dir
        # (bt_data_path/verified/<infohash_v1>/). Seeded from the BT data dir
        # via the same complete-torrent-only rule; nothing is materialized.
        swarm_grouped, swarm_infohashes = await self._collect_swarm_candidates()
        if swarm_grouped:
            await self._seed_candidates(
                swarm_grouped, origin="swarm", prefer_infohashes=swarm_infohashes
            )

    async def _run_io(self, fn, *args):
        """Run blocking seeder filesystem work off the event loop.

        Prefers the manager's bounded I/O executor; falls back to FastAPI's
        bounded threadpool (fakes/tests without the engine).
        """
        executor = getattr(self._manager, "_io_executor", None)
        if executor is not None:
            return await asyncio.get_running_loop().run_in_executor(executor, fn, *args)
        return await run_in_threadpool(fn, *args)

    async def _collect_candidates(self) -> Dict[Tuple[str, str, str], List[BtFileContext]]:
        return await self._run_io(self._collect_candidates_sync)

    def _collect_candidates_sync(self) -> Dict[Tuple[str, str, str], List[BtFileContext]]:
        """Complete Olah-cache entries grouped by (repo_type, repo_id, commit)."""
        repos_path = self._config.repos_path
        grouped: Dict[Tuple[str, str, str], List[BtFileContext]] = {}
        files_root = os.path.join(repos_path, "files")
        if not os.path.isdir(files_root):
            return grouped
        # Walk files/{repo_type}/{org_repo}/resolve/<40hex>/... dirs containing meta.bin.
        # v1 explicitly excludes repos_path/lfs/... and Xet caches: only the
        # canonical resolve layout is scanned.
        for repo_type in ("models", "datasets", "spaces"):
            type_root = os.path.join(files_root, repo_type)
            if not os.path.isdir(type_root):
                continue
            for dirpath, _dirs, filenames in os.walk(type_root):
                if "meta.bin" not in filenames:
                    continue
                rel = os.path.relpath(dirpath, type_root)
                parts = [p for p in rel.split(os.sep) if p]
                # .../<org_repo>/resolve/<commit>/<file_path>
                if "resolve" not in parts:
                    continue
                resolve_idx = parts.index("resolve")
                if resolve_idx + 1 >= len(parts):
                    continue
                commit = parts[resolve_idx + 1]
                if not RESOLVE_SENTINEL.match(commit):
                    continue
                org_repo_parts = parts[:resolve_idx]
                if len(org_repo_parts) == 1:
                    repo_id = org_repo_parts[0]  # canonical single-segment repo
                elif len(org_repo_parts) == 2:
                    repo_id = f"{org_repo_parts[0]}/{org_repo_parts[1]}"
                else:
                    continue
                file_path = "/".join(parts[resolve_idx + 2:])
                if not file_path:
                    continue
                cache_dir = dirpath
                file_size, fully_cached = _cache_complete(cache_dir)
                if file_size is None or not fully_cached:
                    continue
                key = (repo_type, repo_id, commit)
                grouped.setdefault(key, []).append(
                    BtFileContext(
                        repo_type=repo_type,
                        org=(repo_id.split("/", 1)[0] if "/" in repo_id else None),
                        repo=(repo_id.split("/", 1)[1] if "/" in repo_id else repo_id),
                        commit=commit,
                        file_path=file_path,
                        file_size=file_size,
                        expected_sha256=_cache_sha256_from_meta(cache_dir),
                    )
                )
        return grouped

    async def _collect_swarm_candidates(
        self,
    ) -> Tuple[Dict[Tuple[str, str, str], List[BtFileContext]], Dict[Tuple[str, str, str], set]]:
        return await self._run_io(self._collect_swarm_candidates_sync)

    def _collect_swarm_candidates_sync(
        self,
    ) -> Tuple[Dict[Tuple[str, str, str], List[BtFileContext]], Dict[Tuple[str, str, str], set]]:
        """Swarm-origin groups from verified manifests under the BT dir.

        Walks bt_data_path/verified/<infohash_v1>/*.json and groups the
        manifests by their recorded (repo_type, repo_id, commit). Returns the
        grouped contexts plus, per group, the infohash_v1 values the data was
        verified under (used to prefer matching catalog listings). The contexts
        are never materialized from the cache: seeding these candidates goes
        through the pre-existing-verified path against the BT data dir.
        """
        grouped: Dict[Tuple[str, str, str], List[BtFileContext]] = {}
        infohashes: Dict[Tuple[str, str, str], set] = {}
        verified_root = os.path.join(self._manager.bt_data_path, "verified")
        try:
            ih_names = os.listdir(verified_root)
        except OSError:
            return grouped, infohashes
        for ih in ih_names:
            if not RESOLVE_SENTINEL.match(ih):
                continue
            ih_dir = os.path.join(verified_root, ih)
            if not os.path.isdir(ih_dir):
                continue
            try:
                names = os.listdir(ih_dir)
            except OSError:
                continue
            for name in names:
                if not name.endswith(".json"):
                    continue
                manifest = bt_verify.load_manifest(os.path.join(ih_dir, name))
                if manifest is None:
                    continue
                repo_type = manifest.get("repo_type")
                repo_id = manifest.get("repo_id")
                commit = manifest.get("commit")
                file_path = manifest.get("file_path")
                size = manifest.get("file_size")
                if (
                    repo_type not in ("models", "datasets", "spaces")
                    or not isinstance(repo_id, str)
                    or not repo_id
                    or not isinstance(commit, str)
                    or not RESOLVE_SENTINEL.match(commit)
                    or not isinstance(file_path, str)
                    or not file_path
                    or not isinstance(size, int)
                    or isinstance(size, bool)
                    or size < 0
                ):
                    continue
                expected = _trusted_sha256(manifest.get("expected_sha256"))
                if not expected:
                    continue
                key = (repo_type, repo_id, commit)
                infohashes.setdefault(key, set()).add(ih)
                grouped.setdefault(key, []).append(
                    BtFileContext(
                        repo_type=repo_type,
                        org=(repo_id.split("/", 1)[0] if "/" in repo_id else None),
                        repo=(repo_id.split("/", 1)[1] if "/" in repo_id else repo_id),
                        commit=commit,
                        file_path=file_path,
                        file_size=size,
                        expected_sha256=expected,
                    )
                )
        return grouped, infohashes

    # ------------------------------------------------------- rehydration

    async def _rehydrate_state(self) -> None:
        """Re-add seed handles for persisted entries after a restart.

        Each unrestored entry is re-evaluated against disk: when the torrent
        can be re-fetched via its persisted identity and every non-pad file
        is still present with the exact size, the seed handle is re-added and
        the baseline refreshed from the engine (restored resume data keeps
        the upload counter restart-consistent, so the stored pre-restart
        baseline is superseded, not reused). Otherwise the stale entry is
        cleared so normal scanning can re-materialize/re-seed. Only runs
        when seeding is enabled/available/online (scan() gates this call).
        """
        pending = [ih for ih in self._state if ih not in self._active_seeds]
        if not pending:
            return
        providers = getattr(self._manager, "providers", None) or {}
        import httpx

        async with httpx.AsyncClient(timeout=30) as client:
            for infohash in pending:
                if self._stopped:
                    return
                entry = self._state.get(infohash)
                if entry is None:
                    continue
                try:
                    outcome = await self._rehydrate_one(infohash, entry, providers, client)
                except Exception:
                    logger.exception(f"BT seeding: rehydrating {infohash} failed")
                    outcome = "stale"
                if outcome == "stale":
                    self._state.pop(infohash, None)
                    self._active_seeds.discard(infohash)
                    self._save_state()
                # "keep": engine down / fetch work pending / already seeding;
                # leave the entry for a later scan.

    async def _rehydrate_one(self, infohash: str, entry: Dict[str, Any], providers, client) -> str:
        """One persisted entry: 'seeded', 'keep' (retry later) or 'stale' (clear)."""
        source = entry.get("source")
        torrent_url = entry.get("torrent_url")
        provider = providers.get(source) if isinstance(source, str) else None
        if provider is None or not isinstance(torrent_url, str) or not torrent_url:
            # v1-era entry: no persisted identity to rehydrate from; the scan
            # path re-seeds it when its cache candidate reappears.
            return "stale"
        listing = TorrentListing(
            source=source,
            repo_type=entry.get("repo_type") or "models",
            repo_id=entry.get("repo_id") or "",
            revision=entry.get("revision") or "",
            infohash_v1=infohash,
            torrent_url=torrent_url,
        )
        torrent_bytes = await provider.fetch_torrent_bytes(client, listing)
        if torrent_bytes is None:
            return "stale"
        engine = self._manager
        try:
            prepared = await self._run_io(engine._prepare_torrent, listing, torrent_bytes, None)
        except Exception:
            return "stale"
        if prepared is None or prepared[0] != infohash:
            return "stale"
        ti_paths = await self._run_io(self._torrent_paths, engine, torrent_bytes)
        if ti_paths is None:
            return "stale"
        entries, save_path, _root = ti_paths
        if not await self._run_io(self._files_intact, entries, save_path):
            return "stale"
        baseline = await engine.add_seed_torrent(infohash, torrent_bytes)
        if not self._finish_seed_add(infohash, entry, baseline):
            return "keep"
        logger.info(f"BT seeding: restored seed handle {infohash} ({entry.get('origin')}-origin)")
        return "seeded"

    def _finish_seed_add(self, infohash: str, entry: Dict[str, Any], baseline) -> bool:
        """Stamp the fresh baseline, activate the seed, persist state."""
        if baseline is None:
            return False
        # The engine's post-add value is the correct monitoring baseline:
        # restored resume data carries the pre-restart upload count; without
        # it the counter restarts at 0 (a stored larger one goes negative).
        self._state[infohash] = dict(entry, upload_at_seed_start=baseline)
        self._active_seeds.add(infohash)
        self._save_state()
        return True

    def _files_intact(self, entries, save_path: str) -> bool:
        """Every non-pad torrent entry present on disk with the exact size."""
        for rel_path, size, flags in entries:
            if bt_verify.is_pad_entry(rel_path, flags):
                continue
            path = os.path.join(save_path, *rel_path.split("/"))
            if not os.path.exists(path) or os.path.getsize(path) != size:
                return False
        return True

    async def _seed_candidates(
        self,
        grouped: Dict[Tuple[str, str, str], List[BtFileContext]],
        origin: Optional[str] = None,
        prefer_infohashes: Optional[Dict[Tuple[str, str, str], set]] = None,
    ) -> None:
        import httpx

        source_names = [s.strip() for s in self._config.bt_sources.split(",") if s.strip()]
        # Providers are built once in BtManager.start(); never per scan.
        providers = self._manager.providers
        async with httpx.AsyncClient(timeout=30) as client:
            for (repo_type, repo_id, commit), ctxs in grouped.items():
                if self._stopped:
                    return
                # Disk budget before materializing anything new.
                if not await self._budget_ok():
                    logger.info("BT seeding: disk budget exceeded; skipping candidates")
                    return
                listings: List[TorrentListing] = []
                for name in source_names:
                    provider = providers.get(name)
                    if provider is None:
                        continue
                    try:
                        listings = await provider.resolve_repo(client, repo_type, repo_id, commit)
                    except Exception:
                        logger.exception(f"BT provider {name} resolve_repo failed")
                        listings = []
                    if listings:
                        break
                prefer = (prefer_infohashes or {}).get((repo_type, repo_id, commit))
                if prefer:
                    # Prefer listings whose torrent matches the verified data's
                    # infohash; stable sort keeps provider order otherwise.
                    listings = sorted(listings, key=lambda l: l.infohash_v1 not in prefer)
                for listing in listings:
                    if self._stopped:
                        return
                    if listing.infohash_v1 in self._active_seeds:
                        continue  # actively seeding this run
                    try:
                        torrent_bytes = await _provider_torrent_bytes(providers, source_names, client, listing)
                    except Exception:
                        logger.exception("BT seeding torrent fetch failed")
                        continue
                    if torrent_bytes is None:
                        continue
                    if await self._maybe_seed(listing, torrent_bytes, ctxs, origin=origin):
                        break

    async def _maybe_seed(
        self,
        listing: TorrentListing,
        torrent_bytes: bytes,
        ctxs: List[BtFileContext],
        origin: Optional[str] = None,
    ) -> bool:
        """Complete-torrent-only: every non-pad file present+complete+sha-verified.

        Returns True when a seed handle was added.
        """
        engine = self._manager
        prepared = await self._run_io(engine._prepare_torrent, listing, torrent_bytes, None)
        if prepared is None:
            return False
        infohash_v1, _target_index, _target_full_rel = prepared
        ti_paths = await self._run_io(self._torrent_paths, engine, torrent_bytes)
        if ti_paths is None:
            return False
        entries, save_path, root_name = ti_paths
        # Swarm-origin: never materialize from the cache; every file
        # must already be present and verified in the BT dir.
        cache_by_path: Dict[str, BtFileContext] = (
            {} if origin == "swarm" else {c.file_path: c for c in ctxs}
        )
        origin_name = origin or ("hf" if cache_by_path else "swarm")
        # Expose in-progress materialization to status() via a
        # thread-safe snapshot; popped whatever the attempt outcome is.
        with self._mat_lock:
            self._materializing[infohash_v1] = {"origin": origin_name, "files": []}
        try:
            return await self._materialize_and_add(
                infohash_v1,
                listing,
                torrent_bytes,
                entries,
                save_path,
                root_name,
                cache_by_path,
                origin_name,
            )
        finally:
            with self._mat_lock:
                self._materializing.pop(infohash_v1, None)

    async def _materialize_and_add(
        self,
        infohash_v1: str,
        listing: TorrentListing,
        torrent_bytes: bytes,
        entries,
        save_path: str,
        root_name: str,
        cache_by_path: Dict[str, BtFileContext],
        origin_name: str,
    ) -> bool:
        """Per-file verify/materialize, then add the separate seed handle."""
        engine = self._manager
        ok = True
        # Final files this attempt created (not short-circuited pre-existing
        # copies). On failure only these may be removed — never the whole dir.
        created: List[str] = []
        for index, (rel_path, size, flags) in enumerate(entries):
            if bt_verify.is_pad_entry(rel_path, flags):
                continue
            # Entries are disk-relative (root-name prefixed for multi-file
            # torrents); the cache is keyed HF-relative.
            ctx = cache_by_path.get(bt_verify.hf_relative_path(rel_path, root_name))
            if ctx is not None:
                # Resolve a trusted digest — the cache's LFS oid first
                # (HTTP quotes stripped), else the listing's file sha256.
                # With neither, the file is refused (never seeded unverified).
                expected = _trusted_sha256(ctx.expected_sha256)
                if not expected:
                    hf_rel = bt_verify.hf_relative_path(rel_path, root_name)
                    expected = next(
                        (
                            tf.sha256
                            for tf in listing.files
                            if tf.path == hf_rel and is_sha256_hex(tf.sha256)
                        ),
                        "",
                    )
                # HF-origin: materialize into the BT dir with streaming SHA verify.
                # rel_path is the full disk-relative path libtorrent writes.
                final_path = os.path.join(save_path, *rel_path.split("/"))
                pre_existed = await self._run_io(_stat_sync, final_path, size)
                if not await self._materialize_from_cache(ctx, infohash_v1, rel_path, size, expected):
                    ok = False
                    break
                if not pre_existed:
                    created.append(final_path)
            else:
                # Bare existence is not trust — the engine keeps partial
                # files on disk after stalled/failed/cancelled fetches, so a
                # file that merely exists may be a corrupt partial. Require a
                # fresh verified manifest for this exact path, or an explicit
                # exact-size + streaming SHA-256 check against a trusted
                # digest; otherwise skip the torrent (data preserved).
                file_path = os.path.join(save_path, *rel_path.split("/"))
                hf_rel = bt_verify.hf_relative_path(rel_path, root_name)
                listing_sha = next(
                    (tf.sha256 or "" for tf in listing.files if tf.path == hf_rel),
                    "",
                )
                if not await self._run_io(
                    self._preexisting_verified_sync,
                    infohash_v1,
                    rel_path,
                    file_path,
                    size,
                    listing_sha,
                ):
                    ok = False
                    break
            with self._mat_lock:
                entry = self._materializing.get(infohash_v1)
                if entry is not None:
                    entry["files"].append(rel_path)
        if not ok:
            await self._cleanup_failed_attempt(save_path, infohash_v1, created)
            return False

        # All files verified/materialized: separate seed handle, seed_mode flag
        # set by the engine only now (all fetch children drained/removed is
        # enforced by the engine command handler).
        baseline = await engine.add_seed_torrent(infohash_v1, torrent_bytes)
        state_entry = {
            "origin": origin_name,
            # Listing identity for post-restart rehydration.
            "source": listing.source,
            "torrent_url": listing.torrent_url,
            "repo_type": listing.repo_type,
            "repo_id": listing.repo_id,
            "revision": listing.revision,
        }
        if not self._finish_seed_add(infohash_v1, state_entry, baseline):
            # Already seeding / fetch work pending / engine down: the data may
            # be shared with live state, so preserve it.
            await self._cleanup_failed_attempt(save_path, infohash_v1, created)
            return False
        logger.info(f"BT seeding: now seeding {infohash_v1} ({self._state[infohash_v1]['origin']}-origin)")
        return True

    def _torrent_paths(self, engine, torrent_bytes: bytes):
        """Parse torrent entries + save_path + root name.

        Blocking libtorrent work: callers dispatch this via _run_io so it
        never runs on the event loop. Tests patch this method with a sync
        callable returning (entries, save_path, root_name); entries are
        disk-relative paths (root-name prefixed for multi-file torrents).
        """
        try:
            import libtorrent as lt

            ti = lt.torrent_info(bytes(torrent_bytes))
            entries = bt_verify.file_entries(ti.files())
            root_name = str(ti.name())
            # libtorrent 2.x: info_hash() is v2-derived on hybrid torrents;
            # seed dirs are keyed by the v1 infohash, which is info_hashes().v1.
            return entries, engine.torrents_dir(str(ti.info_hashes().v1).lower()), root_name
        except Exception as e:
            logger.warning(f"BT seeding: torrent parse failed: {e}")
            return None

    async def _materialize_from_cache(
        self, ctx: BtFileContext, infohash_v1: str, rel_path: str, size: int, expected_sha: str = ""
    ) -> bool:
        return await self._run_io(
            self._materialize_from_cache_sync, ctx, infohash_v1, rel_path, size, expected_sha
        )

    def _materialize_from_cache_sync(
        self, ctx: BtFileContext, infohash_v1: str, rel_path: str, size: int, expected_sha: str = ""
    ) -> bool:
        """Stream real cache bytes (padding trimmed) -> SHA256 -> staging file.

        Verification is mandatory. `expected_sha` (defaulting to the
        ctx digest) must be a trusted 64-hex digest; without one nothing is
        materialized and the torrent is skipped.
        """
        save_path = self._manager.torrents_dir(infohash_v1)
        final_path = os.path.join(save_path, *rel_path.split("/"))
        expected = _trusted_sha256(expected_sha if expected_sha else ctx.expected_sha256)
        if not expected:
            logger.warning(f"BT seeding: no trusted SHA-256 for {rel_path}; refusing to materialize")
            return False
        if os.path.exists(final_path) and os.path.getsize(final_path) == size:
            # A prior run may have written
            # unverified bytes here: verify before trusting, and on mismatch
            # re-materialize verified cache bytes over it.
            try:
                if _file_sha256_matches(final_path, expected):
                    return True  # already materialized and verified
            except OSError:
                logger.exception(f"BT seeding: reading existing {rel_path} failed; re-materializing")
            else:
                logger.warning(f"BT seeding: existing {rel_path} failed SHA check; re-materializing")
        cache_dir = os.path.join(
            self._config.repos_path,
            "files",
            ctx.repo_type,
            ctx.repo_id,
            "resolve",
            ctx.commit,
            ctx.file_path,
        )
        os.makedirs(os.path.dirname(final_path), exist_ok=True)
        tmp_path = f"{final_path}.staging.{os.getpid()}"
        sha = hashlib.sha256()
        try:
            with open(tmp_path, "wb") as out:
                if size == 0:
                    sha.update(b"")  # zero-byte: complete with empty payload
                else:
                    cache = OlahCache(cache_dir, file_size=size)
                    try:
                        for chunk in _iter_stream_sync(cache):
                            sha.update(chunk)
                            out.write(chunk)
                    finally:
                        cache.close()
                out.flush()
                os.fsync(out.fileno())
        except Exception:
            logger.exception(f"BT seeding: materializing {rel_path} failed")
            try:
                os.remove(tmp_path)
            except OSError:
                pass
            return False
        if sha.hexdigest() != expected:
            logger.warning(f"BT seeding: SHA mismatch for {rel_path}; discarding staging copy")
            try:
                os.remove(tmp_path)
            except OSError:
                pass
            return False
        os.replace(tmp_path, final_path)
        return True

    def _preexisting_verified_sync(
        self, infohash_v1: str, rel_path: str, file_path: str, size: int, listing_sha: str
    ) -> bool:
        """A pre-existing (non-cache) file is trusted only when verified.

        Either a fresh verified manifest for this exact infohash/path
        (stat-checked), or an explicit exact-size + streaming SHA-256 match
        against a trusted digest (the listing's file sha256, else the
        manifest's recorded one). Zero-byte files are verified too (sha256 of
        b""). Never deletes anything: a failed check just skips the torrent.
        """
        manifest = bt_verify.load_manifest(
            os.path.join(
                bt_verify.manifest_dir(self._manager.bt_data_path, infohash_v1),
                bt_verify.safe_file_key(rel_path),
            )
        )
        manifest_sha = _trusted_sha256(manifest.get("expected_sha256")) if manifest else ""
        if (
            manifest is not None
            and manifest.get("file_size") == size
            and manifest_sha
            and bt_verify.manifest_stat_ok(manifest, file_path)
        ):
            return True
        expected = _trusted_sha256(listing_sha) or manifest_sha
        if not expected:
            return False
        try:
            if os.stat(file_path).st_size != size:
                return False
        except OSError:
            return False
        try:
            return _file_sha256_matches(file_path, expected)
        except OSError:
            logger.exception(f"BT seeding: hashing pre-existing {rel_path} failed")
            return False

    # ------------------------------------------------------- budget/cleanup

    async def _cleanup_failed_attempt(self, save_path: str, infohash_v1: str, created: List[str]) -> None:
        """Never rmtree the torrent dir; live engine state owns shared data.

        When a fetch job/child, seed handle, or verified manifest exists for
        the infohash (the engine may have deferred the seed for exactly that
        reason), everything is preserved. Otherwise only files this attempt
        created are removed, along with dirs they left empty on their path.
        """
        check = getattr(self._manager, "infohash_has_live_state", None)
        if check is not None and check(infohash_v1):
            logger.info(f"BT seeding: preserving data for {infohash_v1}; live engine state")
            return
        await self._run_io(self._cleanup_failed_attempt_sync, save_path, created)

    def _cleanup_failed_attempt_sync(self, save_path: str, created: List[str]) -> None:
        for path in created:
            try:
                os.remove(path)
            except OSError:
                pass
            d = os.path.dirname(path)
            while d == save_path or d.startswith(save_path + os.sep):
                try:
                    os.rmdir(d)  # succeeds only when empty
                except OSError:
                    break
                d = os.path.dirname(d)

    async def _budget_ok(self) -> bool:
        max_size = self._config.bt_max_size
        if max_size is None:
            return True
        from olah.utils.disk_utils import get_folder_size

        current = await self._run_io(get_folder_size, self._manager.bt_data_path)
        if current < max_size:
            return True
        # Evict stopped/oldest non-active seeds first (never active ones).
        for infohash in list(self._state.keys()):
            if await self._manager.remove_seed_torrent(infohash, cleanup=True):
                self._state.pop(infohash, None)
                self._active_seeds.discard(infohash)
                self._save_state()
                current = await self._run_io(get_folder_size, self._manager.bt_data_path)
                if current < max_size:
                    return True
        return False

    async def stop_all_seeds(self, cleanup: bool) -> None:
        for infohash in list(self._state.keys()):
            if await self._manager.remove_seed_torrent(infohash, cleanup=cleanup):
                self._state.pop(infohash, None)
                self._active_seeds.discard(infohash)
        self._save_state()

    def forget(self, infohash: str) -> None:
        """Drop state for a seed the engine stopped (ratio/toggle/manual)."""
        self._state.pop(infohash, None)
        self._active_seeds.discard(infohash)
        self._save_state()


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------

def is_offline_from_app(manager) -> bool:
    # The manager has no request context; offline mode is config-level here.
    return bool(getattr(manager._config, "offline", False))


async def _provider_torrent_bytes(providers, source_names, client, listing) -> Optional[bytes]:
    """Torrent bytes from the first configured provider that has one."""
    for name in source_names:
        provider = providers.get(name)
        if provider is None:
            continue
        try:
            return await provider.fetch_torrent_bytes(client, listing)
        except Exception:
            logger.exception(f"BT provider {name} fetch_torrent_bytes failed")
    return None


def _cache_complete(cache_dir: str) -> Tuple[Optional[int], bool]:
    """(file_size, fully_cached) for a meta.bin entry; disk-authoritative."""
    try:
        cache = OlahCache(cache_dir)
    except Exception:
        return None, False
    try:
        size = cache._get_file_size()
        n = cache._get_block_number()
        if size == 0:
            # Zero-byte cache with valid metadata counts complete.
            return 0, True
        if n == 0:
            return None, False
        for blk in range(n):
            if not cache.has_block(blk):
                return size, False
        return size, True
    except Exception:
        return None, False
    finally:
        try:
            cache.close()
        except Exception:
            pass


def _trusted_sha256(value: str) -> str:
    """A trusted 64-hex digest from a value that may carry HTTP etag quoting.

    Cache meta (meta.bin) stores the etag verbatim, and files.py stores the
    LFS oid as a quoted HTTP etag (``"<oid>"``). Strip quotes/whitespace
    before validating; anything that is not 64-char lowercase hex is not a
    trusted digest.
    """
    v = (value or "").strip()
    if len(v) >= 2 and v.startswith('"') and v.endswith('"'):
        v = v[1:-1].strip()
    return v if is_sha256_hex(v) else ""


def _file_sha256_matches(path: str, expected: str) -> bool:
    sha = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            sha.update(chunk)
    return sha.hexdigest() == expected


def _cache_sha256_from_meta(cache_dir: str) -> str:
    """The cache's content digest: the LFS oid (64 hex), etag quotes stripped."""
    try:
        cache = OlahCache(cache_dir)
    except Exception:
        return ""
    try:
        etag = cache.header.etag.decode("utf-8", "ignore") if cache.header else ""
    finally:
        try:
            cache.close()
        except Exception:
            pass
    return _trusted_sha256(etag)


def _iter_stream_sync(cache: OlahCache):
    """Synchronously iterate verified cache bytes (final-block padding trimmed).

    Uses OlahCache's synchronous per-block read (chunk CRCs verified) so this
    works with or without a running event loop.
    """
    bs = cache._get_block_size()
    fs = cache._get_file_size()
    pos = 0
    blk = 0
    while pos < fs:
        end = min((blk + 1) * bs, fs)
        piece = cache._read_verify_block_range(blk, pos, end)
        if piece:
            yield piece
        pos = end
        blk += 1


def _stat_sync(path: str, size: Optional[int]) -> bool:
    """Blocking existence/size stat; runs off-loop via _run_io.

    size=None checks existence only; otherwise the file must exist with the
    exact byte size.
    """
    try:
        st = os.stat(path)
    except OSError:
        return False
    return size is None or st.st_size == size


