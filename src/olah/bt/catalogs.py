# coding=utf-8
# Copyright 2024 XiaHan
#
# Use of this source code is governed by an MIT-style
# license that can be found in the LICENSE file or at
# https://opensource.org/licenses/MIT.

"""Catalog providers: find published torrents for HF files.

Providers never crash a request: every failure is logged and turned into
``None`` / an empty list. Results are cached in memory with a TTL; negative
results are cached too (keyed by provider + file identity), so a gated repo or
a mismatched listing is not re-fetched on every request.
"""

import asyncio
import json
import os
import time
from dataclasses import dataclass
from typing import Any, Awaitable, Callable, Dict, List, Optional
from urllib.parse import quote, unquote, urlparse

import httpx

from olah.bt.models import BtFileContext, TorrentFile, TorrentListing
from olah.utils.logging import build_logger

logger = build_logger("olah", "olah.log", logger_dir=os.environ.get("OLAH_LOG_PATH", "./logs"))

MAX_TORRENT_BYTES = 32 * 1024 * 1024
PIRATEFACE_UA = "pirateface/0.3.5"
PIRATEFACE_BASE = "https://pirateface.co"
OPENFACE_BASE = "https://openface.co"
SNAPSHOT_REFRESH_SECS = 3600


@dataclass
class _CacheEntry:
    value: Any
    expires_at: float


class NegativeCache:
    """In-memory negative cache keyed (provider, infohash, file identity)."""

    def __init__(self) -> None:
        self._entries: Dict[str, float] = {}
        self._lock = asyncio.Lock()

    @staticmethod
    def key(provider: str, infohash_v1: Optional[str], ctx: Optional[BtFileContext] = None,
            repo_type: str = "", repo_id: str = "", commit: str = "", path: str = "") -> str:
        if ctx is not None:
            repo_type, repo_id, commit, path = (
                ctx.repo_type, ctx.repo_id, ctx.commit, ctx.file_path,
            )
        return f"{provider}|{infohash_v1 or ''}|{repo_type}|{repo_id}|{commit}|{path}"

    async def set(self, key: str, ttl: float) -> None:
        async with self._lock:
            self._entries[key] = time.monotonic() + ttl

    async def get(self, key: str) -> bool:
        """True when the key is negatively cached (unexpired)."""
        async with self._lock:
            expires = self._entries.get(key)
            if expires is None:
                return False
            if expires < time.monotonic():
                del self._entries[key]
                return False
            return True


class CatalogProvider:
    name = "base"

    def __init__(self, cache_ttl: int, negative_ttl: int, catalog_dir: str) -> None:
        self._ttl = cache_ttl
        self._negative_ttl = negative_ttl
        self._catalog_dir = catalog_dir
        self._cache: Dict[str, _CacheEntry] = {}
        self._negative = NegativeCache()
        os.makedirs(catalog_dir, exist_ok=True)

    # --- helpers -----------------------------------------------------------

    def _cache_get(self, key: str):
        entry = self._cache.get(key)
        if entry is None:
            return None
        if entry.expires_at < time.monotonic():
            del self._cache[key]
            return None
        return entry.value

    def _cache_put(self, key: str, value: Any) -> None:
        self._cache[key] = _CacheEntry(value=value, expires_at=time.monotonic() + self._ttl)

    async def _get_json(self, client: httpx.AsyncClient, url: str, headers: Dict[str, str]) -> Optional[Any]:
        try:
            response = await client.get(url, headers=headers, timeout=15)
        except httpx.HTTPError as e:
            logger.warning(f"BT catalog {self.name}: GET {url} failed: {e}")
            return None
        if response.status_code != 200:
            logger.info(f"BT catalog {self.name}: GET {url} -> {response.status_code}")
            return None
        try:
            return response.json()
        except ValueError:
            logger.warning(f"BT catalog {self.name}: GET {url} returned non-JSON body")
            return None

    async def _resolve_cached(
        self, client: httpx.AsyncClient, ctx: BtFileContext,
        fetch: Callable[[httpx.AsyncClient, BtFileContext], Awaitable[List[TorrentListing]]],
    ) -> Optional[TorrentListing]:
        cache_key = f"{self._cache_prefix}|{ctx.repo_type}|{ctx.repo_id}|{ctx.commit}|{ctx.file_path}|{ctx.expected_sha256}"
        neg_key = NegativeCache.key(self.name, None, ctx)
        cached = self._cache_get(cache_key)
        if cached is None and await self._negative.get(neg_key):
            return None
        if cached is None:
            # A cached None match still re-fetches: _cache_get returns None for it.
            match = select_listing_for_file(await fetch(client, ctx), ctx)
            if match is None:
                await self._negative.set(neg_key, self._negative_ttl)
            self._cache_put(cache_key, match)
            return match
        return cached

    # --- interface ---------------------------------------------------------

    async def resolve(self, client: httpx.AsyncClient, ctx: BtFileContext) -> Optional[TorrentListing]:
        """Find a listing covering ctx's exact file (path + sha256 + revision)."""
        raise NotImplementedError

    async def resolve_repo(self, client: httpx.AsyncClient, repo_type: str, repo_id: str, commit: str) -> List[TorrentListing]:
        """All listings for a repo at an exact commit (seeding scanner)."""
        raise NotImplementedError

    async def fetch_torrent_bytes(self, client: httpx.AsyncClient, listing: TorrentListing) -> Optional[bytes]:
        """Download the .torrent payload (HTTPS, provider hosts only, <= 32 MiB)."""
        if listing.infohash_v1 is None or listing.torrent_url is None:
            return None
        cache_path = os.path.join(self._catalog_dir, f"{listing.infohash_v1}.torrent")
        try:
            with open(cache_path, "rb") as f:
                return f.read(MAX_TORRENT_BYTES + 1)
        except FileNotFoundError:
            pass
        url = listing.torrent_url
        if not (urlparse(url).scheme == "https" and urlparse(url).netloc in self.allowed_hosts()):
            logger.warning(f"BT catalog {self.name}: refusing non-HTTPS/foreign torrent URL {url}")
            return None
        try:
            response = await client.get(url, timeout=30, follow_redirects=False)
        except httpx.HTTPError as e:
            logger.warning(f"BT catalog {self.name}: torrent fetch failed: {e}")
            return None
        if response.status_code != 200 or len(response.content) > MAX_TORRENT_BYTES:
            return None
        tmp = f"{cache_path}.tmp.{os.getpid()}"
        with open(tmp, "wb") as f:
            f.write(response.content)
        os.replace(tmp, cache_path)
        return response.content

    def allowed_hosts(self) -> List[str]:
        raise NotImplementedError


class PirateFaceProvider(CatalogProvider):
    name = "pirateface"
    _cache_prefix = "pf"

    def allowed_hosts(self) -> List[str]:
        return [urlparse(PIRATEFACE_BASE).netloc]

    @staticmethod
    def _headers() -> Dict[str, str]:
        return {"user-agent": PIRATEFACE_UA}

    @staticmethod
    def _entry_to_listing(entry: Dict[str, Any], subset: Optional[str] = None) -> Optional[TorrentListing]:
        revision = entry.get("revision") or entry.get("commit")
        infohash = entry.get("infohash")
        if not isinstance(revision, str) or not isinstance(infohash, str) or not infohash:
            return None
        if entry.get("gated") or entry.get("terms") or entry.get("error"):
            return None
        magnet = entry.get("magnet")
        if not magnet:
            return None
        files = _parse_files(entry.get("files"))
        torrent_url = entry.get("torrent")
        if isinstance(torrent_url, str) and torrent_url:
            if torrent_url.startswith("/"):
                torrent_url = PIRATEFACE_BASE + torrent_url
        else:
            torrent_url = f"{PIRATEFACE_BASE}/api/torrents/{infohash}.torrent"
        trackers = []
        if isinstance(magnet, str):
            trackers = [t for t in magnet.split("&tr=")[1:]]
        return TorrentListing(
            source=PirateFaceProvider.name,
            repo_type=entry.get("repoType") or "models",
            repo_id=entry.get("repoId") or "",
            revision=revision,
            infohash_v1=infohash,
            magnet=magnet,
            torrent_url=torrent_url,
            trackers=[quote(t, safe="") for t in trackers],
            files=files,
            subset=subset,
        )

    async def _fetch_repo(self, client: httpx.AsyncClient, repo_id: str, quant: Optional[str] = None) -> List[Dict[str, Any]]:
        url = f"{PIRATEFACE_BASE}/api/torrents?repo={quote(repo_id, safe='/')}"
        if quant is not None:
            url += f"&quant={quote(quant, safe='')}"
        data = await self._get_json(client, url, self._headers())
        if isinstance(data, list):
            return [e for e in data if isinstance(e, dict)]
        if isinstance(data, dict):
            items = data.get("list") if isinstance(data.get("list"), list) else None
            if items is not None:
                return [e for e in items if isinstance(e, dict)]
            # Live PF returns a bare single-object listing; gated/error dicts
            # are still dropped later by _entry_to_listing.
            return [data]
        return []

    async def resolve(self, client: httpx.AsyncClient, ctx: BtFileContext) -> Optional[TorrentListing]:
        return await self._resolve_cached(client, ctx, self._resolve_fetch)

    async def _resolve_fetch(self, client: httpx.AsyncClient, ctx: BtFileContext) -> List[TorrentListing]:
        entries = await self._fetch_repo(client, ctx.repo_id)
        quants = []
        for e in entries:
            q = e.get("quants")
            if isinstance(q, list) and q:
                quants = q
                break
        # Quant listings reference sub-torrents; fetch each quant's own
        # listing (bounded: quants are a handful per model at most).
        extra: List[Dict[str, Any]] = []
        for q in quants[:16]:
            quant_id = q.get("quant") if isinstance(q, dict) else None
            if isinstance(quant_id, (str, int)):
                extra.extend(await self._fetch_repo(client, ctx.repo_id, str(quant_id)))
        entries.extend(extra)
        return [l for l in (self._entry_to_listing(e) for e in entries) if l]

    async def resolve_repo(self, client: httpx.AsyncClient, repo_type: str, repo_id: str, commit: str) -> List[TorrentListing]:
        entries = await self._fetch_repo(client, repo_id)
        return [
            l
            for l in (self._entry_to_listing(e) for e in entries)
            if l is not None and l.revision == commit
        ]


class OpenFaceProvider(CatalogProvider):
    name = "openface"
    _cache_prefix = "of"

    def allowed_hosts(self) -> List[str]:
        return [urlparse(OPENFACE_BASE).netloc]

    @staticmethod
    def _repo_type_api(repo_type: str) -> Optional[str]:
        # models -> model, datasets -> dataset; spaces are rejected outright.
        return {"models": "model", "datasets": "dataset"}.get(repo_type)

    async def _fetch_repo(self, client: httpx.AsyncClient, repo_type: str, repo_id: str, subset: Optional[str] = None) -> Optional[Dict[str, Any]]:
        api_type = self._repo_type_api(repo_type)
        if api_type is None:
            return None
        # Router accepts /api/v1/repos/{type}/{org}/{repo} (namespaced) or
        # /api/v1/repos/{type}/{repo} (canonical); never an empty org segment.
        url = f"{OPENFACE_BASE}/api/v1/repos/{api_type}/{repo_id}"
        if subset:
            url += f"?subset={quote(subset, safe='')}"
        data = await self._get_json(client, url, {})
        if isinstance(data, dict):
            return data
        return None

    async def _fetch_snapshot(self, client: httpx.AsyncClient) -> List[Dict[str, Any]]:
        """Slow JSONL fallback catalog, cached on disk with a refresh TTL."""
        path = os.path.join(self._catalog_dir, "openface-snapshot.jsonl")
        mtime = 0.0
        try:
            mtime = os.stat(path).st_mtime
        except FileNotFoundError:
            pass
        if time.time() - mtime < SNAPSHOT_REFRESH_SECS:
            try:
                with open(path, "r", encoding="utf-8") as f:
                    return [json_line for line in f if (json_line := _parse_jsonl(line)) is not None]
            except OSError:
                pass
        try:
            response = await client.get(
                f"{OPENFACE_BASE}/api/v1/snapshot/catalog.jsonl", timeout=60, follow_redirects=False
            )
        except httpx.HTTPError as e:
            logger.warning(f"BT catalog openface: snapshot fetch failed: {e}")
            return []
        if response.status_code != 200 or len(response.content) > MAX_TORRENT_BYTES:
            return []
        entries = [e for line in response.text.splitlines() if (e := _parse_jsonl(line)) is not None]
        tmp = f"{path}.tmp.{os.getpid()}"
        try:
            with open(tmp, "w", encoding="utf-8") as f:
                f.write(response.text)
            os.replace(tmp, path)
        except OSError:
            pass
        return entries

    async def resolve(self, client: httpx.AsyncClient, ctx: BtFileContext) -> Optional[TorrentListing]:
        return await self._resolve_cached(client, ctx, self._resolve_fetch)

    async def _resolve_fetch(self, client: httpx.AsyncClient, ctx: BtFileContext) -> List[TorrentListing]:
        listings: List[TorrentListing] = []
        manifest = await self._fetch_repo(client, ctx.repo_type, ctx.repo_id)
        if manifest is not None:
            listing = self._manifest_to_listing(ctx.repo_type, manifest, None)
            if listing is not None:
                listings.append(listing)
            # Subset summaries may require per-subset fetches (bounded).
            for sub in _manifest_subsets(manifest)[:8]:
                sub_manifest = await self._fetch_repo(client, ctx.repo_type, ctx.repo_id, sub)
                if sub_manifest is not None:
                    sub_listing = self._manifest_to_listing(ctx.repo_type, sub_manifest, sub)
                    if sub_listing is not None:
                        listings.append(sub_listing)
        if not listings:
            # Snapshot fallback (slow JSONL, disk-cached).
            listings.extend(await self._snapshot_listings(client, ctx.repo_type, ctx.repo_id))
        return listings

    async def _snapshot_listings(self, client: httpx.AsyncClient, repo_type: str, repo_id: str) -> List[TorrentListing]:
        return [
            listing
            for manifest in await self._fetch_snapshot(client)
            if isinstance(manifest, dict)
            and manifest.get("repo") in (repo_id, repo_id.split("/", 1)[-1])
            and (listing := self._manifest_to_listing(repo_type, manifest, None)) is not None
        ]

    def _manifest_to_listing(self, repo_type: str, manifest: Dict[str, Any], subset: Optional[str]) -> Optional[TorrentListing]:
        revision = manifest.get("revision") or manifest.get("commit")
        magnet = manifest.get("magnet_uri") or manifest.get("magnet")
        if not isinstance(revision, str) or not isinstance(magnet, str) or not magnet:
            return None
        files = _parse_files(manifest.get("files"))
        infohash_v1 = manifest.get("infohash") or manifest.get("infohash_v1")
        infohash_v2 = manifest.get("infohash_v2") or manifest.get("btih_v2")
        repo_id = manifest.get("repo") or manifest.get("repoId") or ""
        api_type = self._repo_type_api(repo_type) or "model"
        primary = f"{OPENFACE_BASE}/api/v1/repos/{api_type}/{repo_id}/torrent"
        if subset:
            primary += f"?subset={quote(subset, safe='')}"
        torrent_url = primary
        listing = TorrentListing(
            source=self.name,
            repo_type=repo_type,
            repo_id=repo_id,
            revision=revision,
            infohash_v1=infohash_v1 if isinstance(infohash_v1, str) else None,
            infohash_v2=infohash_v2 if isinstance(infohash_v2, str) else None,
            magnet=magnet,
            torrent_url=torrent_url,
            trackers=_magnet_trackers(magnet),
            files=files,
            subset=subset,
        )
        return listing

    async def resolve_repo(self, client: httpx.AsyncClient, repo_type: str, repo_id: str, commit: str) -> List[TorrentListing]:
        listings: List[TorrentListing] = []
        manifest = await self._fetch_repo(client, repo_type, repo_id)
        if manifest is not None:
            listing = self._manifest_to_listing(repo_type, manifest, None)
            if listing is not None and listing.revision == commit:
                listings.append(listing)
        for listing in await self._snapshot_listings(client, repo_type, repo_id):
            if listing.revision == commit:
                listings.append(listing)
        return listings

    async def fetch_torrent_bytes(self, client: httpx.AsyncClient, listing: TorrentListing) -> Optional[bytes]:
        data = await super().fetch_torrent_bytes(client, listing)
        if data is not None:
            return data
        # Fallback: /api/v1/torrents/{infohash_v2}.torrent (exists even when
        # the primary per-repo route 404s; verified upstream in main.go:1103).
        if listing.infohash_v2:
            url = f"{OPENFACE_BASE}/api/v1/torrents/{listing.infohash_v2}.torrent"
            if urlparse(url).netloc in self.allowed_hosts():
                try:
                    response = await client.get(url, timeout=30, follow_redirects=False)
                except httpx.HTTPError as e:
                    logger.warning(f"BT catalog openface: fallback torrent fetch failed: {e}")
                    return None
                if response.status_code == 200 and len(response.content) <= MAX_TORRENT_BYTES:
                    return response.content
        return None


def build_providers(config, bt_data_path: str) -> Dict[str, CatalogProvider]:
    """One provider instance per configured source (config.bt_sources).

    Built once at engine start (BtManager.start); each provider owns the
    shared on-disk catalog cache dir under bt_data_path/catalog.
    """
    catalog_dir = os.path.join(bt_data_path, "catalog")
    providers: Dict[str, CatalogProvider] = {}
    for name in (s.strip() for s in config.bt_sources.split(",")):
        cls = _PROVIDER_CLASSES.get(name)
        if cls is None:
            logger.warning(f"BT catalog: unknown bt-sources entry {name!r}; skipping")
            continue
        providers[name] = cls(
            cache_ttl=int(config.bt_catalog_ttl),
            negative_ttl=int(config.bt_negative_ttl),
            catalog_dir=catalog_dir,
        )
    return providers


_PROVIDER_CLASSES = {
    PirateFaceProvider.name: PirateFaceProvider,
    OpenFaceProvider.name: OpenFaceProvider,
}


def _parse_files(raw: Any) -> List[TorrentFile]:
    files = []
    for f in raw or []:
        if isinstance(f, dict) and isinstance(f.get("path"), str):
            files.append(
                TorrentFile(
                    path=f["path"],
                    size=f.get("size") if isinstance(f.get("size"), int) else None,
                    sha256=f.get("sha256") if isinstance(f.get("sha256"), str) else None,
                )
            )
    return files


def _magnet_trackers(magnet: str) -> List[str]:
    trackers = []
    for part in magnet.split("&"):
        if part.startswith("tr="):
            trackers.append(unquote(part[3:]))
    return trackers


def _parse_jsonl(line: str) -> Optional[Any]:
    line = line.strip()
    if not line:
        return None
    try:
        return json.loads(line)
    except ValueError:
        return None


def _manifest_subsets(manifest: Dict[str, Any]) -> List[str]:
    subs = manifest.get("subsets")
    if not isinstance(subs, list):
        return []
    return [s for s in subs if isinstance(s, str)]


def select_listing_for_file(listings: List[TorrentListing], ctx: BtFileContext) -> Optional[TorrentListing]:
    """Exact-match a listing to the requested file (PF issue #431: the listing
    revision can disagree with torrent content, so require exact commit AND
    path AND sha256 AND size)."""
    for listing in listings:
        if listing.revision != ctx.commit:
            continue
        for f in listing.files:
            if f.path != ctx.file_path:
                continue
            if f.sha256 is not None and f.sha256.lower() != ctx.expected_sha256:
                continue
            if f.size is not None and f.size != ctx.file_size:
                continue
            return listing
    return None
