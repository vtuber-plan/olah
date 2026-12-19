# coding=utf-8
# Copyright 2024 XiaHan
#
# Use of this source code is governed by an MIT-style
# license that can be found in the LICENSE file or at
# https://opensource.org/licenses/MIT.

"""Catalog provider tests with mocked HTTP (httpx.MockTransport).

Covers: PirateFace top-level + quant matching, gated/servedSpec filtering,
PF issue #431 exact-file matching (sha/size/revision), negative caching,
OpenFace singular routes, primary + fallback torrent URLs, snapshot fallback,
HTTPS/host allowlist, torrent size cap.
"""

import json
import sys
from pathlib import Path

import httpx
import pytest

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from olah.bt.catalogs import (  # noqa: E402
    MAX_TORRENT_BYTES,
    NegativeCache,
    OpenFaceProvider,
    PirateFaceProvider,
)
from olah.bt.models import BtFileContext  # noqa: E402

COMMIT = "a" * 40
SHA = "f" * 64


def make_ctx(repo_id="org/repo", sha=SHA, size=1000, path="model.safetensors"):
    if "/" in repo_id:
        org, repo = repo_id.split("/", 1)
    else:
        org, repo = None, repo_id
    return BtFileContext(
        repo_type="models",
        org=org,
        repo=repo,
        commit=COMMIT,
        file_path=path,
        file_size=size,
        expected_sha256=sha,
    )


def pf_client(handler):
    return httpx.AsyncClient(transport=httpx.MockTransport(handler), base_url="https://pirateface.co")


def of_client(handler):
    return httpx.AsyncClient(transport=httpx.MockTransport(handler), base_url="https://openface.co")


def _pf_entry(**overrides):
    entry = {
        "repoId": "org/repo",
        "repoType": "models",
        "revision": COMMIT,
        "infohash": "1" * 40,
        "magnet": "magnet:?xt=urn:btih:" + "1" * 40 + "&tr=udp%3A%2F%2Ft.example%3A1337",
        "torrent": "/api/torrents/" + "1" * 40 + ".torrent",
        "files": [{"path": "model.safetensors", "sha256": SHA, "size": 1000}],
    }
    entry.update(overrides)
    return entry


@pytest.mark.asyncio
async def test_pirateface_top_level_match(tmp_path):
    requests = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(str(request.url))
        assert request.headers["user-agent"].startswith("pirateface/")
        return httpx.Response(200, json=[_pf_entry()])

    provider = PirateFaceProvider(cache_ttl=60, negative_ttl=60, catalog_dir=str(tmp_path / "cat"))
    listing = await provider.resolve(pf_client(handler), make_ctx())
    assert listing is not None
    assert listing.infohash_v1 == "1" * 40
    assert listing.torrent_url == "https://pirateface.co/api/torrents/" + "1" * 40 + ".torrent"
    assert listing.files[0].sha256 == SHA
    assert requests and "repo=org/repo" in requests[0]


@pytest.mark.asyncio
async def test_pirateface_gated_skipped(tmp_path):
    def handler(request):
        return httpx.Response(200, json=[_pf_entry(gated=True, terms="must accept")])

    provider = PirateFaceProvider(60, 60, str(tmp_path / "cat"))
    listing = await provider.resolve(pf_client(handler), make_ctx())
    assert listing is None


@pytest.mark.asyncio
async def test_pirateface_sha_mismatch_negative_cached(tmp_path):
    calls = []

    def handler(request):
        calls.append(1)
        # Listing's sha disagrees with the requested file (PF issue #431).
        return httpx.Response(200, json=[_pf_entry(files=[{"path": "model.safetensors", "sha256": "e" * 64, "size": 1000}])])

    provider = PirateFaceProvider(60, 60, str(tmp_path / "cat"))
    ctx = make_ctx()
    assert await provider.resolve(pf_client(handler), ctx) is None
    # Negative cache: the second resolve makes NO further HTTP call.
    assert await provider.resolve(pf_client(handler), ctx) is None
    assert len(calls) == 1


@pytest.mark.asyncio
async def test_pirateface_wrong_revision_not_matched(tmp_path):
    def handler(request):
        return httpx.Response(200, json=[_pf_entry(revision="b" * 40)])

    provider = PirateFaceProvider(60, 60, str(tmp_path / "cat"))
    assert await provider.resolve(pf_client(handler), make_ctx()) is None


@pytest.mark.asyncio
async def test_pirateface_quant_fallback(tmp_path):
    def handler(request):
        url = str(request.url)
        if "quant=" in url:
            return httpx.Response(200, json=[_pf_entry(infohash="2" * 40, torrent="/api/torrents/" + "2" * 40 + ".torrent")])
        return httpx.Response(200, json=[{"revision": COMMIT, "infohash": "1" * 40, "magnet": "magnet:?xt=urn:btih:" + "1" * 40, "quants": [{"quant": "q4"}]}])

    provider = PirateFaceProvider(60, 60, str(tmp_path / "cat"))
    listing = await provider.resolve(pf_client(handler), make_ctx())
    assert listing is not None
    assert listing.infohash_v1 == "2" * 40


PF_LIVE_IH = "0c94" + "a" * 36


def _pf_live_entry(**overrides):
    """Bare single-dict response shape observed live from PF /api/torrents?repo=."""
    entry = {
        "repoId": "unsloth/Qwen3-0.6B-GGUF",
        "revision": COMMIT,
        "source": "community",
        "status": "approved",
        "servedSpec": "v1.0",
        "seeders": 1,
        "seedersBySpec": {"v1.0": 1, "v1.1": 0},
        "leechers": 0,
        "files": [{"path": "Qwen3-0.6B-Q4_K_M.gguf", "sha256": SHA}],
        "hf": True,
        "quant": "Q4_K_M",
        "quants": [{"quant": "Q4_K_M", "revision": COMMIT, "files": [{"path": "Qwen3-0.6B-Q4_K_M.gguf", "sha256": SHA}]}],
        "signatures": [],
        "infohash": PF_LIVE_IH,
        "magnet": "magnet:?xt=urn:btih:" + PF_LIVE_IH
        + "&xt=urn:btmh:1220" + "b" * 64
        + "&tr=udp%3A%2F%2Ftracker.example%3A1337%2Fannounce"
        + "&ws=https%3A%2F%2Fpirateface.co%2Fws%2F",
        "torrent": "/api/torrents/" + PF_LIVE_IH + ".torrent",
    }
    entry.update(overrides)
    return entry


@pytest.mark.asyncio
async def test_pirateface_bare_dict_response_resolves_and_fetches(tmp_path):
    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if ".torrent" in url:
            return httpx.Response(200, content=b"LIVETORRENT")
        assert request.headers["user-agent"].startswith("pirateface/")
        return httpx.Response(200, json=_pf_live_entry())

    provider = PirateFaceProvider(60, 60, str(tmp_path / "cat"))
    ctx = make_ctx(repo_id="unsloth/Qwen3-0.6B-GGUF", path="Qwen3-0.6B-Q4_K_M.gguf")
    listing = await provider.resolve(pf_client(handler), ctx)
    assert listing is not None
    assert listing.infohash_v1 == PF_LIVE_IH
    assert listing.torrent_url == "https://pirateface.co/api/torrents/" + PF_LIVE_IH + ".torrent"
    assert listing.files[0].sha256 == SHA
    data = await provider.fetch_torrent_bytes(pf_client(handler), listing)
    assert data == b"LIVETORRENT"


@pytest.mark.asyncio
async def test_pirateface_bare_dict_gated_skipped(tmp_path):
    def handler(request):
        # Gated bare dict: terms/error, no infohash/magnet/torrent.
        return httpx.Response(200, json={"repoId": "org/gated", "terms": "accept required", "error": "gated"})

    provider = PirateFaceProvider(60, 60, str(tmp_path / "cat"))
    assert await provider.resolve(pf_client(handler), make_ctx()) is None


@pytest.mark.asyncio
async def test_pirateface_resolve_repo_bare_dict(tmp_path):
    def handler(request):
        return httpx.Response(200, json=_pf_live_entry())

    provider = PirateFaceProvider(60, 60, str(tmp_path / "cat"))
    listings = await provider.resolve_repo(pf_client(handler), "models", "unsloth/Qwen3-0.6B-GGUF", COMMIT)
    assert len(listings) == 1
    assert listings[0].infohash_v1 == PF_LIVE_IH
    assert listings[0].revision == COMMIT


@pytest.mark.asyncio
async def test_pirateface_wrapper_list_response(tmp_path):
    def handler(request):
        return httpx.Response(200, json={"list": [_pf_entry()]})

    provider = PirateFaceProvider(60, 60, str(tmp_path / "cat"))
    listing = await provider.resolve(pf_client(handler), make_ctx())
    assert listing is not None and listing.infohash_v1 == "1" * 40


@pytest.mark.asyncio
async def test_pirateface_bare_dict_quant_lookup(tmp_path):
    # Bare-dict parent whose top-level files do not match the request; the
    # quant-specific fetch (also a bare dict) carries the matching entry.
    def handler(request):
        url = str(request.url)
        if "quant=" in url:
            return httpx.Response(200, json=_pf_entry(infohash="2" * 40, torrent="/api/torrents/" + "2" * 40 + ".torrent"))
        return httpx.Response(200, json={"revision": COMMIT, "infohash": "1" * 40, "magnet": "magnet:?xt=urn:btih:" + "1" * 40, "quants": [{"quant": "q4"}]})

    provider = PirateFaceProvider(60, 60, str(tmp_path / "cat"))
    listing = await provider.resolve(pf_client(handler), make_ctx())
    assert listing is not None and listing.infohash_v1 == "2" * 40


@pytest.mark.asyncio
async def test_pirateface_non_dict_json_skipped(tmp_path):
    def handler(request):
        return httpx.Response(200, json="unexpected scalar")

    provider = PirateFaceProvider(60, 60, str(tmp_path / "cat"))
    assert await provider.resolve(pf_client(handler), make_ctx()) is None


@pytest.mark.asyncio
async def test_pirateface_list_with_non_dict_entries_skipped(tmp_path):
    def handler(request):
        return httpx.Response(200, json=["nope", 5, None])

    provider = PirateFaceProvider(60, 60, str(tmp_path / "cat"))
    assert await provider.resolve(pf_client(handler), make_ctx()) is None


@pytest.mark.asyncio
async def test_torrent_fetch_https_and_host_allowlist(tmp_path):
    from olah.bt.models import TorrentFile, TorrentListing

    provider = PirateFaceProvider(60, 60, str(tmp_path / "cat"))
    listing = TorrentListing(
        source="pirateface",
        repo_type="models",
        repo_id="org/repo",
        revision=COMMIT,
        infohash_v1="1" * 40,
        magnet="magnet:?xt=urn:btih:" + "1" * 40,
        torrent_url="https://pirateface.co/api/torrents/" + "1" * 40 + ".torrent",
        files=[TorrentFile(path="model.safetensors", size=1000, sha256=SHA)],
    )

    # Allowed host works and is cached on disk.
    client = pf_client(lambda req: httpx.Response(200, content=b"TORRENTDATA"))
    data = await provider.fetch_torrent_bytes(client, listing)
    assert data == b"TORRENTDATA"
    assert (tmp_path / "cat" / ("1" * 40 + ".torrent")).exists()
    # Second call served from the .torrent disk cache.
    data2 = await provider.fetch_torrent_bytes(client, listing)
    assert data2 == b"TORRENTDATA"

    # Foreign host refused (fresh infohash: no cache entry to short-circuit;
    # the host check guards the network fetch).
    object.__setattr__(listing, "infohash_v1", "9" * 40)
    object.__setattr__(listing, "torrent_url", "http://evil.example/x.torrent")
    assert await provider.fetch_torrent_bytes(client, listing) is None


@pytest.mark.asyncio
async def test_openface_primary_repo_route(tmp_path):
    manifest = {
        "repo": "org/repo",
        "revision": COMMIT,
        "magnet_uri": "magnet:?xt=urn:btih:" + "3" * 40,
        "infohash": "3" * 40,
        "files": [{"path": "model.safetensors", "sha256": SHA, "size": 1000}],
    }

    def handler(request):
        assert str(request.url).startswith("https://openface.co/api/v1/repos/model/org/repo")
        return httpx.Response(200, json=manifest)

    provider = OpenFaceProvider(60, 60, str(tmp_path / "cat"))
    listing = await provider.resolve(of_client(handler), make_ctx())
    assert listing is not None
    assert listing.infohash_v1 == "3" * 40
    assert listing.torrent_url == "https://openface.co/api/v1/repos/model/org/repo/torrent"


@pytest.mark.asyncio
async def test_openface_canonical_repo_urls(tmp_path):
    # Canonical single-segment repos (e.g. gpt2) use /api/v1/repos/{type}/{repo}:
    # no empty org segment (double slash), no "_" placeholder.
    manifest = {
        "repo": "gpt2",
        "revision": COMMIT,
        "magnet_uri": "magnet:?xt=urn:btih:" + "5" * 40,
        "infohash": "5" * 40,
        "files": [{"path": "model.safetensors", "sha256": SHA, "size": 1000}],
    }
    requests = []

    def handler(request):
        requests.append(str(request.url))
        return httpx.Response(200, json=manifest)

    provider = OpenFaceProvider(60, 60, str(tmp_path / "cat"))
    listing = await provider.resolve(of_client(handler), make_ctx(repo_id="gpt2"))
    assert requests[0] == "https://openface.co/api/v1/repos/model/gpt2"
    assert listing is not None
    assert listing.torrent_url == "https://openface.co/api/v1/repos/model/gpt2/torrent"


@pytest.mark.asyncio
async def test_openface_canonical_repo_snapshot_fallback(tmp_path):
    snapshot_line = json.dumps(
        {
            "repo": "gpt2",
            "revision": COMMIT,
            "magnet_uri": "magnet:?xt=urn:btih:" + "6" * 40,
            "infohash": "6" * 40,
            "files": [{"path": "model.safetensors", "sha256": SHA, "size": 1000}],
        }
    )

    def handler(request):
        if "snapshot/catalog.jsonl" in str(request.url):
            return httpx.Response(200, text=snapshot_line + "\n")
        return httpx.Response(404, json={})

    provider = OpenFaceProvider(60, 60, str(tmp_path / "cat"))
    listing = await provider.resolve(of_client(handler), make_ctx(repo_id="gpt2"))
    assert listing is not None
    assert listing.torrent_url == "https://openface.co/api/v1/repos/model/gpt2/torrent"


def test_openface_torrent_urls_subset_and_repo_shapes(tmp_path):
    provider = OpenFaceProvider(60, 60, str(tmp_path / "cat"))
    manifest = {
        "revision": COMMIT,
        "magnet_uri": "magnet:?xt=urn:btih:" + "7" * 40,
        "infohash": "7" * 40,
    }
    # Namespaced repo, subset query preserved on the per-repo torrent route.
    listing = provider._manifest_to_listing("models", {**manifest, "repo": "org/repo"}, "q4")
    assert listing.torrent_url == "https://openface.co/api/v1/repos/model/org/repo/torrent?subset=q4"
    # Canonical single-segment repo: no double slash, no "_" placeholder.
    listing = provider._manifest_to_listing("models", {**manifest, "repo": "gpt2"}, None)
    assert listing.torrent_url == "https://openface.co/api/v1/repos/model/gpt2/torrent"
    listing = provider._manifest_to_listing("models", {**manifest, "repo": "gpt2"}, "q4")
    assert listing.torrent_url == "https://openface.co/api/v1/repos/model/gpt2/torrent?subset=q4"


@pytest.mark.asyncio
async def test_openface_namespaced_subset_query(tmp_path):
    manifest = {
        "repo": "org/repo",
        "revision": COMMIT,
        "magnet_uri": "magnet:?xt=urn:btih:" + "8" * 40,
        "infohash": "8" * 40,
        "subsets": ["q4"],
        "files": [{"path": "model.safetensors", "sha256": SHA, "size": 1000}],
    }
    requests = []

    def handler(request):
        requests.append(str(request.url))
        return httpx.Response(200, json=manifest)

    provider = OpenFaceProvider(60, 60, str(tmp_path / "cat"))
    await provider.resolve(of_client(handler), make_ctx())
    # Repo fetch and per-subset fetch stay on the singular namespaced route.
    assert requests[0] == "https://openface.co/api/v1/repos/model/org/repo"
    assert "https://openface.co/api/v1/repos/model/org/repo?subset=q4" in requests


@pytest.mark.asyncio
async def test_openface_spaces_rejected(tmp_path):
    from olah.bt.models import BtFileContext

    ctx = BtFileContext(
        repo_type="spaces", org="org", repo="repo", commit=COMMIT,
        file_path="x", file_size=1, expected_sha256=SHA,
    )
    provider = OpenFaceProvider(60, 60, str(tmp_path / "cat"))
    assert await provider.resolve(of_client(lambda r: httpx.Response(200, json={})), ctx) is None


@pytest.mark.asyncio
async def test_openface_snapshot_fallback(tmp_path):
    snapshot_line = json.dumps(
        {
            "repo": "org/repo",
            "revision": COMMIT,
            "magnet_uri": "magnet:?xt=urn:btih:" + "4" * 40,
            "infohash": "4" * 40,
            "files": [{"path": "model.safetensors", "sha256": SHA, "size": 1000}],
        }
    )

    def handler(request):
        if "snapshot/catalog.jsonl" in str(request.url):
            return httpx.Response(200, text=snapshot_line + "\n")
        # Repo endpoint 404s -> snapshot fallback path.
        return httpx.Response(404, json={})

    provider = OpenFaceProvider(60, 60, str(tmp_path / "cat"))
    listing = await provider.resolve(of_client(handler), make_ctx())
    assert listing is not None
    assert listing.infohash_v1 == "4" * 40
    # Snapshot cached on disk.
    assert (tmp_path / "cat" / "openface-snapshot.jsonl").exists()


@pytest.mark.asyncio
async def test_openface_torrent_fallback_v2(tmp_path):
    provider = OpenFaceProvider(60, 60, str(tmp_path / "cat"))

    def handler(request):
        url = str(request.url)
        if url.startswith("https://openface.co/api/v1/torrents/"):
            return httpx.Response(200, content=b"V2TORRENT")
        return httpx.Response(404)

    listing = await provider.resolve(of_client(handler), make_ctx())
    assert listing is None  # no repo data, no snapshot

    # Force a listing with only the v2 hash; primary torrent route 404s ->
    # /api/v1/torrents/{v2}.torrent fallback answers.
    from olah.bt.models import TorrentListing

    listing = TorrentListing(
        source="openface", repo_type="models", repo_id="org/repo", revision=COMMIT,
        infohash_v2="3" * 64,
        magnet="magnet:?xt=urn:btmv:" + "3" * 64,
        torrent_url="https://openface.co/api/v1/repos/model/org/repo/torrent",
        files=[{"path": "model.safetensors", "sha256": SHA, "size": 1000}].__class__(),  # placeholder, replaced below
    )
    from olah.bt.models import TorrentFile

    listing2 = TorrentListing(
        source="openface", repo_type="models", repo_id="org/repo", revision=COMMIT,
        infohash_v2="3" * 64,
        magnet="magnet:?xt=urn:btmv:" + "3" * 64,
        torrent_url="https://openface.co/api/v1/repos/model/org/repo/torrent",
        files=[TorrentFile(path="model.safetensors", size=1000, sha256=SHA)],
    )
    data = await provider.fetch_torrent_bytes(of_client(handler), listing2)
    assert data == b"V2TORRENT"


@pytest.mark.asyncio
async def test_negative_cache_key_shape(tmp_path):
    nc = NegativeCache()
    key = NegativeCache.key("pirateface", "1" * 40, make_ctx())
    assert key.startswith("pirateface|" + "1" * 40 + "|models|org/repo|")
    await nc.set(key, ttl=60)
    assert await nc.get(key) is True
    assert await nc.get("other") is False


def test_torrent_size_cap_constant():
    assert MAX_TORRENT_BYTES == 32 * 1024 * 1024


def test_build_providers_configured_sources(tmp_path):
    from olah.bt.catalogs import build_providers

    class Cfg:
        bt_sources = "pirateface,openface"
        bt_catalog_ttl = 600
        bt_negative_ttl = 3600

    providers = build_providers(Cfg(), str(tmp_path / "bt-data"))
    assert set(providers) == {"pirateface", "openface"}
    assert isinstance(providers["pirateface"], PirateFaceProvider)
    assert isinstance(providers["openface"], OpenFaceProvider)
    assert providers["pirateface"]._ttl == 600
    assert providers["openface"]._negative_ttl == 3600
    assert (tmp_path / "bt-data" / "catalog").is_dir()


def test_build_providers_skips_unknown_source(tmp_path):
    from olah.bt.catalogs import build_providers

    class Cfg:
        bt_sources = "pirateface,bogus"
        bt_catalog_ttl = 1
        bt_negative_ttl = 1

    providers = build_providers(Cfg(), str(tmp_path))
    assert set(providers) == {"pirateface"}
