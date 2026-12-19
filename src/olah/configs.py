# coding=utf-8
# Copyright 2024 XiaHan
#
# Use of this source code is governed by an MIT-style
# license that can be found in the LICENSE file or at
# https://opensource.org/licenses/MIT.

from typing import Any, Dict, List, Literal, Optional, Union
import toml
import re
import fnmatch

from olah.utils.disk_utils import convert_to_bytes

DEFAULT_PROXY_RULES = [
    {"repo": "*", "allow": True, "use_re": False},
    {"repo": "*/*", "allow": True, "use_re": False},
]

DEFAULT_CACHE_RULES = [
    {"repo": "*", "allow": True, "use_re": False},
    {"repo": "*/*", "allow": True, "use_re": False},
]


class OlahRule(object):
    def __init__(self, repo: str = "", type: str = "*", allow: bool = False, use_re: bool = False) -> None:
        self.repo = repo
        self.type = type
        self.allow = allow
        self.use_re = use_re

    @staticmethod
    def from_dict(data: Dict[str, Any]) -> "OlahRule":
        out = OlahRule()
        if "repo" in data:
            out.repo = data["repo"]
        if "allow" in data:
            out.allow = data["allow"]
        if "use_re" in data:
            out.use_re = data["use_re"]
        return out

    def match(self, repo_name: str) -> bool:
        if self.use_re:
            return self.match_re(repo_name)
        else:
            return self.match_fn(repo_name)

    def match_fn(self, repo_name: str) -> bool:
        return fnmatch.fnmatch(repo_name, self.repo)

    def match_re(self, repo_name: str) -> bool:
        return re.match(self.repo, repo_name) is not None


class OlahRuleList(object):
    def __init__(self) -> None:
        self.rules: List[OlahRule] = []

    @staticmethod
    def from_list(data: List[Dict[str, Any]]) -> "OlahRuleList":
        out = OlahRuleList()
        for item in data:
            out.rules.append(OlahRule.from_dict(item))
        return out

    def clear(self):
        self.rules.clear()

    def allow(self, repo_name: str) -> bool:
        allow = False
        for rule in self.rules:
            if rule.match(repo_name):
                allow = rule.allow
        return allow


class OlahConfig(object):
    def __init__(self, path: Optional[str] = None) -> None:

        # basic
        self.host: Union[List[str], str] = "localhost"
        self.port = 8090
        self.ssl_key = None
        self.ssl_cert = None
        self.repos_path = "./repos"
        self.cache_size_limit: Optional[int] = None
        self.cache_clean_strategy: Literal["LRU", "FIFO", "LARGE_FIRST"] = "LRU"
        self.cache_compression: Literal["none", "gzip", "lzma"] = "none"
        # None -> use the module defaults (DEFAULT_BLOCK_SIZE / DEFAULT_CHUNK_SIZE).
        # block_size must be a multiple of chunk_size; both are validated on use.
        self.cache_block_size: Optional[int] = None
        self.cache_chunk_size: Optional[int] = None
        # When true, resolve returns a 302 to olah's own content route (Xet
        # /xet-bridge-...) instead of proxying the bytes, so client range
        # requests hit olah's cache directly. Default off (proxy model); flip
        # on only after validating client compatibility.
        self.cache_redirect_model: bool = False
        # Xet pass-through: mirror upstream Xet metadata (x-xet-hash, the
        # Link: rel="xet-auth" token route) back to the client so hf_xet
        # downloads large files directly from xethub.hf.co. hf_hub refuses
        # plain-HTTP downloads above its hardcoded size cap, so pass-through is
        # the only way such files reach vanilla clients. Only files >=
        # xet-passthrough-min-size pass through; smaller Xet files keep flowing
        # through olah's cache. Default off.
        self.xet_passthrough: bool = False
        self.xet_passthrough_min_size: int = 50 * 1024**3
        # Seconds a cached repo/revision metadata response (visibility probe,
        # branch -> SHA resolution, repo info) is reused without revalidating
        # against Hugging Face. Model loads repeat these lookups per file and
        # per worker, which can exhaust the Hub's API rate limit (1000 requests
        # / 5 minutes); a TTL collapses them to one upstream call per period.
        # 0 disables reuse: every request revalidates (pre-v0.5.3 behavior).
        self.metadata_cache_ttl: int = 600
        self.metadata_stale_if_error: int = 24 * 60 * 60

        # Optional BitTorrent subsystem (olah[bt]). All keys default to safe
        # values; BT stays inert unless libtorrent is installed AND the operator
        # (or the dashboard toggle, persisted) enables it. bt-data-path lives
        # OUTSIDE repos_path so cache eviction never touches BT data/settings.
        self.bt_data_path: str = "./bt-data"
        self.bt_max_size: Optional[int] = None
        self.bt_listen_port: int = 6881
        self.bt_dht: bool = True
        self.bt_sources: str = "pirateface,openface"
        self.bt_catalog_ttl: int = 600
        self.bt_negative_ttl: int = 86400
        self.bt_seed_scan_interval: int = 300
        self.bt_seed_cleanup: bool = True
        # Seconds an active fetch child may see NO download progress before it
        # is failed as transient (a dead swarm must never wedge the per-torrent
        # queue and leak interest refcounts forever). Progress resets the
        # window, so slow-but-alive swarms are never cut off. 0 disables it.
        self.bt_fetch_timeout: int = 300
        # No auth on BT settings by design (protected reverse proxy assumed);
        # operators may flip this to make the settings API read-only (403).
        self.bt_settings_writable: bool = True
        self.bt_worker_grace: int = 5

        self.hf_scheme: str = "https"
        self.hf_netloc: str = "huggingface.co"
        self.hf_lfs_netloc: str = "cdn-lfs.huggingface.co"

        self.mirror_scheme: str = self.default_mirror_scheme()
        self.mirror_netloc: str = self.default_mirror_netloc()
        self.mirror_lfs_netloc: str = self.default_mirror_netloc()

        self.mirrors_path: List[str] = []

        # accessibility
        self.offline = False
        self.proxy = OlahRuleList.from_list(DEFAULT_PROXY_RULES)
        self.cache = OlahRuleList.from_list(DEFAULT_CACHE_RULES)

        if path is not None:
            self.read_toml(path)
    
    def _is_specific_addr(self, host: Union[List[str], str]) -> bool:
        if isinstance(host, str):
            return host not in ['0.0.0.0', '::']
        else:
            return False

    def default_mirror_scheme(self, ssl_key: Optional[str] = None) -> str:
        ssl_key = self.ssl_key if ssl_key is None else ssl_key
        return "http" if ssl_key is None else "https"

    def default_mirror_netloc(
        self,
        host: Optional[Union[List[str], str]] = None,
        port: Optional[int] = None,
    ) -> str:
        host = self.host if host is None else host
        port = self.port if port is None else port
        default_host = host if self._is_specific_addr(host) else "localhost"
        return f"{default_host}:{port}"

    def hf_url_base(self) -> str:
        return f"{self.hf_scheme}://{self.hf_netloc}"

    def hf_lfs_url_base(self) -> str:
        return f"{self.hf_scheme}://{self.hf_lfs_netloc}"

    def mirror_url_base(self) -> str:
        return f"{self.mirror_scheme}://{self.mirror_netloc}"

    def mirror_lfs_url_base(self) -> str:
        return f"{self.mirror_scheme}://{self.mirror_lfs_netloc}"

    def empty_str(self, s: str) -> Optional[str]:
        if s == "":
            return None
        else:
            return s

    def read_toml(self, path: str) -> None:
        config = toml.load(path)

        if "basic" in config:
            basic = config["basic"]
            previous_default_mirror_scheme = self.default_mirror_scheme()
            previous_default_mirror_netloc = self.default_mirror_netloc()

            self.host = basic.get("host", self.host)
            self.port = basic.get("port", self.port)
            self.ssl_key = self.empty_str(basic.get("ssl-key", self.ssl_key))
            self.ssl_cert = self.empty_str(basic.get("ssl-cert", self.ssl_cert))
            self.repos_path = basic.get("repos-path", self.repos_path)
            self.cache_size_limit = convert_to_bytes(basic.get("cache-size-limit", self.cache_size_limit))
            self.cache_clean_strategy = basic.get("cache-clean-strategy", self.cache_clean_strategy)
            self.cache_compression = basic.get("cache-compression", self.cache_compression)
            self.cache_block_size = convert_to_bytes(basic.get("cache-block-size", self.cache_block_size))
            self.cache_chunk_size = convert_to_bytes(basic.get("cache-chunk-size", self.cache_chunk_size))
            self.cache_redirect_model = basic.get("cache-redirect-model", self.cache_redirect_model)
            self.xet_passthrough = basic.get("xet-passthrough", self.xet_passthrough)
            xet_min_size = convert_to_bytes(
                basic.get("xet-passthrough-min-size", self.xet_passthrough_min_size)
            )
            if xet_min_size is not None:
                self.xet_passthrough_min_size = xet_min_size
            self.metadata_cache_ttl = basic.get("metadata-cache-ttl", self.metadata_cache_ttl)
            self.metadata_stale_if_error = basic.get("metadata-stale-if-error", self.metadata_stale_if_error)

            # BitTorrent subsystem (olah[bt]); all keys optional.
            self.bt_data_path = basic.get("bt-data-path", self.bt_data_path)
            self.bt_max_size = convert_to_bytes(basic.get("bt-max-size", self.bt_max_size))
            self.bt_listen_port = basic.get("bt-listen-port", self.bt_listen_port)
            self.bt_dht = basic.get("bt-dht", self.bt_dht)
            self.bt_sources = basic.get("bt-sources", self.bt_sources)
            self.bt_catalog_ttl = basic.get("bt-catalog-ttl", self.bt_catalog_ttl)
            self.bt_negative_ttl = basic.get("bt-negative-ttl", self.bt_negative_ttl)
            self.bt_seed_scan_interval = basic.get("bt-seed-scan-interval", self.bt_seed_scan_interval)
            self.bt_seed_cleanup = basic.get("bt-seed-cleanup", self.bt_seed_cleanup)
            self.bt_fetch_timeout = basic.get("bt-fetch-timeout", self.bt_fetch_timeout)
            self.bt_settings_writable = basic.get("bt-settings-writable", self.bt_settings_writable)
            self.bt_worker_grace = basic.get("bt-worker-grace", self.bt_worker_grace)

            self.hf_scheme = basic.get("hf-scheme", self.hf_scheme)
            self.hf_netloc = basic.get("hf-netloc", self.hf_netloc)
            self.hf_lfs_netloc = basic.get("hf-lfs-netloc", self.hf_lfs_netloc)

            if "mirror-scheme" in basic:
                self.mirror_scheme = basic["mirror-scheme"]
            elif self.mirror_scheme == previous_default_mirror_scheme:
                self.mirror_scheme = self.default_mirror_scheme()

            if "mirror-netloc" in basic:
                self.mirror_netloc = basic["mirror-netloc"]
            elif self.mirror_netloc == previous_default_mirror_netloc:
                self.mirror_netloc = self.default_mirror_netloc()

            if "mirror-lfs-netloc" in basic:
                self.mirror_lfs_netloc = basic["mirror-lfs-netloc"]
            elif self.mirror_lfs_netloc == previous_default_mirror_netloc:
                self.mirror_lfs_netloc = self.default_mirror_netloc()

            self.mirrors_path = basic.get("mirrors-path", self.mirrors_path)

        if "accessibility" in config:
            accessibility = config["accessibility"]
            self.offline = accessibility.get("offline", self.offline)
            self.proxy = OlahRuleList.from_list(accessibility.get("proxy", DEFAULT_PROXY_RULES))
            self.cache = OlahRuleList.from_list(accessibility.get("cache", DEFAULT_CACHE_RULES))
