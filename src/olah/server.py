# coding=utf-8
# Copyright 2024 XiaHan
#
# Use of this source code is governed by an MIT-style
# license that can be found in the LICENSE file or at
# https://opensource.org/licenses/MIT.

import argparse
import os
import sys
import time
from contextlib import asynccontextmanager
from typing import Sequence, Union

import httpx
import fastapi.concurrency
from fastapi import FastAPI
from fastapi.templating import Jinja2Templates
from fastapi_utils.tasks import repeat_every

from olah.configs import OlahConfig
from olah.constants import OLAH_CODE_DIR
from olah.errors import UpstreamRateLimited, error_page_not_found
from olah.server_routes import (
    cdn_proxy_common,
    commits_proxy_common,
    file_get_common,
    file_head_common,
    lfs_proxy_common,
    meta_proxy_common,
    pathsinfo_proxy_common,
    router,
    tree_proxy_common,
)
from olah.utils.disk_utils import (
    convert_bytes_to_human_readable,
    convert_to_bytes,
    evict_cache_to_limit,
)
from olah.utils.logging import build_logger
from olah.utils.upstream_fallback import UpstreamFallbackMiddleware


BASE_SETTINGS = False
if not BASE_SETTINGS:
    try:
        from pydantic import BaseSettings
        BASE_SETTINGS = True
    except ImportError:
        BASE_SETTINGS = False

if not BASE_SETTINGS:
    try:
        from pydantic_settings import BaseSettings
        BASE_SETTINGS = True
    except ImportError:
        BASE_SETTINGS = False

if not BASE_SETTINGS:
    raise Exception("Cannot import BaseSettings from pydantic or pydantic-settings")


logger = None


def normalize_server_host(host: Union[str, Sequence[str]]) -> str:
    if isinstance(host, str):
        host_candidates = host.split(",")
    else:
        host_candidates = list(host)

    normalized_hosts = [str(item).strip() for item in host_candidates if str(item).strip()]
    if len(normalized_hosts) == 0:
        raise ValueError("Host cannot be empty.")
    if len(normalized_hosts) > 1:
        raise ValueError(
            "Multiple hosts are not supported by uvicorn.run. Please run one Olah instance per host."
        )
    return normalized_hosts[0]


async def check_connection(url: str) -> bool:
    try:
        async with httpx.AsyncClient(follow_redirects=True) as client:
            response = await client.request(
                method="HEAD",
                url=url,
                timeout=10,
            )
        return 200 <= response.status_code < 400
    except httpx.HTTPError:
        return False


@repeat_every(seconds=60 * 5)
async def check_hf_connection() -> None:
    if app.state.app_settings.config.offline:
        return
    scheme = app.state.app_settings.config.hf_scheme
    netloc = app.state.app_settings.config.hf_netloc
    hf_online_status = await check_connection(
        f"{scheme}://{netloc}/datasets/Salesforce/wikitext/resolve/main/.gitattributes"
    )
    if not hf_online_status:
        print("Failed to reach Huggingface Site.", file=sys.stderr)


@repeat_every(seconds=60 * 60)
async def check_disk_usage() -> None:
    if app.state.app_settings.config.offline:
        return
    if app.state.app_settings.config.cache_size_limit is None:
        return

    limit_size = app.state.app_settings.config.cache_size_limit
    strategy = app.state.app_settings.config.cache_clean_strategy
    repos_path = app.state.app_settings.config.repos_path

    # The whole scan + evict is synchronous (os.walk + shutil.rmtree); run it off
    # the event loop so a TB-scale cache tree doesn't stall request handling. The
    # collector does ONE walk for both total size and eviction candidates, evicts
    # whole cache entries (never individual block files), and skips any entry
    # whose meta.lock is held (in active open/create/resize).
    after_size = await fastapi.concurrency.run_in_threadpool(
        evict_cache_to_limit, repos_path, limit_size, strategy
    )
    print(
        f"Cache cleanup: Limit={convert_bytes_to_human_readable(limit_size)}, "
        f"Current={convert_bytes_to_human_readable(after_size)}, Strategy={strategy}."
    )


@asynccontextmanager
async def lifespan(app: FastAPI):
    await check_hf_connection()
    await check_disk_usage()
    # Optional BitTorrent subsystem (olah[bt]). Missing libtorrent, owner-lock
    # contention, or multiple workers degrade to available=False -- olah then
    # serves exactly as before. Config errors (nested paths) fail startup loudly.
    from olah.bt.engine import BtManager

    bt_manager = BtManager(app.state.app_settings.config)
    app.state.bt_manager = bt_manager
    try:
        await bt_manager.start()
        yield
    finally:
        await bt_manager.shutdown()


app = FastAPI(lifespan=lifespan, debug=False)
templates = Jinja2Templates(directory=os.path.join(OLAH_CODE_DIR, "static"))
app.state.templates = templates
app.state.logger = None
app.include_router(router)
app.add_middleware(UpstreamFallbackMiddleware)


class AppSettings(BaseSettings):
    config: OlahConfig = OlahConfig()


def _apply_config_from_env() -> None:
    """Populate app.state for worker processes.

    Single-process mode sets app.state.app_settings in init() (CLI args). But
    multi-worker mode (uvicorn --workers>1 or gunicorn) spawns workers that
    import this module fresh and never run cli()/init(); each worker rebuilds
    its config from the OLAH_CONFIG file path the master exported to the env.
    """
    cfg_path = os.environ.get("OLAH_CONFIG")
    if cfg_path is None or getattr(app.state, "app_settings", None) is not None:
        return
    global logger
    logger = build_logger("olah", "olah.log", logger_dir=os.environ.get("OLAH_LOG_PATH", "./logs"))
    app.state.logger = logger
    app.state.app_settings = AppSettings(config=OlahConfig(cfg_path))


_apply_config_from_env()


@app.exception_handler(404)
async def custom_404_handler(_, __):
    return error_page_not_found()


@app.exception_handler(UpstreamRateLimited)
async def upstream_rate_limited_handler(_, exc: UpstreamRateLimited):
    return exc.response()


def init():
    global logger
    parser = argparse.ArgumentParser(description="Olah Huggingface Mirror Server.")
    parser.add_argument("--config", "-c", type=str, default="")
    parser.add_argument("--host", type=str, default="localhost")
    parser.add_argument("--port", type=int, default=8090)
    parser.add_argument("--hf-scheme", type=str, default="https", help="The scheme of huggingface site (http or https)")
    parser.add_argument("--hf-netloc", type=str, default="huggingface.co")
    parser.add_argument("--hf-lfs-netloc", type=str, default="cdn-lfs.huggingface.co")
    parser.add_argument("--mirror-scheme", type=str, default="http", help="The scheme of mirror site (http or https)")
    parser.add_argument("--mirror-netloc", type=str, default="localhost:8090")
    parser.add_argument("--mirror-lfs-netloc", type=str, default="localhost:8090")
    parser.add_argument("--has-lfs-site", action="store_true")
    parser.add_argument("--ssl-key", type=str, default=None, help="The SSL key file path, if HTTPS is used")
    parser.add_argument("--ssl-cert", type=str, default=None, help="The SSL cert file path, if HTTPS is used")
    parser.add_argument("--repos-path", type=str, default="./repos", help="The folder to save cached repositories")
    parser.add_argument("--cache-size-limit", type=str, default="", help="The limit size of cache. (Example values: '100MB', '2GB', '500KB')")
    parser.add_argument("--cache-clean-strategy", type=str, default="LRU", help="The clean strategy of cache. ('LRU', 'FIFO', 'LARGE_FIRST')")
    parser.add_argument("--cache-compression", type=str, default="none", help="Compression algorithm for cache blocks. ('none', 'gzip', 'lzma')")
    parser.add_argument("--log-path", type=str, default="./logs", help="The folder to save logs")
    parser.add_argument("--metadata-cache-ttl", type=int, default=600, help="Seconds to reuse cached repo/revision metadata before revalidating against Hugging Face. 0 disables reuse (always revalidate).")
    parser.add_argument("--metadata-stale-if-error", type=int, default=86400, help="Seconds a caller's last confirmed repo access may still be used, serving from cache, when Hugging Face is rate-limiting or unavailable. 0 disables.")
    parser.add_argument("--workers", type=int, default=1, help="Number of worker processes. Default 1 (single process). Values >1 enable multi-process scaling for production throughput and require --config (each worker re-reads it).")
    args = parser.parse_args()

    logger = build_logger("olah", "olah.log", logger_dir=args.log_path)
    app.state.logger = logger

    def is_default_value(namespace, arg_name):
        if hasattr(namespace, arg_name):
            arg_value = getattr(namespace, arg_name)
            arg_default = parser.get_default(arg_name)
            return arg_value == arg_default
        return False

    if args.config != "":
        config = OlahConfig(args.config)
    else:
        config = OlahConfig()
        mirror_scheme_is_default = is_default_value(args, "mirror_scheme")
        mirror_netloc_is_default = is_default_value(args, "mirror_netloc")
        mirror_lfs_netloc_is_default = is_default_value(args, "mirror_lfs_netloc")

        if not is_default_value(args, "host"):
            config.host = args.host
        if not is_default_value(args, "port"):
            config.port = args.port

        if not is_default_value(args, "ssl_key"):
            config.ssl_key = args.ssl_key
        if not is_default_value(args, "ssl_cert"):
            config.ssl_cert = args.ssl_cert

        if not is_default_value(args, "repos_path"):
            config.repos_path = args.repos_path
        if not is_default_value(args, "hf_scheme"):
            config.hf_scheme = args.hf_scheme
        if not is_default_value(args, "hf_netloc"):
            config.hf_netloc = args.hf_netloc
        if not is_default_value(args, "hf_lfs_netloc"):
            config.hf_lfs_netloc = args.hf_lfs_netloc
        if not is_default_value(args, "mirror_scheme"):
            config.mirror_scheme = args.mirror_scheme
        if not is_default_value(args, "mirror_netloc"):
            config.mirror_netloc = args.mirror_netloc
        if not is_default_value(args, "mirror_lfs_netloc"):
            config.mirror_lfs_netloc = args.mirror_lfs_netloc
        if not is_default_value(args, "cache_size_limit"):
            config.cache_size_limit = convert_to_bytes(args.cache_size_limit)
        if not is_default_value(args, "cache_clean_strategy"):
            config.cache_clean_strategy = args.cache_clean_strategy
        if not is_default_value(args, "cache_compression"):
            config.cache_compression = args.cache_compression
        if not is_default_value(args, "metadata_cache_ttl"):
            config.metadata_cache_ttl = args.metadata_cache_ttl
        if not is_default_value(args, "metadata_stale_if_error"):
            config.metadata_stale_if_error = args.metadata_stale_if_error

        config.host = normalize_server_host(config.host)

        if mirror_scheme_is_default:
            config.mirror_scheme = config.default_mirror_scheme()
        else:
            config.mirror_scheme = args.mirror_scheme

        if mirror_netloc_is_default:
            config.mirror_netloc = config.default_mirror_netloc()
        else:
            config.mirror_netloc = args.mirror_netloc

        if mirror_lfs_netloc_is_default:
            if not args.has_lfs_site and not mirror_netloc_is_default:
                config.mirror_lfs_netloc = config.mirror_netloc
            else:
                config.mirror_lfs_netloc = config.default_mirror_netloc()
        else:
            config.mirror_lfs_netloc = args.mirror_lfs_netloc

    config.host = normalize_server_host(config.host)

    if is_default_value(args, "host"):
        args.host = config.host
    if is_default_value(args, "port"):
        args.port = config.port
    if is_default_value(args, "ssl_key"):
        args.ssl_key = config.ssl_key
    if is_default_value(args, "ssl_cert"):
        args.ssl_cert = config.ssl_cert
    if is_default_value(args, "repos_path"):
        args.repos_path = config.repos_path

    if is_default_value(args, "hf_scheme"):
        args.hf_scheme = config.hf_scheme
    if is_default_value(args, "hf_netloc"):
        args.hf_netloc = config.hf_netloc
    if is_default_value(args, "hf_lfs_netloc"):
        args.hf_lfs_netloc = config.hf_lfs_netloc
    if is_default_value(args, "mirror_scheme"):
        args.mirror_scheme = config.mirror_scheme
    if is_default_value(args, "mirror_netloc"):
        args.mirror_netloc = config.mirror_netloc
    if is_default_value(args, "mirror_lfs_netloc"):
        args.mirror_lfs_netloc = config.mirror_lfs_netloc

    if is_default_value(args, "cache_size_limit"):
        args.cache_size_limit = config.cache_size_limit
    if is_default_value(args, "cache_clean_strategy"):
        args.cache_clean_strategy = config.cache_clean_strategy
    if is_default_value(args, "cache_compression"):
        args.cache_compression = config.cache_compression

    args.host = normalize_server_host(args.host)
    config.host = args.host

    print(args)
    if config.cache_size_limit is not None:
        logger.info(
            f"""
======== WARNING ========
Due to the cache_size_limit parameter being set, Olah will periodically delete cache files.
Please ensure that the cache directory specified in repos_path '{config.repos_path}' is correct.
Incorrect settings may result in unintended file deletion and loss!!! !!!
========================="""
        )
        for _ in range(10):
            time.sleep(0.2)

    app.state.app_settings = AppSettings(config=config)
    return args


def run_server(args):
    import uvicorn

    # ``workers``/``config``/``log_path`` may be absent on hand-built argument
    # namespaces (tests, programmatic callers); the argparse defaults are
    # single-process, no config file, ./logs.
    workers = getattr(args, "workers", 1)
    if workers > 1:
        # Multi-worker: uvicorn spawns worker processes that re-import this
        # module, so config must come from a file (passed via OLAH_CONFIG) rather
        # than CLI args. The cache dir is multi-process safe (portalocker locks).
        config_path = getattr(args, "config", "")
        if not config_path:
            raise ValueError("--workers > 1 requires --config <toml>; each worker re-reads it.")
        os.environ["OLAH_CONFIG"] = config_path
        os.environ.setdefault("OLAH_LOG_PATH", getattr(args, "log_path", "./logs"))
        # BT is single-process only: parallel workers would each open a session
        # on the same bt-data dir. Disable it up front; each worker's lifespan
        # then reports available=False reason=multi_worker.
        os.environ["OLAH_BT_DISABLED"] = "1"
        print(
            "WARNING: multi-worker mode disables the BitTorrent subsystem "
            "(olah[bt] is single-process only). Olah serves exactly as without it.",
            file=sys.stderr,
        )
        uvicorn.run(
            "olah.server:app",
            host=args.host,
            port=args.port,
            workers=workers,
            log_level="info",
            reload=False,
            ssl_keyfile=args.ssl_key,
            ssl_certfile=args.ssl_cert,
        )
    else:
        uvicorn.run(
            app,
            host=args.host,
            port=args.port,
            log_level="info",
            reload=False,
            ssl_keyfile=args.ssl_key,
            ssl_certfile=args.ssl_cert,
        )


def _run_cli():
    args = init()
    run_server(args)


def main():
    _run_cli()


def cli():
    _run_cli()


if __name__ == "__main__":
    main()
