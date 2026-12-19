# coding=utf-8
# Copyright 2024 XiaHan
#
# Use of this source code is governed by an MIT-style
# license that can be found in the LICENSE file or at
# https://opensource.org/licenses/MIT.

"""Request-path adapter between olah.proxy.files and the BT manager.

``BtRequestSource`` is constructed ONLY from fully-eligible contexts: a GET on
a cacheable route, a resolved 40-hex lowercase commit, an LFS file whose raw
``lfs.oid`` (64 hex) is known. It never blocks a response: triggering
acquisition is fire-and-forget, and per-block reads happen under the existing
``.dl.lock`` with any failure falling through to HTTP before a byte is yielded.
"""

from dataclasses import dataclass
import os
from typing import Optional

from olah.bt.engine import BtManager
from olah.bt.models import BtFileContext, is_commit_40, is_sha256_hex
from olah.utils.logging import build_logger

logger = build_logger("olah", "olah.log", logger_dir=os.environ.get("OLAH_LOG_PATH", "./logs"))


@dataclass
class BtRequestSource:
    """What the block-streaming path needs: the file context + the manager."""

    manager: BtManager
    ctx: BtFileContext
    # Snapshot of the request-time decision; BT state may change mid-response
    # but already-verified reads stay valid (manifests re-validate per block).
    use_bt: bool

    def trigger_acquisition(self) -> None:
        """Background warm: never awaited, never blocks the response."""
        try:
            self.manager.trigger_acquisition(self.ctx)
        except Exception:
            logger.exception("BT acquisition trigger failed")

    def notify_cache_complete(self) -> None:
        try:
            self.manager.notify_cache_complete(self.ctx)
        except Exception:
            logger.exception("BT cache-complete notify failed")

    async def read_verified_block(
        self, block_index: int, block_start: int, block_end: int
    ) -> Optional[bytes]:
        """Digest-verified block slice from a verified local BT copy.

        Returns None on ANY problem (caller falls back to HTTP). Never raises,
        never yields unverified bytes.
        """
        try:
            return await self.manager.read_verified_block(
                self.ctx, block_index, block_start, block_end
            )
        except Exception:
            logger.exception("BT verified block read failed")
            return None


def _get_manager(app) -> Optional[BtManager]:
    return getattr(app.state, "bt_manager", None)


def build_bt_source(
    app,
    repo_type: str,
    org: Optional[str],
    repo: str,
    commit: Optional[str],
    file_path: str,
    file_size: int,
    lfs_oid: Optional[str],
    allow_cache: bool,
    method: str,
) -> Optional[BtRequestSource]:
    """Eligibility gate. Returns None whenever BT must not touch the request.

    Skipped: HEAD requests, non-LFS files (no raw lfs.oid), uncacheable routes,
    offline mode, disabled BT, and contexts without a 40-hex commit.
    """
    if method != "GET":
        return None
    if not allow_cache:
        return None
    if not is_commit_40(commit) or not is_sha256_hex(lfs_oid):
        return None
    if file_size < 0:
        return None
    from olah.utils.upstream_fallback import is_offline

    if is_offline(app):
        return None
    manager = _get_manager(app)
    if manager is None or not manager.is_available():
        return None
    try:
        use_bt, _seed_ratio, _ = manager.settings.effective()
    except ValueError:
        return None
    if not use_bt:
        return None
    ctx = BtFileContext(
        repo_type=repo_type,
        org=org,
        repo=repo,
        commit=commit,
        file_path=file_path,
        file_size=int(file_size),
        expected_sha256=lfs_oid,
    )
    return BtRequestSource(manager=manager, ctx=ctx, use_bt=use_bt)
