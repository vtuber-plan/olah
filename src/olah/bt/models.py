# coding=utf-8
# Copyright 2024 XiaHan
#
# Use of this source code is governed by an MIT-style
# license that can be found in the LICENSE file or at
# https://opensource.org/licenses/MIT.

"""Data model for the optional BitTorrent subsystem."""

from dataclasses import dataclass, field
from typing import List, Optional


@dataclass(frozen=True)
class TorrentFile:
    """One file inside a torrent listing, as advertised by the provider."""

    path: str
    size: Optional[int] = None
    sha256: Optional[str] = None


@dataclass(frozen=True)
class TorrentListing:
    """A torrent published by a catalog provider for a repo revision."""

    source: str
    repo_type: str
    # repo_id is the canonical HF id (org/repo, or repo for canonical repos).
    repo_id: str
    # 40-char lowercase commit; listings without one are never eligible.
    revision: str
    infohash_v1: Optional[str] = None
    infohash_v2: Optional[str] = None
    magnet: Optional[str] = None
    torrent_url: Optional[str] = None
    trackers: List[str] = field(default_factory=list)
    files: List[TorrentFile] = field(default_factory=list)
    subset: Optional[str] = None


@dataclass(frozen=True)
class BtFileContext:
    """A single LFS file eligible for BT acquisition.

    Built only from fully-eligible request contexts: a resolved 40-char
    lowercase commit and an expected SHA-256 taken from the raw ``lfs.oid``
    (64 hex). The SHA is NEVER derived from an arbitrary ETag.
    """

    repo_type: str
    org: Optional[str]
    repo: str
    commit: str
    file_path: str
    file_size: int
    expected_sha256: str

    @property
    def repo_id(self) -> str:
        if self.org:
            return f"{self.org}/{self.repo}"
        return self.repo

    def dedup_key(self) -> str:
        # Per-file interest/dedup key: an exact content identity.
        return "|".join(
            [
                self.repo_type,
                self.repo_id,
                self.commit,
                self.file_path,
                self.expected_sha256,
            ]
        )


COMMIT_RE = "0123456789abcdef"


def is_commit_40(value: Optional[str]) -> bool:
    return isinstance(value, str) and len(value) == 40 and all(c in COMMIT_RE for c in value)


def is_sha256_hex(value: Optional[str]) -> bool:
    return isinstance(value, str) and len(value) == 64 and all(c in COMMIT_RE for c in value)
