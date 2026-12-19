# coding=utf-8
# Copyright 2024 XiaHan
#
# Use of this source code is governed by an MIT-style
# license that can be found in the LICENSE file or at
# https://opensource.org/licenses/MIT.

"""Optional BitTorrent subsystem (olah[bt]).

Importing this package must never require libtorrent: ``libtorrent_available``
answers lazily and every module that touches the library imports it inside
functions. Without the extra, olah behaves exactly as before.
"""

from typing import Optional


def libtorrent_available() -> bool:
    """True when the optional ``libtorrent`` extra is importable."""
    try:
        import libtorrent  # noqa: F401
    except Exception:
        return False
    return True


def libtorrent_version() -> Optional[str]:
    """libtorrent version string, or None when unavailable."""
    try:
        import libtorrent as lt
    except Exception:
        return None
    return getattr(lt, "__version__", None)
