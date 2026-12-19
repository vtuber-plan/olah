# coding=utf-8
# Copyright 2024 XiaHan
#
# Use of this source code is governed by an MIT-style
# license that can be found in the LICENSE file or at
# https://opensource.org/licenses/MIT.

"""BT settings: persisted store + env overrides with strict validation.

Precedence (field-wise):
    use_bt     = env USE_BT (strict "true"/"false") ?? stored.use_bt ?? False
    seed_ratio = env BT_SEED_RATIO (strict 0,1,2,5,10,-1) ?? stored.seed_ratio ?? 0

An env override locks only its own field: the dashboard can still change the
other one, and the locked field is reported back in ``env_overrides`` so the
UI can disable just that control. Invalid env values fail fast (ValueError) at
startup rather than silently disabling BT.
"""

import json
import os
import threading
from typing import Any, Dict, Optional, Tuple

from olah.utils.logging import build_logger

VALID_SEED_RATIOS = [0, 1, 2, 5, 10, -1]

logger = build_logger("olah", "olah.log", logger_dir=os.environ.get("OLAH_LOG_PATH", "./logs"))


def parse_use_bt_env(value: Optional[str]) -> Optional[bool]:
    """Strict USE_BT parser: None when unset, ValueError on anything else."""
    if value is None:
        return None
    v = value.strip().lower()
    if v == "true":
        return True
    if v == "false":
        return False
    raise ValueError(f"Invalid USE_BT value: {value!r}. Expected 'true' or 'false'.")


def parse_seed_ratio_env(value: Optional[str]) -> Optional[int]:
    """Strict BT_SEED_RATIO parser: None when unset, ValueError on anything else."""
    if value is None:
        return None
    v = value.strip()
    try:
        ratio = int(v)
    except ValueError:
        raise ValueError(
            f"Invalid BT_SEED_RATIO value: {value!r}. "
            f"Expected one of {VALID_SEED_RATIOS}."
        )
    if ratio not in VALID_SEED_RATIOS:
        raise ValueError(
            f"Invalid BT_SEED_RATIO value: {value!r}. "
            f"Expected one of {VALID_SEED_RATIOS}."
        )
    return ratio


def validate_startup_env(strict_seed_ratio: bool = True) -> None:
    """Validate env overrides before startup creates any resource.

    Invalid USE_BT always raises; with strict_seed_ratio=False an invalid
    BT_SEED_RATIO only warns, matching the accepted-but-ignored seed-ratio
    scope of that configuration.
    """
    parse_use_bt_env(os.environ.get("USE_BT"))
    raw_ratio = os.environ.get("BT_SEED_RATIO")
    if raw_ratio is None:
        return
    if strict_seed_ratio:
        parse_seed_ratio_env(raw_ratio)
    else:
        try:
            parse_seed_ratio_env(raw_ratio)
        except ValueError as e:
            logger.warning(f"Ignoring BT_SEED_RATIO: {e}")


class BtSettings:
    """Atomic persisted settings at ``<bt_data_path>/settings.json``.

    Thread-safe: the manager and the request path read from different tasks.
    The store only holds operator-chosen values; env overrides are applied on
    read (``effective``), never written into the file.
    """

    def __init__(self, bt_data_path: str) -> None:
        self._path = os.path.join(bt_data_path, "settings.json")
        self._lock = threading.Lock()
        self._stored: Dict[str, Any] = {"use_bt": False, "seed_ratio": 0}
        self.load()

    # --- persistence -------------------------------------------------------

    def load(self) -> None:
        try:
            with open(self._path, "r", encoding="utf-8") as f:
                data = json.load(f)
        except (FileNotFoundError, json.JSONDecodeError, OSError):
            return
        stored = dict(self._stored)
        if isinstance(data, dict):
            if isinstance(data.get("use_bt"), bool):
                stored["use_bt"] = data["use_bt"]
            ratio = data.get("seed_ratio")
            if isinstance(ratio, int) and ratio in VALID_SEED_RATIOS:
                stored["seed_ratio"] = ratio
        with self._lock:
            self._stored = stored

    def save(self) -> None:
        """Atomically persist the stored settings (temp + os.replace)."""
        with self._lock:
            payload = dict(self._stored)
        directory = os.path.dirname(self._path)
        os.makedirs(directory, exist_ok=True)
        tmp_path = f"{self._path}.tmp.{os.getpid()}"
        with open(tmp_path, "w", encoding="utf-8") as f:
            json.dump(payload, f, indent=2)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp_path, self._path)

    # --- stored values -----------------------------------------------------

    def stored(self) -> Dict[str, Any]:
        with self._lock:
            return dict(self._stored)

    def set(self, use_bt: Optional[bool] = None, seed_ratio: Optional[int] = None) -> None:
        with self._lock:
            if use_bt is not None:
                self._stored["use_bt"] = bool(use_bt)
            if seed_ratio is not None:
                self._stored["seed_ratio"] = int(seed_ratio)

    # --- effective values ---------------------------------------------------

    @staticmethod
    def env_overrides() -> Dict[str, bool]:
        """Which fields are currently locked by environment variables."""
        return {
            "USE_BT": os.environ.get("USE_BT") is not None,
            "BT_SEED_RATIO": os.environ.get("BT_SEED_RATIO") is not None,
        }

    def effective(self) -> Tuple[bool, int, Dict[str, bool]]:
        """Returns (use_bt, seed_ratio, env_overrides).

        Raises ValueError on malformed env values; callers must surface that at
        startup so a typo never silently disables BT.
        """
        overrides = self.env_overrides()
        use_bt = parse_use_bt_env(os.environ.get("USE_BT"))
        if use_bt is None:
            use_bt = self._stored.get("use_bt", False)
        seed_ratio = parse_seed_ratio_env(os.environ.get("BT_SEED_RATIO"))
        if seed_ratio is None:
            seed_ratio = self._stored.get("seed_ratio", 0)
        return bool(use_bt), int(seed_ratio), overrides
