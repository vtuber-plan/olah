# coding=utf-8
# Copyright 2024 XiaHan
#
# Use of this source code is governed by an MIT-style
# license that can be found in the LICENSE file or at
# https://opensource.org/licenses/MIT.

"""Settings store tests: atomic persistence, env precedence, field locks."""

import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from olah.bt.settings import BtSettings  # noqa: E402


def _make_settings(tmp_path):
    bt_dir = tmp_path / "bt-data"
    bt_dir.mkdir()
    return BtSettings(str(bt_dir)), bt_dir


def test_defaults(tmp_path):
    settings, _ = _make_settings(tmp_path)
    use_bt, ratio, overrides = settings.effective()
    assert use_bt is False
    assert ratio == 0
    assert overrides == {"USE_BT": False, "BT_SEED_RATIO": False}


def test_set_and_persist_atomic(tmp_path):
    settings, bt_dir = _make_settings(tmp_path)
    settings.set(use_bt=True)
    settings.save()
    path = bt_dir / "settings.json"
    assert path.exists()
    data = json.loads(path.read_text())
    assert data == {"use_bt": True, "seed_ratio": 0}
    # Reload reads the same values.
    settings2 = BtSettings(str(bt_dir))
    assert settings2.stored() == {"use_bt": True, "seed_ratio": 0}
    # No temp files left behind.
    assert not list(bt_dir.glob("*.tmp.*"))


def test_corrupt_store_falls_back_to_defaults(tmp_path):
    settings, bt_dir = _make_settings(tmp_path)
    (bt_dir / "settings.json").write_text("{not json", encoding="utf-8")
    settings2 = BtSettings(str(bt_dir))
    assert settings2.stored() == {"use_bt": False, "seed_ratio": 0}


def test_env_overrides_stored(tmp_path, monkeypatch):
    settings, _ = _make_settings(tmp_path)
    settings.set(use_bt=True, seed_ratio=5)
    # No env: stored values win.
    monkeypatch.delenv("USE_BT", raising=False)
    monkeypatch.delenv("BT_SEED_RATIO", raising=False)
    use_bt, ratio, overrides = settings.effective()
    assert (use_bt, ratio, overrides) == (True, 5, {"USE_BT": False, "BT_SEED_RATIO": False})


def test_env_locks_only_its_field(tmp_path, monkeypatch):
    settings, _ = _make_settings(tmp_path)
    settings.set(use_bt=True, seed_ratio=5)
    # USE_BT=true locks use_bt to True even though stored says True anyway;
    # flip stored and env still wins.
    settings.set(use_bt=False)
    monkeypatch.setenv("USE_BT", "true")
    monkeypatch.delenv("BT_SEED_RATIO", raising=False)
    use_bt, ratio, overrides = settings.effective()
    assert use_bt is True
    assert ratio == 5
    assert overrides["USE_BT"] is True
    assert overrides["BT_SEED_RATIO"] is False


def test_env_seed_ratio_lock(tmp_path, monkeypatch):
    settings, _ = _make_settings(tmp_path)
    settings.set(seed_ratio=1)
    monkeypatch.delenv("USE_BT", raising=False)
    monkeypatch.setenv("BT_SEED_RATIO", "10")
    _use_bt, ratio, overrides = settings.effective()
    assert ratio == 10
    assert overrides["BT_SEED_RATIO"] is True


def test_invalid_env_raises_not_silently_disabled(tmp_path, monkeypatch):
    settings, _ = _make_settings(tmp_path)
    monkeypatch.setenv("USE_BT", "maybe")
    with pytest.raises(ValueError):
        settings.effective()
    monkeypatch.setenv("USE_BT", "true")
    monkeypatch.setenv("BT_SEED_RATIO", "7")
    with pytest.raises(ValueError):
        settings.effective()
