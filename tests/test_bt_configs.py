# coding=utf-8
# Copyright 2024 XiaHan
#
# Use of this source code is governed by an MIT-style
# license that can be found in the LICENSE file or at
# https://opensource.org/licenses/MIT.

"""Config, env, and import-hygiene tests for the optional BT subsystem.

Deterministic: no libtorrent required (the whole point is that olah works
without the extra).
"""

import os
import sys
from pathlib import Path

import pytest

from olah.bt.settings import VALID_SEED_RATIOS, parse_seed_ratio_env, parse_use_bt_env
from olah.configs import OlahConfig
from olah.bt.engine import BtManager

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))


def test_bt_config_defaults():
    config = OlahConfig()
    assert config.bt_data_path == "./bt-data"
    assert config.bt_max_size is None
    assert config.bt_listen_port == 6881
    assert config.bt_dht is True
    assert config.bt_sources == "pirateface,openface"
    assert config.bt_catalog_ttl == 600
    assert config.bt_negative_ttl == 86400
    assert config.bt_seed_scan_interval == 300
    assert config.bt_seed_cleanup is True
    assert config.bt_settings_writable is True
    assert config.bt_worker_grace == 5


def test_bt_config_toml(tmp_path):
    toml_path = tmp_path / "config.toml"
    toml_path.write_text(
        "[basic]\n"
        'bt-data-path = "/srv/bt"\n'
        "bt-max-size = \"10GB\"\n"
        "bt-listen-port = 6882\n"
        "bt-dht = false\n"
        'bt-sources = "pirateface"\n'
        "bt-catalog-ttl = 60\n"
        "bt-settings-writable = false\n",
        encoding="utf-8",
    )
    config = OlahConfig(str(toml_path))
    assert config.bt_data_path == "/srv/bt"
    assert config.bt_max_size == 10 * 1024**3
    assert config.bt_listen_port == 6882
    assert config.bt_dht is False
    assert config.bt_sources == "pirateface"
    assert config.bt_catalog_ttl == 60
    assert config.bt_settings_writable is False


def test_bt_data_path_nesting_rejected(tmp_path):
    repos = tmp_path / "repos"
    nested = repos / "bt-data"
    config = OlahConfig()
    config.repos_path = str(repos)
    config.bt_data_path = str(nested)
    with pytest.raises(ValueError):
        BtManager.validate_paths(config)
    # And the other direction: repos inside bt-data is equally fatal.
    config2 = OlahConfig()
    config2.repos_path = tmp_path / "repos"
    config2.bt_data_path = tmp_path
    with pytest.raises(ValueError):
        BtManager.validate_paths(config2)
    # Equal paths are nonsense too.
    config3 = OlahConfig()
    config3.repos_path = tmp_path / "same"
    config3.bt_data_path = tmp_path / "same"
    with pytest.raises(ValueError):
        BtManager.validate_paths(config3)
    # Disjoint paths are fine.
    config4 = OlahConfig()
    config4.repos_path = tmp_path / "a"
    config4.bt_data_path = tmp_path / "b"
    BtManager.validate_paths(config4)


def test_env_use_bt_valid_values(monkeypatch):
    monkeypatch.setenv("USE_BT", "true")
    assert parse_use_bt_env(os.environ["USE_BT"]) is True
    monkeypatch.setenv("USE_BT", " False ")
    assert parse_use_bt_env(os.environ["USE_BT"]) is False
    monkeypatch.setenv("USE_BT", "false")
    assert parse_use_bt_env(os.environ["USE_BT"]) is False


def test_env_use_bt_invalid_fails(monkeypatch):
    monkeypatch.setenv("USE_BT", "yes")
    with pytest.raises(ValueError):
        parse_use_bt_env(os.environ["USE_BT"])
    monkeypatch.setenv("USE_BT", "1")
    with pytest.raises(ValueError):
        parse_use_bt_env(os.environ["USE_BT"])


def test_env_seed_ratio_valid_values(monkeypatch):
    for value, expected in [("0", 0), ("1", 1), ("2", 2), ("5", 5), ("10", 10), ("-1", -1)]:
        assert parse_seed_ratio_env(value) == expected
    assert parse_seed_ratio_env(None) is None


def test_env_seed_ratio_invalid_fails(monkeypatch):
    for bad in ("3", "true", "", "2.5", "01x"):
        with pytest.raises(ValueError):
            parse_seed_ratio_env(bad)


def test_valid_seed_ratios_exposed():
    assert VALID_SEED_RATIOS == [0, 1, 2, 5, 10, -1]


def test_import_without_libtorrent():
    """Importing olah and the bt package must work without libtorrent."""
    try:
        import libtorrent  # noqa: F401

        pytest.skip("libtorrent installed; import-without-extra not testable here")
    except Exception:
        pass
    from olah.bt import libtorrent_available, libtorrent_version

    assert libtorrent_available() is False
    assert libtorrent_version() is None
    # Manager construction still works; reports missing until started.
    manager = BtManager(OlahConfig())
    assert manager.is_available() is False


def test_default_config_bt_inert():
    """Default settings: BT off, ratio 0, nothing started."""
    config = OlahConfig()
    manager = BtManager(config)
    # Nothing started: no session thread, unavailable.
    assert manager._thread is None
    status = manager.api_status()
    assert status["effective"]["use_bt"] is False
    assert status["effective"]["seed_ratio"] == 0
    assert status["available"] is False
