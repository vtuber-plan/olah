# coding=utf-8
# Copyright 2024 XiaHan
#
# Use of this source code is governed by an MIT-style
# license that can be found in the LICENSE file or at
# https://opensource.org/licenses/MIT.

"""Docker wiring tests for the optional BT subsystem.

Deterministic: file/ TOML checks only, no Docker daemon or libtorrent needed.
"""

from pathlib import Path

import toml

from olah.configs import OlahConfig

ROOT = Path(__file__).resolve().parents[1]
SOURCE_DOCKERFILE = ROOT / "docker" / "build@source" / "dockerfile"
PYPI_DOCKERFILE = ROOT / "docker" / "build@pypi" / "dockerfile"
COMPOSE = ROOT / "docker" / "up" / "docker-compose.yml"
COMPOSE_CONFIG = ROOT / "docker" / "up" / "configs.toml"
FULL_CONFIGS = ROOT / "assets" / "full_configs.toml"


def test_full_configs_declares_bt_keys_with_code_defaults():
    """Every documented bt-* key must exist in the full config template and
    match the code default, so the template cannot drift from configs.py."""
    config = OlahConfig()
    basic = toml.load(FULL_CONFIGS)["basic"]
    expected = {
        "bt-data-path": config.bt_data_path,
        "bt-listen-port": config.bt_listen_port,
        "bt-dht": config.bt_dht,
        "bt-sources": config.bt_sources,
        "bt-catalog-ttl": config.bt_catalog_ttl,
        "bt-negative-ttl": config.bt_negative_ttl,
        "bt-seed-scan-interval": config.bt_seed_scan_interval,
        "bt-seed-cleanup": config.bt_seed_cleanup,
        "bt-fetch-timeout": config.bt_fetch_timeout,
        "bt-settings-writable": config.bt_settings_writable,
        "bt-worker-grace": config.bt_worker_grace,
    }
    for key, default in expected.items():
        assert key in basic, f"assets/full_configs.toml is missing {key}"
        assert basic[key] == default
    # bt-max-size defaults to None (no cap): absent, not a bogus value.
    assert "bt-max-size" not in basic


def test_source_dockerfile_installs_bt_extra():
    text = SOURCE_DOCKERFILE.read_text()
    assert 'pip3 install --no-cache-dir -e ".[bt]"' in text


def test_pypi_dockerfile_default_and_override():
    text = PYPI_DOCKERFILE.read_text()
    # Default stays the plain upstream release (no BT); the override lets a
    # build opt into the extra, e.g. OLAH_SOURCE='olah[bt]==0.5.2'.
    assert "ARG OLAH_SOURCE=olah==0.5.2" in text
    assert "${OLAH_SOURCE}" in text


def test_compose_wires_bt_ports_volume_and_env():
    text = COMPOSE.read_text()
    assert "- 6881:6881" in text  # TCP
    assert "- 6881:6881/udp" in text  # UDP
    assert "./bt-data:/data/bt-data" in text
    assert "USE_BT=${USE_BT:-false}" in text
    assert "BT_SEED_RATIO=${BT_SEED_RATIO:-0}" in text
    # Default stays the published image; OLAH_IMAGE selects a local [bt] build.
    assert "${OLAH_IMAGE:-xiahan2019/olah:latest}" in text


def test_compose_config_points_bt_data_at_volume():
    basic = toml.load(COMPOSE_CONFIG)["basic"]
    assert basic["bt-data-path"] == "/data/bt-data"
    assert basic["bt-listen-port"] == 6881
    # BT must stay opt-in: compose env defaults (not this file) control it.
    assert "bt-settings-writable" in basic
