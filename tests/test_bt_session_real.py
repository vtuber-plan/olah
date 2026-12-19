"""Real-libtorrent lifecycle test (no fakes): exercises the installed
libtorrent session API so a bindings mismatch (e.g. removed settings_pack)
fails here instead of only in Docker E2E. Skipped when libtorrent is absent."""
import pytest

lt = pytest.importorskip("libtorrent")

from olah.bt.engine import _session_settings


def test_real_session_lifecycle():
    settings = _session_settings(
        listen="127.0.0.1:0",  # ephemeral loopback port, no collisions
        user_agent="olah/test",
        enable_dht=False,  # no external network
    )
    assert settings["listen_interfaces"] == "127.0.0.1:0"
    assert settings["enable_dht"] is False
    assert isinstance(settings["alert_mask"], int)
    assert settings["alert_mask"] > 0

    session = lt.session(settings)
    try:
        assert session.is_listening()
        assert session.listen_port() > 0
        assert not session.is_dht_running()
        session.wait_for_alert(200)  # startup alerts
        session.pop_alerts()
    finally:
        # Real-libtorrent shutdown path used by _teardown_session.
        session.pause()
