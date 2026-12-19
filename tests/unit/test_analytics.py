from unittest.mock import Mock

import pytest

from utils.analytics import Analytics


@pytest.fixture(autouse=True)
def isolate_preferences(monkeypatch, tmp_path):
    monkeypatch.setattr("utils.analytics.PB_PREFERENCES_PATH", tmp_path / "preferences.yaml")


def test_track_without_identify_omits_user_id(monkeypatch):
    captured = {}

    def fake_track(**kwargs):
        captured.update(kwargs)

    monkeypatch.setattr("utils.analytics.rudder_analytics.track", fake_track)

    analytics = Analytics()
    analytics.track("mcp_tools/call_success", {"k": "v"})

    assert captured.get("anonymous_id") is not None
    assert captured.get("event") == "mcp_tools/call_success"
    assert "user_id" not in captured


def test_track_with_identify_includes_user_id(monkeypatch):
    captured = {}
    identify = Mock()
    monkeypatch.setattr("utils.analytics.rudder_analytics.identify", identify)

    def fake_track(**kwargs):
        captured.update(kwargs)

    monkeypatch.setattr("utils.analytics.rudder_analytics.track", fake_track)

    analytics = Analytics()
    analytics.identify("user-123", {"email": "a@b.com"})
    analytics.track("mcp_tools/call_success", {"k": "v"})

    identify.assert_called_once_with(
        anonymous_id=analytics.anonymous_id,
        context=analytics.context,
        user_id="user-123",
        traits={"email": "a@b.com"},
    )
    assert captured.get("user_id") == "user-123"
