"""Incident broadcasts retain context and preserve Slack delivery semantics."""
from unittest.mock import Mock

import pytest

from slack_health import SlackDeliveryError
from slack_notifier import SlackNotifier


@pytest.fixture
def notifier():
    notifier = SlackNotifier("", "C1")
    notifier._client = Mock()
    notifier._client.chat_postMessage.return_value = {"ts": "2.0", "channel": "C1"}
    notifier._client.chat_update.return_value = {"ts": "1.0", "channel": "C1"}
    return notifier


def test_broadcast_includes_context_and_stable_notification_id(notifier):
    message = "Still Failing After Five Minutes: prod/api readiness fails"
    assert notifier.send_alert("critical", "Pod Not Ready", message, "prod",
                               thread_ts="1.0", reply_broadcast=True,
                               notification_id="incident-update") == "2.0"
    payload = notifier._client.chat_postMessage.call_args.kwargs
    assert payload["reply_broadcast"] is True
    assert payload["thread_ts"] == "1.0"
    assert payload["client_msg_id"] == "incident-update"
    assert "Critical" in payload["text"]
    assert "Pod Not Ready" in payload["text"]
    assert "prod" in payload["text"]
    assert message in payload["text"]


@pytest.mark.parametrize("kwargs", [
    {}, {"thread_ts": "1.0"}, {"reply_broadcast": True},
    {"message_ts": "1.0", "reply_broadcast": True, "thread_ts": "1.0"},
])
def test_only_explicit_new_thread_replies_broadcast(notifier, kwargs):
    notifier.send_alert("warning", "Pod Not Ready", "Readiness fails", **kwargs)
    method = notifier._client.chat_update if kwargs.get("message_ts") else notifier._client.chat_postMessage
    payload = method.call_args.kwargs
    assert "reply_broadcast" not in payload
    if kwargs.get("message_ts"):
        assert "thread_ts" not in payload
        assert "client_msg_id" not in payload
    assert payload["text"] == ":large_yellow_circle: Pod Not Ready"


@pytest.mark.parametrize("message_ts,error_code,expected", [
    ("1.0", "message_not_found", "MissingSlackMessage"),
    (None, "message_not_found", "RuntimeError"),
    (None, "thread_not_found", "MissingSlackThread"),
    ("1.0", "cant_update_message", "RuntimeError"),
])
def test_missing_message_mapping_is_specific(notifier, message_ts, error_code, expected):
    error = RuntimeError("private message contents")
    error.response = {"error": error_code}
    method = notifier._client.chat_update if message_ts else notifier._client.chat_postMessage
    method.side_effect = error
    with pytest.raises(SlackDeliveryError) as raised:
        notifier.send_alert("warning", "Pod Not Ready", "Readiness fails",
                            message_ts=message_ts, thread_ts="1.0",
                            reply_broadcast=True, raise_on_error=True)
    assert raised.value.error_type == expected
    assert notifier.health.status()["outbound"]["failures"] == 1


def test_delivery_failure_without_raise_still_returns_none(notifier):
    error = RuntimeError("private message contents")
    error.response = {"error": "message_not_found"}
    notifier._client.chat_update.side_effect = error
    assert notifier.send_alert("warning", "Pod Not Ready", "Readiness fails", message_ts="1.0") is None
