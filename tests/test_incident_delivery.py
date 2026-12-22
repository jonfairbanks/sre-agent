"""Incident routing keeps durable alert identities and evidence updates."""
from copy import deepcopy
from datetime import datetime, timezone
from unittest.mock import Mock, patch

import pytest

from notification_delivery import NotificationDelivery
from slack_notifier import SlackNotifier

NOW = datetime(2026, 1, 1, tzinfo=timezone.utc)
INCIDENT = "c484dcd6-6c01-40d8-a5bf-6a5740486275"


class Queue:
    def __init__(self, role, thread=None):
        self.payload = {"type": "crash_alert", "severity": "critical", "title": "Pod Crash",
                        "message": "Crash evidence", "incident_id": INCIDENT, "incident_role": role}
        self.thread = thread
        self.claimed = False
        self.events = []
        self.bind_ok = True
        self.standalone = False

    def claim_pending_notifications(self, now, limit):
        if self.claimed:
            return []
        self.claimed = True
        return [{"id": "notification", "attempts": 2, "payload": deepcopy(self.payload), "standalone": self.standalone}]

    def incident_thread(self, incident_id):
        assert incident_id == INCIDENT
        return self.thread

    def bind_incident_thread(self, incident_id, channel, ts, notification_id, *, attempts):
        assert (incident_id, notification_id, attempts) == (INCIDENT, "notification", 2)
        self.events.append("bind")
        if self.bind_ok:
            self.thread = (channel, ts)
        return self.bind_ok

    def mark_notification_delivered(self, notification_id, ts, now, *, attempts):
        self.events.append("mark")
        return True

    def reschedule_notification(self, notification_id, error, now, delay, *, attempts):
        self.events.append(("retry", error))

    def defer_crash_evidence(self, notification_id, payload, now, delay, *, attempts):
        self.events.append("defer")
        self.payload = deepcopy(payload)
        return True

    def save_crash_evidence_payload(self, notification_id, payload, *, attempts):
        self.payload = deepcopy(payload)
        return True


def notifier():
    result = Mock(enabled=True, _channel_id="CDEFAULT")
    result.send_alert.return_value = "2.3"
    return result


def drain(db, client):
    return NotificationDelivery(db, client, clock=lambda: NOW).drain_once()


@pytest.mark.parametrize("role", ["root", "escalation", "recovery", "member"])
def test_incident_routing(role):
    db, client = Queue(role, ("CINCIDENT", "1.2")), notifier()
    assert drain(db, client) == 1
    if role == "root":
        client.send_alert.assert_not_called()
    else:
        call = client.send_alert.call_args
        assert call.args == ("critical", "Pod Crash", "Crash evidence")
        assert call.kwargs["message_channel"] == "CINCIDENT"
        assert call.kwargs["notification_id"] == "notification"
        assert call.kwargs["thread_ts"] == "1.2"
        assert call.kwargs.get("reply_broadcast", False) is (role == "escalation")


def test_root_binds_before_mark_and_reuses_binding_after_restart():
    db, client = Queue("root"), notifier()
    assert drain(db, client) == 1
    assert db.events == ["bind", "mark"]
    db.claimed = False
    assert drain(db, client) == 1
    assert client.send_alert.call_count == 1


def test_root_lease_loss_does_not_retire_row():
    db, client = Queue("root"), notifier()
    db.bind_ok = False
    assert drain(db, client) == 0
    assert db.events == ["bind"]


@pytest.mark.parametrize("role", ["member", "recovery"])
def test_missing_parent_retries_without_posting(role):
    db, client = Queue(role), notifier()
    assert drain(db, client) == 0
    client.send_alert.assert_not_called()
    assert db.events == [("retry", "IncidentThreadUnavailable")]


def test_member_evidence_updates_original_reply_in_original_channel():
    db, client = Queue("member", ("CINCIDENT", "1.2")), notifier()
    db.payload["crash_evidence"] = {"capture_count": 0}
    db.payload.update(crash_count=2, rollout=dict(kind="DaemonSet", name="manager", generation=7,
                                                 member="driver", cause="CSI socket unavailable"))
    assert drain(db, client) == 1
    assert db.payload["message"] == "Crash evidence"
    assert db.payload["message_ts"] == "2.3"
    assert db.payload["message_channel"] == "CINCIDENT"
    assert db.payload["incident_id"] == INCIDENT
    db.claimed = False
    enriched = dict(db.payload, message="Recovered log")
    with patch("notification_delivery.enrich_crash_payload", return_value=(enriched, False)):
        assert drain(db, client) == 1
    message = client.send_alert.call_args.args[2]
    assert message.count("*Crash Evidence*") == 1 and message.endswith("Recovered log")
    assert "*Crashes* 2" in message and "driver" in message
    call = client.send_alert.call_args.kwargs
    assert call["message_ts"] == "2.3"
    assert call["message_channel"] == "CINCIDENT"


def test_post_routes_reply_and_keeps_default_channel_cache():
    client = SlackNotifier("", "#alerts")
    client._client = Mock()
    client._channel_id = "CDEFAULT"
    client._client.chat_postMessage.return_value = {"channel": "CINCIDENT", "ts": "2.3"}
    assert client.send_alert("critical", "Pod Crash", "Evidence", message_channel="CINCIDENT",
                             thread_ts="1.2", notification_id="notification") == "2.3"
    call = client._client.chat_postMessage.call_args.kwargs
    assert call["channel"] == "CINCIDENT"
    assert call["thread_ts"] == "1.2"
    assert call["client_msg_id"] == "notification"
    assert client._channel_id == "CDEFAULT"


def test_root_binds_before_deferring_evidence_and_retry_keeps_channel():
    db, client = Queue("root"), notifier()
    db.payload["crash_evidence"] = {"capture_count": 0}
    assert drain(db, client) == 1
    assert db.events == ["bind", "defer"]
    assert db.payload["message_channel"] == "CDEFAULT"
    assert db.thread == ("CDEFAULT", "2.3")


def test_member_post_failure_preserves_identity_for_retry():
    from slack_health import SlackDeliveryError
    db, client = Queue("member", ("CINCIDENT", "1.2")), notifier()
    original = deepcopy(db.payload)
    client.send_alert.side_effect = [SlackDeliveryError("RateLimited", 120), "2.3"]
    assert drain(db, client) == 0
    assert db.payload == original
    assert db.events == [("retry", "RateLimited")]
    db.claimed = False
    assert drain(db, client) == 1
    assert client.send_alert.call_args_list[0] == client.send_alert.call_args_list[1]


@pytest.mark.parametrize("role", ["member", "escalation", "recovery"])
def test_standalone_missing_parent_posts_to_default_and_preserves_evidence_channel(role):
    db = Queue(role)
    db.standalone = True
    db.payload["crash_evidence"] = {"capture_count": 0}
    client = SlackNotifier("", "#alerts")
    client._client = Mock()
    client._channel_id = "COLD"
    client._client.chat_postMessage.return_value = {"channel": "CACTUAL", "ts": "2.3"}
    assert drain(db, client) == 1
    call = client._client.chat_postMessage.call_args.kwargs
    assert call["channel"] == "#alerts"
    assert "thread_ts" not in call
    assert db.payload["message_channel"] == "CACTUAL"
    assert db.payload["incident_role"] == role
    assert db.payload["message_ts"] == "2.3"


def test_escalation_posts_immediately_without_parent():
    db, client = Queue("escalation"), notifier()
    assert drain(db, client) == 1
    call = client.send_alert.call_args.kwargs
    assert "thread_ts" not in call
    assert "message_channel" not in call
    assert db.events == ["mark"]


def test_standalone_uses_thread_if_binding_arrives_before_delivery():
    db, client = Queue("member", ("CINCIDENT", "1.2")), notifier()
    db.standalone = True
    assert drain(db, client) == 1
    assert client.send_alert.call_args.kwargs["thread_ts"] == "1.2"


@pytest.mark.parametrize("role", ["member", "escalation", "recovery"])
def test_deleted_parent_falls_back_to_channel_without_losing_evidence(role):
    from slack_sdk.errors import SlackApiError
    db = Queue(role, ("CINCIDENT", "1.2"))
    client = SlackNotifier("", "#alerts")
    client._client = Mock()
    client._client.chat_postMessage.side_effect = [
        SlackApiError("missing", {"error": "thread_not_found"}), {"ts": "3.4", "channel": "CINCIDENT"}]
    assert drain(db, client) == 1
    first, second = client._client.chat_postMessage.call_args_list
    assert first.kwargs["thread_ts"] == "1.2"
    assert first.kwargs.get("reply_broadcast", False) is (role == "escalation")
    assert "thread_ts" not in second.kwargs
    assert "reply_broadcast" not in second.kwargs
    assert first.kwargs["client_msg_id"] == second.kwargs["client_msg_id"]
    assert second.kwargs["channel"] == "CINCIDENT"
