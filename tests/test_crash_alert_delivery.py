"""Crash-alert queue and delivery contracts. Postgres tests need an isolated DB."""
import asyncio
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import os
import uuid
from unittest.mock import Mock

import pytest

from notification_delivery import NotificationDelivery
from persistence import NullDatabase, PostgresDatabase
from slack_health import SlackDeliveryError
from slack_notifier import SlackNotifier

NOW = datetime.now(timezone.utc)
PAYLOAD = {"severity": "critical", "title": "Pod Is Crashing", "message": "Container laya is in CrashLoopBackOff.", "namespace": "decider"}


@pytest.fixture
def db():
    dsn = os.getenv("TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("TEST_DATABASE_URL not set")
    from psycopg import connect, sql
    from psycopg.rows import dict_row
    from psycopg_pool import ConnectionPool
    schema = "crash_alert_test_" + uuid.uuid4().hex
    with connect(dsn) as conn:
        conn.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
    pool = ConnectionPool(dsn, kwargs={"row_factory": dict_row, "options": f"-csearch_path={schema}"}, min_size=1, max_size=4, open=True)
    database = PostgresDatabase(pool)
    try:
        database.setup()
        yield database
    finally:
        database.close()
        # Only this test's newly created, uniquely named schema is removed.
        with connect(dsn) as conn:
            conn.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))


def test_null_database_requires_watcher_fallback():
    assert NullDatabase().enqueue_crash_alert("uid/laya", PAYLOAD) is False


def test_concurrent_streams_and_restart_enqueue_only_once(db):
    other = PostgresDatabase(db._pool)
    with ThreadPoolExecutor(max_workers=4) as workers:
        results = list(workers.map(lambda n: (db if n % 2 else other).enqueue_crash_alert("uid/laya", PAYLOAD), range(8)))
    assert sum(results) == 1
    assert other.enqueue_crash_alert("uid/laya", PAYLOAD) is False
    assert db.enqueue_crash_alert("uid/sidecar", PAYLOAD)
    assert db.enqueue_crash_alert("replacement-uid/laya", PAYLOAD)
    rows = db.claim_pending_notifications(datetime.now(timezone.utc), limit=10)
    assert len(rows) == 3
    assert all(row["payload"]["type"] == "crash_alert" for row in rows)
    assert db.load_tracked_findings() == {}


def test_failed_outbox_insert_does_not_reserve_identity(db):
    with pytest.raises(Exception):
        db.enqueue_crash_alert("uid/laya", {**PAYLOAD, "message": object()})
    with db._pool.connection() as conn:
        assert conn.execute("SELECT COUNT(*) AS count FROM crash_alert_dedup").fetchone()["count"] == 0
        assert conn.execute("SELECT COUNT(*) AS count FROM notification_outbox").fetchone()["count"] == 0
    assert db.enqueue_crash_alert("uid/laya", PAYLOAD)


def test_evidence_progress_survives_restart_and_rejects_stale_lease(db):
    assert db.enqueue_crash_alert("uid/main", PAYLOAD)
    now = datetime.now(timezone.utc)
    row = db.claim_pending_notifications(now)[0]
    updated = {**row["payload"], "type": "crash_evidence", "message_ts": "1.2",
               "crash_evidence": {"sections": {"logs": "captured context"}}}
    assert not db.defer_crash_evidence(row["id"], updated, now, 15, attempts=row["attempts"] + 1)
    assert db.defer_crash_evidence(row["id"], updated, now, 15, attempts=row["attempts"])
    assert db.claim_pending_notifications(now) == []
    restarted = PostgresDatabase(db._pool)
    recovered = restarted.claim_pending_notifications(now + timedelta(seconds=16))[0]
    assert recovered["payload"] == updated
    assert recovered["attempts"] == row["attempts"] + 1
    saved = {**updated, "message": "recovered logs"}
    assert not db.save_crash_evidence_payload(row["id"], saved, attempts=row["attempts"])
    assert db.save_crash_evidence_payload(row["id"], saved, attempts=recovered["attempts"])
    with db._pool.connection() as conn:
        assert conn.execute("SELECT payload FROM notification_outbox WHERE id=%s", (row["id"],)).fetchone()["payload"] == saved
    assert not db.mark_notification_delivered(row["id"], "1.2", now, attempts=row["attempts"])
    assert db.mark_notification_delivered(row["id"], "1.2", now, attempts=recovered["attempts"])


def test_retention_removes_old_delivered_identity_but_keeps_pending(db):
    assert db.enqueue_crash_alert("old-delivered/laya", PAYLOAD)
    assert db.enqueue_crash_alert("old-pending/laya", PAYLOAD)
    old = datetime.now(timezone.utc) - timedelta(days=31)
    with db._pool.connection() as conn:
        conn.execute("UPDATE crash_alert_dedup SET created_at=%s", (old,))
        conn.execute("""UPDATE notification_outbox SET status='delivered', delivered_at=%s
                        WHERE id=(SELECT notification_id FROM crash_alert_dedup WHERE alert_key='old-delivered/laya')""", (old,))
    assert db.enqueue_crash_alert("new/laya", PAYLOAD)
    with db._pool.connection() as conn:
        keys = {row["alert_key"] for row in conn.execute("SELECT alert_key FROM crash_alert_dedup").fetchall()}
    assert keys == {"old-pending/laya", "new/laya"}
    assert not db.enqueue_crash_alert("old-pending/laya", PAYLOAD)


class Queue:
    def __init__(self):
        self.row = {"id": "d4c7ba56-920f-47da-a91f-30c28af5b6e3", "attempts": 0, "payload": {**PAYLOAD, "type": "crash_alert"}}
        self.due = NOW
        self.delivered = False

    def claim_pending_notifications(self, now, limit):
        if self.delivered or now < self.due:
            return []
        self.row["attempts"] += 1
        self.due = now + timedelta(minutes=2)
        return [dict(self.row)]

    def mark_notification_delivered(self, notification_id, message_ts, now, *, attempts):
        assert attempts == self.row["attempts"]
        self.delivered = True
        return True

    def reschedule_notification(self, notification_id, error_type, now, retry_after_seconds, *, attempts):
        self.error_type = error_type
        self.due = now + timedelta(seconds=retry_after_seconds)


def test_crash_payload_retries_after_restart_with_stable_message_id():
    db = Queue()
    notifier = Mock(enabled=True)
    notifier.send_alert.side_effect = [SlackDeliveryError("RateLimited", 120), "1.2"]
    assert NotificationDelivery(db, notifier, clock=lambda: NOW).drain_once() == 0
    assert db.due == NOW + timedelta(seconds=120)
    assert NotificationDelivery(db, notifier, clock=lambda: db.due).drain_once() == 1
    assert NotificationDelivery(db, notifier, clock=lambda: db.due).drain_once() == 0
    notifier.send_structured_report.assert_not_called()
    assert notifier.send_alert.call_count == 2
    assert all(call.kwargs["notification_id"] == db.row["id"] and call.kwargs["raise_on_error"] for call in notifier.send_alert.call_args_list)


def test_missing_crash_message_timestamp_retries():
    db = Queue()
    notifier = Mock(enabled=True)
    notifier.send_alert.return_value = None
    assert NotificationDelivery(db, notifier, clock=lambda: NOW).drain_once() == 0
    assert db.error_type == "NoMessageTimestamp"
    assert not db.delivered


def test_wake_from_watcher_thread_drains_without_waiting_for_interval():
    async def run():
        db = Queue()
        db.delivered = True
        notifier = Mock(enabled=True)
        notifier.send_alert.return_value = "1.2"
        delivery = NotificationDelivery(db, notifier, clock=lambda: NOW, retry_interval_seconds=60)
        await delivery.start()
        await asyncio.sleep(.02)
        db.delivered = False
        await asyncio.to_thread(delivery.wake)
        for _ in range(100):
            if db.delivered:
                break
            await asyncio.sleep(.005)
        assert db.delivered
        await asyncio.wait_for(delivery.stop(), timeout=1)
    asyncio.run(run())


def test_alert_forwards_durable_delivery_options_and_surfaces_failure():
    notifier = SlackNotifier(bot_token="xoxb-test", channel="#test")
    notifier._client = Mock()
    notifier._client.chat_postMessage.return_value = {"ts": "1.2", "channel": "C1"}
    assert notifier.send_alert(**PAYLOAD, notification_id="notification-one", raise_on_error=True) == "1.2"
    assert notifier._client.chat_postMessage.call_args.kwargs["client_msg_id"] == "notification-one"
    notifier._client.chat_postMessage.side_effect = BrokenPipeError("private error")
    with pytest.raises(SlackDeliveryError):
        notifier.send_alert(**PAYLOAD, notification_id="notification-one", raise_on_error=True)
    assert notifier.send_alert(**PAYLOAD) is None


def test_delivery_drains_full_batches_without_retry_pause():
    db, notifier = Mock(), Mock(enabled=True)
    delivery = NotificationDelivery(db, notifier, retry_interval_seconds=3600)
    calls = []
    def drain():
        calls.append(1)
        if len(calls) == 2:
            delivery._stop.set()
            delivery._wake.set()
            return 0
        return 10
    delivery.drain_once = drain
    async def run():
        await asyncio.wait_for(delivery._run(), timeout=1)
    asyncio.run(run())
    assert len(calls) == 2


def rollout_payload(member="csi-attacher"):
    return dict(PAYLOAD, rollout=dict(key="storage:uid:2:socket", namespace="storage",
                                     name="manager", member=member, kind="DaemonSet",
                                     generation=2, cause="Socket unavailable"))


def test_concurrent_rollout_has_one_root_survives_restart_and_fences_stale_claims(db):
    with ThreadPoolExecutor(max_workers=4) as workers:
        assert all(workers.map(lambda n: db.enqueue_crash_alert(f"uid-{n}/app", rollout_payload()), range(8)))
    restarted = PostgresDatabase(db._pool)
    assert restarted.recorded_rollout("uid-0/app") == rollout_payload()["rollout"]
    incident, = restarted.open_rollout_incidents()
    assert incident["crash_count"] == 8
    now = datetime.now(timezone.utc)
    root, = db.claim_pending_notifications(now)
    assert root["payload"]["incident_role"] == "root"
    assert not db.bind_incident_thread(incident["id"], "C", "1.2", root["id"], attempts=2)
    assert db.claim_pending_notifications(now) == []
    assert db.bind_incident_thread(incident["id"], "C", "1.2", root["id"], attempts=1)
    assert restarted.incident_thread(incident["id"]) == ("C", "1.2")
    claims = restarted.claim_pending_notifications(now + timedelta(seconds=1))
    members = [r for r in claims if r["payload"]["type"] == "crash_alert"]
    assert len(claims) == 8
    assert len(members) == 7
    assert all(r["payload"]["incident_role"] == "member" for r in members)


def test_lost_parent_binding_falls_back_and_never_blocks_escalation(db):
    for uid in ["one", "two"]:
        assert db.enqueue_crash_alert(uid, rollout_payload())
    incident, = db.open_rollout_incidents()
    now = datetime.now(timezone.utc)
    root, = db.claim_pending_notifications(now)
    assert db.mark_notification_delivered(root["id"], "1", now, attempts=1)
    assert db.observe_rollout(incident, "critical", "Replica loss", now)
    critical, = db.claim_pending_notifications(now)
    assert critical["payload"]["incident_role"] == "escalation"
    db.mark_notification_delivered(critical["id"], "2", now, attempts=1)
    member, = db.claim_pending_notifications(now + timedelta(seconds=121))
    assert member["standalone"] and member["payload"]["incident_role"] == "member"


def test_stale_health_cannot_close_new_crash_and_recovery_follows_delivery(db):
    assert db.enqueue_crash_alert("first", rollout_payload())
    old, = db.open_rollout_incidents()
    assert db.enqueue_crash_alert("second", rollout_payload("csi-resizer"))
    start = datetime.now(timezone.utc)
    assert not db.observe_rollout(old, "healthy", "", start)
    def observe(seconds, state="healthy", reason=""):
        row, = db.open_rollout_incidents()
        return db.observe_rollout(row, state, reason, start + timedelta(seconds=seconds))
    assert observe(0, "critical", "Volume degraded")
    assert not observe(15, "critical", "Volume degraded")
    assert observe(30, "critical", "Volume degraded and replica lost")
    assert not observe(45)
    assert observe(60, "unknown", "Incomplete")
    for t in (75, 90, 105, 120):
        assert not observe(t)
    latest, = db.open_rollout_incidents()
    assert observe(135)
    assert not db.observe_rollout(latest, "healthy", "", start + timedelta(seconds=136))
    assert not db.open_rollout_incidents()
    now = start + timedelta(seconds=140)
    rows = db.claim_pending_notifications(now)
    assert sorted(r["payload"]["incident_role"] for r in rows) == ["escalation"] * 3 + ["member", "root"]
    assert db.claim_pending_notifications(now) == []
    for row in rows:
        db.mark_notification_delivered(row["id"], "2.1", now, attempts=row["attempts"])
    recovery, = db.claim_pending_notifications(now + timedelta(minutes=3))
    assert recovery["payload"]["incident_role"] == "recovery"
    assert recovery["payload"]["severity"] == "ok"
    assert "csi-resizer" in recovery["payload"]["message"]
    assert db.enqueue_crash_alert("third", rollout_payload())
    fresh, = db.open_rollout_incidents()
    assert fresh["id"] != latest["id"]


def test_full_incident_delivers_every_crash_plus_escalation_and_one_recovery(db):
    for i in range(6):
        assert db.enqueue_crash_alert(f"uid-{i}/app", dict(rollout_payload(), message=f"evidence {i}"))
    assert db.enqueue_crash_alert("unrelated/app", dict(PAYLOAD, message="unrelated"))
    now = datetime.now(timezone.utc)
    client = Mock(enabled=True, _channel_id="CALERTS")
    client.send_alert.side_effect = [f"{i}.2" for i in range(1, 8)] + ["1.2", "8.2", "9.2", "1.2"]
    now += timedelta(seconds=1)
    delivery = NotificationDelivery(db, client, clock=lambda: now)
    assert delivery.drain_once() == 8
    calls = client.send_alert.call_args_list[:7]
    edit = client.send_alert.call_args_list[7].kwargs
    assert edit["message_ts"] == "1.2"
    assert "*Crashes* 6" in edit["message"]
    assert {c.args[2].splitlines()[-1] for c in calls} == {"unrelated"} | {f"evidence {i}" for i in range(6)}
    assert sum("*Crash Evidence*" in c.args[2] for c in calls) == 6
    assert [c.kwargs.get("thread_ts") for c in calls].count("1.2") == 5
    assert "thread_ts" not in calls[0].kwargs and "thread_ts" not in calls[-1].kwargs
    for seconds in range(0, 76, 15):
        now += timedelta(seconds=15)
        row, = db.open_rollout_incidents()
        db.observe_rollout(row, "critical" if seconds == 0 else "healthy", "Unavailable", now)
    assert delivery.drain_once() == 3
    escalation, recovery, edit = client.send_alert.call_args_list[-3:]
    assert escalation.args[0] == "critical" and recovery.args[0] == "ok"
    assert escalation.kwargs["thread_ts"] == recovery.kwargs["thread_ts"] == "1.2"
    assert escalation.kwargs["reply_broadcast"] and "reply_broadcast" not in recovery.kwargs
    assert edit.kwargs["message_ts"] == "1.2" and edit.kwargs["severity"] == "ok"
    assert "evidence 0" in edit.kwargs["message"]
    assert not db.open_rollout_incidents()
    assert delivery.drain_once() == 0


def test_five_minute_broadcast_and_parent_status_with_evidence_retries(db, monkeypatch):
    payload = dict(rollout_payload(), crash_evidence={"capture_count": 0})
    assert db.enqueue_crash_alert("first", payload)
    now = datetime.now(timezone.utc) + timedelta(seconds=1)
    client = SlackNotifier("", "#alerts")
    client._client = Mock()
    post, edit = client._client.chat_postMessage, client._client.chat_update
    post.side_effect = [{"channel": "C1", "ts": f"{i}.0"} for i in range(1, 5)]
    edit.return_value = {"channel": "C1", "ts": "1.0"}
    delivery = NotificationDelivery(db, client, clock=lambda: now)
    assert delivery.drain_once() == 1
    reason = "manager (Controller availability below desired count)"

    def observe(seconds, state, detail):
        nonlocal now
        now = start + timedelta(seconds=seconds)
        incident, = db.open_rollout_incidents()
        db.observe_rollout(incident, state, detail, now)
        delivery.drain_once()

    def latest():
        update = edit.call_args.kwargs
        assert update["channel"] == "C1" and update["ts"] == "1.0"
        return str(update["blocks"])

    start = db.open_rollout_incidents()[0]["created_at"]
    observe(0, "critical", reason)
    assert "Rollout Needs Attention" in latest() and PAYLOAD["message"] in latest()
    assert post.call_args.kwargs["thread_ts"] == "1.0"
    assert "reply_broadcast" not in post.call_args.kwargs
    monkeypatch.setattr("notification_delivery.enrich_crash_payload",
                        lambda data: (dict(data, message="Recovered evidence"), False))
    observe(299, "critical", reason)
    assert "Recovered evidence" in latest()
    assert post.call_count == 2
    observe(300, "critical", reason)
    assert post.call_count == 3
    assert post.call_args.kwargs["reply_broadcast"] is True
    assert "Rollout Still Unhealthy After Five Minutes" in post.call_args.kwargs["text"]
    assert "Rollout Still Unhealthy After Five Minutes" in latest() and "Recovered evidence" in latest()
    observe(315, "critical", reason)
    assert post.call_count == 3
    observe(330, "healthy", "")
    assert "Confirming Recovery" in latest()
    for seconds in range(345, 391, 15):
        observe(seconds, "healthy", "")
    assert "Rollout Recovered" in latest() and "Recovered evidence" in latest()
    assert post.call_count == 4
    assert "reply_broadcast" not in post.call_args.kwargs
    assert [c.kwargs.get("thread_ts") for c in post.call_args_list] == [None, "1.0", "1.0", "1.0"]
    assert db.delivery_status()["pending"] == 0


def test_rollout_layout_uses_fresh_counts_without_reposting(db):
    ctx = dict(key="apps:uid:2:web", namespace="apps", name="web", member="web",
               kind="Deployment", generation=2, container="api", cause="Connection refused",
               availability={"ready": 0, "desired": 2})
    assert db.enqueue_crash_alert("one", dict(PAYLOAD, rollout=ctx, namespace="apps", message="Original log"))
    client = SlackNotifier("", "C1")
    client._client = Mock()
    post, edit = client._client.chat_postMessage, client._client.chat_update
    post.side_effect = [{"channel": "C1", "ts": f"{i}.0"} for i in range(1, 5)]
    edit.return_value = {"channel": "C1", "ts": "1.0"}
    start = db.open_rollout_incidents()[0]["created_at"]
    now = start + timedelta(seconds=1)
    delivery = NotificationDelivery(db, client, clock=lambda: now)
    assert delivery.drain_once() == 1

    def observe(seconds, ready):
        nonlocal now
        now = start + timedelta(seconds=seconds)
        row, = db.open_rollout_incidents()
        state, reason = ("healthy", "") if ready == 2 else ("critical", "web (Controller availability below desired count)")
        db.observe_rollout(row, state, reason, now, {"ready": ready, "desired": 2})
        delivery.drain_once()

    def check(method, ready, recovered=False):
        sent = method.call_args.kwargs
        blocks = sent.get("blocks") or sent["attachments"][0]["blocks"]
        body = blocks[1]["text"]["text"]
        assert body.count("`web`") == 1 and "Workloads" not in body
        assert body.splitlines()[:5] == [
            "*Deployment* `web` · Generation 2", f"*Availability* {ready}/2 replicas", "*Container* `api`",
            ("*Original Failure*" if recovered else "*Failure*") + " Connection refused", "*Crashes* 1",
        ]
        assert "Controller availability" not in body
        assert "Original log" not in sent["text"]
        assert "`web`" in sent["text"]
        return body

    check(post, 0)
    observe(2, 0)
    check(post, 0)
    assert post.call_count == 2 and not post.call_args.kwargs.get("reply_broadcast")
    observe(30, 1)
    check(edit, 1)
    assert post.call_count == 2
    observe(300, 1)
    check(post, 1)
    assert post.call_args.kwargs["reply_broadcast"]
    assert "Rollout Still Unhealthy After Five Minutes" in post.call_args.kwargs["text"]
    observe(315, 2)
    assert "Waiting for one minute" in check(edit, 2, recovered=True)
    for seconds in range(330, 376, 15):
        observe(seconds, 2)
    assert "Healthy for one minute" in check(post, 2, recovered=True)
    assert post.call_count == 4 and not post.call_args.kwargs.get("reply_broadcast")
    assert "Healthy for one minute" in check(edit, 2, recovered=True)
    assert "Original log" in str(edit.call_args.kwargs["blocks"])
    assert edit.call_args.kwargs["ts"] == "1.0"


def test_unknown_observation_clears_old_counts_and_keeps_the_warning(db):
    payload = rollout_payload()
    payload["rollout"]["availability"] = {"ready": 1, "desired": 2}
    assert db.enqueue_crash_alert("first", payload)
    client = Mock(enabled=True, _channel_id="C")
    client.send_alert.return_value = "1.0"
    delivery = NotificationDelivery(db, client)
    assert delivery.drain_once() == 1
    row, = db.open_rollout_incidents()
    assert db.observe_rollout(row, "unknown", "Controller status unavailable", datetime.now(timezone.utc))
    assert delivery.drain_once() == 2
    reply, edit = client.send_alert.call_args_list[-2:]
    assert reply.kwargs["reply_broadcast"]
    for message in [reply.args[2], edit.kwargs["message"]]:
        assert "*Availability* Unknown" in message and "1/2" not in message
        assert "Controller status unavailable" in message


def test_parent_edit_failure_does_not_resend_alert_or_regress_on_retry(db):
    assert db.enqueue_crash_alert("first", rollout_payload())
    now = datetime.now(timezone.utc) + timedelta(seconds=1)
    client = Mock(enabled=True, _channel_id="C")
    client.send_alert.side_effect = ["1.0", "2.0", SlackDeliveryError("RateLimited", 120), "3.0", "1.0"]
    delivery = NotificationDelivery(db, client, clock=lambda: now)
    assert delivery.drain_once() == 1
    row, = db.open_rollout_incidents()
    db.observe_rollout(row, "critical", "Storage volume degraded", now)
    assert delivery.drain_once() == 1
    assert client.send_alert.call_args_list[1].kwargs["reply_broadcast"]
    assert db.delivery_status()["pending"] == 1
    for _ in range(5):
        now += timedelta(seconds=15)
        row, = db.open_rollout_incidents()
        db.observe_rollout(row, "healthy", "", now)
    restarted = NotificationDelivery(PostgresDatabase(db._pool), client, clock=lambda: now)
    assert restarted.drain_once() == 1
    assert client.send_alert.call_args.args[0] == "ok"
    now += timedelta(seconds=46)
    assert restarted.drain_once() == 1
    assert client.send_alert.call_args.kwargs["message_ts"] == "1.0"
    assert client.send_alert.call_args.kwargs["severity"] == "ok"
    assert client.send_alert.call_count == 5
    assert db.delivery_status()["pending"] == 0


def test_parent_change_during_edit_is_not_lost_or_reposted(db):
    assert db.enqueue_crash_alert("first", rollout_payload())
    now = datetime.now(timezone.utc) + timedelta(seconds=1)
    client = Mock(enabled=True, _channel_id="C")
    client.send_alert.return_value = "1.0"
    delivery = NotificationDelivery(db, client, clock=lambda: now)
    assert delivery.drain_once() == 1
    row, = db.open_rollout_incidents()
    db.observe_rollout(row, "healthy", "", now)
    edit, = db.claim_pending_notifications(now)
    assert edit["payload"]["type"] == "rollout_status"
    assert db.enqueue_crash_alert("second", rollout_payload())
    assert db.mark_notification_delivered(edit["id"], "1.0", now, attempts=edit["attempts"])
    assert delivery.drain_once() == 2
    assert "*Crashes* 2" in client.send_alert.call_args.kwargs["message"]
    assert client.send_alert.call_args.kwargs["severity"] == "critical"
    assert not db.mark_notification_delivered(edit["id"], "1.0", now, attempts=edit["attempts"])
    assert db.delivery_status()["pending"] == 0


def test_late_evidence_cannot_overwrite_recovery(db, monkeypatch):
    payload = dict(rollout_payload(), crash_evidence={"capture_count": 4})
    assert db.enqueue_crash_alert("first", payload)
    now = datetime.now(timezone.utc) + timedelta(seconds=1)
    client = Mock(enabled=True, _channel_id="C")
    client.send_alert.return_value = "1.0"
    delivery = NotificationDelivery(db, client, clock=lambda: now)
    assert delivery.drain_once() == 1
    for _ in range(5):
        now += timedelta(seconds=15)
        row, = db.open_rollout_incidents()
        db.observe_rollout(row, "healthy", "", now)
    assert delivery.drain_once() == 2
    assert client.send_alert.call_args.kwargs["severity"] == "ok"
    monkeypatch.setattr("notification_delivery.enrich_crash_payload",
                        lambda data: (dict(data, message="Late crash log"), False))
    now += timedelta(minutes=5)
    assert delivery.drain_once() == 2
    update = client.send_alert.call_args.kwargs
    assert update["message_ts"] == "1.0" and update["message_channel"] == "C"
    assert update["severity"] == "ok" and "Late crash log" in update["message"]
    assert client.send_alert.call_count == 4


def test_deleted_parent_escalates_standalone_without_retrying_edits(db):
    assert db.enqueue_crash_alert("first", rollout_payload())
    now = datetime.now(timezone.utc) + timedelta(seconds=1)
    client = Mock(enabled=True, _channel_id="C")
    client.send_alert.side_effect = ["1.0", SlackDeliveryError("MissingSlackThread"),
                                     "2.0", SlackDeliveryError("MissingSlackMessage")]
    delivery = NotificationDelivery(db, client, clock=lambda: now)
    assert delivery.drain_once() == 1
    row, = db.open_rollout_incidents()
    assert db.observe_rollout(row, "unknown", "Unable to read health", now)
    assert delivery.drain_once() == 2
    _, broadcast, fallback, edit = client.send_alert.call_args_list
    assert broadcast.kwargs["reply_broadcast"] is True
    assert "thread_ts" not in fallback.kwargs and "reply_broadcast" not in fallback.kwargs
    assert edit.kwargs["message_ts"] == "1.0"
    assert db.delivery_status()["pending"] == 0


def test_expired_lease_cannot_race_an_inflight_parent_edit(db):
    assert db.enqueue_crash_alert("first", rollout_payload())
    now = datetime.now(timezone.utc) + timedelta(seconds=1)
    client = Mock(enabled=True, _channel_id="C")
    client.send_alert.return_value = "1.0"
    delivery = NotificationDelivery(db, client, clock=lambda: now)
    assert delivery.drain_once() == 1
    row, = db.open_rollout_incidents()
    db.observe_rollout(row, "healthy", "", now)
    edit, = db.claim_pending_notifications(now)
    with db.rollout_parent(row["id"]):
        now += timedelta(seconds=121)
        # Reclaim the expired lease while the original worker is still in Slack.
        assert delivery.drain_once() == 0
        assert client.send_alert.call_count == 1
        assert not db.mark_notification_delivered(edit["id"], "1.0", now, attempts=1)
    now += timedelta(seconds=31)
    assert delivery.drain_once() == 1
    assert client.send_alert.call_args.kwargs["message_ts"] == "1.0"


def test_open_incident_keeps_root_evidence_past_retention(db):
    assert db.enqueue_crash_alert("first", rollout_payload())
    now = datetime.now(timezone.utc) + timedelta(seconds=1)
    client = Mock(enabled=True, _channel_id="C")
    client.send_alert.return_value = "1.0"
    delivery = NotificationDelivery(db, client, clock=lambda: now)
    assert delivery.drain_once() == 1
    now += timedelta(days=31)
    with db._pool.connection() as conn:
        db._prune_crash_alerts_on_connection(conn, now)
    row, = db.open_rollout_incidents()
    assert db.observe_rollout(row, "critical", "Replica loss", now)
    assert delivery.drain_once() == 2
    assert PAYLOAD["message"] in client.send_alert.call_args.kwargs["message"]
