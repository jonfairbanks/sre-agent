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
    members = restarted.claim_pending_notifications(now)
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
    client.send_alert.side_effect = [f"{i}.2" for i in range(1, 10)]
    delivery = NotificationDelivery(db, client, clock=lambda: now)
    assert delivery.drain_once() == 7
    calls = client.send_alert.call_args_list
    assert {c.args[2] for c in calls} == {"unrelated"} | {f"evidence {i}" for i in range(6)}
    assert [c.kwargs.get("thread_ts") for c in calls].count("1.2") == 5
    assert "thread_ts" not in calls[0].kwargs and "thread_ts" not in calls[-1].kwargs
    for seconds in range(0, 76, 15):
        now += timedelta(seconds=15)
        row, = db.open_rollout_incidents()
        db.observe_rollout(row, "critical" if seconds == 0 else "healthy", "Unavailable", now)
    assert delivery.drain_once() == 2
    assert [c.args[0] for c in calls[-2:]] == ["critical", "ok"]
    assert all("thread_ts" not in c.kwargs for c in calls[-2:])
    assert not db.open_rollout_incidents()
    assert delivery.drain_once() == 0
