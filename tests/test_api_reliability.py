"""API integration for durable Slack reports and bounded transport status."""
import asyncio
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import Mock
import sys
import threading

from fastapi.testclient import TestClient
import pytest
import api
from slack_health import SlackRuntimeHealth
from schemas import HealthReport


@pytest.fixture
def api_state(monkeypatch):
    for name in ("_notifier", "_agent", "_scheduler", "_db", "_delivery", "_slack_handler",
                 "_slack_inbox", "_crash_watcher", "_leadership"):
        monkeypatch.setattr(api, name, None)
    monkeypatch.setattr(api, "_slack_health", SlackRuntimeHealth())
    monkeypatch.setattr(api, "_slack_shutdown", threading.Event())


def test_liveness_skips_storage_and_metrics_read_bounded_status(api_state, monkeypatch):
    db = Mock(available=True, kind="postgres")
    monkeypatch.setattr(api, "_db", db)
    api._slack_health.socket_state("disconnected")
    api._slack_health.outbound_result()
    client = TestClient(api.app)
    response = client.get("/health")
    assert response.json()["status"] == "ok"
    assert response.json()["slack"]["socket"]["connected"] is False
    assert response.json()["slack"]["outbound"]["state"] == "healthy"
    db.delivery_status.assert_not_called()
    db.recent_monitor_checks.assert_not_called()
    db.delivery_status.return_value = {"available": True, "pending": 0, "in_flight": 0}
    db.recent_monitor_checks.return_value = []
    metrics = client.get("/metrics")
    assert "sre_agent_slack_socket_connected 0" in metrics.text
    assert "sre_agent_slack_outbound_successes_total 1" in metrics.text
    assert "{" not in metrics.text
    db.delivery_status.assert_called_once()
    db.recent_monitor_checks.assert_called_once()


def test_operational_status_and_ignored_findings(api_state, monkeypatch):
    db = Mock(available=True, kind="postgres")
    db.delivery_status.return_value = {"available": True, "pending": 2, "in_flight": 1}
    db.recent_monitor_checks.return_value = [{"observed_at": datetime.now(timezone.utc),
        "report": {"overall_severity": "unknown", "analysis_valid": False,
                   "coverage": [{"area": "pods", "status": "unavailable"}]}}]
    db.list_muted_findings.return_value = [{"title": "Pod Not Ready", "ignored_forever": True}]
    monkeypatch.setattr(api, "_db", db)
    client = TestClient(api.app)
    status = client.get("/api/status").json()
    assert status["delivery"]["pending"] == 2
    assert status["recent_monitor_check"]["overall_severity"] == "unknown"
    assert client.get("/api/findings/ignored").json()["count"] == 1
    assert client.get("/api/findings/ignored?limit=101").status_code == 422


def test_status_failure_exposes_safe_error_type(api_state, monkeypatch, caplog):
    db = Mock(available=True, kind="postgres")
    db.delivery_status.side_effect = RuntimeError("postgres://credential-token")
    monkeypatch.setattr(api, "_db", db)
    status = TestClient(api.app).get("/api/status").json()
    assert status["status"] == "ok"
    assert status["delivery"] == {"available": False, "error_type": "RuntimeError"}
    assert "credential" not in caplog.text
    metrics = TestClient(api.app).get("/metrics").text
    assert "sre_agent_database_read_healthy 0" in metrics
    assert "sre_agent_notifications_pending" not in metrics
    assert "sre_agent_monitor_last_check_timestamp_seconds" not in metrics


@pytest.mark.parametrize("durable", [False, True])
@pytest.mark.parametrize("monitoring,watch_enabled", [(True, True), (True, False), (False, True)])
def test_startup_injects_history_tools_and_manages_delivery(api_state, monkeypatch, durable, monitoring, watch_enabled):
    import llm
    import persistence
    import scheduler
    import slack_notifier
    import notification_delivery
    import crash_watcher

    monkeypatch.setattr(llm, "validate_provider_credentials", lambda: None)
    db = Mock(available=durable, kind="postgres" if durable else "memory")
    monkeypatch.setattr(persistence, "init_persistence", lambda url: ("checkpoint", "store", db))
    monkeypatch.setenv("DASHBOARD_URL", "https://example.com/sre/")
    notifier = Mock(enabled=True, health=SlackRuntimeHealth())
    monkeypatch.setattr(slack_notifier, "make_notifier", lambda: notifier)
    created = {}
    def create_agent(**kwargs):
        created.update(kwargs)
        return Mock()
    monkeypatch.setitem(sys.modules, "agent", SimpleNamespace(create_sre_agent=create_agent))
    scheduled = Mock(_running=False)
    shutdown_started = asyncio.Event()
    async def start(): pass
    async def stop(): shutdown_started.set()
    scheduled.start = start
    scheduled.stop = stop
    make_scheduler = Mock(return_value=scheduled)
    monkeypatch.setattr(scheduler, "MonitoringScheduler", make_scheduler)
    deliveries = []
    class Delivery:
        def __init__(self, passed_db, passed_notifier):
            assert passed_db is db and passed_notifier is notifier
            self.started = self.stopped = False
            deliveries.append(self)
        async def start(self): self.started = True
        async def stop(self): self.stopped = True
    monkeypatch.setattr(notification_delivery, "NotificationDelivery", Delivery)
    watchers = []
    class Watcher:
        def __init__(self, passed_db, passed_notifier, passed_delivery, *, rollout_signals):
            assert callable(rollout_signals.inspect)
            assert passed_db is db and passed_notifier is notifier
            assert passed_delivery is (deliveries[0] if durable else None)
            self.started = self.stopped = False
            watchers.append(self)
        async def start(self): self.started = True
        async def stop(self):
            await asyncio.wait_for(shutdown_started.wait(), timeout=1)
            self.stopped = True
    monkeypatch.setattr(crash_watcher, "CrashWatcher", Watcher)
    monkeypatch.setattr(api, "MONITORING_ENABLED", monitoring)
    import config
    monkeypatch.setattr(config, "CRASH_WATCH_ENABLED", watch_enabled)
    monkeypatch.setattr(api, "threading", SimpleNamespace(Thread=Mock(return_value=Mock())))
    async def run():
        async with api.lifespan(api.app):
            assert watchers[0].started is (monitoring and watch_enabled)
            names = {tool.name for tool in created["extra_tools"]}
            assert {"get_incident_history", "get_finding_history", "incident_timeline", "list_ignored_findings"} <= names
            assert make_scheduler.call_args.kwargs["delivery"] is (deliveries[0] if durable else None)
            if durable:
                assert deliveries[0].started
        assert watchers[0].stopped
        if durable:
            assert deliveries[0].stopped
        notifier.send_alert.assert_called_once_with(
            "ok", "SRE Agent Is Online",
            "Slack delivery is online.\nRun a health check from the <https://example.com/sre/|dashboard>.",
        )
        db.close.assert_called_once()
        assert api._slack_health.status()["socket"]["state"] == "stopped"
    asyncio.run(run())


def test_manual_slack_check_reconciles_then_persists_and_queues(api_state, monkeypatch):
    import scheduler
    import health_evidence
    report = HealthReport(overall_severity="unknown", summary="Collection unavailable")
    data = {"coverage": [], "recovered_runtime_probe_events": []}
    monkeypatch.setattr(scheduler, "run_structured_health_check", lambda: (report, data))
    stored = {"prior": object()}
    reconciled = Mock(return_value=report)
    monkeypatch.setattr(health_evidence, "reconcile_report", reconciled)
    db = Mock(available=True)
    db.load_tracked_findings.return_value = {}  # typed diff tests cover tracked rows
    monkeypatch.setattr(api, "_db", db)
    monkeypatch.setattr(api, "_scheduler", SimpleNamespace(observation_lock=threading.Lock))
    notifier = Mock(enabled=True)
    delivery = Mock()
    monkeypatch.setattr(api, "_notifier", notifier)
    monkeypatch.setattr(api, "_delivery", delivery)
    client = Mock()
    client.chat_postMessage.return_value = {"ts": "1.2"}
    session = api.Session("slack-1", "slack-1", source="slack")
    api._run_structured_health_check_for_slack("health audit", session, client, "C1", "1.0")
    reconciled.assert_called_once_with(report, data, {})
    args = db.record_monitor_check.call_args.args
    assert args[0].startswith("slack-1-check-")
    assert args[1] == 0
    assert args[6]["channel"] == "C1"
    assert args[6]["thread_ts"] == "1.0"
    assert args[6]["source"] == "slack"
    assert args[6]["diff"] is not None
    db.next_check_number.assert_not_called()
    delivery.drain_once.assert_called_once()
    notifier.send_structured_report.assert_not_called()
    assert session.status == api.SessionStatus.DONE


def test_socket_startup_installs_safe_health_hooks(api_state, monkeypatch, caplog):
    import slack_bolt
    import slack_bolt.adapter.socket_mode
    monkeypatch.setenv("SLACK_BOT_TOKEN", "xoxb-test")
    monkeypatch.setenv("SLACK_APP_TOKEN", "xapp-test")
    class Bolt:
        def __init__(self, **kwargs): self.actions = {}
        def event(self, name): return lambda fn: fn
        def action(self, name):
            def register(fn):
                self.actions[name] = fn
                return fn
            return register
    class Handler:
        def __init__(self, bolt, token, **kwargs):
            assert "sre_ignore_finding" in bolt.actions
            self.client = SimpleNamespace(on_message_listeners=[], on_error_listeners=[],
                on_close_listeners=[], is_connected=lambda: False)
        def connect(self): raise BrokenPipeError("xapp-private-token")
    monkeypatch.setattr(slack_bolt, "App", Bolt)
    monkeypatch.setattr(slack_bolt.adapter.socket_mode, "SocketModeHandler", Handler)
    api._start_slack_bolt(None)
    status = api._slack_health.status()["socket"]
    assert status["state"] == "disconnected"
    assert status["last_error_type"] == "BrokenPipeError"
    assert len(api._slack_handler.client.on_error_listeners) == 1
    assert "private-token" not in caplog.text


def test_metrics_include_queue_age_and_stale_last_check(api_state, monkeypatch):
    from datetime import timedelta
    now = datetime.now(timezone.utc)
    db = Mock(available=True, kind="postgres")
    db.delivery_status.return_value = {"available": True, "pending": 2, "in_flight": 1,
        "oldest_pending_at": now - timedelta(seconds=90), "last_delivered_at": now - timedelta(hours=2)}
    db.recent_monitor_checks.return_value = [{"observed_at": now - timedelta(days=2),
        "report": {"overall_severity": "unknown", "analysis_valid": False}}]
    monkeypatch.setattr(api, "_db", db)
    text = TestClient(api.app).get("/metrics").text
    assert "sre_agent_notifications_pending 2" in text
    assert "sre_agent_notifications_in_flight 1" in text
    assert "sre_agent_notification_oldest_pending_age_seconds" in text
    assert "sre_agent_notification_last_delivered_timestamp_seconds" in text
    assert "sre_agent_monitor_last_analysis_valid 0" in text
    assert "sre_agent_monitor_last_check_timestamp_seconds" in text
    since = db.recent_monitor_checks.call_args.kwargs["since"]
    assert (now - since).days >= 29


@pytest.mark.parametrize("enabled,role,coordinator_healthy,scheduler_alive,watch_enabled,watch_connected,state", [
    (False, None, True, None, True, False, "disabled"),
    (True, None, True, None, True, False, "starting"),
    (True, "standby", True, False, True, False, "standby"),
    (True, "standby", False, False, True, False, "unavailable"),
    (True, "leader", False, True, True, True, "unavailable"),
    (True, "leader", True, False, True, True, "unavailable"),
    (True, "leader", True, True, True, False, "unavailable"),
    (True, "leader", True, True, True, True, "available"),
    (True, "leader", True, True, False, False, "available"),
    (True, None, True, True, True, True, "available"),
])
def test_monitoring_availability_reports_active_worker(
    api_state, monkeypatch, enabled, role, coordinator_healthy, scheduler_alive,
    watch_enabled, watch_connected, state,
):
    monkeypatch.setattr(api, "MONITORING_ENABLED", enabled)
    monkeypatch.setattr(api.config, "CRASH_WATCH_ENABLED", watch_enabled)
    if role is not None:
        election = {"role": role, "running": True, "healthy": coordinator_healthy}
        monkeypatch.setattr(api, "_leadership", SimpleNamespace(status=lambda: election))
    if scheduler_alive is not None:
        task = SimpleNamespace(done=lambda: not scheduler_alive)
        monkeypatch.setattr(api, "_scheduler", SimpleNamespace(_task=task, _running=True))
    watcher = {"running": True, "pods_connected": True, "events_connected": watch_connected}
    monkeypatch.setattr(api, "_crash_watcher", SimpleNamespace(status=lambda: watcher))
    client = TestClient(api.app)

    status = client.get("/api/status").json()
    assert status["monitoring"] == {"enabled": enabled, "available": state == "available", "state": state,
                                    "crash_watch_enabled": enabled and watch_enabled}
    assert status["scheduler_running"] is bool(scheduler_alive)
    metrics = client.get("/metrics").text
    assert f"sre_agent_monitoring_enabled {int(enabled)}\n" in metrics
    assert f"sre_agent_monitoring_available {int(state == 'available')}\n" in metrics


def test_stopped_monitoring_is_visible_while_ready(api_state, monkeypatch):
    from contextlib import nullcontext

    conn = Mock()
    conn.transaction.return_value = nullcontext()
    db = Mock(available=True, kind="postgres")
    db._pool.connection.return_value = nullcontext(conn)
    db.delivery_status.return_value = {"available": True, "pending": 0, "in_flight": 0}
    db.recent_monitor_checks.return_value = []
    monkeypatch.setattr(api, "_db", db)
    monkeypatch.setattr(api, "MONITORING_ENABLED", True)
    monkeypatch.setattr(api, "_slack_inbox", SimpleNamespace(thread=SimpleNamespace(is_alive=lambda: True)))
    api._slack_health.socket_state("connected")
    election = {"role": "leader", "running": True, "healthy": True}
    monkeypatch.setattr(api, "_leadership", SimpleNamespace(status=lambda: election))
    task = SimpleNamespace(done=lambda: True)
    monkeypatch.setattr(api, "_scheduler", SimpleNamespace(_task=task, _running=True))
    client = TestClient(api.app)

    assert client.get("/ready").status_code == 200
    assert client.get("/health").status_code == 200
    assert client.get("/api/status").json()["monitoring"]["state"] == "unavailable"
    assert "sre_agent_monitoring_available 0\n" in client.get("/metrics").text


def test_socket_routes_messages_and_mentions_separately(api_state, monkeypatch, caplog):
    from functools import partial
    import logging
    import slack_bolt
    import slack_bolt.adapter.socket_mode
    from slack_bolt.adapter.socket_mode.internals import run_bolt_app, send_response
    from slack_sdk import WebClient
    from slack_sdk.socket_mode.request import SocketModeRequest
    from slack_sdk.web.slack_response import SlackResponse
    from slack_notifier import SlackNotifier

    monkeypatch.setenv("SLACK_BOT_TOKEN", "xoxb-test")
    monkeypatch.setenv("SLACK_APP_TOKEN", "xapp-test")
    monkeypatch.setattr(api, "_notifier", SlackNotifier("xoxb-test", "C1"))
    monkeypatch.setattr(api, "_executor", Mock())
    monkeypatch.setattr(api, "_sessions", {})
    auth = SlackResponse(client=None, http_verb="POST", api_url="", req_args={}, headers={},
                         data={"ok": True, "team_id": "T1", "user_id": "U1", "bot_id": "B1"},
                         status_code=200)
    monkeypatch.setattr(WebClient, "auth_test", Mock(return_value=auth))
    monkeypatch.setattr(WebClient, "api_call", Mock(side_effect=AssertionError("Unexpected Web API call")))
    # Dispatch synchronously through Bolt, with no live socket or background listener.
    monkeypatch.setattr(slack_bolt, "App", partial(slack_bolt.App, process_before_response=True))
    handler = Mock()
    monkeypatch.setattr(slack_bolt.adapter.socket_mode, "SocketModeHandler", handler)
    caplog.set_level(logging.INFO, logger="sre-agent.slack")
    api._start_slack_bolt(None)
    app = handler.call_args.args[0]
    socket = handler.return_value.client

    def dispatch(event_type, **fields):
        socket.send_socket_mode_response.reset_mock()
        request = SocketModeRequest(type="events_api", envelope_id="E1", payload={
            "type": "event_callback", "team_id": "T1", "api_app_id": "A1",
            "event": {"type": event_type, "user": "U2", "channel": "C1", "ts": "1.0",
                      "text": "<@U1> private-question", **fields},
        })
        response = run_bolt_app(app, request)
        send_response(socket, request, response, 0)
        return socket.send_socket_mode_response.call_count

    assert dispatch("message") == 1
    assert dispatch("message", subtype="message_changed") == 1
    api._executor.submit.assert_not_called()
    assert not api._sessions
    assert dispatch("app_mention") == 1
    api._executor.submit.assert_called_once()
    WebClient.api_call.assert_not_called()
    assert not [r for r in caplog.records if r.levelno >= logging.WARNING]

    assert dispatch("unknown_private_event") == 0
    assert "bolt_unhandled_request" in caplog.text
    assert "bolt_response_failed" in caplog.text
    assert "private" not in caplog.text


@pytest.mark.parametrize("watcher_status", [None, {"running": True}])
def test_watch_metrics_tolerate_absent_and_legacy_status(api_state, monkeypatch, watcher_status):
    if watcher_status is not None:
        monkeypatch.setattr(api, "_crash_watcher", SimpleNamespace(status=lambda: watcher_status))
    response = TestClient(api.app).get("/metrics")
    assert response.status_code == 200
    assert "sre_agent_crash_watch_" not in response.text


def test_watch_metrics_use_fixed_labels_and_omit_unknown_recovery(api_state, monkeypatch):
    status = {"watches": {
        "pods": {"disconnects": {"expired": 2, "transport": 1, "private-token": 99},
                 "recoveries": 3, "relists": 2, "last_recovery_seconds": 0.25,
                 "disconnected_seconds": 0.0, "expired_gaps": 2},
        "events": {"disconnects": {}, "recoveries": 0, "relists": 0,
                   "last_recovery_seconds": None, "disconnected_seconds": 4.5,
                   "expired_gaps": 0},
        "private-resource": {"recoveries": 100},
    }}
    monkeypatch.setattr(api, "_crash_watcher", SimpleNamespace(status=lambda: status))
    text = TestClient(api.app).get("/metrics").text
    prefix = "sre_agent_crash_watch_"
    assert f'# TYPE {prefix}disconnects_total counter' in text
    assert f'{prefix}disconnects_total{{watch="pods",reason="expired"}} 2\n' in text
    assert f'{prefix}disconnects_total{{watch="events",reason="handler"}} 0\n' in text
    for suffix, value in (("recoveries_total", 3), ("relists_total", 2),
                          ("last_recovery_seconds", 0.25), ("disconnected_seconds", 0.0),
                          ("expired_gaps_total", 2)):
        assert f'{prefix}{suffix}{{watch="pods"}} {value}\n' in text
    assert f'{prefix}disconnected_seconds{{watch="events"}} 4.5\n' in text
    assert f'{prefix}last_recovery_seconds{{watch="events"}}' not in text
    assert "private-token" not in text
    assert "private-resource" not in text
