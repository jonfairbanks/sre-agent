"""Exercise Bolt's real acknowledgement path with isolated PostgreSQL storage."""
from concurrent.futures import ThreadPoolExecutor
import os
from unittest.mock import Mock
import uuid

import psycopg
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool
import pytest
from slack_bolt.adapter.socket_mode.internals import run_bolt_app, send_response
from slack_sdk import WebClient
from slack_sdk.socket_mode.request import SocketModeRequest
from slack_sdk.web.slack_response import SlackResponse

import api
from persistence import PostgresDatabase
from slack_health import SlackRuntimeHealth
from slack_inbox import SlackInbox


@pytest.fixture
def database():
    url = os.getenv("TEST_DATABASE_URL")
    if not url:
        pytest.skip("TEST_DATABASE_URL not set")
    schema = "inbox_" + uuid.uuid4().hex
    with psycopg.connect(url, autocommit=True) as conn:
        conn.execute(f"CREATE SCHEMA {schema}")
        try:
            with ConnectionPool(url, kwargs={"autocommit": True, "row_factory": dict_row,
                                "options": f"-c search_path={schema}"}) as pool:
                db = PostgresDatabase(pool)
                db.setup()
                yield db
        finally:
            conn.execute(f"DROP SCHEMA {schema} CASCADE")


def mention():
    return {"type": "event_callback", "event_id": "Ev1", "team_id": "T1", "api_app_id": "A1",
            "event": {"type": "app_mention", "user": "U2", "channel": "C1", "ts": "1.0",
                      "text": "<@U1> question", "blocks": ["private"]}}


def click():
    return {"type": "block_actions", "user": {"id": "U2"}, "channel": {"id": "C1"},
            "message": {"ts": "2.0", "text": "private"}, "response_url": "private",
            "token": "private", "actions": [{"action_ts": "3.0", "action_id": "sre_ack",
                                             "value": "report1"}]}


@pytest.mark.parametrize("payload", [mention(), click()])
def test_two_pods_share_one_handoff_and_retain_only_the_key(database, payload):
    handler = Mock()
    pods = [SlackInbox(database._pool, Mock(), handler, {"sre_ack": handler}) for _ in range(2)]
    with ThreadPoolExecutor(2) as workers:
        assert list(workers.map(lambda p: p.receive(payload, None).status, pods)) == [200, 200]
        with database._pool.connection() as conn:
            rows = conn.execute("SELECT * FROM slack_inbox").fetchall()
            assert len(rows) == 1 and "private" not in str(rows)
        assert sum(workers.map(lambda p: p.dispatch_one(), pods)) == 1
    assert pods[1].receive(payload, None).status == 200
    assert not pods[1].dispatch_one()
    handler.assert_called_once()
    with database._pool.connection() as conn:
        assert conn.execute("SELECT payload FROM slack_inbox").fetchone()["payload"] is None


def test_accepted_before_shutdown_can_be_picked_up_by_new_pod(database):
    old = SlackInbox(database._pool, Mock(), Mock(), {})
    assert old.receive(mention(), None).status == 200
    old.stop()
    assert old.receive(mention(), None).status == 503
    new = SlackInbox(database._pool, Mock(), Mock(), {})
    assert new.dispatch_one()
    new.mention.assert_called_once()
    old.mention.assert_not_called()


def test_no_ack_on_write_failure_or_incomplete_identity(caplog):
    pool = Mock()
    pool.connection.side_effect = RuntimeError("private")
    inbox = SlackInbox(pool, Mock(), Mock(), {})
    assert inbox.receive(mention(), None).status == 503
    assert inbox.receive(dict(mention(), event_id=None), None).status == 503
    assert "private" not in caplog.text


def test_real_socket_ack_follows_commit_and_duplicates_do_not_submit(database, monkeypatch):
    import threading
    import slack_bolt.adapter.socket_mode

    auth = SlackResponse(client=None, http_verb="POST", api_url="", req_args={}, headers={},
                         data={"ok": True, "team_id": "T1", "user_id": "U1", "bot_id": "B1"},
                         status_code=200)
    monkeypatch.setenv("SLACK_BOT_TOKEN", "xoxb-test")
    monkeypatch.setenv("SLACK_APP_TOKEN", "xapp-test")
    monkeypatch.setattr(WebClient, "auth_test", Mock(return_value=auth))
    monkeypatch.setattr(WebClient, "api_call", Mock(side_effect=AssertionError("Unexpected API call")))
    handler = Mock()
    monkeypatch.setattr(slack_bolt.adapter.socket_mode, "SocketModeHandler", handler)
    for name, value in {"_db": database, "_executor": Mock(), "_sessions": {}, "_slack_handler": None,
                        "_slack_inbox": None, "_slack_shutdown": threading.Event(),
                        "_slack_health": SlackRuntimeHealth()}.items():
        monkeypatch.setattr(api, name, value)
    # Hold the consumer until we have checked the committed row at ACK time.
    monkeypatch.setattr(SlackInbox, "_run", lambda self: None)
    api._start_slack_bolt(None)
    app = handler.call_args.args[0]
    socket = handler.return_value.client

    def deliver(payload, attempt):
        socket.send_socket_mode_response.reset_mock()
        kind = "interactive" if payload["type"] == "block_actions" else "events_api"
        req = SocketModeRequest(type=kind, envelope_id=f"E{attempt}",
                                payload=payload, retry_attempt=attempt)
        send_response(socket, req, run_bolt_app(app, req), 0)
        return socket.send_socket_mode_response.call_count

    assert deliver(dict(mention(), event_id=None), 0) == 0
    assert deliver(mention(), 1) == 1
    with database._pool.connection() as conn:
        assert conn.execute("SELECT count(*) AS n FROM slack_inbox").fetchone()["n"] == 1
    api._executor.submit.assert_not_called()
    assert api._slack_inbox.dispatch_one()
    assert deliver(mention(), 2) == 1
    assert not api._slack_inbox.dispatch_one()
    api._executor.submit.assert_called_once()
    assert deliver(dict(mention(), event={"type": "message", "user": "U2"}), 0) == 1
    assert not api._slack_inbox.dispatch_one()


    # A repeated click must not resume the same suspended agent twice.
    monkeypatch.setattr(api, "_notifier", None)
    monkeypatch.setattr(api, "SLACK_APPROVER_IDS", {"U2"})
    api._executor.submit.reset_mock()
    session = api.Session(id="approval", thread_id="approval", source="slack",
                          status=api.SessionStatus.INTERRUPTED, slack_message_ts="2.0")
    database.save_session(session.to_row())
    action = click()
    action["team"] = {"id": "T1"}
    action["actions"][0].update(action_id="sre_approve", value="approval", type="button")
    assert deliver(action, 0) == 1
    assert deliver(action, 1) == 1
    assert api._slack_inbox.dispatch_one()
    assert not api._slack_inbox.dispatch_one()
    api._executor.submit.assert_called_once()
    assert database.load_session("approval")["status"] == "running"
    assert len(database.recent_decisions()) == 1


def test_failed_executor_handoff_rolls_back_session_and_receipt(database, monkeypatch):
    from persistence import submit_slack_work
    import threading

    monkeypatch.setattr(api, "_db", database)
    monkeypatch.setattr(api, "_sessions", {})
    ran = threading.Event()
    claims = []

    def handoff(event, body, client):
        session = api.Session(id="run", thread_id="run")
        claims.append(api._claim_session(session, (), new=True))
        submit_slack_work(executor, ran.set)
        if len(claims) == 1:
            raise RuntimeError("interrupted")

    with ThreadPoolExecutor(1) as executor:
        inbox = SlackInbox(database._pool, Mock(), handoff, {})
        assert inbox.receive(mention(), None).status == 200
        with pytest.raises(RuntimeError, match="interrupted"):
            inbox.dispatch_one()
        executor.submit(lambda: None).result(timeout=2)
        assert not ran.is_set()
        assert database.load_session("run") is None
        assert inbox.dispatch_one()
        assert ran.wait(2)
        assert claims == [True, True]
        assert not inbox.dispatch_one()


def test_readiness_accepts_healthy_standby_but_requires_intake_and_storage(database, monkeypatch):
    import threading
    from fastapi.testclient import TestClient

    shutdown = threading.Event()
    health = SlackRuntimeHealth()
    health.socket_state("connected")
    election = Mock()
    election.status.return_value = {"role": "standby", "running": True, "healthy": True}
    inbox = Mock()
    inbox.thread.is_alive.return_value = True
    for name, value in {"_db": database, "_slack_inbox": inbox, "_slack_health": health,
                        "_slack_shutdown": shutdown, "MONITORING_ENABLED": True,
                        "_leadership": election}.items():
        monkeypatch.setattr(api, name, value)
    client = TestClient(api.app)
    assert client.get("/ready").status_code == 200
    election.status.return_value["healthy"] = False
    assert client.get("/ready").status_code == 503
    election.status.return_value["healthy"] = True
    health.socket_state("disconnected")
    assert client.get("/ready").status_code == 503
    health.socket_state("connected")
    shutdown.set()
    assert client.get("/ready").status_code == 503
    shutdown.clear()
    database.close()
    assert client.get("/ready").status_code == 503
    assert client.get("/health").status_code == 200


def test_shutdown_drains_interactive_work_before_closing_storage(monkeypatch):
    import asyncio
    import sys
    import threading
    from types import SimpleNamespace

    import llm
    import persistence
    import slack_notifier

    db = persistence.NullDatabase()
    db.close = Mock()
    monkeypatch.setattr(api, "MONITORING_ENABLED", False)
    monkeypatch.setattr(api, "DATABASE_URL", "")
    monkeypatch.setattr(api, "_slack_shutdown", threading.Event())
    for name in ("_db", "_slack_handler", "_notifier", "_slack_health", "_executor", "_delivery",
                 "_leadership", "_agent", "_slack_inbox", "_scheduler", "_crash_watcher"):
        monkeypatch.setattr(api, name, None)
    monkeypatch.setattr(llm, "validate_provider_credentials", lambda: None)
    monkeypatch.setitem(sys.modules, "agent", SimpleNamespace(create_sre_agent=Mock()))
    monkeypatch.setattr(persistence, "init_persistence", lambda url: (None, None, db))
    monkeypatch.setattr(slack_notifier, "make_notifier", lambda: Mock(enabled=False))
    monkeypatch.setattr(api, "_start_slack_bolt", lambda loop: None)
    monkeypatch.delenv("SRE_ROLLING_UPDATE", raising=False)

    async def run():
        async with api.lifespan(api.app):
            entered = threading.Event()
            release = threading.Event()

            def interactive_work():
                entered.set()
                assert release.wait(5)
                db.close.assert_not_called()

            work = api._executor.submit(interactive_work)
            assert await asyncio.to_thread(entered.wait, 2)

            async def finish():
                await asyncio.to_thread(api._slack_shutdown.wait, 2)
                await asyncio.sleep(.05)
                release.set()

            task = asyncio.create_task(finish())
        await task
        assert work.done()
        work.result()
        db.close.assert_called_once()
    asyncio.run(run())


def test_rolling_startup_rejects_in_memory_fallback(monkeypatch):
    import asyncio
    import llm
    import persistence

    monkeypatch.setenv("SRE_ROLLING_UPDATE", "true")
    monkeypatch.setenv("SLACK_APP_TOKEN", "xapp-test")
    monkeypatch.setenv("SLACK_BOT_TOKEN", "xoxb-test")
    monkeypatch.setattr(api, "_db", None)
    monkeypatch.setattr(llm, "validate_provider_credentials", lambda: None)
    monkeypatch.setattr(persistence, "init_persistence", lambda url: (None, None, persistence.NullDatabase()))
    start = Mock()
    monkeypatch.setattr(api, "_start_slack_bolt", start)

    async def run():
        with pytest.raises(RuntimeError, match="Rolling updates require"):
            async with api.lifespan(api.app):
                pytest.fail("Unexpected startup")
    asyncio.run(run())
    start.assert_not_called()
