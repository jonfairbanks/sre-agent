"""Background ownership is exclusive, restartable, and drained before release."""
import asyncio
from unittest.mock import AsyncMock, Mock

import worker_leadership as leadership


class Server:
    def __init__(self):
        self.owner = None
        self.connections = []
        self.cadence = None
        self.now = 100

    def connect(self, *_):
        conn = Connection(self)
        self.connections.append(conn)
        return conn


class Connection:
    def __init__(self, server):
        self.server = server
        self.closed = False
        self.failed = False
        self.verifications = 0

    def execute(self, sql, params=None):
        if self.failed:
            raise OSError("Session lost")
        result = Mock()
        value = None
        if 'pg_try_advisory_lock' in sql:
            value = self.server.owner in (None, self)
            if value:
                self.server.owner = self
        elif 'FROM pg_locks' in sql:
            self.verifications += 1
            value = self.server.owner is self
        elif 'SELECT value' in sql:
            result.fetchone.return_value = ((self.server.cadence,) if self.server.cadence else None)
            return result
        elif 'extract(epoch' in sql:
            value = self.server.now
        elif 'INSERT INTO monitor_meta' in sql:
            self.server.cadence = params[0]
        result.fetchone.return_value = (value,)
        return result

    def close(self):
        self.closed = True
        if self.server.owner is self:
            self.server.owner = None


async def until(predicate):
    async with asyncio.timeout(2):
        while not predicate():
            await asyncio.sleep(.005)


def test_standby_takeover_and_drain(monkeypatch):
    async def run():
        server = Server()
        monkeypatch.setattr(leadership, 'connect', server.connect)
        first_worker = Mock(start=AsyncMock(), stop=AsyncMock())
        second_worker = Mock(start=AsyncMock(), stop=AsyncMock())
        # Mock invents attributes; keep worker interface explicit.
        del first_worker.pause_background
        del second_worker.pause_background
        first = leadership.WorkerLeadership('db', first_worker, None, .01)
        second = leadership.WorkerLeadership('db', second_worker, None, .01)
        await first.start()
        await until(lambda: first_worker.start.await_count == 1)
        await second.start()
        await until(lambda: second.healthy)
        assert second.status() == {'role': 'standby', 'running': True, 'healthy': True}
        second_worker.start.assert_not_awaited()
        original = server.owner
        async def drain():
            assert server.owner is original
            assert not original.closed
        first_worker.stop.side_effect = drain
        await first.stop()
        await until(lambda: second_worker.start.await_count == 1)
        await second.stop()
        assert server.owner is None
    asyncio.run(run())


def test_loss_drains_and_reacquires(monkeypatch):
    async def run():
        server = Server()
        monkeypatch.setattr(leadership, 'connect', server.connect)
        worker = Mock(start=AsyncMock(), stop=AsyncMock(), pause_background=AsyncMock())
        manager = leadership.WorkerLeadership('db', worker, None, .01)
        await manager.start()
        await until(lambda: worker.start.await_count == 1)
        server.owner.failed = True
        await until(lambda: worker.start.await_count == 2)
        worker.pause_background.assert_awaited_once()
        await manager.stop()
        worker.stop.assert_awaited_once()
    asyncio.run(run())


def test_durable_cadence_survives_new_connection():
    server = Server()
    assert leadership.reserve_cadence(server.connect(), 60)
    assert not leadership.reserve_cadence(server.connect(), 60)
    server.now += 60
    assert leadership.reserve_cadence(server.connect(), 60)


def test_scheduled_takeover_waits_remaining_cadence(monkeypatch):
    from contextlib import contextmanager
    from scheduler import MonitoringScheduler

    connection = object()
    operations = []

    @contextmanager
    def ownership(url):
        assert url == 'db'
        operations.append('lock')
        yield connection
        operations.append('release')

    monkeypatch.setattr(leadership, 'check_ownership', ownership)
    monkeypatch.setattr(leadership, 'reserve_cadence', lambda conn, interval: False)
    monkeypatch.setattr(leadership, 'cadence_delay', lambda conn: 7)
    monitor = MonitoringScheduler(None, Mock(), db=Mock(), database_url='db')
    monitor._do_check_locked = Mock()
    monitor._do_coordinated_check('takeover', True)
    monitor._do_check_locked.assert_not_called()
    assert monitor._next_delay == 7
    monitor._do_coordinated_check('manual', False)
    monitor._do_check_locked.assert_called_once_with('manual')
    assert operations == ['lock', 'release', 'lock', 'release']


def test_stop_waits_for_worker_drain(monkeypatch):
    async def run():
        server = Server()
        monkeypatch.setattr(leadership, 'connect', server.connect)
        entered, release = asyncio.Event(), asyncio.Event()

        async def drain():
            entered.set()
            await release.wait()

        worker = Mock(start=AsyncMock(), stop=AsyncMock(side_effect=drain))
        del worker.pause_background
        manager = leadership.WorkerLeadership('db', worker, None, .01)
        await manager.start()
        await until(lambda: worker.start.await_count == 1)
        original = server.owner
        stopping = asyncio.create_task(manager.stop())
        await entered.wait()
        previous = original.verifications
        await until(lambda: original.verifications > previous)
        assert not original.closed
        assert not stopping.done()
        release.set()
        await stopping
        assert original.closed
    asyncio.run(run())


def test_postgres_rollover_preserves_cadence(monkeypatch):
    """Exercise two real PostgreSQL sessions without touching application tables."""
    import os
    import uuid
    import pytest
    import psycopg
    from psycopg import sql
    from scheduler import MonitoringScheduler

    url = os.environ.get('TEST_DATABASE_URL')
    if not url:
        pytest.skip('TEST_DATABASE_URL is required for PostgreSQL integration')
    schema = 'leadership_test_' + uuid.uuid4().hex
    connect_original = leadership.connect
    with psycopg.connect(url, autocommit=True) as admin:
        admin.execute(sql.SQL('CREATE SCHEMA {}').format(sql.Identifier(schema)))
        admin.execute(sql.SQL('CREATE TABLE {}.monitor_meta (key text PRIMARY KEY, value text)').format(sql.Identifier(schema)))

    def isolated_connect(database_url):
        conn = connect_original(database_url)
        conn.execute(sql.SQL('SET search_path TO {}').format(sql.Identifier(schema)))
        return conn

    monkeypatch.setattr(leadership, 'connect', isolated_connect)

    async def run():
        observations = []
        monitors = []
        managers = []
        for name in ('first', 'second'):
            monitor = MonitoringScheduler(None, Mock(), db=Mock(), database_url=url)
            monitor._interval = 60
            monitor._do_check_locked = lambda session, name=name: observations.append(name)

            async def immediate_loop(monitor=monitor):
                await monitor._run_check(scheduled=True)
                await asyncio.sleep(3600)

            monkeypatch.setattr(monitor, '_loop', immediate_loop)
            monitors.append(monitor)
            managers.append(leadership.WorkerLeadership(url, monitor, None, .01))
        try:
            await managers[0].start()
            await until(lambda: observations == ['first'])
            await managers[1].start()
            await until(lambda: managers[1].healthy)
            assert not managers[1].is_leader
            await managers[0].stop()
            await until(lambda: managers[1].is_leader and monitors[1]._next_delay < 60)
            assert observations == ['first']
            assert 0 < monitors[1]._next_delay <= 60
            await monitors[1].trigger_now()
            assert observations == ['first', 'second']
        finally:
            await asyncio.gather(*(manager.stop() for manager in managers))
    try:
        asyncio.run(run())
    finally:
        with psycopg.connect(url, autocommit=True) as admin:
            admin.execute(sql.SQL('DROP SCHEMA {} CASCADE').format(sql.Identifier(schema)))


def test_only_verified_active_workers_emit_heartbeats(monkeypatch, caplog):
    async def run():
        server = Server()
        monkeypatch.setattr(leadership, "connect", server.connect)
        caplog.set_level("INFO", logger=leadership.__name__)
        available = Mock(return_value=False)
        worker = Mock(start=AsyncMock(), stop=AsyncMock(), pause_background=AsyncMock())
        manager = leadership.WorkerLeadership("db", worker, None, .01, monitoring_available=available)
        standby = Mock(return_value=True)
        other = leadership.WorkerLeadership("db", None, None, .01, monitoring_available=standby)
        await manager.start()
        try:
            await until(lambda: available.called)
            owner = server.owner
            assert owner.verifications > 0
            await other.start()
            await until(lambda: other.healthy)
            assert "Monitoring workers healthy" not in caplog.text
            available.side_effect = ValueError()
            await until(lambda: "Worker status unavailable" in caplog.text)
            assert manager.is_leader and server.owner is owner
            available.side_effect = None
            available.return_value = True
            await until(lambda: "Monitoring workers healthy" in caplog.text)
            standby.assert_not_called()
            # The backend still accepts queries but no longer holds the lock.
            server.owner = object()
            await until(lambda: owner.closed)
            worker.pause_background.assert_awaited_once()
            assert not manager.is_leader
            assert owner.closed
            assert caplog.messages.count("Monitoring workers healthy") == 1
        finally:
            await asyncio.gather(manager.stop(), other.stop())

    asyncio.run(run())


def test_postgres_idle_leader_expires_without_changing_other_sessions(monkeypatch):
    import os
    import time

    import pytest

    url = os.environ.get("TEST_DATABASE_URL")
    if not url:
        pytest.skip("TEST_DATABASE_URL is required for PostgreSQL integration")

    monkeypatch.setattr(leadership, "LEADER_IDLE_TIMEOUT", "1s")
    with leadership.connect(url) as observer, leadership.connect(url) as owner:
        initial = observer.execute("SHOW idle_session_timeout").fetchone()
        assert leadership._claim_leadership(owner)
        leadership._verify_leadership(owner)
        assert not observer.execute("SELECT pg_try_advisory_lock(%s)", (leadership.LEADER_LOCK,)).fetchone()[0]
        deadline = time.monotonic() + 5
        while not observer.execute("SELECT pg_try_advisory_lock(%s)", (leadership.LEADER_LOCK,)).fetchone()[0]:
            assert time.monotonic() < deadline, "Idle session retained leadership"
            time.sleep(.05)
        assert observer.execute("SHOW idle_session_timeout").fetchone() == initial
        leadership._verify_leadership(observer)
