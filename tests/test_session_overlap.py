"""Offline overlap checks with two independent pod-local session snapshots."""
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
import threading

import pytest
import api


class SharedDatabase:
    available = True

    def __init__(self):
        self.rows = {}
        self.lock = threading.Lock()
        self.revision = 0

    def load_session(self, key):
        return deepcopy(self.rows.get(key))

    def claim_session(self, row, expected, *, new=False):
        with self.lock:
            current = self.rows.get(row['id'])
            if new:
                if current:
                    return None
            elif (not current or current['status'] not in expected
                  or current['updated_at'] != row['updated_at']):
                return None
            self.revision += 1
            self.rows[row['id']] = dict(row, status='running', updated_at=self.revision)
            return self.revision

    def save_session(self, row):
        with self.lock:
            if row['updated_at'] != self.rows[row['id']]['updated_at']:
                raise RuntimeError('Session ownership changed')
            self.revision += 1
            self.rows[row['id']] = dict(row, updated_at=self.revision)
            return self.revision


@pytest.fixture
def shared(monkeypatch):
    db = SharedDatabase()
    monkeypatch.setattr(api, '_db', db)
    monkeypatch.setattr(api, '_sessions', {})
    session = api.Session(id='review', thread_id='review')
    assert api._claim_session(session, (), new=True)
    session.status = api.SessionStatus.INTERRUPTED
    api._save(session)
    return db


def test_two_pods_only_one_approval_claim(shared):
    snapshots = [api._recover_session('review') for _ in range(2)]
    with ThreadPoolExecutor(2) as workers:
        results = list(workers.map(
            lambda session: api._claim_session(session, (api.SessionStatus.INTERRUPTED,)),
            snapshots,
        ))
    assert sorted(results) == [False, True]
    assert shared.rows['review']['status'] == 'running'


def test_stale_approval_cannot_claim_later_interrupt(shared):
    stale = api.Session.from_row(shared.load_session('review'))
    current = api.Session.from_row(shared.load_session('review'))
    assert api._claim_session(current, (api.SessionStatus.INTERRUPTED,))
    current.status = api.SessionStatus.INTERRUPTED
    api._save(current)
    assert not api._claim_session(stale, (api.SessionStatus.INTERRUPTED,))


def test_recovery_ignores_local_stale_cache(shared):
    stale = api.Session.from_row(shared.load_session('review'))
    api._sessions['review'] = stale
    current = api.Session.from_row(shared.load_session('review'))
    assert api._claim_session(current, (api.SessionStatus.INTERRUPTED,))
    assert api._recover_session('review').status == api.SessionStatus.RUNNING
    assert stale.status == api.SessionStatus.INTERRUPTED


def test_deterministic_new_slack_session_claimed_once(shared):
    sessions = [api.Session(id='slack-123', thread_id='slack-123') for _ in range(2)]
    assert api._claim_session(sessions[0], (), new=True)
    assert not api._claim_session(sessions[1], (), new=True)


def test_database_load_errors_do_not_fall_back_to_cache(shared, monkeypatch):
    api._sessions['review'] = api._recover_session('review')
    def unavailable(key):
        raise ConnectionError('offline')
    monkeypatch.setattr(shared, 'load_session', unavailable)
    with pytest.raises(ConnectionError):
        api._recover_session('review')


def test_stale_writer_cannot_replace_claimed_run(shared):
    stale = api.Session.from_row(shared.load_session('review'))
    current = api.Session.from_row(shared.load_session('review'))
    assert api._claim_session(current, (api.SessionStatus.INTERRUPTED,))
    stale.slack_message_ts = 'late-message'
    with pytest.raises(RuntimeError, match='ownership changed'):
        api._save(stale)
    assert shared.rows['review']['status'] == 'running'


def test_postgres_claim_and_write_fencing(monkeypatch):
    """Real SQL concurrency and stale-generation fencing in an isolated schema."""
    import os
    import uuid
    import psycopg
    from psycopg.rows import dict_row
    from psycopg_pool import ConnectionPool
    from persistence import PostgresDatabase
    dsn = os.getenv('TEST_DATABASE_URL')
    if not dsn:
        pytest.skip('TEST_DATABASE_URL not set')
    schema = 'session_test_' + uuid.uuid4().hex
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(f'CREATE SCHEMA {schema}')
    try:
        with ConnectionPool(dsn, kwargs={'row_factory': dict_row,
                            'options': f'-c search_path={schema}'}) as pool:
            db = PostgresDatabase(pool)
            db.setup()
            monkeypatch.setattr(api, '_db', db)
            monkeypatch.setattr(api, '_sessions', {})
            initial = api.Session(id='review', thread_id='review')
            assert api._claim_session(initial, (), new=True)
            initial.status = api.SessionStatus.INTERRUPTED
            api._save(initial)
            snapshots = [api.Session.from_row(db.load_session('review')) for _ in range(2)]
            with ThreadPoolExecutor(2) as workers:
                results = list(workers.map(
                    lambda s: db.claim_session(s.to_row(), ['interrupted']), snapshots))
            assert sum(value is not None for value in results) == 1
            with pytest.raises(RuntimeError, match='ownership changed'):
                db.save_session(initial.to_row())
            current = api.Session.from_row(db.load_session('review'))
            current.status = api.SessionStatus.INTERRUPTED
            api._save(current)
            assert db.claim_session(snapshots[0].to_row(), ['interrupted']) is None
    finally:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(f'DROP SCHEMA {schema} CASCADE')


def test_owner_recovery_preserves_progress_subscribers(shared):
    owner = api._sessions['review']
    queue = owner.subscribe()
    assert api._recover_session('review') is owner
    assert queue in api._recover_session('review').subscribers
