from threading import Event
from unittest.mock import MagicMock

import psycopg
from langgraph.checkpoint.postgres import PostgresSaver
from langgraph.store.postgres import PostgresStore
from psycopg.pq import TransactionStatus

import persistence


def test_pool_replenishes_after_reconnect_cycles_expire(monkeypatch):
    outage = Event()
    retried = Event()
    failed_attempts = 0

    def connect(*args, **kwargs):
        nonlocal failed_attempts
        if outage.is_set():
            failed_attempts += 1
            if failed_attempts == 5:
                retried.set()
            raise psycopg.OperationalError("database temporarily unavailable")

        conn = MagicMock()
        conn.pgconn.transaction_status = TransactionStatus.IDLE
        conn.__enter__.return_value = conn
        return conn

    monkeypatch.setattr(persistence, "POSTGRES_RECONNECT_TIMEOUT", 0.1)
    monkeypatch.setattr(psycopg.Connection, "connect", staticmethod(connect))
    for backend in (PostgresSaver, PostgresStore, persistence.PostgresDatabase):
        monkeypatch.setattr(backend, "setup", lambda self: None)

    _, _, database = persistence.init_persistence("dbname=test")
    assert isinstance(database, persistence.PostgresDatabase)
    try:
        database._pool.wait(timeout=5)
        with database._pool.connection() as broken:
            outage.set()
            broken.pgconn.transaction_status = TransactionStatus.UNKNOWN

        # No checkout requests arrive during the outage to trigger pool growth.
        assert retried.wait(timeout=5)
        outage.clear()
        database._pool.wait(timeout=5)
        assert database._pool.get_stats()["pool_available"] == 1
        with database._pool.connection() as recovered:
            assert recovered is not broken
    finally:
        database.close()
