"""PostgreSQL session ownership for background monitoring workers."""
from __future__ import annotations

import asyncio
from contextlib import contextmanager
import logging

import psycopg

log = logging.getLogger(__name__)
LEADER_LOCK = 731846201
CHECK_LOCK = 731846202


def connect(database_url):
    # A dedicated session must never return its advisory locks to a pool.
    return psycopg.connect(database_url, autocommit=True, connect_timeout=5,
                            keepalives=1, keepalives_idle=5,
                            keepalives_interval=2, keepalives_count=3,
                            tcp_user_timeout=10000,
                            options="-c statement_timeout=10000")


@contextmanager
def check_ownership(database_url):
    """Serialize scheduled and manual observations across replicas."""
    with connect(database_url) as conn:
        # Poll rather than block beyond the connection's statement timeout.
        import time
        while not conn.execute("SELECT pg_try_advisory_lock(%s)", (CHECK_LOCK,)).fetchone()[0]:
            time.sleep(.25)
        yield conn
        # Closing the dedicated connection releases ownership even on errors.


def reserve_cadence(conn, interval):
    """Reserve the next run durably, including when the previous pod dies."""
    row = conn.execute(
        "SELECT value FROM monitor_meta WHERE key = 'scheduler_next_run'"
    ).fetchone()
    now = conn.execute("SELECT extract(epoch FROM clock_timestamp())").fetchone()[0]
    if row and float(row[0]) > float(now):
        return False
    conn.execute(
        "INSERT INTO monitor_meta (key, value) VALUES ('scheduler_next_run', %s) "
        "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
        (str(float(now) + interval),),
    )
    return True


def cadence_delay(conn):
    row = conn.execute(
        "SELECT greatest(0, value::double precision - extract(epoch FROM clock_timestamp())) "
        "FROM monitor_meta WHERE key = 'scheduler_next_run'"
    ).fetchone()
    return float(row[0]) if row else 0


class WorkerLeadership:
    """Keep standby startup independent of leadership; drain before release."""
    def __init__(self, database_url, scheduler, crash_watcher, retry_seconds=5):
        if not database_url:
            raise ValueError("Background leadership requires DATABASE_URL")
        self.database_url = database_url
        self.workers = [w for w in (scheduler, crash_watcher) if w is not None]
        self.retry_seconds = retry_seconds
        self.is_leader = False
        self.healthy = False
        self._stop = asyncio.Event()
        self._task = None

    def status(self):
        return {"role": "leader" if self.is_leader else "standby",
                "running": self._task is not None and not self._task.done(),
                "healthy": self.healthy}

    async def start(self):
        if self._task is None or self._task.done():
            self._stop.clear()
            self._task = asyncio.create_task(self._loop())

    async def stop(self):
        self._stop.set()
        self.healthy = False
        if self._task:
            await asyncio.shield(self._task)

    async def _wait(self):
        try:
            await asyncio.wait_for(self._stop.wait(), self.retry_seconds)
        except asyncio.TimeoutError:
            pass

    async def _loop(self):
        while not self._stop.is_set():
            conn = None
            started = []
            try:
                conn = await asyncio.to_thread(connect, self.database_url)
                owned = await asyncio.to_thread(
                    lambda: conn.execute("SELECT pg_try_advisory_lock(%s)", (LEADER_LOCK,)).fetchone()[0]
                )
                self.healthy = not self._stop.is_set()
                if owned and not self._stop.is_set():
                    self.is_leader = True
                    for worker in self.workers:
                        # Include partially started workers in the cleanup path.
                        started.append(worker)
                        await worker.start()
                    log.info("Background worker leadership acquired")
                    while not self._stop.is_set():
                        await self._wait()
                        if not self._stop.is_set():
                            await asyncio.to_thread(conn.execute, "SELECT 1")
            except Exception as exc:
                self.healthy = False
                log.warning("Background worker leadership unavailable (%s)", type(exc).__name__)
            finally:
                self.is_leader = False
                # Keep the session lock while executor and watch threads drain.
                # On connection loss PostgreSQL can already have released it.
                # Durable check serialization and crash dedup protect overlap.
                try:
                    await asyncio.gather(*(
                        worker.pause_background()
                        if not self._stop.is_set() and hasattr(worker, "pause_background")
                        else worker.stop() for worker in started
                    ))
                finally:
                    if conn is not None:
                        await asyncio.to_thread(conn.close)
            if not self._stop.is_set():
                await self._wait()
