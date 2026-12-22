"""Acknowledge actionable Socket Mode deliveries only after a durable insert."""
import logging
import threading

from psycopg.types.json import Jsonb
from slack_bolt.response import BoltResponse

from persistence import slack_handoff
from slack_health import safe_error_type

log = logging.getLogger("sre-agent.slack.inbox")


def _project(body, actions):
    # Never persist the full envelope, response URL, Slack token or report blocks.
    if body.get("type") == "event_callback":
        event = body["event"]
        if event.get("type") != "app_mention":
            return None
        key = body.get("event_id")
        if not key or not event.get("channel") or not event.get("ts"):
            raise ValueError("Missing mention identity")
        fields = ("channel", "ts", "thread_ts", "text")
        return "event:" + key, {"event": {k: event[k] for k in fields if k in event}}
    if body.get("type") != "block_actions" or not body.get("actions"):
        return None
    action = body["actions"][0]
    name = action.get("action_id")
    if name not in actions:
        return None
    user = body.get("user") or {}
    channel = (body.get("channel") or {}).get("id")
    stamp = action.get("action_ts")
    if len(body["actions"]) != 1 or not stamp or not user.get("id") or not channel:
        raise ValueError("Missing interaction identity")
    key = f"action:{channel}:{user['id']}:{name}:{stamp}"
    fields = {"action_id": name, "value": action.get("value")}
    if action.get("selected_option"):
        fields["selected_option"] = {"value": action["selected_option"].get("value")}
    message_ts = (body.get("container") or {}).get("message_ts") or (body.get("message") or {}).get("ts")
    return key, {
        "actions": [fields], "user": {"id": user["id"], "name": user.get("name")},
        "channel": {"id": channel}, "message": {"ts": message_ts},
    }


class SlackInbox:
    def __init__(self, pool, client, mention, actions):
        self.pool = pool
        self.client = client
        self.mention = mention
        self.actions = actions
        self.wake = threading.Event()
        self.stopping = threading.Event()
        self.thread = threading.Thread(target=self._run, name="slack-inbox", daemon=True)

    def receive(self, body, next_):
        """Bolt middleware runs after authorization and before automatic ACK."""
        try:
            item = _project(body, self.actions)
            if item is None:
                return next_()
            if self.stopping.is_set():
                return BoltResponse(status=503)
            key, payload = item
            with self.pool.connection(timeout=1) as conn, conn.transaction():
                conn.execute("SET LOCAL statement_timeout = '1s'")
                conn.execute(
                    """INSERT INTO slack_inbox (delivery_key, payload) VALUES (%s, %s)
                       ON CONFLICT (delivery_key) DO NOTHING""", (key, Jsonb(payload)))
        except Exception as error:
            # Socket Mode only ACKs 200 responses. Allow Slack to retry.
            log.warning("Slack receipt unavailable (%s)", safe_error_type(error))
            return BoltResponse(status=503)
        self.wake.set()
        return BoltResponse(status=200, body="")

    def dispatch_one(self):
        # Hold the row only through listener handoff. Agent work uses the
        # separate executor and durable session claim, outside this transaction.
        with slack_handoff(self.pool) as conn:
            row = conn.execute(
                """SELECT delivery_key, payload FROM slack_inbox WHERE payload IS NOT NULL
                   AND next_attempt_at <= now()
                   ORDER BY next_attempt_at LIMIT 1 FOR UPDATE SKIP LOCKED""").fetchone()
            if not row:
                return False
            self._dispatching = row["delivery_key"]
            body = row["payload"]
            if "event" in body:
                self.mention(body["event"], body, self.client)
            else:
                action = self.actions[body["actions"][0]["action_id"]]
                action(lambda: None, body, self.client)
            conn.execute("UPDATE slack_inbox SET payload=NULL WHERE delivery_key=%s",
                         (row["delivery_key"],))
            conn.execute("DELETE FROM slack_inbox WHERE payload IS NULL AND received_at < now() - interval '7 days'")
        return True

    def _run(self):
        while not self.stopping.is_set():
            self.wake.clear()
            self._dispatching = None
            try:
                if self.dispatch_one():
                    continue
            except Exception as error:
                log.warning("Slack handoff failed (%s)", safe_error_type(error))
                # A failed request must not block unrelated work behind it.
                if self._dispatching:
                    try:
                        with self.pool.connection(timeout=2) as conn:
                            conn.execute("""UPDATE slack_inbox SET next_attempt_at=now()+interval '30 seconds'
                                            WHERE delivery_key=%s AND payload IS NOT NULL""",
                                         (self._dispatching,))
                        continue
                    except Exception as retry_error:
                        log.warning("Slack retry deferral failed (%s)", safe_error_type(retry_error))
            self.wake.wait(5)

    def stop(self):
        self.stopping.set()
        self.wake.set()
        if self.thread.is_alive():
            self.thread.join()
