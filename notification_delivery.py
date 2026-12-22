"""Drain durable notifications independently of the monitoring interval.

Stable client_msg_id values help Slack identify retries. A failure after Slack
accepts a post can still produce duplicates; this is at-least-once delivery.
"""
import asyncio
from datetime import datetime, timezone
import json
import logging
import math
from monitor_state import deserialize_diff
from rollout_incidents import crash_message, parent_alert
from schemas import HealthReport
from slack_health import SlackDeliveryError, safe_error_type
from crash_evidence_delivery import enrich_crash_payload, evidence_retry_delay

log = logging.getLogger("sre-agent.notifications")


class NotificationDelivery:
    def __init__(self, db, notifier, *, clock=None, retry_interval_seconds=15):
        self.db = db
        self.notifier = notifier
        self.clock = clock or (lambda: datetime.now(timezone.utc))
        self.retry_interval_seconds = retry_interval_seconds
        self._task = None
        self._stop = asyncio.Event()
        self._wake = asyncio.Event()
        self._loop = None

    def _update_parent(self, incident_id):
        # Edits have their own lease. Retrying one must never post the reply again.
        with self.db.rollout_parent(incident_id) as current:
            if not current:
                raise SlackDeliveryError("IncidentThreadUnavailable")
            try:
                return self.notifier.send_alert(**parent_alert(current), raise_on_error=True)
            except SlackDeliveryError as error:
                if error.error_type != "MissingSlackMessage":
                    raise
                # A deleted alert cannot be edited. Replies have their own channel fallback.
                log.info("Rollout parent was deleted, skipping its status update")
                return current["root_ts"]

    def drain_once(self):
        if not self.notifier.enabled:
            return 0
        delivered = 0
        # Lease each row immediately before its HTTP request. Leasing a batch
        # upfront lets later rows expire while earlier posts are still running.
        for _ in range(10):
            if self._stop.is_set():
                break
            rows = self.db.claim_pending_notifications(self.clock(), limit=1)
            if not rows:
                break
            row = rows[0]
            try:
                payload = row["payload"]
                if isinstance(payload, str):
                    payload = json.loads(payload)
                if payload.get("type") == "rollout_status":
                    message_ts = self._update_parent(payload["incident_id"])
                elif payload.get("type") == "crash_evidence":
                    updated, evidence_pending = enrich_crash_payload(payload)
                    # Save recovered evidence before Slack can fail or the
                    # container log can rotate away.
                    if not self.db.save_crash_evidence_payload(
                        row["id"], updated, attempts=row["attempts"],
                    ):
                        break
                    if updated.get("incident_role") == "root":
                        # Saving root evidence also schedules a combined status edit.
                        message_ts = updated["message_ts"]
                    else:
                        message_ts = self.notifier.send_alert(
                            updated["severity"], updated["title"], crash_message(updated),
                            namespace=updated.get("namespace", ""),
                            message_ts=payload["message_ts"], raise_on_error=True,
                            message_channel=payload.get("message_channel"),
                        )
                    if not message_ts:
                        raise SlackDeliveryError("NoMessageTimestamp")
                    if evidence_pending:
                        if not self.db.defer_crash_evidence(
                            row["id"], updated, self.clock(), evidence_retry_delay(updated),
                            attempts=row["attempts"],
                        ):
                            break
                        delivered += 1
                        continue
                elif payload.get("type") == "crash_alert":
                    incident_id = payload.get("incident_id")
                    role = payload.get("incident_role")
                    thread = None
                    routing = {}
                    if incident_id:
                        if role not in {"root", "member", "escalation", "recovery"}:
                            raise SlackDeliveryError("InvalidIncidentRole")
                        thread = self.db.incident_thread(incident_id)
                        if thread is not None and not (
                            isinstance(thread, (tuple, list)) and len(thread) == 2
                            and all(isinstance(value, str) and value for value in thread)
                        ):
                            raise SlackDeliveryError("InvalidIncidentThread")
                        if thread and role != "root":
                            routing = {"message_channel": thread[0], "thread_ts": thread[1]}
                            if role == "escalation" and payload.get("reply_broadcast") is not False:
                                routing["reply_broadcast"] = True
                        elif role not in {"root", "escalation"} and not row.get("standalone"):
                            raise SlackDeliveryError("IncidentThreadUnavailable")
                    elif role:
                        raise SlackDeliveryError("IncidentIdentityUnavailable")
                    if incident_id and role == "root" and thread:
                        # A previous lease posted and bound this root before
                        # failing to defer evidence or finish the outbox row.
                        channel, message_ts = thread
                    else:
                        def post():
                            return self.notifier.send_alert(
                                payload["severity"], payload["title"], crash_message(payload),
                                namespace=payload.get("namespace", ""),
                                notification_id=row["id"], raise_on_error=True, **routing,
                            )
                        try:
                            message_ts = post()
                        except SlackDeliveryError as error:
                            if "thread_ts" not in routing or error.error_type != "MissingSlackThread":
                                raise
                            # A deleted parent must not hold evidence in the retry queue forever.
                            del routing["thread_ts"]
                            routing.pop("reply_broadcast", None)
                            message_ts = post()
                        channel = routing.get("message_channel") or getattr(self.notifier, "_channel_id", None)
                        if incident_id and role == "root":
                            if not message_ts or not isinstance(channel, str) or not channel:
                                raise SlackDeliveryError("IncidentThreadUnavailable")
                            if not self.db.bind_incident_thread(
                                incident_id, channel, message_ts, row["id"], attempts=row["attempts"],
                            ):
                                break
                    if message_ts and payload.get("crash_evidence"):
                        updated = {**payload, "type": "crash_evidence", "message_ts": message_ts}
                        if isinstance(channel, str) and channel:
                            updated["message_channel"] = channel
                        if not self.db.defer_crash_evidence(
                            row["id"], updated, self.clock(), evidence_retry_delay(updated),
                            attempts=row["attempts"],
                        ):
                            break
                        delivered += 1
                        continue
                else:
                    report = HealthReport.model_validate(payload["report"])
                    diff = deserialize_diff(payload["diff"]) if payload.get("diff") is not None else None
                    muted_any = False
                    if diff is not None:
                        alias_loader = getattr(self.db, "load_finding_aliases", None)
                        aliases = alias_loader() if alias_loader is not None else {}
                        current = self.db.load_tracked_findings()
                        now = self.clock()
                        def muted(fingerprint):
                            seen = set()
                            while fingerprint in aliases:
                                if fingerprint in seen:
                                    raise ValueError("Finding aliases contain a cycle")
                                seen.add(fingerprint)
                                fingerprint = aliases[fingerprint]
                            finding = current.get(fingerprint)
                            return finding is not None and (finding.is_ignored(now) or finding.is_acked(now))
                        for bucket in ("new", "escalated", "ongoing"):
                            visible = []
                            for delta in getattr(diff, bucket):
                                if muted(delta.fingerprint):
                                    diff.suppressed.append(delta)
                                    muted_any = True
                                else:
                                    visible.append(delta)
                            setattr(diff, bucket, visible)
                        for resolved in diff.resolved:
                            if muted(resolved.fingerprint):
                                resolved.suppressed = True
                                muted_any = True
                        diff.retained = [item for item in diff.retained if not muted(item.fingerprint)]
                    unknown = (report.overall_severity == "unknown" or not report.analysis_valid
                               or any(c.status != "complete" for c in report.coverage))
                    # A mute can be pressed on an earlier report while this row is
                    # retrying. Retire it without sending an outdated alert.
                    if (payload.get("source", "scheduled") == "scheduled" and muted_any
                            and not diff.should_notify() and not unknown and not diff.retained):
                        if not self.db.mark_notification_delivered(
                            row["id"], None, self.clock(), attempts=row["attempts"],
                        ):
                            break
                        delivered += 1
                        continue
                    message_ts = self.notifier.send_structured_report(
                        report,
                        source=payload.get("source", "scheduled"),
                        channel=payload.get("channel"), thread_ts=payload.get("thread_ts"),
                        diff=diff,
                        report_id=payload.get("report_id"),
                        recovered_probe_events=payload.get("recovered_probe_events"),
                        notification_id=row["id"], raise_on_error=True,
                    )
                if not message_ts:
                    raise SlackDeliveryError("NoMessageTimestamp")
                if not self.db.mark_notification_delivered(
                    row["id"], message_ts, self.clock(), attempts=row["attempts"],
                ):
                    # Another worker owns the recovered lease. Do not change
                    # its state or make another delivery attempt in this pass.
                    break
                delivered += 1
            except Exception as error:
                attempts = min(max(int(row.get("attempts", 1)), 1), 10)
                delay = min(15 * 2 ** (attempts - 1), 3600)
                if isinstance(error, SlackDeliveryError):
                    error_type = error.error_type
                    retry_after = error.retry_after_seconds
                    if retry_after is not None and math.isfinite(retry_after):
                        delay = max(delay, retry_after)
                else:
                    error_type = safe_error_type(error)
                self.db.reschedule_notification(row["id"], error_type, self.clock(), delay, attempts=row["attempts"])
                log.warning("Notification delivery deferred (%s)", error_type)
        return delivered

    def wake(self):
        """Prompt delivery from an event watcher running in another thread."""
        loop = self._loop
        if loop is not None and not loop.is_closed():
            try:
                loop.call_soon_threadsafe(self._wake.set)
            except RuntimeError:
                # Shutdown can close the loop between the check and callback.
                pass

    async def _run(self):
        while not self._stop.is_set():
            self._wake.clear()
            try:
                delivered = await asyncio.to_thread(self.drain_once)
                if delivered >= 10:
                    continue
            except Exception as error:
                log.warning("Notification drain failed (%s)", safe_error_type(error))
            try:
                await asyncio.wait_for(self._wake.wait(), timeout=self.retry_interval_seconds)
            except asyncio.TimeoutError:
                pass

    async def start(self):
        if self._task is None or self._task.done():
            self._stop.clear()
            self._loop = asyncio.get_running_loop()
            self._task = asyncio.create_task(self._run())

    async def stop(self):
        self._stop.set()
        self._wake.set()
        if self._task is not None:
            await self._task
            self._task = None
        self._loop = None
