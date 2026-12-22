"""Watch pod failures continuously, independently of scheduled health checks."""
from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
import logging
import re
import threading
import time

from kubernetes import client as k8s_client, watch
from kubernetes.client.exceptions import ApiException
from urllib3.exceptions import HTTPError
from rollout_incidents import POLL_SECONDS, classify
from slack_health import safe_error_type
from tools.k8s_client import core_v1, init_client

log = logging.getLogger("sre-agent.crash-watcher")
_CRASH_REASONS = {"Error", "OOMKilled", "ContainerCannotRun"}
_CONTAINER = re.compile(r"(?:initContainers|containers)\{([^}]+)\}")
_BACKOFF_CONTAINER = re.compile(r"restarting failed container ([a-zA-Z0-9_.-]+)")


_WATCH_SECONDS = 20
_IDLE_REFRESH_SECONDS = 120


def _recent(stamp, now, since=None):
    cutoff = now - timedelta(minutes=5)
    if since is not None:
        cutoff = min(cutoff, since)
    return stamp is not None and cutoff <= stamp <= now


def pod_crashes(pod, now, since=None):
    """Current failures include init containers, with no startup grace period."""
    if pod.metadata.deletion_timestamp or pod.status.phase == "Succeeded":
        return []
    crashes = []
    for cs in (pod.status.init_container_statuses or []) + (pod.status.container_statuses or []):
        state = cs.state
        waiting = state.waiting if state else None
        term = state.terminated if state else None
        last = cs.last_state.terminated if cs.last_state else None
        reason = None
        if waiting and waiting.reason == "CrashLoopBackOff":
            reason = "CrashLoopBackOff"
        elif term and (term.reason in _CRASH_REASONS or (term.exit_code or 0) != 0):
            if _recent(term.finished_at, now, since):
                reason = term.reason or "Error"
        elif not cs.ready and last and _recent(last.finished_at, now, since):
            if last.reason in _CRASH_REASONS or (last.exit_code or 0) != 0:
                reason = last.reason or "Error"
        if reason:
            crashes.append((cs.name, reason, cs.restart_count or 0))
    return crashes


_SECRET_ASSIGNMENT = re.compile(
    r'(?i)(["\']?(?:[\w-]*(?:token|password|passwd|secret|api[_-]?key|access[_-]?key)[\w-]*)["\']?\s*[:=]\s*)("[^"\n]*"|\'[^\'\n]*\'|[^\s,;]+)')
_TOKEN = re.compile(r"(?:AKIA|ASIA)[A-Z0-9]{16}|xox[baprs]-[A-Za-z0-9-]+|gh[pousr]_[A-Za-z0-9]+|github_pat_[A-Za-z0-9_]+|sk-[A-Za-z0-9_-]{16,}")


def safe_evidence(value, limit=1400):
    """Redact common secrets and prevent log text from issuing Slack mentions."""
    text = str(value or "")
    text = re.sub(r"-----BEGIN [^-]*PRIVATE KEY-----.*?(?:-----END [^-]*PRIVATE KEY-----|$)",
                  "[REDACTED PRIVATE KEY]", text, flags=re.S)
    text = re.sub(r"(?im)(\b(?:authorization|proxy-authorization|cookie|set-cookie)\s*:\s*).*$",
                  r"\1[REDACTED]", text)
    text = re.sub(r'(?i)(["\'](?:authorization|proxy-authorization|cookie|set-cookie)["\']\s*:\s*)("[^"\n]*"|\'[^\'\n]*\')',
                  r"\1[REDACTED]", text)
    text = _SECRET_ASSIGNMENT.sub(r"\1[REDACTED]", text)
    text = re.sub(r"(?i)Bearer\s+[A-Za-z0-9._~+/-]+=*", "Bearer [REDACTED]", text)
    text = re.sub(r"(\w+://)[^\s/:@]+:[^\s/@]+@", r"\1[REDACTED]@", text)
    text = _TOKEN.sub("[REDACTED]", text)
    text = text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
    text = text.replace("`", "'")
    return text if limit is None else text[:limit]


def _termination(pod, container):
    if pod is None:
        return None, True
    for status in (pod.status.init_container_statuses or []) + (pod.status.container_statuses or []):
        if status.name == container:
            current = status.state.terminated if status.state else None
            previous = status.last_state.terminated if status.last_state else None
            return (current, False) if current else (previous, True)
    return None, True


def _event_stamp(event):
    stamps = [event.last_timestamp, event.event_time, event.first_timestamp,
              event.series.last_observed_time if event.series else None]
    return max((stamp for stamp in stamps if stamp is not None), default=None)


class _EvidenceBudgetExpired(TimeoutError):
    pass


def _log_read_failure(error, stage):
    """Return a safe reason and retry policy without exposing API bodies."""
    if isinstance(error, _EvidenceBudgetExpired):
        return "evidence time budget exhausted", False
    if isinstance(error, ApiException):
        status = error.status
        reasons = {401: "authentication failed", 403: "access denied",
                   404: "not found", 400: "container logs not ready",
                   429: "rate limited"}
        detail = reasons.get(status, "API request failed")
        if status == 400 and stage != "log read":
            detail = "invalid request"
        reason = f"{stage}: {detail} (HTTP {status})" if status else f"{stage}: connection failed"
        retry = (status in (0, 429) or (isinstance(status, int) and 500 <= status <= 599)
                 or (stage == "log read" and status in (400, 404)))
        return reason, retry
    return f"{stage}: {safe_error_type(error)}", isinstance(error, (OSError, HTTPError))


class CrashEvidence(str):
    """Rendered evidence plus safe, serializable collection state."""

    def __new__(cls, value, *, logs_available, events_available, retryable, sections):
        result = super().__new__(cls, value)
        result.logs_available = logs_available
        result.events_available = events_available
        result.retryable = retryable
        result.sections = sections
        return result


def evidence_core_v1():
    """Keep transport retries out of the collector's explicit retry budget."""
    init_client()
    configuration = k8s_client.Configuration.get_default_copy()
    configuration.retries = 0
    return k8s_client.CoreV1Api(k8s_client.ApiClient(configuration=configuration))


def _finished_at(term):
    return term.finished_at.isoformat() if term and term.finished_at else None


def _same_finished_at(actual, expected):
    if not actual:
        return False
    try:
        return datetime.fromisoformat(actual.replace("Z", "+00:00")) == datetime.fromisoformat(
            expected.replace("Z", "+00:00"))
    except (TypeError, ValueError):
        return False


def collect_crash_evidence(client_factory, *, uid, namespace, pod_name, container,
                           now, observed_pod=None, observed_event=None,
                           expected_finished_at=None):
    """Capture independent event and log snapshots without mixing crashes."""
    def request_timeout(deadline, maximum=2):
        remaining = deadline - time.monotonic()
        if remaining <= 0.1:
            raise _EvidenceBudgetExpired("Evidence budget exhausted")
        bound = min(maximum, remaining / 2)
        return (bound, bound)

    original_term, _ = _termination(observed_pod, container)
    expected_finished_at = expected_finished_at or _finished_at(original_term)
    client = None
    pod = None
    logs = None
    previous = True
    failure = "collection failed"
    attempts = 0
    log_retryable = False
    events_retryable = False
    events_available = False
    event_failure = "snapshot incomplete"
    events = [observed_event] if observed_event is not None else []
    try:
        client = client_factory()
        # Capture events first under their own deadline. Kubelet log failures
        # must not consume the API server's event collection opportunity.
        event_deadline = time.monotonic() + 2
        continuation = None
        try:
            for _ in range(5):
                kwargs = {"_continue": continuation} if continuation else {}
                page = client.list_namespaced_event(
                    namespace, field_selector=f"involvedObject.uid={uid},type=Warning",
                    limit=100, _request_timeout=request_timeout(event_deadline, 1), **kwargs)
                events.extend(page.items)
                continuation = getattr(getattr(page, "metadata", None), "_continue", None)
                if not continuation:
                    events_available = True
                    break
            events_retryable = not events_available
        except Exception as error:
            event_failure, events_retryable = _log_read_failure(error, "event lookup")
            events_retryable = events_retryable or isinstance(error, _EvidenceBudgetExpired)

        deadline = time.monotonic() + 10
        for attempt in range(3):
            stage = "pod lookup"
            try:
                timeout = request_timeout(deadline)
                attempts += 1
                candidate = client.read_namespaced_pod(pod_name, namespace, _request_timeout=timeout)
                if candidate.metadata.uid != uid:
                    failure = "pod was replaced; original container logs were not requested"
                    log_retryable = False
                    break
                pod = candidate
                term, previous = _termination(pod, container)
                finished_at = _finished_at(term)
                if expected_finished_at and not _same_finished_at(finished_at, expected_finished_at):
                    failure = "original termination is no longer available; later container logs were not requested"
                    log_retryable = False
                    break
                if not expected_finished_at and term and term.finished_at and term.finished_at > now:
                    failure = "a later termination was observed; original container logs were not requested"
                    log_retryable = False
                    break
                expected_finished_at = expected_finished_at or finished_at
                stage = "log read"
                captured_logs = client.read_namespaced_pod_log(
                    pod_name, namespace, container=container, previous=previous,
                    tail_lines=40, limit_bytes=16384, timestamps=True,
                    _request_timeout=request_timeout(deadline))
                if isinstance(captured_logs, str) and captured_logs.strip():
                    # The container can restart while the log request is in
                    # flight. Revalidate the selected incarnation before
                    # accepting its output, including current/previous changes.
                    stage = "pod validation"
                    validated = client.read_namespaced_pod(
                        pod_name, namespace, _request_timeout=request_timeout(deadline))
                    if validated.metadata.uid != uid:
                        failure = "pod was replaced; captured logs were discarded"
                        log_retryable = False
                        break
                    validated_term, validated_previous = _termination(validated, container)
                    if (validated_previous != previous
                            or _finished_at(validated_term) != finished_at):
                        failure, log_retryable = "container restarted during log read; captured logs were discarded", True
                    else:
                        logs = captured_logs
                        log_retryable = False
                        break
                else:
                    failure, log_retryable = "log read returned no output", True
            except Exception as error:
                failure, log_retryable = _log_read_failure(error, stage)
                log_retryable = log_retryable or isinstance(error, _EvidenceBudgetExpired)
            if not log_retryable or attempt == 2:
                break
            remaining = deadline - time.monotonic()
            if remaining <= 0.2:
                failure += "; evidence time budget exhausted"
                break
            time.sleep(min(0.1 * (attempt + 1), remaining - 0.1))
    except Exception as error:
        failure, log_retryable = _log_read_failure(error, "client setup")
        events_retryable = log_retryable
    finally:
        if client is not None:
            try:
                client.api_client.close()
            except Exception:
                pass

    sections = {}
    term = original_term or _termination(pod, container)[0]
    if (not original_term and term
            and ((expected_finished_at and not _same_finished_at(_finished_at(term), expected_finished_at))
                 or (term.finished_at and term.finished_at > now))):
        term = None
    if term:
        detail = f"Termination: {safe_evidence(term.reason or 'Error', 80)} (exit {term.exit_code})."
        if term.signal:
            detail += f" Signal: {term.signal}."
        if term.finished_at:
            detail += f" Finished: {term.finished_at.isoformat()}."
        if term.message:
            detail += " " + safe_evidence(term.message, 250)
        sections["termination"] = detail[:450]
    logs_available = isinstance(logs, str) and bool(logs.strip())
    if logs_available:
        # Redact the complete response before trimming, preserving PEM headers
        # for redaction and the final fatal line for diagnosis.
        excerpt = "\n".join(safe_evidence(logs, limit=None).splitlines()[-6:])[-1050:]
        source = "Previous Container" if previous else "Current Container"
        sections["logs"] = f"Recent Logs ({source}):\n```\n{excerpt}\n```"
    else:
        count = "attempt" if attempts == 1 else "attempts"
        sections["logs"] = f"Recent Logs: unavailable. {failure} ({attempts} {count})."
        log.warning("Crash log collection failed (namespace=%s, pod=%s, container=%s, attempts=%s): %s",
                    namespace, pod_name, container, attempts, failure)
    recent = [e for e in events if e.involved_object.uid == uid and e.type == "Warning"
              and _recent(_event_stamp(e), now)]
    recent.sort(key=_event_stamp, reverse=True)
    unique = []
    for event in recent:
        line = safe_evidence(f"{event.reason}: {event.message}", 160)
        if line not in unique:
            unique.append(line)
        if len(unique) == 3:
            break
    if unique:
        sections["events"] = "Recent Warning Events:\n" + "\n".join(unique)
    elif events_available:
        sections["events"] = "Recent Warning Events: none in crash window."
    else:
        sections["events"] = f"Recent Warning Events: unavailable. {event_failure}."
    result = CrashEvidence("\n".join(sections.values())[:2200],
                           logs_available=logs_available, events_available=events_available,
                           retryable=log_retryable or events_retryable, sections=sections)
    result.expected_finished_at = expected_finished_at
    return result


def _resource_version(obj):
    # The Python SDK returns raw dictionaries for bookmarks and models for data.
    version = (obj.get("metadata", {}).get("resourceVersion") if isinstance(obj, dict)
               else obj.metadata.resource_version)
    if not version:
        raise ValueError("Missing watch resource version")
    return version


class _WatchState:
    """One writer per stream. Status reads never wait for alert delivery."""

    def __init__(self, kind):
        self.kind = kind
        self.disconnects = dict.fromkeys(("expired", "api", "transport", "handler", "other"), 0)
        self.recoveries = self.relists = self.expired_gaps = 0
        self.down_since = self.last_recovery_seconds = self.last_reason = None
        self.delay = 1

    def status(self):
        start = self.down_since
        return {"disconnects": self.disconnects.copy(), "last_reason": self.last_reason,
                "recoveries": self.recoveries, "relists": self.relists,
                "expired_gaps": self.expired_gaps, "last_recovery_seconds": self.last_recovery_seconds,
                "disconnected_seconds": 0.0 if start is None else time.monotonic() - start}

    def failed(self, error, *, handling):
        status = error.status if isinstance(error, ApiException) else None
        if handling:
            reason = "handler"
        elif status == 410:
            reason = "expired"
            self.expired_gaps += 1
        elif isinstance(error, (OSError, HTTPError)) or status == 0:
            reason = "transport"
        elif isinstance(error, ApiException):
            reason = "api"
        else:
            reason = "other"
        immediate = reason == "expired" and (self.down_since is None or self.last_reason != "expired")
        if self.down_since is None:
            self.down_since = time.monotonic()
        self.last_reason = reason
        self.disconnects[reason] += 1
        wait = 0 if immediate else self.delay
        if wait:
            self.delay = min(wait * 2, 30)
        log.warning("%s watch disconnected (reason=%s, status=%s, error=%s, retry_seconds=%s)",
                    self.kind, reason, status if isinstance(status, int) else None,
                    safe_error_type(error), wait)
        return wait

    def healthy(self):
        self.delay = 1
        if self.down_since is not None:
            self.last_recovery_seconds = time.monotonic() - self.down_since
            self.down_since = None
            self.recoveries += 1
            log.info("%s watch recovered (reason=%s, seconds=%.3f)",
                     self.kind, self.last_reason, self.last_recovery_seconds)


class CrashWatcher:
    def __init__(self, db, notifier, delivery=None, *, client_factory=core_v1,
                 watch_factory=watch.Watch, clock=None, evidence_collector=None, rollout_signals=None):
        self.db, self.notifier, self.delivery = db, notifier, delivery
        self.client_factory, self.watch_factory = client_factory, watch_factory
        self.clock = clock or (lambda: datetime.now(timezone.utc))
        self._stop = threading.Event()
        self._check_rollouts = threading.Event()
        self.signals = rollout_signals
        self._lock = threading.Lock()
        self._threads = []
        self._seen = {}
        self._pending = {}
        self._evidence_payloads = {}
        self.evidence_collector = evidence_collector or (
            lambda **kwargs: collect_crash_evidence(
                evidence_core_v1 if self.client_factory is core_v1 else self.client_factory, **kwargs))
        self._connected = {"pods": False, "events": False}
        self._watches = {kind: _WatchState(kind) for kind in self._connected}

    def status(self):
        return {"running": any(t.is_alive() for t in self._threads) and not self._stop.is_set(),
                "pods_connected": self._connected["pods"],
                "events_connected": self._connected["events"],
                "watches": {kind: state.status() for kind, state in self._watches.items()},
                "durable": self.db.available}

    def _alert(self, uid, namespace, pod_name, container, reason, restarts=None,
               *, observed_pod=None, observed_event=None):
        if not uid or not container:
            return
        key = f"{uid}/{container}"
        with self._lock:
            cutoff = self.clock() - timedelta(days=30)
            self._evidence_payloads = {k: v for k, v in self._evidence_payloads.items() if v[0] >= cutoff}
            cached = self._evidence_payloads.get(key)
            original = None
            if self.db.available and self.signals is not None:
                original = cached[1].get("rollout") if cached else self.db.recorded_rollout(key)
                if original:
                    # A grouped restart must never swallow a later failure in the
                    # same container. Recollect the new termination's evidence.
                    term, _ = _termination(observed_pod, container)
                    finished = _finished_at(term)
                    failure = term.reason if term and term.reason else reason
                    if failure not in ("Error", "CrashLoopBackOff"):
                        key += "/escalated/" + failure
                    elif (restarts or 0) >= 3:
                        key += "/escalated/loop"
                    elif finished and not _same_finished_at(finished, original.get("finished_at")):
                        key += "/termination/" + finished
                    cached = self._evidence_payloads.get(key)
            if cached:
                payload = cached[1]
            else:
                message = (f"Pod `{safe_evidence(pod_name, 150)}`, container `{safe_evidence(container, 150)}`: "
                           f"`{safe_evidence(reason, 80)}`."
                           + (f" Restarts: {restarts}." if restarts is not None else ""))
                summary = message
                captured_at = self.clock()
                try:
                    evidence = self.evidence_collector(
                        uid=uid, namespace=namespace, pod_name=pod_name, container=container,
                        now=captured_at, observed_pod=observed_pod, observed_event=observed_event)
                except Exception:
                    sections = {
                        "logs": "Recent Logs: unavailable. Evidence collection failed.",
                        "events": "Recent Warning Events: unavailable.",
                    }
                    evidence = CrashEvidence("\n".join(sections.values()), logs_available=False,
                                             events_available=False, retryable=True, sections=sections)
                if evidence:
                    message += "\n" + str(evidence)
                payload = {"type": "crash_alert", "severity": "critical",
                           "title": "Pod Crash Detected", "namespace": namespace,
                           "message": message[:2499]}
                if isinstance(evidence, CrashEvidence) and evidence.retryable:
                    term, _ = _termination(observed_pod, container)
                    payload["crash_evidence"] = {
                        "uid": uid, "namespace": namespace, "pod_name": pod_name,
                        "container": container, "now": captured_at.isoformat(),
                        "expected_finished_at": _finished_at(term) or getattr(evidence, "expected_finished_at", None),
                        "sections": evidence.sections,
                        "logs_available": evidence.logs_available,
                        "events_available": evidence.events_available,
                        "summary": summary, "capture_count": 0,
                    }
                if self.db.available and self.signals is not None:
                    try:
                        rollout = classify(self.signals, namespace, pod_name, uid, container,
                                           reason, restarts, evidence, observed_pod)
                        if rollout:
                            term, _ = _termination(observed_pod, container)
                            rollout["finished_at"] = (_finished_at(term)
                                                      or getattr(evidence, "expected_finished_at", None))
                            payload["rollout"] = rollout
                    except Exception as error:
                        log.warning("Sending standalone crash alert (%s)", safe_error_type(error))
                # Cache only after durable enqueue succeeds below, so a failed
                # enqueue remains retryable without marking the alert delivered.
            if self.db.available:
                queued = self.db.enqueue_crash_alert(key, payload)
                if not queued and original and key == f"{uid}/{container}":
                    # A relist can see a finished rollout. Keep the durable identity
                    # so a subsequent failure still bypasses the original key.
                    payload = {**payload, "rollout": original}
                if queued and payload.get("rollout"):
                    self._check_rollouts.set()
                self._evidence_payloads[key] = (self.clock(), payload)
                if queued:
                    log.info("Crash alert queued (namespace=%s, pod=%s, container=%s)",
                             namespace, pod_name, container)
                # Wake on duplicates too, in case the first enqueue succeeded
                # just before a disconnect prevented the wake call.
                if self.delivery is not None:
                    self.delivery.wake()
            else:
                cutoff = self.clock() - timedelta(days=30)
                self._seen = {k: v for k, v in self._seen.items() if v >= cutoff}
                if key not in self._seen:
                    self._pending.setdefault(key, payload)
                    self._evidence_payloads[key] = (self.clock(), payload)
                    self._retry_memory()

    def _retry_memory(self):
        # Called with the lock held. Retain failed posts even if the pod disappears.
        if not self.notifier.enabled:
            return
        for key, payload in list(self._pending.items())[:10]:
            if self._stop.is_set():
                break
            try:
                ts = self.notifier.send_alert(payload["severity"], payload["title"],
                                              payload["message"], namespace=payload["namespace"])
                if ts:
                    self._seen[key] = self.clock()
                    del self._pending[key]
            except Exception as error:
                log.warning("Crash delivery deferred (%s)", safe_error_type(error))

    def handle_pod(self, pod, *, since=None):
        for container, reason, restarts in pod_crashes(pod, self.clock(), since):
            self._alert(pod.metadata.uid, pod.metadata.namespace, pod.metadata.name,
                        container, reason, restarts, observed_pod=pod)

    def handle_event(self, event, *, since=None):
        ref = event.involved_object
        if ref.kind != "Pod" or event.type != "Warning" or not _recent(_event_stamp(event), self.clock(), since):
            return
        # Generic BackOff also covers image pulls. Only failed-container restart
        # events trigger alerts; context is bounded and redacted by the collector.
        match = _CONTAINER.search(ref.field_path or "")
        failed = _BACKOFF_CONTAINER.search(event.message or "")
        if event.reason == "BackOff" and failed:
            container = match.group(1) if match else failed.group(1)
            self._alert(ref.uid, event.metadata.namespace, ref.name, container, "CrashLoopBackOff",
                        observed_event=event)

    def _consume(self, kind):
        client = None
        method = None
        handle = self.handle_pod if kind == "pods" else self.handle_event
        kwargs = {} if kind == "pods" else {"field_selector": "type=Warning"}
        state = self._watches[kind]
        version = None
        checkpoint = None
        # Keep the coverage window open across retries, even for a long outage.
        since = self.clock() - timedelta(minutes=5)

        def deliver(obj):
            # Keep the observed object until accepted. A retry via LIST alone
            # could lose a transient failure if its source was already deleted.
            while not self._stop.is_set():
                try:
                    handle(obj, since=since)
                    return True
                except Exception as error:
                    self._connected[kind] = False
                    self._stop.wait(state.failed(error, handling=True))
            return False

        def snapshot():
            page = method(_request_timeout=(5, 10), **kwargs)
            for obj in page.items:
                if not deliver(obj):
                    return None
            cursor = _resource_version(page)
            if checkpoint is not None:
                state.relists += 1
            return cursor

        try:
            while not self._stop.is_set():
                stream = None
                try:
                    if client is None:
                        client = self.client_factory()
                        method = (client.list_pod_for_all_namespaces if kind == "pods"
                                  else client.list_event_for_all_namespaces)
                    candidate = None
                    if version is None:
                        version = snapshot()
                        checkpoint = time.monotonic()
                    elif state.down_since is None and time.monotonic() - checkpoint >= _IDLE_REFRESH_SECONDS:
                        # Bookmarks are optional. Process the snapshot but replay
                        # from the old cursor to catch changes already deleted.
                        candidate = snapshot()
                        checkpoint = time.monotonic()
                    if self._stop.is_set():
                        return

                    stream = self.watch_factory()
                    started = time.monotonic()
                    window_start = self.clock()
                    self._connected[kind] = state.down_since is None
                    for change in stream.stream(method, resource_version=version,
                                                allow_watch_bookmarks=True, timeout_seconds=_WATCH_SECONDS,
                                                _request_timeout=(5, 25), **kwargs):
                        if self._stop.is_set():
                            return
                        obj = change["object"]
                        if change["type"] == "ERROR":
                            code = obj.get("code") if isinstance(obj, dict) else getattr(obj, "code", 0)
                            raise ApiException(status=int(code or 0))
                        if change["type"] not in ("BOOKMARK", "DELETED") and not deliver(obj):
                            return
                        version = _resource_version(obj)
                        checkpoint = time.monotonic()
                        candidate = None
                        state.healthy()
                        self._connected[kind] = True
                    self._connected[kind] = False
                    # A short EOF cannot prove that the replay caught up.
                    if time.monotonic() - started >= _WATCH_SECONDS:
                        if candidate is not None:
                            version = candidate
                        state.healthy()
                        since = window_start
                    self._stop.wait(0.2)
                except Exception as error:
                    self._connected[kind] = False
                    delay = state.failed(error, handling=False)
                    if state.last_reason == "expired":
                        version = None
                    if delay:
                        self._stop.wait(delay)
                finally:
                    if stream is not None:
                        stream.stop()
        finally:
            self._connected[kind] = False
            if client is not None:
                client.api_client.close()

    def _memory_delivery(self):
        while not self._stop.wait(15):
            with self._lock:
                self._retry_memory()

    def _reconcile_rollouts(self):
        for row in self.db.open_rollout_incidents():
            if self._stop.is_set():
                break
            try:
                state, reason, availability = self.signals.inspect(row["context"], row["members"])
            except Exception:
                state, reason, availability = "unknown", "Rollout health check failed", None
            if self.db.observe_rollout(row, state, reason, self.clock(), availability) and self.delivery is not None:
                self.delivery.wake()

    def _monitor_rollouts(self):
        while not self._stop.is_set():
            self._check_rollouts.clear()
            try:
                self._reconcile_rollouts()
            except Exception as error:
                log.warning("Rollout check deferred (%s)", safe_error_type(error))
            if not self._stop.is_set():
                self._check_rollouts.wait(POLL_SECONDS)

    async def start(self):
        if self._threads:
            return
        self._stop.clear()
        for kind in ("pods", "events"):
            thread = threading.Thread(target=self._consume, args=(kind,), daemon=True,
                                      name=f"crash-watch-{kind}")
            self._threads.append(thread)
            thread.start()
        if self.db.available and self.signals is not None:
            thread = threading.Thread(target=self._monitor_rollouts, daemon=True, name="rollout-health")
            self._threads.append(thread)
            thread.start()
        if not self.db.available:
            thread = threading.Thread(target=self._memory_delivery, daemon=True,
                                      name="crash-delivery")
            self._threads.append(thread)
            thread.start()
        log.info("Continuous pod and event monitoring started")

    async def stop(self):
        self._stop.set()
        self._check_rollouts.set()
        await asyncio.gather(*(asyncio.to_thread(t.join) for t in self._threads))
        self._threads.clear()
