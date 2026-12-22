"""Correlate proven rollout failures without delaying the first Slack alert."""
from datetime import timedelta
import hashlib
import re

POLL_SECONDS = 15
STABLE = timedelta(minutes=1)
SUSTAINED = timedelta(minutes=5)
AVAILABILITY_LOSS = "Controller availability below desired count"
SUSTAINED_REASON = "Rollout still unhealthy after five minutes"


def classify(signals, namespace, pod, uid, container, reason, restarts, evidence, observed):
    """Only correlate specific dependency errors from the failing container."""
    if reason not in ("Error", "CrashLoopBackOff") or (restarts or 0) >= 3:
        return None
    if not getattr(evidence, "logs_available", False):
        return None
    sections = evidence.sections
    term = sections.get("termination", "")
    if not term.startswith(("Termination: Error (exit 1).", "Termination: Error (exit 255).")) or "Signal:" in term:
        return None
    # Match the final diagnostic. An earlier connection retry can precede an
    # unrelated fatal error. Never infer a cause from another container's events.
    lines = sections["logs"].partition("```")[2].partition("```")[0].strip().splitlines()
    if not lines:
        return None
    line = lines[-1].lower()
    if not re.search(r"connection refused|no such file or directory|deadline exceeded|timed out|timeout", line):
        return None
    ctx = signals.identify(namespace, pod, uid, observed)
    if not ctx:
        return None
    if ctx["longhorn"]:
        socket_error = any("/csi/csi.sock" in entry and "no such file or directory" in entry
                           for entry in lines)
        socket_timeout = ("context deadline exceeded" in line and socket_error
                          and ("csi" in line or line.endswith("] context deadline exceeded")))
        if ("/csi/csi.sock" in line or socket_timeout) and container in {
            "csi-attacher", "csi-provisioner", "csi-resizer", "csi-snapshotter",
            "node-driver-registrar", "longhorn-csi-plugin", "liveness-probe",
        }:
            cause = "CSI socket unavailable"
        elif (container in {"longhorn-csi-plugin", "longhorn-driver-deployer"}
              and "longhorn-backend:9500" in line and "connection refused" in line):
            cause = "Longhorn backend unavailable"
        else:
            return None
        fingerprint = cause
    else:
        # Keep unrelated containers and distinct targets separate. Store no
        # raw log material outside the existing redacted evidence payload.
        if ("[redacted" in line or "exit 1)" not in term
                or not re.search(r"dial tcp [a-z0-9.:[\]-]+:\d+: connect: connection refused", line)):
            return None
        diagnostic = re.sub(r"^\d{4}-\d\d-\d\dt\S+\s+", "", line)
        fingerprint = hashlib.sha256(f"{container}/{diagnostic}".encode()).hexdigest()
        cause = f"{container} connection refused"
    return {**ctx, "cause": cause, "key": f"{ctx['key']}:{fingerprint}"}


def transition(row, state, reason, now):
    """Return the next healthy window, active escalation and notification role."""
    since = row["healthy_since"]
    previous = row["last_check"]
    if state == "healthy":
        if not since or not previous or now - previous > timedelta(seconds=2 * POLL_SECONDS):
            since = now
        return since, None, "recovery" if now - since >= STABLE else None
    if state == "progressing":
        reason = None
    elif state not in ("critical", "unknown") or not reason:
        reason = "Rollout health unconfirmed"
    if now - row["created_at"] >= SUSTAINED:
        reason = (reason + ". " if reason else "") + SUSTAINED_REASON
    return None, reason, "escalation" if reason and reason != row["last_alert"] else None


def _visible_reason(reason):
    # Large storage inventories can fill the Slack text limit.
    suffix = ". " + SUSTAINED_REASON
    if reason and reason.endswith(suffix):
        return f"{SUSTAINED_REASON}. {reason.removesuffix(suffix)}"
    return reason


def parent_alert(row):
    """Combine the latest incident state with the original, possibly enriched evidence."""
    ctx = row["context"]
    if row["closed_at"]:
        severity, title, detail = "ok", "Rollout Recovered", "Healthy for one minute"
    elif row["healthy_since"]:
        severity, title, detail = "warning", "Confirming Recovery", "Waiting for one minute of health"
    elif row["last_alert"]:
        severity, title, detail = "critical", "Rollout Needs Attention", _visible_reason(row["last_alert"])
    else:
        severity, title, detail = "critical", "Rollout Crash Detected", "Monitoring rollout health"
    return {
        "severity": severity,
        "title": f"{title} ({ctx['name']}, {ctx['cause']})",
        "namespace": ctx["namespace"],
        "message": (f"{detail[:350]}. Crash reports: {row['crash_count']}.\n"
                    f"{row['evidence']}"),
        "message_channel": row["root_channel"],
        "message_ts": row["root_ts"],
    }


def summary(row, role, reason, now):
    ctx = row["context"]
    recovery = role == "recovery"
    # Only the first availability check of the crashing controller repeats
    # what the channel just saw. Unknown or compound failures stay visible.
    initial_loss = (
        row["last_check"] is None and not ctx.get("longhorn")
        and now - row["created_at"] <= timedelta(seconds=2 * POLL_SECONDS)
        and reason == f"{ctx['name']} ({AVAILABILITY_LOSS})"
    )
    scope = f"{ctx['kind']}/`{ctx['name']}` generation {ctx['generation']}"
    detail = "Healthy for one minute" if recovery else _visible_reason(reason)
    return {
        "type": "crash_alert", "incident_id": row["id"], "incident_role": role,
        "namespace": ctx["namespace"], "severity": "ok" if recovery else "critical",
        "reply_broadcast": not recovery and not initial_loss,
        "title": "Rollout Recovered" if recovery else "Rollout Needs Attention",
        "message": (f"{scope}. {ctx['cause']}. {detail}. "
                    f"Crash reports: {row['crash_count']}. "
                    f"Workloads: {', '.join(sorted(row['members']))}.")[:2499],
    }
