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
        cause = "Connection refused"
    return {**ctx, "container": container, "cause": cause, "key": f"{ctx['key']}:{fingerprint}"}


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


def _escalation(reason):
    if reason == SUSTAINED_REASON or reason.endswith(". " + SUSTAINED_REASON):
        detail = reason.removesuffix(SUSTAINED_REASON).removesuffix(". ")
        return "Rollout Still Unhealthy After Five Minutes", detail
    return "Rollout Needs Attention", reason


def _layout(ctx, count, members=(), detail="", evidence="", recovered=False):
    """Keep the current controller snapshot separate from the original crash."""
    kind, name = ctx["kind"], ctx["name"]
    lines = [f"*{kind}* `{name}` · Generation {ctx['generation']}"]
    counts = ctx.get("availability")
    if counts:
        label = "Ready" if kind == "StatefulSet" else "Availability"
        unit = "nodes" if kind == "DaemonSet" else "replicas"
        lines.append(f"*{label}* {counts['ready']}/{counts['desired']} {unit}")
    else:
        lines.append("*Availability* Unknown")
    if detail == f"{name} ({AVAILABILITY_LOSS})":
        detail = "" if counts else AVAILABILITY_LOSS
    if ctx.get("container"):
        lines.append(f"*Container* `{ctx['container']}`")
    failure = "Original Failure" if recovered else "Failure"
    lines.extend([f"*{failure}* {ctx['cause']}", f"*Crashes* {count}"])
    others = sorted(set(members) - {name})
    if others:
        lines.append("*Affected Workloads* " + ", ".join(f"`{item}`" for item in others))
    if detail:
        lines.append(f"*Status* {detail}")
    body = "\n".join(lines)
    if evidence:
        return f"{body}\n\n*Crash Evidence*\n{evidence}"
    return body if len(body) <= 2499 else body[:2498] + "…"


def crash_message(payload):
    """Format at delivery so evidence retries always store only the raw evidence."""
    if payload.get("rollout") and "crash_count" in payload:
        ctx = payload["rollout"]
        return _layout(ctx, payload["crash_count"], [ctx["member"]], evidence=payload["message"])
    return payload["message"]


def parent_alert(row):
    """Combine the latest incident state with the original, possibly enriched evidence."""
    if row["closed_at"]:
        severity, title, detail = "ok", "Rollout Recovered", "Healthy for one minute"
    elif row["healthy_since"]:
        severity, title, detail = "warning", "Confirming Recovery", "Waiting for one minute of health"
    elif row["last_alert"]:
        severity = "critical"
        title, detail = _escalation(row["last_alert"])
    else:
        severity, title, detail = "critical", "Rollout Crash Detected", "Monitoring rollout health"
    return {
        "severity": severity, "title": title, "namespace": row["context"]["namespace"],
        "message": _layout(row["context"], row["crash_count"], row["members"], detail[:350],
                           evidence=row["evidence"], recovered=bool(row["closed_at"] or row["healthy_since"])),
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
    title, detail = ("Rollout Recovered", "Healthy for one minute") if recovery else _escalation(reason)
    return {
        "type": "crash_alert", "incident_id": row["id"], "incident_role": role,
        "namespace": ctx["namespace"], "severity": "ok" if recovery else "critical",
        "reply_broadcast": not recovery and not initial_loss,
        "title": title,
        "message": _layout(ctx, row["crash_count"], row["members"], detail, recovered=recovery),
    }
