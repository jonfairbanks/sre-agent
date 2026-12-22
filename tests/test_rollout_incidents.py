"""Synthetic rollout events. No Kubernetes or Slack connectivity required."""
from datetime import datetime, timedelta, timezone
from unittest.mock import Mock

import pytest

from crash_watcher import CrashEvidence, CrashWatcher
from rollout_incidents import transition

CTX = dict(key="storage:controller:2", namespace="storage", kind="DaemonSet", uid="controller",
           generation=2, name="longhorn-manager", longhorn=True, member="csi-attacher")
SOCKET = "dial unix /csi/csi.sock: connect: no such file or directory"
NOW = datetime(2026, 1, 1, tzinfo=timezone.utc)


def evidence(line, term="Error (exit 1).", retry=False):
    sections = {"termination": f"Termination: {term}", "logs": f"Recent Logs:\n```\n{line}\n```",
                "events": "Recent Warning Events: unavailable." if retry else "Recent Warning Events: none."}
    return CrashEvidence("\n".join(sections.values()), logs_available=True,
                         events_available=not retry, retryable=retry, sections=sections)


def watcher(line=SOCKET, context=CTX, term="Error (exit 1).", retry=False):
    signals = Mock()
    signals.identify.return_value = context
    db = Mock(available=True)
    db.recorded_rollout.return_value = None
    return CrashWatcher(db, Mock(enabled=True), Mock(), clock=lambda: NOW,
                        evidence_collector=Mock(return_value=evidence(line, term, retry)),
                        rollout_signals=signals)


def alert(w, container="csi-attacher", reason="Error", restarts=0, uid="one"):
    w._alert(uid, "storage", "pod", container, reason, restarts)
    payload = w.db.enqueue_crash_alert.call_args.args[1]
    assert payload["severity"] == "critical"
    return payload


def test_socket_deadline_correlates_across_sidecars_and_keeps_individual_evidence():
    first = alert(watcher(retry=True))
    second = alert(watcher(SOCKET + "\nclient.go:5] context deadline exceeded"),
                   container="csi-provisioner", reason="CrashLoopBackOff")
    assert first["rollout"]["key"] == second["rollout"]["key"]
    assert first["crash_evidence"]["sections"]["logs"] in first["message"]
    assert "Recent Warning Events" in second["message"]
    backend = alert(watcher("Get http://longhorn-backend:9500/v1: connection refused"),
                    container="longhorn-csi-plugin")
    assert backend["rollout"]["key"] != first["rollout"]["key"]


@pytest.mark.parametrize("line,why,term,count", [
    ("context deadline exceeded", "Error", "Error (exit 1).", 0),
    (SOCKET + "\nclient.go:4] stopped leading", "Error", "Error (exit 1).", 0),
    (SOCKET, "OOMKilled", "OOMKilled (exit 137).", 0),
    (SOCKET, "CrashLoopBackOff", "OOMKilled (exit 137).", 0),
    (SOCKET, "Error", "Error (exit 1). Signal: 9.", 0),
    (SOCKET, "Error", "Error (exit 1).", 3),
])
def test_unrelated_and_sustained_failures_are_standalone(line, why, term, count):
    assert "rollout" not in alert(watcher(line, term=term), reason=why, restarts=count)


def test_unknown_and_missing_evidence_fail_open():
    assert "rollout" not in alert(watcher(context=None))
    w = watcher()
    w.signals.identify.side_effect = TimeoutError()
    assert "rollout" not in alert(w)
    w = watcher()
    w.evidence_collector.side_effect = TimeoutError()
    assert alert(w)["crash_evidence"]["logs_available"] is False
    w.signals.identify.assert_not_called()
    w = watcher()
    w.db.available = False
    w._alert("id", "storage", "pod", "csi-attacher", "Error", 1)
    w.notifier.send_alert.assert_called_once()
    w.signals.identify.assert_not_called()


def test_same_pod_later_oom_or_persistent_loop_breaks_out_with_fresh_evidence():
    w = watcher()
    alert(w)
    w.evidence_collector.return_value = evidence("memory", "OOMKilled (exit 137).")
    oom = alert(w, reason="OOMKilled")
    assert "rollout" not in oom and "exit 137" in oom["message"]
    assert w.db.enqueue_crash_alert.call_args.args[0] != "one/csi-attacher"
    restarted = watcher()
    restarted.db.recorded_rollout.return_value = CTX
    assert "rollout" not in alert(restarted, reason="CrashLoopBackOff", restarts=4)
    assert restarted.db.enqueue_crash_alert.call_args.args[0].endswith("/escalated/loop")


def test_generic_dependency_requires_matching_target_container_and_generation():
    def key(port=80, name="app", generation=4):
        ctx = dict(CTX, key=f"apps:abc:{generation}", longhorn=False, name="web", generation=generation)
        line = f"startup: dial tcp 192.0.2.1:{port}: connect: connection refused"
        rollout = alert(watcher(line, context=ctx), container=name)["rollout"]
        assert rollout["container"] == name and rollout["cause"] == "Connection refused"
        return rollout["key"]
    assert key() == key()
    assert len({key(), key(81), key(name="sidecar"), key(generation=5)}) == 4


def test_watcher_passes_availability_separately_from_the_alert_reason():
    w = watcher()
    row = dict(context=CTX, members=["csi-attacher"])
    w.db.open_rollout_incidents.return_value = [row]
    counts = {"ready": 1, "desired": 2}
    w.signals.inspect.return_value = "critical", "Volume degraded", counts
    w._reconcile_rollouts()
    w.db.observe_rollout.assert_called_once_with(row, "critical", "Volume degraded", NOW, counts)


def test_health_checks_retry_and_do_not_depend_on_another_crash():
    w = watcher()
    row = dict(context=CTX, members=["csi-attacher"])
    w.db.open_rollout_incidents.return_value = [row]
    w.signals.inspect.side_effect = TimeoutError()
    w._reconcile_rollouts()
    w.db.observe_rollout.assert_called_once_with(row, "unknown", "Rollout health check failed", NOW, None)
    w.delivery.wake.assert_called_once()


def test_health_gap_restarts_recovery_and_stalled_progress_escalates():
    row = dict(healthy_since=NOW, last_check=NOW, created_at=NOW, last_alert=None)
    later = NOW + timedelta(minutes=5)
    assert transition(row, "healthy", "", later) == (later, None, None)
    assert transition(row, "progressing", "", NOW)[2] is None
    assert transition(row, "progressing", "", later)[2] == "escalation"
    assert transition(row, "unknown", "unconfirmed", NOW) == (None, "unconfirmed", "escalation")


def test_new_termination_in_same_pod_cannot_hide_behind_matching_first_failure():
    w = watcher()
    w.db.recorded_rollout.return_value = dict(CTX, finished_at=NOW.isoformat())
    term = Mock(reason="Error", finished_at=NOW + timedelta(seconds=10))
    pod = Mock()
    cs = Mock()
    cs.name = "csi-attacher"
    cs.state.terminated = term
    pod.status.init_container_statuses = []
    pod.status.container_statuses = [cs]
    w.evidence_collector.return_value = evidence("fatal: permission denied")
    w._alert("one", "storage", "pod", "csi-attacher", "Error", 1, observed_pod=pod)
    key, payload = w.db.enqueue_crash_alert.call_args.args
    assert "/termination/" in key
    assert "rollout" not in payload and "permission denied" in payload["message"]


def test_relist_after_rollout_does_not_hide_later_oom():
    w = watcher(context=None)
    w.db.recorded_rollout.return_value = CTX
    w.db.enqueue_crash_alert.return_value = False
    alert(w)
    w.db.enqueue_crash_alert.return_value = True
    w.evidence_collector.return_value = evidence("memory", "OOMKilled (exit 137).")
    assert "exit 137" in alert(w, reason="OOMKilled")["message"]
    assert w.db.enqueue_crash_alert.call_args.args[0].endswith("/escalated/OOMKilled")


@pytest.mark.parametrize("reason,first_check,elapsed,longhorn,broadcast", [
    ("web (Controller availability below desired count)", True, 0, False, False),
    ("web (Controller availability below desired count)", False, 15, False, True),
    ("web (Controller availability below desired count)", True, 60, False, True),
    ("web (Controller availability below desired count)", True, 0, True, True),
    ("web (Controller reports a failed rollout)", True, 0, False, True),
    ("Storage volume data is degraded", True, 0, True, True),
    ("Controller status unavailable", True, 0, False, True),
    ("web (Controller availability below desired count). Additional failure", True, 0, False, True),
])
def test_only_immediate_availability_detail_stays_in_thread(reason, first_check, elapsed, longhorn, broadcast):
    from rollout_incidents import summary

    row = dict(id="id", context=dict(CTX, name="web", longhorn=longhorn, cause="Unavailable"), members=["web"],
               created_at=NOW, last_check=None if first_check else NOW, crash_count=1)
    assert summary(row, "escalation", reason, NOW + timedelta(seconds=elapsed))["reply_broadcast"] is broadcast


def test_long_storage_failure_keeps_sustained_reason_visible():
    from rollout_incidents import parent_alert, summary

    row = dict(id="id", context=dict(CTX, cause="Storage unavailable"), members=["manager"],
               created_at=NOW, last_check=NOW, healthy_since=None, closed_at=None, last_alert=None,
               crash_count=1, root_channel="C", root_ts="1.0", evidence="Crash log")
    later = NOW + timedelta(minutes=5)
    _, row["last_alert"], role = transition(row, "critical", "Volume degraded. " * 240, later)
    escalation = summary(row, role, row["last_alert"], later)
    assert escalation["reply_broadcast"]
    assert escalation["title"] == parent_alert(row)["title"] == "Rollout Still Unhealthy After Five Minutes"
    assert "Volume degraded" in escalation["message"]
    assert "Crash log" in parent_alert(row)["message"]
