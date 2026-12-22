"""Autonomous monitoring scheduler — runs health checks on a configurable interval.

Cost-optimised design: data is collected via direct Python kubernetes-client calls
(zero LLM tokens), then a *single* low-cost model call analyses the snapshot.
This replaces the previous approach that ran the full Deep Agents orchestrator
(~20 model calls per check) with one structured-output call.
"""
from __future__ import annotations
import asyncio
from contextlib import contextmanager
import json
import logging
import os
import uuid
import threading
import math
import posixpath
import re
import urllib.request
from datetime import datetime, timezone
from datetime import datetime as Timestamp
from langsmith import traceable
from psycopg import OperationalError

from config import (
    MONITOR_DIGEST_EVERY_N_CHECKS,
    MONITOR_NOTIFY_ON_RESOLVED,
    SUBAGENT_MODEL_ID,
)
from monitor_state import diff_report, serialize_diff
from llm import HealthReportTokenLimitError, request_health_report

log = logging.getLogger("sre-agent.scheduler")

# ---------------------------------------------------------------------------
# Direct data-collection helpers (no LLM, no tokens)
# ---------------------------------------------------------------------------

def _age(ts) -> str:
    if ts is None:
        return "unknown"
    now = datetime.now(timezone.utc)
    delta = now - ts
    s = int(delta.total_seconds())
    if s < 3600:
        return f"{s // 60}m"
    if s < 86400:
        return f"{s // 3600}h"
    return f"{s // 86400}d"


# Container states that mean the pod is broken right now.
UNHEALTHY_WAITING_REASONS = {
    "CrashLoopBackOff", "ImagePullBackOff", "ErrImagePull", "InvalidImageName",
    "CreateContainerConfigError", "CreateContainerError", "ErrImageNeverPull",
}

# Terminations that indicate a fault. "Completed" with exit 0 is a graceful stop,
# which is what a rolling restart looks like, and must not be treated as a failure.
FAILURE_TERMINATION_REASONS = {
    "OOMKilled", "Error", "ContainerCannotRun", "DeadlineExceeded", "Evicted",
}

# How recently a *failed* termination must have happened to still count as a
# current problem while a pod is still failed or unready. Ready, Running pods
# have recovered; recent terminations remain historical context.
POD_FAILURE_RECENCY_MINUTES = int(os.getenv("POD_FAILURE_RECENCY_MINUTES", "240"))

# Grace period before Pending or not-ready is treated as a fault, so pods that
# are simply still starting during a rollout are not reported.
POD_STARTUP_GRACE_MINUTES = int(os.getenv("POD_STARTUP_GRACE_MINUTES", "10"))

# Warning events older than this are dropped. The section is titled "RECENT" but
# had no age filter, so a warning about a pod that no longer exists was presented
# as current fact. Kubernetes keeps events for an hour by default, and a stale one
# is worse than none because it reads as a live fault.
EVENT_MAX_AGE_MINUTES = int(os.getenv("EVENT_MAX_AGE_MINUTES", "60"))


def _minutes_since(ts, now) -> float:
    return float("inf") if ts is None else (now - ts).total_seconds() / 60.0


def _known_timestamp(stamp) -> bool:
    return isinstance(stamp, Timestamp) and stamp.utcoffset() is not None


def _event_timestamp(event):
    """Use the latest observation, including aggregated event series."""
    stamps = [event.last_timestamp, event.event_time,
              event.series.last_observed_time if event.series else None]
    if any(stamp is not None and not _known_timestamp(stamp) for stamp in stamps):
        return None
    return max((stamp for stamp in stamps if stamp is not None), default=None)


def _event_occurrences(event) -> int | None:
    """Keep unknown counts unknown; event series can supersede the legacy count."""
    count = event.count
    series_count = event.series.count if event.series else None
    if event.series and (not isinstance(series_count, int)
                         or isinstance(series_count, bool) or series_count < 1):
        return None
    counts = [value for value in (count, series_count)
              if isinstance(value, int) and not isinstance(value, bool) and value > 0]
    return max(counts, default=None)


def _runtime_probe_target(event, pod):
    """Resolve the probe and container without guessing in multi-container pods."""
    if event.involved_object.kind != "Pod" or event.reason != "Unhealthy":
        return None
    message = event.message or ""
    probe_type = next((kind for kind in ("readiness", "liveness")
                       if message.startswith(f"{kind.capitalize()} probe failed:")), None)
    if probe_type is None:
        return None
    containers = pod.spec.containers or []
    field_path = event.involved_object.field_path
    if field_path:
        containers = [c for c in containers if field_path == f"spec.containers{{{c.name}}}"]
    if len(containers) != 1:
        return None
    container = containers[0]
    probe = getattr(container, f"{probe_type}_probe", None)
    return (container, probe_type, probe) if probe else None


def _is_recovered_runtime_probe_event(event, pod, now) -> bool:
    """Recognize an isolated old warning only with a healthy unchanged container."""
    target = _runtime_probe_target(event, pod)
    ref = event.involved_object
    statuses = pod.status.container_statuses or []
    expected = {c.name for c in (pod.spec.containers or [])}
    if (target is None or _event_occurrences(event) != 1
            or not ref.uid or ref.uid != pod.metadata.uid
            or pod.status.phase != "Running" or not statuses
            or {cs.name for cs in statuses} != expected
            or any(not cs.ready or cs.started is not True or not cs.state
                   or not cs.state.running for cs in statuses)
            or _classify_pod(pod, now)[0]):
        return False

    stamp = _event_timestamp(event)
    ready_at = next((c.last_transition_time for c in (pod.status.conditions or [])
                     if c.type == "Ready" and c.status == "True"), None)
    starts = [cs.state.running.started_at for cs in statuses]
    if (stamp is None or not _known_timestamp(ready_at)
            or not all(_known_timestamp(start) for start in starts)
            or ready_at > now or stamp > now
            or any(start >= stamp for start in starts)):
        return False

    # Allow subsequent probe cycles to update readiness or record recurrence.
    # A Ready sample immediately after a failed probe is not recovery evidence.
    probe = target[2]
    period = probe.period_seconds if probe.period_seconds is not None else 10
    timeout = probe.timeout_seconds if probe.timeout_seconds is not None else 1
    threshold = probe.failure_threshold if probe.failure_threshold is not None else 3
    if period <= 0 or timeout <= 0 or threshold <= 0:
        return False
    quiet_seconds = max(60, max(period, timeout) * threshold + timeout)
    return (now - stamp).total_seconds() >= quiet_seconds


def _is_recovered_startup_event(event, pod, now) -> bool:
    """Require proof of a healthy first startup; keep uncertain warnings active."""
    ref = event.involved_object
    statuses = pod.status.container_statuses or []
    if (ref.kind != "Pod" or event.reason != "Unhealthy"
            or not (event.message or "").startswith("Startup probe failed:")
            or not ref.uid or ref.uid != pod.metadata.uid
            or pod.status.phase != "Running" or not statuses
            or any(not cs.ready or cs.restart_count != 0 for cs in statuses)
            or _classify_pod(pod, now)[0]):
        return False

    # A missing container reference is unambiguous only for one container.
    containers = pod.spec.containers or []
    if ref.field_path:
        containers = [c for c in containers if ref.field_path == f"spec.containers{{{c.name}}}"]
    if len(containers) != 1:
        return False
    probe = containers[0].startup_probe
    cs = next((cs for cs in statuses if cs.name == containers[0].name), None)
    if not probe or not cs or cs.started is not True or not cs.state or not cs.state.running:
        return False

    started_at = cs.state.running.started_at
    ready_at = next((c.last_transition_time for c in (pod.status.conditions or [])
                     if c.type == "Ready" and c.status == "True"), None)
    stamp = _event_timestamp(event)
    if started_at is None or ready_at is None or stamp is None:
        return False

    # A nominal startup window, not an exact kubelet deadline.
    delay = probe.initial_delay_seconds or 0
    period = probe.period_seconds if probe.period_seconds is not None else 10
    threshold = probe.failure_threshold if probe.failure_threshold is not None else 3
    return (delay >= 0 and period > 0 and threshold > 0
            and started_at <= stamp < ready_at <= now
            and (ready_at - started_at).total_seconds() <= delay + period * threshold)


def _classify_pod(pod, now) -> tuple[bool, str, dict]:
    """Decide whether a pod is unhealthy *right now*.

    Returns (is_unhealthy, status_label, extra_fields).

    Deliberately does NOT use restart_count as a fault signal. restart_count is
    cumulative for the life of the pod object and never resets, so a workload that
    was redeployed 43 times reads identically to one that is crashlooping. That
    single condition was reporting a fleet of healthy Running pods as critical.
    """
    statuses = pod.status.container_statuses or []
    phase = pod.status.phase or "Unknown"
    restarts = sum((cs.restart_count or 0) for cs in statuses)
    age_minutes = _minutes_since(pod.metadata.creation_timestamp, now)
    ready = all(bool(cs.ready) for cs in statuses) if statuses else False

    # Most recent termination across containers, and whether it was a fault.
    last_reason, last_exit, last_ago = None, None, float("inf")
    terminations = []
    for cs in statuses:
        for state in (getattr(cs, "last_state", None), cs.state):
            term = getattr(state, "terminated", None) if state else None
            if not term:
                continue
            finished_at = term.finished_at if _known_timestamp(term.finished_at) else None
            ago = _minutes_since(finished_at, now)
            terminations.append({
                "container": getattr(cs, "name", None),
                "current": state is cs.state,
                "reason": term.reason,
                "exit_code": term.exit_code,
                "signal": getattr(term, "signal", None),
                "finished_at": finished_at.astimezone(timezone.utc).isoformat() if finished_at else None,
                "minutes_ago": None if ago == float("inf") else round(ago),
            })
            if ago < last_ago:
                last_ago, last_reason, last_exit = ago, term.reason, term.exit_code

    failed_termination = last_reason is not None and (
        last_reason in FAILURE_TERMINATION_REASONS
        or (last_reason != "Completed" and (last_exit or 0) != 0)
    )

    # Keep every container sharing the latest observation. Sort only the
    # evidence, preserving the existing classification and recency rules.
    known = [item for item in terminations if item["finished_at"] is not None]
    latest_stamp = max((item["finished_at"] for item in known), default=None)
    latest = ([item for item in known if item["finished_at"] == latest_stamp]
              if known else terminations)
    unique = {tuple(item.items()): item for item in latest}
    latest = sorted(unique.values(), key=lambda item: (item["container"] or "", str(item["reason"] or "")))
    selected = latest[0] if latest else {}
    extra = {
        "ready": ready,
        "last_termination": selected.get("reason", last_reason),
        "last_exit_code": selected.get("exit_code", last_exit),
        "last_signal": selected.get("signal"),
        "last_termination_container": selected.get("container"),
        "last_termination_finished_at": selected.get("finished_at"),
        "last_termination_records": latest,
        "current_termination_records": sorted(
            [item for item in terminations if item["current"]],
            key=lambda item: (item["container"] or "", str(item["reason"] or "")),
        ),
        "last_termination_min_ago": None if last_ago == float("inf") else round(last_ago),
    }

    # 1. Broken right now: a container is stuck waiting.
    for cs in statuses:
        waiting = getattr(cs.state, "waiting", None) if cs.state else None
        if waiting and waiting.reason in UNHEALTHY_WAITING_REASONS:
            return True, waiting.reason, extra

    # A current failed container state is active evidence, even if another
    # container has a newer, recovered last_state termination.
    if phase == "Running":
        for record in extra["current_termination_records"]:
            reason, exit_code = record["reason"], record["exit_code"]
            if (reason in FAILURE_TERMINATION_REASONS
                    or (reason != "Completed" and (exit_code or 0) != 0)):
                return True, reason or "Error", extra

    # 2. Failed pod, but only while the failure is still recent. Job pods that
    #    failed weeks ago and were never garbage collected are not today's problem.
    if phase == "Failed":
        recent = last_ago <= POD_FAILURE_RECENCY_MINUTES or last_reason is None
        return recent, "Failed", extra

    if phase == "Succeeded":
        return False, "Succeeded", extra

    # 3. Stuck Pending past the startup grace period.
    if phase == "Pending":
        return age_minutes > POD_STARTUP_GRACE_MINUTES, "Pending", extra

    # Container completion can reach the API before the pod phase becomes
    # Succeeded. Finished batch containers are no longer Ready by design.
    spec = getattr(pod, "spec", None)
    if phase == "Running" and getattr(spec, "restart_policy", None) in {"Never", "OnFailure"}:
        expected = list(getattr(spec, "containers", None) or [])
        expected_init = list(getattr(spec, "init_containers", None) or [])
        init_statuses = list(getattr(pod.status, "init_container_statuses", None) or [])

        def completed(containers, observed):
            if {c.name for c in containers} != {cs.name for cs in observed}:
                return False
            return all(
                (term := getattr(cs.state, "terminated", None)) is not None
                and term.exit_code == 0
                and term.reason not in FAILURE_TERMINATION_REASONS
                and not getattr(term, "signal", None)
                for cs in observed
            )

        if expected and completed(expected, statuses) and completed(expected_init, init_statuses):
            return False, "Completed", extra

    # 4. Running but not ready past the grace period.
    if not ready and age_minutes > POD_STARTUP_GRACE_MINUTES:
        return True, "NotReady", extra

    # 5. A current failed termination or an unready container is still a fault.
    # A prior failed termination alone is history once Running containers are Ready.
    current_termination = any(getattr(cs.state, "terminated", None) for cs in statuses if cs.state)
    if (failed_termination and last_ago <= POD_FAILURE_RECENCY_MINUTES
            and (phase != "Running" or not ready or current_termination)):
        return True, f"Restarted/{last_reason}", extra

    # Healthy. Lifetime restart counts and recovered old failures are history.
    return False, phase, extra


def _filesystem_usage(stats):
    capacity = stats.get("capacityBytes")
    if not capacity or stats.get("usedBytes") is None:
        return None
    used = stats["usedBytes"]
    return {
        "used_bytes": used,
        "capacity_bytes": capacity,
        "percent": round(used / capacity * 100, 1),
        "inodes_used": stats.get("inodesUsed"),
        "inodes_free": stats.get("inodesFree"),
    }


def _filesystem_mounts(metrics: str) -> list[dict]:
    """Read device and mount labels without interpreting usage as topology."""
    mounts = []
    for line in metrics.splitlines():
        match = re.fullmatch(r'node_filesystem_size_bytes\{(.+)\}\s+(\S+)(?:\s+\S+)?', line)
        if not match:
            continue
        label_pattern = r'(\w+)="((?:\\.|[^"\\])*)"'
        if not re.fullmatch(label_pattern + r'(?:,' + label_pattern + r')*', match.group(1)):
            continue
        try:
            size = float(match.group(2))
            labels = {key: json.loads('"' + value + '"') for key, value in
                      re.findall(label_pattern, match.group(1))}
        except ValueError:
            continue
        mountpoint, device = labels.get("mountpoint", ""), labels.get("device", "")
        if (not math.isfinite(size) or size <= 0 or not device
                or not mountpoint.startswith("/") or labels.get("device_error")):
            continue
        mounts.append({"mountpoint": posixpath.normpath(mountpoint), "device": device})
    return mounts


def _collect_filesystem_mounts(address: str) -> list[dict]:
    """Node-exporter topology is optional and has bounded read time and size."""
    template = os.getenv("NODE_EXPORTER_URL_TEMPLATE", "http://{address}:9100/metrics").strip()
    if not address or not template:
        return []
    try:
        address = f"[{address}]" if ":" in address else address
        url = template.format(address=address)
        with urllib.request.urlopen(url, timeout=3) as response:
            raw = response.read(2 * 1024 * 1024 + 1)
        if len(raw) > 2 * 1024 * 1024:
            return []
        return _filesystem_mounts(raw.decode("utf-8"))
    except Exception:
        # Missing exporter access cannot turn a sampled disk into a collection failure.
        return []


def _backing_mount(path: str, mounts: list[dict]) -> dict | None:
    if not path.startswith("/"):
        return None
    path = posixpath.normpath(path)
    ancestors = [mount for mount in mounts if mount["mountpoint"] == "/"
                 or path == mount["mountpoint"] or path.startswith(mount["mountpoint"] + "/")]
    if not ancestors:
        return None
    longest = max(len(mount["mountpoint"]) for mount in ancestors)
    selected = [mount for mount in ancestors if len(mount["mountpoint"]) == longest]
    return selected[0] if len({mount["device"] for mount in selected}) == 1 else None


def _collect_storage_usage(result, summary, node_name, volume_sources, filesystem_mounts=()):
    """Use mount evidence for shared disks; paths retain identity when unavailable."""
    root_usage = _filesystem_usage(summary.get("node", {}).get("fs", {}))
    root_mount = _backing_mount("/", filesystem_mounts)
    if root_usage:
        result["node_disk_usage"][node_name] = {
            **root_usage, "local_claims": [], "filesystem_id": "root",
            "mountpoint": "/", "device": root_mount["device"] if root_mount else "",
        }
    local_seen = 0
    all_root = True
    all_local_verified = True
    local_ids = set()
    observed_claims = set()
    for pod in summary.get("pods", []) or []:
        for vol in pod.get("volume", []) or []:
            ref = vol.get("pvcRef") or {}
            name, ns = ref.get("name"), ref.get("namespace")
            if not name or not ns:
                continue
            key = f"{ns}/{name}"
            observed_claims.add(key)
            source = volume_sources.get(key)
            shared = source.get("shared") if isinstance(source, dict) else source
            path = source.get("path", "") if isinstance(source, dict) else ""
            if shared:
                local_seen += 1
            stats = _filesystem_usage(vol)
            if not stats:
                if shared:
                    all_root = False
                    all_local_verified = False
                continue
            if shared is None:
                all_root = False
                all_local_verified = False
                result["errors"].append(f"pvc usage ({key}): backing PV unavailable")
                continue
            if shared:
                mount = _backing_mount(path, filesystem_mounts)
                all_local_verified = all_local_verified and mount is not None
                on_root = bool(root_usage and root_mount and mount
                               and mount["device"] == root_mount["device"])
                if on_root:
                    claims = result["node_disk_usage"][node_name]["local_claims"]
                    if key not in claims:
                        claims.append(key)
                else:
                    all_root = False
                    if mount:
                        filesystem_id = f"device:{mount['device']}"
                    elif path:
                        filesystem_id = f"path:{posixpath.normpath(path)}"
                    else:
                        filesystem_id = f"claim:{key}"
                    local_ids.add(filesystem_id)
                    result["local_filesystem_usage"][key] = {
                        **stats, "node": node_name, "filesystem_id": filesystem_id,
                        "mountpoint": mount["mountpoint"] if mount else path,
                        "device": mount["device"] if mount else "",
                        "topology_verified": mount is not None,
                    }
                if mount and root_usage and root_mount:
                    target = (f"-/node/{node_name}:nodefilesystemusage" if on_root else
                              f"-/node/{node_name}:device:{mount['device']}:localfilesystemusage")
                    aliases = result.setdefault("filesystem_aliases", {})
                    aliases[f"-/node/{node_name}:claim:{key}:localfilesystemusage".lower()] = target.lower()
                    if path:
                        aliases[f"-/node/{node_name}:path:{posixpath.normpath(path)}:localfilesystemusage".lower()] = target.lower()
            else:
                result["pvc_usage"][key] = stats
    for key, source in volume_sources.items():
        if (isinstance(source, dict) and source.get("shared") and node_name in source.get("nodes", [])
                and key not in observed_claims):
            all_root = False
            all_local_verified = False
    if local_seen and all_root and root_usage:
        result.setdefault("filesystem_aliases", {})[f"-/node/{node_name}:localfilesystemusage"] = f"-/node/{node_name}:nodefilesystemusage"
    elif (local_seen and all_local_verified and len(local_ids) == 1 and root_usage and root_mount
          and not result["node_disk_usage"][node_name]["local_claims"]):
        identity = next(iter(local_ids))
        result.setdefault("filesystem_aliases", {})[f"-/node/{node_name}:localfilesystemusage"] = (
            f"-/node/{node_name}:{identity}:localfilesystemusage".lower())


def _keda_hpa_context(hpa, scaled_object: dict, deployment) -> dict:
    """Correlate activation ownership before interpreting an idle HPA condition."""
    scaled_object = scaled_object or {}
    meta = scaled_object.get("metadata") or {}
    spec = scaled_object.get("spec") or {}
    status = scaled_object.get("status") or {}
    conditions = {c.get("type"): c for c in status.get("conditions") or []}
    annotations = meta.get("annotations") or {}
    paused = {k: v for k, v in annotations.items() if k.startswith("autoscaling.keda.sh/paused")}
    health = status.get("health") or {}
    context = {"idle": False, "min": spec.get("minReplicaCount", 0),
               "conditions": list(conditions.values()), "paused": paused, "health": health}
    if hpa is None:
        return context
    owners = getattr(hpa.metadata, "owner_references", None) or []
    owned = any(o.controller and o.kind == "ScaledObject"
                and o.api_version == "keda.sh/v1alpha1"
                and o.name == meta.get("name") and o.uid == meta.get("uid") and o.uid
                for o in owners)
    target = hpa.spec.scale_target_ref
    so_target = spec.get("scaleTargetRef") or {}
    if (not owned or meta.get("namespace") != hpa.metadata.namespace
            or status.get("hpaName") != hpa.metadata.name
            or target.api_version != "apps/v1" or target.kind != "Deployment"
            or so_target.get("name") != target.name
            or so_target.get("kind", "Deployment") != target.kind
            or so_target.get("apiVersion", "apps/v1") != target.api_version
            or deployment is None):
        return context
    hstatus = hpa.status
    dstatus = deployment.status
    hconditions = {c.type: c for c in (hstatus.conditions or [])} if hstatus else {}
    active = hconditions.get("ScalingActive")
    able = hconditions.get("AbleToScale")
    # HPA generation fields are absent on some supported API versions.
    generation = getattr(hpa.metadata, "generation", None)
    observed = getattr(hstatus, "observed_generation", None)
    current = generation is None or (observed is not None and observed >= generation)
    failing_scaler = any(v.get("status") == "Failing" or v.get("numberOfFailures", 0) > 0
                         for v in health.values())
    context["idle"] = bool(
        deployment.metadata.namespace == hpa.metadata.namespace
        and deployment.metadata.name == target.name
        and deployment.spec.replicas == 0 and dstatus is not None
        and dstatus.observed_generation is not None
        and dstatus.observed_generation >= deployment.metadata.generation
        and not any((dstatus.replicas, dstatus.ready_replicas, dstatus.available_replicas))
        and current and hstatus is not None and hstatus.desired_replicas == 0
        and hstatus.current_replicas in (None, 0)
        and active and active.status == "False" and active.reason == "ScalingDisabled"
        and able and able.status == "True"
        and context["min"] == 0 and spec.get("idleReplicaCount", 0) == 0
        and conditions.get("Ready", {}).get("status") == "True"
        and conditions.get("Active", {}).get("status") == "False"
        and conditions.get("Active", {}).get("reason") == "ScalerNotActive"
        and conditions.get("Fallback", {}).get("status") == "False"
        and conditions.get("Paused", {}).get("status") == "False"
        and not paused and not failing_scaler
    )
    return context



def _collection_failure(error: Exception) -> str:
    """Keep safe error identity without response bodies, headers, or tokens."""
    from http import HTTPStatus
    status = getattr(error, "status", None)
    try:
        code = int(status)
        return f"{type(error).__name__} (HTTP {code} {HTTPStatus(code).phrase})"
    except (TypeError, ValueError):
        return type(error).__name__


def _collect_cluster_data() -> dict:
    """Collect raw cluster state using the kubernetes Python client directly.

    Returns a dict with keys: nodes, pods, events, hpas, deployments,
    node_metrics, pod_metrics, errors.
    No LLM calls are made here.
    """
    from tools.k8s_client import core_v1, apps_v1, autoscaling_v2, custom_objects
    from kubernetes.client.rest import ApiException

    result: dict = {
        "nodes": [],
        "pods": [],
        "unhealthy_pods": [],
        "events": [],
        "recovered_startup_events": [],
        "recovered_runtime_probe_events": [],
        "hpas": [],
        "deployments": [],
        "node_metrics": [],
        "pod_metrics": {},
        "pvc_usage": {},
        "node_disk_usage": {},
        "local_filesystem_usage": {},
        "errors": [],
    }

    # --- Nodes ---
    try:
        for n in core_v1().list_node().items:
            conditions = {c.type: c.status for c in (n.status.conditions or [])}
            status = ("Ready" if conditions.get("Ready") == "True"
                      else "NotReady" if conditions.get("Ready") == "False" else "Unknown")
            allocatable = (n.status.allocatable or {}) if n.status else {}
            result["nodes"].append({
                "name": n.metadata.name,
                "status": status,
                "conditions": conditions,
                "version": (n.status.node_info.kubelet_version if n.status.node_info else "?"),
                # Denominator for utilisation. Usage without capacity is a bare
                # number the model cannot turn into a percentage, which is what
                # pushes it to invent load-based causation.
                "cpu_allocatable": allocatable.get("cpu", ""),
                "memory_allocatable": allocatable.get("memory", ""),
                "internal_ip": next((a.address for a in (getattr(n.status, "addresses", None) or [])
                                     if a.type == "InternalIP"), ""),
            })
    except Exception as e:
        result["errors"].append(f"nodes: {_collection_failure(e)}")

    # --- Pods (all namespaces) ---
    collected_pods = {}
    try:
        now = datetime.now(timezone.utc)
        for p in core_v1().list_pod_for_all_namespaces().items:
            unhealthy, status, extra = _classify_pod(p, now)
            owner = next((o for o in (p.metadata.owner_references or []) if o.controller), None)
            pod_info = {
                "namespace": p.metadata.namespace,
                "name": p.metadata.name,
                "owner_kind": owner.kind if owner and owner.kind != "ReplicaSet" else "",
                "owner_name": owner.name if owner and owner.kind != "ReplicaSet" else "",
                "status": status,
                "restarts": sum((cs.restart_count or 0) for cs in (p.status.container_statuses or [])),
                "age": _age(p.metadata.creation_timestamp),
                **extra,
            }
            result["pods"].append(pod_info)
            collected_pods[f"{p.metadata.namespace}/{p.metadata.name}"] = p
            if unhealthy:
                result["unhealthy_pods"].append(pod_info)
    except Exception as e:
        result["errors"].append(f"pods: {_collection_failure(e)}")

    # --- Recent warning events (last 20) ---
    try:
        ev_resp = core_v1().list_event_for_all_namespaces(
            field_selector="type=Warning"
        )
        events = sorted(
            ev_resp.items,
            key=lambda e: (_event_timestamp(e) or datetime.min.replace(tzinfo=timezone.utc)),
            reverse=True,
        )
        now_ev = datetime.now(timezone.utc)
        recent_events = [e for e in events
                         if _minutes_since(_event_timestamp(e), now_ev) <= EVENT_MAX_AGE_MINUTES
                         or _event_timestamp(e) is None]
        ready_nodes = {n["name"] for n in result["nodes"] if n["status"] == "Ready"}
        # Different failure messages can produce separate Events with count=1.
        # Count recurrence before capping evidence; never hide the second event.
        probe_occurrences = {}
        for e in recent_events:
            ref = e.involved_object
            pod = collected_pods.get(f"{e.metadata.namespace}/{ref.name}")
            target = _runtime_probe_target(e, pod) if pod is not None else None
            if target is not None:
                key = (ref.uid, target[0].name, target[1])
                count = _event_occurrences(e)
                probe_occurrences[key] = probe_occurrences.get(key, 0) + (count or 2)

        for e in recent_events[:20]:
            stamp = _event_timestamp(e)
            age_min = _minutes_since(stamp, now_ev)
            if stamp is not None and age_min > EVENT_MAX_AGE_MINUTES:
                continue  # stale

            # Deleted pods cannot have current faults. Reuse the collected objects.
            is_pod = e.involved_object.kind == "Pod"
            pod = (collected_pods.get(f"{e.metadata.namespace}/{e.involved_object.name}")
                   if is_pod else None)
            if is_pod and pod is None:
                continue
            # Keep recovered evidence outside the model's active warnings.
            target = "events"
            if pod is not None:
                runtime_probe = _runtime_probe_target(e, pod)
                if _is_recovered_startup_event(e, pod, now_ev):
                    target = "recovered_startup_events"
                elif (runtime_probe is not None
                      and pod.spec.node_name in ready_nodes
                      and probe_occurrences[(e.involved_object.uid, runtime_probe[0].name,
                                             runtime_probe[1])] == 1
                      and _is_recovered_runtime_probe_event(e, pod, now_ev)):
                    target = "recovered_runtime_probe_events"
            evidence = {
                "namespace": e.metadata.namespace,
                "reason": e.reason,
                "message": (e.message or "")[:200],
                "object": f"{e.involved_object.kind}/{e.involved_object.name}",
                "count": _event_occurrences(e),
                "age_min": None if age_min == float("inf") else round(age_min),
            }
            if pod is not None:
                cs = pod.status.container_statuses or []
                evidence["pod_status"] = _classify_pod(pod, now_ev)[1]
                evidence["pod_ready"] = bool(cs) and all(c.ready for c in cs)
            result[target].append(evidence)
    except Exception as e:
        result["errors"].append(f"events: {_collection_failure(e)}")

    # --- HPAs ---
    collected_hpas = {}
    try:
        for h in autoscaling_v2().list_horizontal_pod_autoscaler_for_all_namespaces().items:
            collected_hpas[(h.metadata.namespace, h.metadata.name)] = h
            spec = h.spec
            status = h.status
            result["hpas"].append({
                "namespace": h.metadata.namespace,
                "name": h.metadata.name,
                "min": spec.min_replicas if spec.min_replicas is not None else 1,
                "max": spec.max_replicas,
                "current": status.current_replicas if status else "?",
                "desired": status.desired_replicas if status else "?",
                "conditions": [
                    {"type": c.type, "status": c.status, "reason": c.reason}
                    for c in (status.conditions or [])
                ] if status else [],
                # Utilisation vs target. Without these an "AT MAX" HPA says nothing
                # about *why* it is pinned, which is the question an operator asks next.
                "current_metrics": (getattr(status, "current_metrics", None) or []) if status else [],
                "target_metrics": getattr(spec, "metrics", None) or [],
            })
    except Exception as e:
        result["errors"].append(f"hpas: {_collection_failure(e)}")

    # --- Deployments (non-system namespaces) ---
    collected_deployments = {}
    try:
        for d in apps_v1().list_deployment_for_all_namespaces().items:
            collected_deployments[(d.metadata.namespace, d.metadata.name)] = d
            if d.metadata.namespace in ("kube-system", "kube-public", "kube-node-lease"):
                continue
            spec_replicas = d.spec.replicas or 0
            ready = (d.status.ready_replicas or 0)
            unavailable = next((c for c in (d.status.conditions or [])
                                if c.type == "Available" and c.status == "False"), None)
            result["deployments"].append({
                "namespace": d.metadata.namespace,
                "name": d.metadata.name,
                "desired": spec_replicas,
                "ready": ready,
                "available": (d.status.available_replicas or 0),
                "settled": (d.status.observed_generation is not None
                            and d.status.observed_generation >= (d.metadata.generation or 0)
                            and unavailable is not None
                            and unavailable.last_transition_time is not None
                            and _minutes_since(unavailable.last_transition_time, datetime.now(timezone.utc))
                            > POD_STARTUP_GRACE_MINUTES),
            })
    except Exception as e:
        result["errors"].append(f"deployments: {_collection_failure(e)}")

    # KEDA owns activation from zero; an HPA alone cannot establish its health.
    for info in result["hpas"]:
        hpa = collected_hpas[(info["namespace"], info["name"])]
        owner = next((o for o in (getattr(hpa.metadata, "owner_references", None) or [])
                      if o.controller and o.kind == "ScaledObject"
                      and o.api_version == "keda.sh/v1alpha1"), None)
        if owner is None:
            continue
        try:
            scaled_object = custom_objects().get_namespaced_custom_object(
                "keda.sh", "v1alpha1", info["namespace"], "scaledobjects", owner.name
            )
            target = hpa.spec.scale_target_ref
            info["keda"] = _keda_hpa_context(
                hpa, scaled_object, collected_deployments.get((info["namespace"], target.name))
            )
        except Exception as e:
            result["errors"].append(f"KEDA {info['namespace']}/{owner.name}: {_collection_failure(e)}")

    # --- Node utilisation (metrics-server) ---
    # Wrapped like every other block so a metrics-server outage degrades into a
    # COLLECTION ERRORS line rather than failing the whole scheduled check.
    try:
        node_metrics = custom_objects().list_cluster_custom_object(
            "metrics.k8s.io", "v1beta1", "nodes"
        )
        for n in node_metrics.get("items", []):
            usage = n.get("usage", {})
            result["node_metrics"].append({
                "name": n["metadata"]["name"],
                "cpu": usage.get("cpu", "?"),
                "memory": usage.get("memory", "?"),
            })
    except Exception as e:
        result["errors"].append(f"node metrics: {_collection_failure(e)}")

    # --- Pod utilisation (metrics-server) ---
    try:
        pod_metrics = custom_objects().list_cluster_custom_object(
            "metrics.k8s.io", "v1beta1", "pods"
        )
        for p in pod_metrics.get("items", []):
            containers = p.get("containers", [])
            # Same unit handling as tools.kubernetes_read.kubectl_top_pods: the
            # metrics API reports CPU in nanocores ("123n") and memory in KiB
            # ("456Ki"). Entries in other units are skipped rather than guessed at.
            total_cpu_n = sum(
                int(c["usage"]["cpu"].rstrip("n")) for c in containers
                if c.get("usage", {}).get("cpu", "").endswith("n")
            )
            total_mem_ki = sum(
                int(c["usage"]["memory"].rstrip("Ki")) for c in containers
                if c.get("usage", {}).get("memory", "").endswith("Ki")
            )
            key = f"{p['metadata']['namespace']}/{p['metadata']['name']}"
            result["pod_metrics"][key] = {
                "cpu_n": total_cpu_n,
                "memory_ki": total_mem_ki,
            }
    except Exception as e:
        result["errors"].append(f"pod metrics: {_collection_failure(e)}")

    # PV sources determine whether kubelet stats describe a shared local disk.
    volume_sources = {}
    try:
        for pv in core_v1().list_persistent_volume().items:
            ref = pv.spec.claim_ref
            if ref and ref.namespace and ref.name:
                backing = pv.spec.local or pv.spec.host_path
                volume_sources[f"{ref.namespace}/{ref.name}"] = {
                    "shared": bool(backing), "path": getattr(backing, "path", "") or "",
                    "pv": pv.metadata.name,
                    "nodes": [value for term in (getattr(getattr(getattr(pv.spec, "node_affinity", None), "required", None), "node_selector_terms", None) or [])
                              for expression in (term.match_expressions or [])
                              if expression.key == "kubernetes.io/hostname" and expression.operator == "In"
                              for value in (expression.values or [])],
                }
    except Exception as e:
        result["errors"].append(f"volume sources: {_collection_failure(e)}")

    # Collect node disks even when PV metadata is unavailable. Unknown claims
    # must not become misleading PVC consumption warnings.
    for node in result["nodes"]:
        node_name = node["name"]
        try:
            resp = core_v1().connect_get_node_proxy_with_path(
                node_name, "stats/summary", _preload_content=False
            )
            mounts = _collect_filesystem_mounts(node.get("internal_ip", ""))
            _collect_storage_usage(result, json.loads(resp.data), node_name, volume_sources, mounts)
        except Exception as e:
            result["errors"].append(f"pvc usage ({node_name}): {_collection_failure(e)}")

    for node in result["nodes"]:
        if node["name"] not in result["node_disk_usage"]:
            result["errors"].append(f"pvc usage ({node['name']}): node filesystem statistics unavailable")
    from health_evidence import collection_coverage
    result["coverage"] = [item.model_dump() for item in collection_coverage(result)]
    return result


# Only volumes at or above this fill level are listed in the snapshot, so a
# cluster with many healthy PVCs does not crowd out the rest of the report.
PVC_USAGE_ALERT_PERCENT = int(os.getenv("PVC_USAGE_ALERT_PERCENT", "70"))


def _fmt_bytes(n) -> str:
    """Render a byte count in the largest sensible binary unit."""
    if n is None:
        return "?"
    for unit, size in (("Ti", 1024 ** 4), ("Gi", 1024 ** 3), ("Mi", 1024 ** 2)):
        if n >= size:
            return f"{n / size:.1f}{unit}"
    return f"{n}B"


def _cpu_millicores(value: str):
    """Normalise a Kubernetes CPU quantity to millicores. None if unrecognised.

    The metrics API reports nanocores ("244354044n") while node allocatable uses
    millicores ("15890m") or bare cores ("16"), so the two cannot be compared
    without converting. Unknown suffixes return None rather than a guess.
    """
    v = (value or "").strip()
    if not v:
        return None
    try:
        if v.endswith("n"):
            return int(v[:-1]) / 1_000_000
        if v.endswith("u"):
            return int(v[:-1]) / 1_000
        if v.endswith("m"):
            return float(v[:-1])
        return float(v) * 1000
    except (ValueError, TypeError):
        return None


_MEM_UNITS = {"Ki": 1, "Mi": 1024, "Gi": 1024 ** 2, "Ti": 1024 ** 3}


def _memory_ki(value: str):
    """Normalise a Kubernetes memory quantity to KiB. None if unrecognised."""
    v = (value or "").strip()
    if not v:
        return None
    try:
        for suffix, factor in _MEM_UNITS.items():
            if v.endswith(suffix):
                return int(v[: -len(suffix)]) * factor
        return int(v) / 1024  # bare bytes
    except (ValueError, TypeError):
        return None


def _fmt_mem_ki(ki) -> str:
    """Render KiB as the largest sensible binary unit."""
    if ki is None:
        return "?"
    if ki >= 1024 ** 2:
        return f"{ki / 1024 ** 2:.1f}Gi"
    if ki >= 1024:
        return f"{ki / 1024:.0f}Mi"
    return f"{ki:.0f}Ki"


def _fmt_utilization(used, total, render) -> str:
    """Render 'used/total (n%)', degrading to 'used' when total is unknown."""
    if used is None:
        return "?"
    if not total:
        return render(used)
    return f"{render(used)}/{render(total)} ({used / total * 100:.0f}%)"


def _metric_value(entry, current: bool):
    """Pull (name, rendered value) out of one HPA v2 metric spec or status entry.

    HPA metrics come in resource / containerResource / pods / object / external
    shapes, each nesting its value under a different attribute. Returns None
    instead of raising when a shape is unrecognised, so an exotic custom metric
    cannot break the whole snapshot.
    """
    try:
        mtype = (getattr(entry, "type", "") or "").lower()
        block = getattr(entry, mtype, None)
        if block is None:
            return None

        if mtype in ("resource", "containerresource"):
            name = getattr(block, "name", "") or mtype
        else:
            name = getattr(getattr(block, "metric", None), "name", "") or mtype

        side = getattr(block, "current" if current else "target", None)
        if side is None:
            return None

        util = getattr(side, "average_utilization", None)
        if util is not None:
            return str(name), f"{util}%"
        avg = getattr(side, "average_value", None)
        if avg is not None:
            return str(name), str(avg)
        val = getattr(side, "value", None)
        if val is not None:
            return str(name), str(val)
        return None
    except Exception:
        return None


def _format_hpa_metrics(h: dict) -> str:
    """Render ' (cpu 12%/target 80%)' for an HPA line, or '' when unavailable."""
    current, target = {}, {}
    for entry in h.get("current_metrics") or []:
        got = _metric_value(entry, current=True)
        if got:
            current[got[0]] = got[1]
    for entry in h.get("target_metrics") or []:
        got = _metric_value(entry, current=False)
        if got:
            target[got[0]] = got[1]

    if not current and not target:
        return ""

    parts = []
    for name in list(target) + [n for n in current if n not in target]:
        cur = current.get(name, "?")
        tgt = target.get(name)
        parts.append(f"{name} {cur}/target {tgt}" if tgt else f"{name} {cur}")
    return f" ({', '.join(parts)})" if parts else ""


def _format_snapshot(data: dict) -> str:
    """Convert the raw cluster data dict into a compact text snapshot for the LLM."""
    lines = []

    # Nodes
    lines.append("=== NODES ===")
    for n in data["nodes"]:
        lines.append(f"  {n['name']}  {n['status']}  {n['version']}")

    # Deployments
    lines.append("\n=== DEPLOYMENTS ===")
    for d in data["deployments"]:
        flag = " ⚠" if d["ready"] < d["desired"] else ""
        lines.append(
            f"  {d['namespace']}/{d['name']}  desired={d['desired']} ready={d['ready']}{flag}"
        )

    # Unhealthy pods
    pod_metrics = data.get("pod_metrics") or {}

    def _pod_usage(namespace: str, name: str) -> str:
        """Render ' cpu=12m mem=48Mi' for a pod, or '' when metrics are absent."""
        m = pod_metrics.get(f"{namespace}/{name}")
        if not m:
            return ""
        return f"  cpu={m['cpu_n'] / 1_000_000:.0f}m mem={_fmt_mem_ki(m['memory_ki'])}"

    if data["unhealthy_pods"]:
        lines.append("\n=== UNHEALTHY PODS ===")
        for p in data["unhealthy_pods"]:
            cause = ""
            if p.get("last_termination") and p.get("last_termination_min_ago") is not None:
                cause = (f"  last={p['last_termination']}"
                         f"(exit {p.get('last_exit_code')}) {p['last_termination_min_ago']}m ago")
            lines.append(
                f"  {p['namespace']}/{p['name']}  {p['status']}  restarts={p['restarts']}  age={p['age']}"
                f"{cause}{_pod_usage(p['namespace'], p['name'])}"
            )
    else:
        total = len(data["pods"])
        lines.append(f"\n=== PODS === all {total} pods healthy")

    recovered = [p for p in data["pods"]
                 if p.get("status") == "Running" and p.get("ready") is True
                 and isinstance(p.get("last_termination_min_ago"), (int, float))
                 and 0 <= p["last_termination_min_ago"] <= POD_FAILURE_RECENCY_MINUTES
                 and (p.get("last_termination") in FAILURE_TERMINATION_REASONS
                      or (p.get("last_termination") != "Completed" and (p.get("last_exit_code") or 0) != 0))]
    if recovered:
        lines.append("\n=== Recovered Container Terminations (History) ===")
        lines.append("  These pods are Running and Ready. Prior terminations are not active faults.")
        for pod in sorted(recovered, key=lambda p: (p["namespace"], p["name"]))[:10]:
            records = pod.get("last_termination_records") or [{
                "container": pod.get("last_termination_container"),
                "finished_at": pod.get("last_termination_finished_at"),
                "reason": pod.get("last_termination"),
            }]
            for record in records[:4]:
                lines.append(f"  {pod['namespace']}/{pod['name']} container={record.get('container') or '?'} "
                             f"finishedAt={record.get('finished_at') or 'unavailable'} "
                             f"reason={record.get('reason') or 'unavailable'} now=Running/Ready")


    # Keep lifetime restart counts and old failures outside model context.
    # The bounded history above preserves recent source timestamps and readiness.

    # Busiest pods. Capped at 10 so a large cluster cannot inflate the prompt,
    # and so a hot-but-healthy pod is still visible to the analysis step.
    if pod_metrics:
        top = sorted(pod_metrics.items(), key=lambda kv: kv[1]["cpu_n"], reverse=True)[:10]
        lines.append(f"\n=== TOP PODS BY CPU (top {len(top)} of {len(pod_metrics)}) ===")
        for key, m in top:
            lines.append(
                f"  {key}  cpu={m['cpu_n'] / 1_000_000:.0f}m  mem={_fmt_mem_ki(m['memory_ki'])}"
            )

    # Node utilisation, joined to allocatable capacity so the numbers are
    # answerable rather than raw counters.
    if data.get("node_metrics"):
        capacity = {n["name"]: n for n in data.get("nodes", [])}
        lines.append("\n=== NODE UTILIZATION ===")
        for m in data["node_metrics"]:
            node = capacity.get(m["name"], {})
            cpu = _fmt_utilization(
                _cpu_millicores(m.get("cpu")),
                _cpu_millicores(node.get("cpu_allocatable")),
                lambda v: f"{v:.0f}m",
            )
            mem = _fmt_utilization(
                _memory_ki(m.get("memory")),
                _memory_ki(node.get("memory_allocatable")),
                _fmt_mem_ki,
            )
            lines.append(f"  {m['name']}  cpu={cpu}  memory={mem}")

    disks = data.get("node_disk_usage") or {}
    if disks:
        lines.append("\n=== Node Filesystem Usage ===")
        for node, v in sorted(disks.items(), key=lambda item: item[1]["percent"], reverse=True):
            claims = ", ".join(v["local_claims"]) or "none observed"
            lines.append(
                f"  {node}  {_fmt_bytes(v['used_bytes'])}/{_fmt_bytes(v['capacity_bytes'])}"
                f"  {v['percent']}%  local claims={claims}"
            )
        lines.append("  Shared node disk usage is not PVC data size. "
                     "PVC expansion does not enlarge this filesystem.")
    local_disks = data.get("local_filesystem_usage") or {}
    if local_disks:
        lines.append("\n=== Local Volume Backing Filesystems ===")
        for key, v in local_disks.items():
            lines.append(
                f"  node={v['node']} claim={key}"
                f"  {_fmt_bytes(v['used_bytes'])}/{_fmt_bytes(v['capacity_bytes'])}"
                f"  {v['percent']}% (shared filesystem, not PVC data size)"
            )

    # PVC utilisation. Only the filling ones, plus a count of the rest, so the
    # model sees the risk without the snapshot growing with every healthy volume.
    pvc_usage = data.get("pvc_usage") or {}
    if pvc_usage:
        hot = sorted(
            ((k, v) for k, v in pvc_usage.items() if v["percent"] >= PVC_USAGE_ALERT_PERCENT),
            key=lambda kv: kv[1]["percent"], reverse=True,
        )
        if hot:
            lines.append(
                f"\n=== PVC UTILIZATION (>={PVC_USAGE_ALERT_PERCENT}%, "
                f"{len(hot)} of {len(pvc_usage)} volumes) ==="
            )
            for key, v in hot:
                lines.append(
                    f"  {key}  {_fmt_bytes(v['used_bytes'])}/{_fmt_bytes(v['capacity_bytes'])}"
                    f"  {v['percent']}%"
                )
        else:
            lines.append(
                f"\n=== PVC UTILIZATION === all {len(pvc_usage)} volumes below "
                f"{PVC_USAGE_ALERT_PERCENT}%"
            )

    # HPAs
    if data["hpas"]:
        lines.append("\n=== HPAs ===")
        for h in data["hpas"]:
            fixed = h.get("min") is not None and h["min"] == h["max"]
            at_max = " Fixed Replicas" if fixed else (
                " ⚠ AT MAX" if h["current"] == h["max"] else ""
            )
            conditions = ", ".join(
                f"{c['type']}={c['status']}/{c.get('reason') or '?'}"
                for c in h.get("conditions") or []
            )
            keda = h.get("keda")
            activation = ""
            if keda:
                state = "KEDA Idle at Zero" if keda["idle"] else "KEDA Activation Context"
                keda_conditions = ",".join(
                    f"{c.get('type')}={c.get('status')}/{c.get('reason')}"
                    for c in keda["conditions"]
                )
                activation = (f" {state} minReplicaCount={keda['min']}"
                              f" conditions={keda_conditions} paused={keda['paused']}"
                              f" health={keda['health']}")
            lines.append(
                f"  {h['namespace']}/{h['name']}  {h['current']}/{h['max']}{at_max}"
                f" min={h.get('min', '?')} max={h['max']} desired={h['desired']}"
                f"{_format_hpa_metrics(h)}"
                f"{(' ' + conditions) if conditions else ''}{activation}"
            )

    # Recent warning events
    if data["events"]:
        lines.append(
            f"\n=== WARNING EVENTS (last {EVENT_MAX_AGE_MINUTES}m) ==="
        )
        for e in data["events"][:10]:
            when = f"{e['age_min']}m ago" if e.get("age_min") is not None else "age unknown"
            count = e.get("count")
            occurrences = f"count={count}" if count is not None else "count unknown"
            pod_state = (f", pod={e['pod_status']} ready={e['pod_ready']}"
                         if "pod_status" in e else "")
            lines.append(
                f"  [{e['namespace']}] {e['object']}: {e['reason']} "
                f"({when}, {occurrences}{pod_state}): {e['message'][:110]}"
            )

    # Collection errors
    if data["errors"]:
        lines.append("\n=== COLLECTION ERRORS ===")
        for err in data["errors"]:
            lines.append(f"  {err}")

    return "\n".join(lines)


_SEVERITY_SYNONYMS = {
    "none": "info", "informational": "info", "low": "info", "minor": "info",
    "medium": "warning", "moderate": "warning", "warn": "warning",
    "high": "critical", "severe": "critical", "fatal": "critical",
    "error": "critical", "urgent": "critical",
}


def _coerce_severity(value, allowed: tuple, default: str) -> str:
    """Map a model-supplied severity onto the allowed vocabulary."""
    v = str(value or "").strip().lower()
    if v in allowed:
        return v
    v = _SEVERITY_SYNONYMS.get(v, v)
    return v if v in allowed else default


def _repair_health_report(payload):
    """Salvage a HealthReport whose enums drifted. Returns None if unsalvageable.

    Without this, one out-of-vocabulary severity discards an entire hourly
    report and the operator is told to "review the cluster manually" while the
    findings the model actually produced are thrown away. Individual bad
    findings are dropped; the rest of the report survives.
    """
    from schemas import Finding, HealthReport

    if not isinstance(payload, dict):
        return None

    data = dict(payload)
    raw_findings = data.get("findings") or []
    actions = data.get("recommended_actions") or []
    if not isinstance(raw_findings, list) or not isinstance(actions, list):
        return None
    findings = []
    for raw in raw_findings:
        if not isinstance(raw, dict):
            continue
        f = dict(raw)
        f["severity"] = _coerce_severity(f.get("severity"), ("critical", "warning", "info"), "info")
        try:
            findings.append(Finding.model_validate(f))
        except Exception:
            continue  # drop only this finding
    if raw_findings and not findings:
        return None
    data["findings"] = findings

    overall = _coerce_severity(
        data.get("overall_severity"), ("critical", "warning", "info", "ok"), ""
    )
    if not overall:
        seen = {f.severity for f in findings}
        overall = (
            "critical" if "critical" in seen
            else "warning" if "warning" in seen
            else "info" if seen else "ok"
        )
    data["overall_severity"] = overall
    data["summary"] = str(data.get("summary") or "").strip() or "Health check completed."

    data["recommended_actions"] = [str(a) for a in actions if isinstance(a, (str, int, float))]

    try:
        return HealthReport.model_validate(data)
    except Exception:
        return None


def _health_prompt(snapshot: str) -> tuple[str, str]:
    """Build the provider-neutral prompt for a bounded health analysis."""
    system = (
        "You are a concise SRE assistant. You receive a Kubernetes cluster snapshot "
        "and produce a structured health report. Focus on actionable issues and name "
        "specific resources. Skip healthy resources. Lifetime restart counts alone "
        "are not findings; do not report recovered historical restarts. "
        "A Running pod whose containers are Ready has recovered even when its prior "
        "termination was Error, OOMKilled, or Unknown within the last four hours. "
        "Recovered Container Terminations are history, not active faults. "
        "Warning events are historical observations, not proof of a current fault. "
        "Use their counts, ages, and current pod state to distinguish recurrence "
        "from isolated warnings. Do not infer resource exhaustion or a storage "
        "outage from a probe timeout alone. "
        "Node and local volume filesystem statistics describe shared disk usage, "
        "not the data size of a named PVC or application. Report disk pressure "
        "against the node; do not recommend PVC expansion for local directory volumes. "
        "Do not flag an HPA CPU reading above its target by itself: that is "
        "normal while a healthy deployment is scaling. Report an HPA warning only "
        "when its deployment remains unavailable after its target has settled, scaling or metric collection "
        "fails, or other evidence shows workload harm. Equal min/max bounds mean fixed "
        "replicas; do not warn about that configuration or replica equality alone. "
        "ScalingLimited=True/TooFewReplicas means the minimum prevents scaling down, "
        "not that demand exceeds the maximum. TooManyReplicas indicates the maximum "
        "limits scaling up. Being scaling-limited at its maximum may be intentional, including "
        "during scheduled load tests. Do not flag replica equality or TooManyReplicas alone "
        "without independent evidence of workload harm. Fixed replicas still require findings for sustained demand "
        "above target with workload harm, unavailable workloads, scaling or metric failures, or AbleToScale=False. "
        "KEDA Idle at Zero means ownership, zero-replica target state and a ready, inactive "
        "activation controller were verified. For that state, ScalingActive=False/ScalingDisabled "
        "and absent HPA metrics are expected while KEDA waits for demand, even if HPA min=1. "
        "Do not warn or recommend removing autoscaling or waking the workload for these alone. "
        "Without verified idle context, investigate rather than assume healthy activation. "
        "Check whether paused activation is intentional before treating it as a fault. "
        "Keep failed metrics, unready or failing scalers, fallback, demand without "
        "activation and unrelated workload faults actionable. Set "
        "overall_severity to the highest severity among your findings, or "
        "'ok' if the cluster is healthy."
    )
    user = (
        "Cluster snapshot collected at "
        f"{datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')}:\n\n{snapshot}"
    )
    return system, user


def _degraded_health_report(summary: str):
    from schemas import HealthReport

    return HealthReport(
        overall_severity="unknown",
        analysis_valid=False,
        summary=summary,
        findings=[],
        recommended_actions=[],
    )


@traceable(name="scheduled-health-check", run_type="llm")
def _analyse_snapshot(snapshot: str) -> "HealthReport":
    """Validate and repair either provider's bounded health analysis."""
    from schemas import HealthReport

    system, user = _health_prompt(snapshot)
    try:
        payload = request_health_report(HealthReport.model_json_schema(), system, user)
    except Exception as e:
        log.error(
            "Health analysis request failed (model=%s, error=%s)",
            SUBAGENT_MODEL_ID, type(e).__name__,
        )
        hint = " (analysis hit the output token limit)" if isinstance(e, HealthReportTokenLimitError) else ""
        return _degraded_health_report(
            f"Health analysis did not return a structured result{hint}; review the cluster manually."
        )

    if not isinstance(payload, dict) or not {"overall_severity", "findings"}.intersection(payload):
        return _degraded_health_report(
            "Health analysis did not return a structured result; review the cluster manually."
        )

    try:
        return HealthReport.model_validate(payload)
    except ValueError:
        repaired = _repair_health_report(payload)
        if repaired is not None:
            log.warning(
                "Repaired malformed HealthReport (model=%s, severity=%s, findings=%d)",
                SUBAGENT_MODEL_ID, repaired.overall_severity, len(repaired.findings),
            )
            return repaired

        return _degraded_health_report(
            "Health analysis returned a malformed result; review the cluster manually."
        )


def run_structured_health_check() -> tuple["HealthReport", dict]:
    """Run the bounded, deterministic health check and return (report, raw_data).

    This is the canonical health-check implementation shared by the scheduler
    and the interactive Slack path: zero-token data collection via the
    kubernetes client, then a *single* structured-output model call. It performs a
    fixed number of steps and therefore can never hit the agent's recursion
    limit — unlike routing a "health check" request through the full Deep
    Agents orchestrator.
    """
    data = _collect_cluster_data()
    snapshot = _format_snapshot(data)
    report = _analyse_snapshot(snapshot)
    from health_evidence import reconcile_report
    return reconcile_report(report, data), data


def annotate_with_history(report, db):
    """Diff a report against stored state WITHOUT advancing that state.

    Used by the interactive Slack path so an on-demand check can still say
    "ongoing 6h, seen 12 times" — while leaving ``times_seen`` to mean
    "consecutive *scheduled* checks". If ad-hoc requests advanced the counters,
    a chatty channel would inflate them and the digest cadence would drift.
    """
    from monitor_state import diff_report

    return diff_report(report, db.load_tracked_findings())


def _monitor_status_signature(report) -> tuple:
    """Compare validity and missing coverage, excluding changing error text."""
    if isinstance(report, dict):
        valid = report.get("analysis_valid", True)
        coverage = report.get("coverage", [])
    else:
        valid = report.analysis_valid
        coverage = report.coverage
    incomplete = []
    for item in coverage:
        area = item.get("area") if isinstance(item, dict) else item.area
        status = item.get("status") if isinstance(item, dict) else item.status
        if status != "complete":
            incomplete.append((area, status))
    return bool(valid), tuple(sorted(incomplete))


def _monitor_status_changed(report, db) -> bool:
    reader = getattr(db, "recent_monitor_checks", None)
    if reader is None:
        return False
    previous = reader(limit=1)
    current = _monitor_status_signature(report)
    if not previous:
        return current != (True, ())
    row = previous[0]
    baseline = row.get("report") or {
        "analysis_valid": row.get("analysis_valid", True), "coverage": row.get("coverage", []),
    }
    return current != _monitor_status_signature(baseline)


# ---------------------------------------------------------------------------
# Scheduler
# ---------------------------------------------------------------------------

class MonitoringScheduler:
    def __init__(self, agent, notifier, interval_minutes: int = 30, db=None, delivery=None, database_url=""):
        # agent is kept for API compatibility but is NOT used for scheduled checks
        self._agent = agent
        self._notifier = notifier
        self._interval = interval_minutes * 60
        self._task: asyncio.Task | None = None
        self._running = False
        self._stopping = False
        self._stop_task: asyncio.Task | None = None
        self._inflight_checks: set[asyncio.Future] = set()
        if db is None:
            from persistence import NullDatabase

            db = NullDatabase()
        self._db = db
        self._delivery = delivery
        self._check_lock = threading.Lock()
        self._database_url = database_url
        self._next_delay = self._interval

    async def start(self):
        if self._stop_task is not None:
            await asyncio.shield(self._stop_task)
            self._stop_task = None
        if self._task and not self._task.done():
            return
        self._stopping = False
        self._running = True
        self._task = asyncio.create_task(self._loop())
        log.info("Monitoring scheduler started (interval=%dm)", self._interval // 60)

    async def stop(self):
        self._stopping = True
        self._running = False
        if self._stop_task is None:
            self._stop_task = asyncio.create_task(self._finish_stop())
        # Canceling a shutdown caller must not cancel the worker drain or let
        # that caller continue to close resources used by executor threads.
        await asyncio.shield(self._stop_task)

    async def _finish_stop(self):
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        # Canceling an asyncio task does not stop its executor thread. Keep
        # both scheduled and manual checks alive until persistence completes.
        if self._inflight_checks:
            await asyncio.gather(*tuple(self._inflight_checks), return_exceptions=True)

    async def pause_background(self):
        """Drain background ownership while allowing manual standby checks."""
        await self.stop()
        self._stop_task = None
        self._stopping = False

    async def trigger_now(self) -> str:
        """Trigger an immediate health check outside the schedule. Returns session_id."""
        return await self._run_check()

    # ------------------------------------------------------------------
    # Internal
    # ------------------------------------------------------------------

    async def _loop(self):
        # Stagger the first run by 30s to let the pod fully start
        await asyncio.sleep(30)
        while self._running:
            self._next_delay = self._interval
            try:
                await self._run_check(scheduled=True)
            except Exception:
                log.exception("Scheduled health check failed")
            await asyncio.sleep(max(1, self._next_delay))

    async def _run_check(self, scheduled=False) -> str:
        if self._stopping:
            raise RuntimeError("Monitoring scheduler is stopping")
        session_id = f"sched-{uuid.uuid4().hex[:8]}"
        log.info("Starting scheduled health check (session=%s)", session_id)

        loop = asyncio.get_running_loop()
        check = (loop.run_in_executor(None, self._do_coordinated_check, session_id, scheduled)
                 if self._database_url else loop.run_in_executor(None, self._do_check, session_id))
        self._inflight_checks.add(check)
        check.add_done_callback(self._inflight_checks.discard)
        await asyncio.shield(check)
        return session_id

    @contextmanager
    def observation_lock(self):
        """Use the same lock order for every incident-state observer."""
        with self._check_lock:
            if self._database_url:
                from worker_leadership import check_ownership
                with check_ownership(self._database_url) as conn:
                    yield conn
            else:
                yield None

    def _do_coordinated_check(self, session_id, scheduled):
        from worker_leadership import reserve_cadence, cadence_delay

        with self.observation_lock() as conn:
            if scheduled and self._stopping:
                return
            if scheduled and not reserve_cadence(conn, self._interval):
                self._next_delay = cadence_delay(conn)
                return
            self._do_check_locked(session_id)

    def _do_check(self, session_id: str):
        """Serialize manual and scheduled checks before observing incident state."""
        with self.observation_lock():
            self._do_check_locked(session_id)

    def _do_check_locked(self, session_id: str):
        try:
            report, data = run_structured_health_check()
            now = datetime.now(timezone.utc)

            # Reserve a check number before atomically saving observations and
            # any pending notification.
            # A connection can still be closed by PostgreSQL after the pool
            # validates it at checkout. This is the first persistence action
            # after the model call, so retry it once rather than losing an
            # otherwise-complete scheduled check to a transient disconnect.
            try:
                check_no = self._db.next_check_number()
            except OperationalError:
                log.warning(
                    "Postgres connection closed while advancing scheduled check state; retrying once "
                    "(session=%s)",
                    session_id,
                )
                check_no = self._db.next_check_number()
            stored = self._db.load_tracked_findings()
            data["known_filesystem_aliases"] = getattr(self._db, "load_finding_aliases", lambda: {})()
            from health_evidence import reconcile_report
            report = reconcile_report(report, data, stored)
            diff = diff_report(report, stored, now)

            log.info(
                "Health check complete (session=%s, check=%d, severity=%s, %s, "
                "unhealthy_pods=%d, recovered_startup_events=%d, "
                "recovered_runtime_probe_events=%d)",
                session_id, check_no, report.overall_severity, diff.summary_line(),
                len(data.get("unhealthy_pods", [])),
                len(data.get("recovered_startup_events", [])),
                len(data.get("recovered_runtime_probe_events", [])),
            )

            # A digest fires every N checks so a quiet channel still proves the
            # bot is alive even when nothing has changed.
            digest_due = (
                MONITOR_DIGEST_EVERY_N_CHECKS > 0
                and check_no > 0
                and check_no % MONITOR_DIGEST_EVERY_N_CHECKS == 0
            )
            # Without a database there is no history to diff against, so fall
            # back to the old always-post behaviour rather than going silent.
            status_changed = _monitor_status_changed(report, self._db)
            notify = (
                status_changed
                or not self._db.available
                or diff.should_notify(MONITOR_NOTIFY_ON_RESOLVED)
                or digest_due
            )

            notification = None
            if notify and self._notifier.enabled:
                notification = {
                    "report": report.model_dump(mode="json"),
                    "diff": serialize_diff(diff) if self._db.available else None,
                    "source": "scheduled status" if status_changed else "scheduled digest" if digest_due and not diff.should_notify(
                        MONITOR_NOTIFY_ON_RESOLVED
                    ) else "scheduled",
                    "recovered_probe_events": data.get("recovered_runtime_probe_events", []),
                }
            self._db.record_monitor_check(session_id, check_no, report, data, diff, now, notification)
            if self._delivery is not None:
                self._delivery.drain_once()
            elif notification is not None:
                # NullDatabase has no durable outbox, so deliver best effort.
                if not self._db.available:
                    self._notifier.send_structured_report(
                        report, source=notification["source"], diff=None,
                        recovered_probe_events=notification["recovered_probe_events"],
                    )
                else:
                    log.warning("Queued monitor notification awaits the delivery worker")
        except Exception as e:
            log.exception("Scheduled health check failed (session=%s)", session_id)
            if self._notifier.enabled:
                self._notifier.send_alert(
                    "critical",
                    "SRE Bot: Scheduled Check Failed",
                    f"The autonomous health check failed ({type(e).__name__}). Check the service logs.",
                )
