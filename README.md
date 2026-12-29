# SRE Bot

An autonomous Kubernetes SRE agent. It monitors cluster health, diagnoses issues, and applies fixes with human approval for cluster writes.

## Features

- **Autonomous Health Audits**: pods, scaling, resources, logs, security, reliability, config hygiene, and batch jobs analyzed in parallel by specialized subagents
- **Human-in-the-Loop (HITL)**: every write operation (restart, scale, patch, delete) pauses for explicit approval. Approving or rejecting in Slack confirms the decision inline (who decided, and the outcome) and removes the buttons, so an action can't be double-triggered
- **Slack Integration**: alerts, health reports, and HITL approve/reject buttons via Socket Mode (no public ingress needed). Mention the bot in a channel and it replies in-thread
- **Fast Interactive Health Checks**: a top-level health-check mention uses direct cluster reads and one structured model call. Thread replies use the conversation agent with preceding thread context
- **Custom Resource Support**: the change-executor can create, update, and delete CRD instances, so it can remove an operator's top-level custom resource (e.g. an `lgps.apps.langchain.ai`) instead of fighting the operator's reconciliation loop
- **Anthropic and OpenAI Support**: select the provider with `LLM_PROVIDER`; each provider supports independent main and lower-cost worker model overrides
- **Model Gateway Support**: route provider calls through a compatible gateway with `ANTHROPIC_BASE_URL` or `OPENAI_BASE_URL`; unset, calls go directly to the selected provider
- **Scheduled Monitoring**: periodic cluster health checks on a configurable interval. The scheduler collects cluster state directly via the Kubernetes client (no LLM tokens), then makes a single structured-output call to summarize findings
- **Structured Findings**: health analysis returns a typed `HealthReport` (see `schemas.py`) rather than free text, so Slack rendering reads typed fields instead of parsing markdown
- **Two Interfaces**: CLI for interactive use, FastAPI + web UI for in-cluster deployment
- **LangSmith Tracing**: full observability of every agent run, with an eval dataset and online evaluators

## Example Output

Slack health report showing a cluster audit with critical and warning findings:

![Slack health report](docs/slack-health-report.png)

![Slack health report 2](docs/slack_health_2.png)

HITL approval in Slack: after you approve or reject, the decision is confirmed inline (with who decided) and the buttons are removed so the action can't be re-triggered:

![Slack HITL approval confirmation](docs/confirmation.png)

## Architecture

```text
main.py / api.py
    └── SRE orchestrator (agent.py)
            ├── pod-inspector        (read-only): pod health, crashes, logs
            ├── scaling-analyzer     (read-only): HPA, replicas, node capacity
            ├── performance-analyzer (read-only): CPU/memory right-sizing
            ├── log-analyzer         (read-only): error detection in logs
            ├── security-auditor     (read-only): RBAC, privileged pods, NetworkPolicies, image tags
            ├── reliability-auditor  (read-only): PDBs, probes, endpoints, single-replica SPOFs
            ├── job-inspector        (read-only): Jobs, CronJobs, failures, missed schedules
            ├── config-auditor       (read-only): resource limits, PV hygiene, selector mismatches
            └── change-executor      (write ops: all require HITL approval)
```

The main agent only has read tools. All writes are delegated to `change-executor`, which is configured to interrupt before every write tool call.

## Quick Start

### Prerequisites

- Python 3.14.11 or later in the 3.14 series
- `kubectl` configured and pointing at your cluster (for local dev)
- Anthropic or OpenAI API key
- LangSmith API key (for tracing)
- Slack app with Bot and App-level tokens (optional, for Slack notifications)

### Local Development

```bash
pip install -r requirements.txt
cp .env.example .env
# Fill in your keys in .env

python main.py        # CLI mode
python api.py         # API + web UI at http://localhost:8080
```

### Environment Variables

| Variable | Required | Description |
| -------- | -------- | ----------- |
| `LLM_PROVIDER` | No | `anthropic` (default) or `openai` |
| `ANTHROPIC_API_KEY` | For Anthropic | Claude API key. When routing through a gateway, set this to your gateway key |
| `ANTHROPIC_MODEL` | No | Main Anthropic model (default: `claude-sonnet-4-6`) |
| `ANTHROPIC_SUBAGENT_MODEL` | No | Read-only and health-analysis Anthropic model (default: `claude-haiku-4-5-20251001`) |
| `ANTHROPIC_BASE_URL` | No | Route Anthropic calls through a model gateway; unset = call Anthropic directly |
| `OPENAI_API_KEY` | For OpenAI | OpenAI API key; required when `LLM_PROVIDER=openai` |
| `OPENAI_MODEL` | No | Main OpenAI model (default: `gpt-5.6-sol`) |
| `OPENAI_SUBAGENT_MODEL` | No | Read-only and health-analysis OpenAI model (default: `gpt-5.6-luna`) |
| `OPENAI_BASE_URL` | No | Route OpenAI calls through a compatible gateway; unset = call OpenAI directly |
| `LANGSMITH_API_KEY` | Yes | LangSmith tracing key |
| `LANGSMITH_TRACING` | Yes | Set to `true` to enable tracing |
| `LANGSMITH_PROJECT` | No | Project name (default: `sre-agent`) |
| `LANGSMITH_WORKSPACE_ID` | No | Route traces to a specific LangSmith workspace |
| `SLACK_BOT_TOKEN` | No | `xoxb-...` bot token |
| `SLACK_APP_TOKEN` | No | `xapp-...` Socket Mode token |
| `SLACK_CHANNEL` | No | Channel for alerts (default: `#sre-alerts`) |
| `MONITOR_INTERVAL_MINUTES` | No | Health check frequency (default: `30`) |
| `MONITORING_ENABLED` | No | Set to `false` to stop scheduled checks and crash watching (default: `true`) |
| `CRASH_WATCH_ENABLED` | No | Continuous crash alerts alongside scheduled checks (default: `true`) |
| `MONITOR_DIGEST_EVERY_N_CHECKS` | No | Post a report every N checks even when nothing changed; `0` disables (default: `12`) |
| `MONITOR_NOTIFY_ON_RESOLVED` | No | Announce findings that cleared (default: `true`) |
| `MONITOR_ACK_HOURS` | No | How long the Slack **Ack** button mutes a finding (default: `24`) |
| `PVC_USAGE_ALERT_PERCENT` | No | Disk warning entry threshold and individual PVC snapshot threshold (default: `70`) |
| `DISK_USAGE_CLEAR_PERCENT` | No | Disk findings clear below this percentage (default: `65`) |
| `DISK_USAGE_CRITICAL_PERCENT` | No | Disk critical entry threshold (default: `90`) |
| `DISK_USAGE_CRITICAL_CLEAR_PERCENT` | No | Critical disk findings step down below this percentage (default: `85`) |
| `GITOPS_ALLOWED_REPOSITORIES` | No | Comma-separated trusted GitHub `owner/repo` names; empty disables source reads and proposals |
| `GITOPS_GITHUB_TOKEN` | No | Optional GitHub token for private source reads. Use a fine-grained token restricted to allowlisted repositories with Contents read-only permission; store it in the existing Secret. |
| `GITOPS_REPOSITORY_OWNERSHIP` | No | Optional JSON object mapping repository names to responsible teams; metadata only |
| `DASHBOARD_URL` | No | HTTP(S) dashboard URL used for the Slack startup link. Helm: `config.dashboardUrl`. Unset or invalid URLs leave the word as plain text. |
| `ALERT_TIMEZONE` | No | IANA timezone for report timestamps. Falls back to `TZ`, then the pod local timezone (usually UTC). Invalid values are skipped. |
| `POD_FAILURE_RECENCY_MINUTES` | No | Lookback for failed Pods (default: `240`, or 4 hours). Running, Ready pods treat prior terminations as history; active container faults still alert. |
| `POD_STARTUP_GRACE_MINUTES` | No | Grace before Pending or not-ready counts as a fault (default: `10`) |
| `EVENT_MAX_AGE_MINUTES` | No | Warning events older than this are dropped (default: `60`) |
| `DATABASE_URL` | No | Postgres DSN for sessions, findings, ignores, 30-day check history and Slack delivery retries. Unset = in-memory; persistent features are unavailable |
| `SLACK_APPROVER_IDS` | No | Comma-separated Slack user IDs allowed to approve changes. **Empty means anyone who can see the message may approve** |
| `DEFAULT_NAMESPACES` | No | Comma-separated namespaces to watch (default: auto-discover) |
| `PROMETHEUS_URL` | No | Prometheus endpoint for richer metrics |
| `NODE_EXPORTER_URL_TEMPLATE` | No | Node-exporter mount topology URL (`http://{address}:9100/metrics` by default). `{address}` uses the node InternalIP; empty disables it. If unavailable, local filesystems keep separate PV path identities |
| `API_PORT` | No | Port for API server (default: `8080`) |
| `TOOL_OUTPUT_MAX_CHARS` | No | Max characters a single tool result may add to context (default: `12000`) |
| `CORS_ALLOW_ORIGINS` | No | Comma-separated browser origins allowed to call `/api/*`. Empty (default) means none; the bundled UI is same-origin and needs no grant |

### Session Event Streams

`GET /api/sessions/{session_id}/events` supports multiple connections to the same
session. Each receives its own events; disconnecting removes its subscription.
Completed, interrupted, and failed sessions send their current outcome on
reconnect and close the stream. Streams use the existing JSON `type`/`data`
format, so native `EventSource` clients work without a replay cursor.

Each connection buffers up to 32 events. A slow connection drops the oldest
buffered progress when full, retaining the latest outcome. Progress history is
not replayed. After a restart, stored session state restores completion or
approval details; failed sessions return a generic error.

## Deploy to Kubernetes

### Helm (Recommended)

The chart defaults to Anthropic, one replica, cluster-wide read access, tracing
disabled, and writer RBAC disabled. Provide credentials through an externally
managed Secret:

```bash
kubectl create namespace sre-agent
read -s "ANTHROPIC_API_KEY?Anthropic API key: "
echo
kubectl -n sre-agent create secret generic sre-agent-credentials \
  --from-literal=ANTHROPIC_API_KEY="$ANTHROPIC_API_KEY"
unset ANTHROPIC_API_KEY

helm upgrade --install sre-agent ./chart \
  --namespace sre-agent \
  --set image.tag=openai-test \
  --set existingSecret=sre-agent-credentials \
  --wait
```

For OpenAI:

```bash
read -s "OPENAI_API_KEY?OpenAI API key: "
echo
kubectl -n sre-agent create secret generic sre-agent-credentials \
  --from-literal=OPENAI_API_KEY="$OPENAI_API_KEY"
unset OPENAI_API_KEY

helm upgrade --install sre-agent ./chart \
  --namespace sre-agent \
  --set image.tag=openai-test \
  --set config.llmProvider=openai \
  --set existingSecret=sre-agent-credentials \
  --wait
```

See [`chart/README.md`](chart/README.md) and [`chart/values.yaml`](chart/values.yaml)
for provider models, monitoring, Slack, LangSmith, Postgres, Ingress, image
digests, and the explicitly opt-in cluster-wide writer role.

The `openai-test` image is public and is intended only for the initial GitOps
rollout. Version tags are published by `.github/workflows/release.yml` when a
matching Git tag such as `v0.1.0` is pushed; the tag must match both the chart
`version` and `appVersion`.

Every push or merge to `main` runs the release checks and publishes
`ghcr.io/jonfairbanks/sre-agent:sha-<full-commit-sha>` and `:latest`.
Argo CD Image Updater follows `latest`, commits its digest to the workload's
GitOps values, and Argo deploys it automatically. App-only changes need no chart
version bump or manual `cluster-state` edit.

Manual releases from other branches publish only the SHA tag, so test builds
cannot replace the production image. Version tags also leave `latest` unchanged.

### Raw Manifests

The included `deploy.sh` handles build, ECR push, and EKS apply in one step:

```bash
./deploy.sh           # tags as :latest
./deploy.sh v1.2.0    # optional: tag with a version
```

Or manually:

```bash
# 1. Authenticate with ECR (tokens expire every 12 hours)
aws ecr get-login-password --region us-east-1 \
  | docker login --username AWS --password-stdin <account-id>.dkr.ecr.us-east-1.amazonaws.com

# 2. Build and push (--push avoids a separate docker push step)
docker buildx build --platform linux/amd64 \
  -t your-registry/sre-agent:latest --push .
# Update image in k8s/deployment.yaml

# 3. Create the secrets file from the template (never commit the result)
cp k8s/secret.yaml.example k8s/secret.yaml
#   The template uses stringData, so paste plaintext and skip base64 entirely.
#   The selected provider key is required; the rest are marked optional: true in
#   deployment.yaml, so a missing key leaves its env var unset rather than
#   stopping the pod. If you switch to data:, encode with printf, never
#   `echo` without -n (the trailing newline produces a token the API rejects).
printf '%s' 'sk-ant-...' | base64 # ANTHROPIC_API_KEY (when LLM_PROVIDER=anthropic)
printf '%s' 'sk-...'     | base64 # OPENAI_API_KEY (when LLM_PROVIDER=openai)
echo -n "lsv2_..."  | base64   # LANGSMITH_API_KEY
echo -n "xoxb-..."  | base64   # SLACK_BOT_TOKEN
echo -n "xapp-..."  | base64   # SLACK_APP_TOKEN
# Optional: add DATABASE_URL for an externally managed Postgres database.
# URL-encode reserved characters in the DSN password.
# Paste values into k8s/secret.yaml

# 4. Apply the raw manifests
kubectl apply -k k8s/

# 5. Access the UI
kubectl port-forward svc/sre-agent 8080:80 -n sre-agent
# Open http://localhost:8080

# 6. Confirm state is durable (not silently degraded to in-memory)
curl -s localhost:8080/health | jq '{state_backend, durable_state}'
# => {"state_backend": "postgres", "durable_state": true}
```

### RBAC

The included manifests grant:

- **Read** on all resources cluster-wide (`ClusterRole: sre-agent-reader`), plus
  `get` on `nodes/proxy` for kubelet PVC-utilisation summaries
- **Write** (patch/update/delete) on all namespaces cluster-wide (`ClusterRole: sre-agent-writer`)

All write operations are still gated by HITL regardless of RBAC.

## Stopping the Bot

| Mode | How to stop |
| ---- | ----------- |
| CLI (`main.py`) | `Ctrl+C` |
| API (`api.py`) | `Ctrl+C` or `kill <pid>` |
| In-cluster | `kubectl scale deployment sre-agent -n sre-agent --replicas=0` |
| Delete everything | `kubectl delete -k k8s/` |

## Project Structure

```text
agent.py              Main SRE orchestrator
api.py                FastAPI server (SSE streaming, HITL endpoints, web UI)
main.py               CLI entry point
config.py             Env-based configuration
chart/                Helm chart (safe read-only defaults; Anthropic/OpenAI configuration)
schemas.py            Pydantic models (Finding, HealthReport): structured-output contract
scheduler.py          Periodic health check scheduler (structured HealthReport via tool-use),
                      diffed against stored state so only changes are posted
persistence.py        Postgres checkpointer/store, sessions, HITL audit, finding state,
                      with in-memory fallback when DATABASE_URL is unset or unreachable
monitor_state.py      Stable finding fingerprints and run-to-run diffing (pure functions)
slack_notifier.py     Slack Block Kit messages and HITL action handling
                      (send_structured_report renders typed findings directly, and
                      labels them NEW / ESCALATED / ongoing / RESOLVED from a diff)
deploy.sh             Build, push to ECR, and deploy to EKS
tools/
  kubernetes_read.py        Read-only kubectl tools
  kubernetes_write.py       Write tools (all require HITL approval), including
                            kubectl_scale_bulk and kubectl_delete_resources_bulk
                            for batching multiple resources into a single approval,
                            and kubectl_delete_custom_resource for deleting CRD
                            instances (operator-owned resources)
  kubernetes_security.py    RBAC, pod security, NetworkPolicy, image tag tools
  kubernetes_reliability.py PDB, probe, endpoint, single-replica tools
  kubernetes_hygiene.py     Resource limits, PV, selector mismatch tools
  kubernetes_batch.py       Job and CronJob tools
  helm.py                   Helm release inspection and upgrade/rollback tools
  k8s_client.py             In-cluster vs local kubectl detection
  slack.py                  Slack notification tool for the agent
subagents/
  pod_inspector.py
  scaling_analyzer.py
  performance_analyzer.py
  log_analyzer.py
  security_auditor.py
  reliability_auditor.py
  job_inspector.py
  config_auditor.py
  change_executor.py      Only subagent with write tools
k8s/                  Kustomize manifests for cluster deployment
  secret.yaml.example   Template for the secret; copy to secret.yaml and fill in
tests/
  test_monitor_state.py   Fingerprint stability and diff semantics
  test_slack_render.py    Block Kit rendering for every diff shape
  test_persistence.py     Postgres integration (skipped without TEST_DATABASE_URL)
evals/
  create_dataset.py         Script to upload eval examples to LangSmith
  sre-agent-k8s-eval.jsonl  Pre-built JSONL dataset (upload directly via LangSmith UI)
  evaluators.py             Online evaluators
  upload_online_evals.py    Script to register online evaluators
```

### Helm Repository State

Helm tools default their configuration, cache, and data directories to
`/tmp/sre-agent-helm/{config,cache,data}`. This supports the read-only container
filesystem. Set `HELM_CONFIG_HOME`, `HELM_CACHE_HOME`, and `HELM_DATA_HOME` to
writable directories to override these defaults. Repository state is ephemeral
with the default `/tmp` volume. Administrators can populate repositories before
startup or supply repository configuration and cache through mounted directories.
The default agent does not register the Helm repository write tools.


## Durable State

Checkpoints, sessions, the HITL audit log, monitoring finding-state, finding
ignores, check/history records, and the Slack delivery outbox live in
Postgres when `DATABASE_URL` is configured. Without it, state stays in memory
and pending approvals do not survive a restart.

The raw manifests import optional `DATABASE_URL` from `sre-agent-secrets`.
Provide a DSN for an externally managed Postgres database in that Secret.
URL-encode reserved characters in the password. The repository does not deploy
Postgres with the raw manifests.

If Postgres is unreachable the process logs loudly and **degrades to in-memory
state rather than refusing to boot**, so a cluster problem cannot also remove
your ability to ask the bot about it. `/health` exposes `durable_state`. Persistent
history, finding ignores, and delivery retries are unavailable in this mode.
Check snapshots and finding transitions are retained for 30 days.

Note the trade-off. The bot's durability now depends on a database inside the
cluster it monitors. A cluster-wide outage takes the audit trail with it.

### Monitoring Availability

Background leadership requires PostgreSQL 14 or later and a direct connection
or a session pooler. Transaction pooling cannot preserve session locks. The
leader verifies its advisory lock every five seconds. PostgreSQL expires that
session after 25 idle seconds. Long-running checks and shared connections keep
their own settings. The pool retries dropped connections in ten-second cycles
and replenishes its minimum capacity even without incoming requests.

A standby can serve requests while another replica runs monitoring. Check
`/api/status` under `monitoring` or aggregate `sre_agent_monitoring_available`
across replicas. When monitoring is enabled, at least one replica should be
active after a handoff. The elected leader logs `Monitoring workers healthy`
every 30 seconds while the scheduler task and any configured pod and event
watches are active. Alert on sustained absence across all replicas. Check log
delivery as well as the workers when investigating a missing heartbeat.

### Audit Trail

`GET /api/audit?limit=50` returns recent HITL decisions, showing who approved
or rejected which tool call, with the actual arguments. One row per tool call, so a
batched change records each resource separately. Denied attempts are recorded too.

Two known gaps are worth calling out.

- `POST /api/approve` is unauthenticated, so audit rows from the web UI can only
  attribute to `api-user`. Slack clicks carry a real identity.
- `SLACK_APPROVER_IDS` defaults to empty, which means **any** workspace member
  who can see `#sre-alerts` can approve a cluster mutation. Set it to your
  on-call rotation.

## Monitoring Behavior

Observed snapshot facts determine finding identity and severity. Model prose
adds context. Each collection area reports coverage; an unavailable source
cannot resolve its existing findings. If incomplete evidence leaves no current
fault established, the check reports Unknown instead of healthy.
Disk warnings enter at 70% and clear below 65%; critical findings enter at 90%
and step down below 85%. Separate entry and clear thresholds prevent alerts
from flapping near a limit.

Scheduled checks are stateful. Each run is diffed against the previous one and
Slack is only notified when something is **new**, **escalated**, or **newly
resolved**, or when analysis validity or collection coverage changes. Otherwise the run is logged and stays quiet. A digest posts every
`MONITOR_DIGEST_EVERY_N_CHECKS` runs regardless, so a silent channel still
proves the bot is alive.

Recent warnings are historical evidence, not proof of a current fault. The model
receives occurrence counts and the affected pod's current state. An isolated
readiness or liveness warning is classified as recovered only when its pod and
container identities match, every container is healthy, none restarted after the
warning, the node is Ready, and at least one minute and the nominal probe retry
window have passed without recurrence. Repeated warnings, recent failed
terminations, and missing or uncertain evidence remain eligible for analysis.
A Running pod with all containers Ready is recovered. Its previous termination
remains historical evidence, even within the four-hour lookback. Active waiting
failures, failed Pods and non-ready containers still alert. Findings with
termination evidence show the container and recorded termination time in the configured display timezone. A Kubernetes reason of `Unknown` does not make a known time unavailable.
Recent recovered terminations appear separately under **Recovered Container Events**
in scheduled and on-demand reports. They do not raise severity or trigger extra
notifications. Previously alerted incidents still receive resolved callouts.
Set `ALERT_TIMEZONE` or the Helm `config.alertTimezone` value to an IANA timezone,
or inherit the deployment's `TZ` or local timezone. Kubernetes does not expose a
standard cluster-wide timezone; configure the pod from your cluster's desired settings.

Recovered probe events stay in the collected evidence and appear separately in
scheduled reports or digests; they do not trigger a notification on their own.
Slack's **First Seen** label means the checker first identified a finding, not
that the underlying fault just began.

Findings are identified by `namespace/kind/name:reason`, not by the model's
free-text title (which it rewords between runs) and not by raw pod name (which
changes on every restart). See `monitor_state.fingerprint`. That is what lets
one ongoing incident report as "ongoing 6h · seen 12×" instead of as a fresh
alert every interval.

The **Ack** button on a report mutes its findings for `MONITOR_ACK_HOURS`. Acked
findings stay tracked during the window. Acking is not gated by `SLACK_APPROVER_IDS`, because it
changes no cluster state.

Each finding also has **Ignore** durations of **1h**, **8h**, **1d**, **1wk**,
and **Forever**, plus **Unignore**. Ignored findings still update their history
and resolve normally. When an ignore expires, a current fault can notify once
again. `GET /api/findings/ignored` lists active ignores. Ignore controls use the `SLACK_APPROVER_IDS` policy and require
Postgres; missing persistence does not silently create an in-memory mute.

Interactive health checks (`@sre-bot health check`) update finding history and
queue a report to the original Slack thread. They leave the scheduled digest
counter unchanged.

### Continuous Crash Alerts
SRE Agent watches pods and Warning events across all namespaces while the scheduled
health checks keep their configured interval (60 minutes in the deployment).
`CrashLoopBackOff`, recent failed container exits, and failed-container restart
events trigger alerts without an LLM call. Init containers are included. Alerts
include the termination reason and exit code when available, up to six recent
log lines from the affected container, and up to three recent Warning events for
the same pod UID. Log reads use the current container for a terminated state and
the previous container after a restart. Each read has at most one-second
connection and read timeouts within a four-second collection budget. Messages
stay under 2,500 characters. Common credential patterns are redacted and Slack mention markup is escaped. Missing logs or events do not
block delivery. These excerpts are context, not a confirmed root cause. Clean
exits, image-pull backoff, and old events do not trigger crash alerts.

Pod and event signals share a 30-day deduplication key per pod UID and
container. PostgreSQL stores pending alerts, evidence retries and Slack thread
IDs across restarts. Without PostgreSQL the watcher sends individual alerts
and keeps retries in memory. Scheduled reports remain independent.

#### Rollout Incidents

The first crash posts immediately as critical. During an active Deployment,
DaemonSet or StatefulSet update, matching crashes can reply in its thread.
Each reply keeps its own evidence and retry identity. Grouping requires verified
controller ownership, a rollout generation and a matching connection failure
in the failing container's logs. The watcher recognizes a missing Longhorn CSI
socket and a refused manager connection as separate causes. Other workloads
require matching container names and connection diagnostics.

Unknown causes, missing rollout evidence, OOM kills and sustained loops stay
visible in the channel. A new termination in a grouped container gets a fresh
evidence check. Three or more restarts trigger a separate channel alert.

The watcher checks health on arrival and every 15 seconds. The first
availability drop on the same controller stays in the thread if the first
check runs within 30 seconds. Later regressions, failed rollouts, storage
issues and unverified health broadcast to the channel from that thread.
If Slack has no parent yet, escalations post directly to the channel.
Other replies wait up to two minutes for the parent. A deleted parent
also sends replies to the channel.

Longhorn checks also cover CSI registrations, driver availability, volume
health and read-write replica counts. The reader needs list access to CSINodes
and Longhorn volumes and engines. An intentionally detached idle volume needs
no running engine. A rollout still unhealthy after five minutes triggers a
channel broadcast.

The original alert, escalations and recovery share a summary of the controller,
generation, availability, container, failure and crash count. Availability
shows available replicas for Deployments, available nodes for DaemonSets and
ready replicas for StatefulSets. A count change updates the original alert
without sending another escalation. The alert keeps the crash evidence below
the summary. Recovery posts in the thread after a minute of
consecutive healthy checks without a new grouped crash. A stale check cannot
close the incident. Parent edits retry independently of replies.

#### Watch Recovery

Startup lists catch current failures and restart events from the last five
minutes, including events for pods already deleted. Each watch resumes from
the last resource version it processed. A failed handler retries the same
object before the cursor advances. After two minutes without changes or a
bookmark, the watcher reads a fresh snapshot and replays from the old cursor.
It uses the snapshot cursor only after a quiet watch completes. This lets it
catch transient changes that disappeared before the snapshot.

On HTTP 410 the watcher immediately relists and checks retained signals back
to the start of the outage, even after five minutes. Kubernetes cannot replay
deleted objects once their history expires. Each 410 increments
`sre_agent_crash_watch_expired_gaps_total` to flag possible loss.
`/metrics` also reports disconnect reasons, relists, recovery counts and time
to confirmed recovery for each watch.

`/health` exposes pod/event connection status under `crash_watcher`. Existing
read RBAC already grants `list` and `watch` for pods and events. Set
`CRASH_WATCH_ENABLED=false` to keep only scheduled checks, or
`MONITORING_ENABLED=false` to stop both.

## Integration Status and Delivery

Slack follow-ups include the parent report and preceding replies, including
Block Kit and attachment text. The bot needs the history scope for each
conversation type it reads: `channels:history`, `groups:history`, `im:history`,
or `mpim:history`. Invite the bot to the channel and reinstall the Slack app
after adding scopes. Thread retrieval is bounded; incomplete history is marked,
and retrieval failures ask the user to retry or restate the resource.

Slack Socket Mode receipt and outbound posting report separate health. A
Socket Mode disconnect does not imply posting failed. `/health` keeps the
process liveness result and includes integration state; `/api/status` reports
delivery state and the last check, while `/metrics` exposes fixed metrics
without per-resource labels.

Scheduled notifications use a Postgres outbox with retries starting at 15
seconds. Delivery is at least once: a successful Slack post followed by a
database failure can be retried and appear twice. Delivery failures preserve
the queued notification instead of advancing it as delivered. Without Postgres,
there is no persistent retry queue.

## Incident Timelines and GitOps Proposals

The read-only `incident_timeline` tool joins persisted check/finding history,
Kubernetes Warning and Normal events, node conditions, recent container
restarts, Argo deployment metadata, and typed VSO conditions. Its window is
bounded to 1 hour through 7 days and output to 200 observations. Each entry
includes its source, observed time, resource reference, and evidence
classification; unavailable or capped sources are reported separately. Events
can expire before the requested window. Current node and VSO snapshots carry
transition timestamps, and stale observed generations remain visible as stale.

Supplied maintenance context is unverified input. A nearby rollout or restart
does not prove a cause or suppress a separate finding. Historical Warning
events do not establish a current failure, and terminal pod state does not
prove every previous event resolved. The timeline does not fetch logs or
Grafana data and omits raw event messages, resource bodies, and secret values.

`get_argocd_application` reports source mappings and sync/health state. Enable
`get_gitops_source` and `propose_gitops_change` by setting
`GITOPS_ALLOWED_REPOSITORIES` to trusted GitHub `owner/repo` names; the
empty default disables them. HTTPS and GitHub SSH source URLs map to the same
repository identity. Private repository reads require `GITOPS_GITHUB_TOKEN` in
the existing Secret. Use a fine-grained token with Contents read-only permission
for only the allowed repositories. Requests stay on `api.github.com` and reject
redirects. The token is never included in tool output. Optional `GITOPS_REPOSITORY_OWNERSHIP` records
responsible teams without granting repository access.

A proposal requires an exact current 40-character base SHA, a mapped source
file, evidence, and reasoning. It returns the before/after content and concrete
unified diff for review. These tools do not publish changes or apply cluster
mutations. Publish an approved change through the repository's GitHub/CI/CD
workflow, then verify the runtime result.

## Tests

```bash
pip install -r requirements-dev.txt
python -m pytest tests/ -q          # unit tests; Postgres tests skip

# With Postgres for the integration tests:
docker run --rm -d --name pg -p 55433:5432 \
  -e POSTGRES_PASSWORD=testpw -e POSTGRES_USER=sre_agent \
  -e POSTGRES_DB=sre_agent postgres:16-alpine
TEST_DATABASE_URL=postgresql://sre_agent:testpw@127.0.0.1:55433/sre_agent \
  python -m pytest tests/ -q
```

## Security Notes

- `k8s/secret.yaml` is in `.gitignore`: never commit it
- The container runs as a non-root user (`uid 1000`)
- Configure TLS and restrict access to the managed Postgres database to trusted clients
- If you suspect keys were exposed, rotate them immediately via the respective provider dashboards

## License

MIT. See [LICENSE](LICENSE).
