"""Slack notification client — Block Kit formatted messages and HITL buttons."""
from __future__ import annotations
import logging
import os
import re
from typing import Optional
from urllib.parse import quote, urlsplit
from html import escape

from config import MONITOR_ACK_HOURS
from monitor_state import humanize_age
from slack_health import SlackDeliveryError, SlackRuntimeHealth, SafeWebLogger, delivery_error, safe_error_type

log = logging.getLogger("sre-agent.slack")

SEVERITY_EMOJI = {
    "critical": ":red_circle:",
    "warning": ":large_yellow_circle:",
    "info": ":large_blue_circle:",
    "ok": ":large_green_circle:",
}

SEVERITY_COLOR = {
    "critical": "#e53e3e",
    "warning": "#d69e2e",
    "info": "#3182ce",
    "ok": "#38a169",
}


def dashboard_link() -> str:
    """Render an optional configured dashboard URL as a Slack link."""
    url = os.getenv("DASHBOARD_URL", "").strip()
    if not url or len(url) > 2048 or any(ord(char) < 32 or ord(char) == 127 for char in url):
        return "dashboard"
    try:
        parsed = urlsplit(url)
        if (parsed.scheme not in {"http", "https"} or not parsed.hostname or parsed.username or parsed.password
                or any(char.isspace() for char in parsed.hostname)):
            return "dashboard"
        parsed.port  # Reject invalid ports before publishing a link.
    except ValueError:
        return "dashboard"
    encoded = quote(url, safe=":/?#[]@!$&'()*+,;=%")
    return f"<{escape(encoded, quote=False)}|dashboard>"


class SlackNotifier:
    def __init__(self, bot_token: str, channel: str):
        self.health = SlackRuntimeHealth()
        self.channel = channel
        # chat.update requires a channel ID, not a name like "#sre_alerts".
        # Cached from the first successful post to self.channel (Slack returns the
        # resolved ID in resp["channel"]) so HITL button updates don't 404.
        self._channel_id = None
        self._client = None
        if bot_token:
            try:
                from slack_sdk import WebClient
                self._client = WebClient(token=bot_token, logger=SafeWebLogger())
                log.info("Slack notifier initialized (channel=%s)", channel)
            except Exception as e:
                log.warning("Failed to init Slack client (%s)", safe_error_type(e))

        self.health.outbound_enabled(self._client is not None)

    def _record_outbound(self, error=None):
        health = getattr(self, "health", None)
        if health is not None:
            health.outbound_result(error)

    @property
    def enabled(self) -> bool:
        return self._client is not None

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def send_alert(
        self,
        severity: str,
        title: str,
        message: str,
        namespace: str = "",
        *,
        notification_id: str | None = None,
        raise_on_error: bool = False,
        message_ts: str | None = None,
        message_channel: str | None = None,
        thread_ts: str | None = None,
        reply_broadcast: bool = False,
    ) -> Optional[str]:
        """Send a severity-tagged alert. Returns message ts or None."""
        if not self.enabled:
            log.info("Slack alert skipped: notifier disabled")
            return None

        emoji = SEVERITY_EMOJI.get(severity.lower(), ":white_circle:")
        color = SEVERITY_COLOR.get(severity.lower(), "#718096")
        blocks = [{"type": "header", "text": {"type": "plain_text", "text": f"{emoji} {title}"[:150]}}]
        # Give the crash summary, logs, and events separate reading surfaces.
        sections = [""]
        in_code = False
        headings = ("Recent Logs", "Recent Warning Events", "*Crash Evidence*")
        for line in message.splitlines():
            if not in_code and line.startswith(headings) and sections[-1]:
                sections.append("")
            sections[-1] += ("\n" if sections[-1] else "") + line
            if line.startswith("```"):
                in_code = not in_code
        for section in sections:
            label, separator, detail = section.partition("\n")
            text = f"*{label.rstrip(':')}*\n{detail}" if separator and label.startswith("Recent ") else section
            blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": text[:2900]}})
        context = [] if severity.lower() == "ok" else [severity.title()]
        if namespace:
            context.append(f"Namespace: `{namespace}`")
        if context:
            blocks.append({"type": "context", "elements": [{"type": "mrkdwn", "text": " · ".join(context)}]})
        fallback = f"{emoji} {title}"
        if reply_broadcast and thread_ts and not message_ts:
            # Slack's channel broadcast omits attachments. Keep incident context
            # in the fallback so readers can understand the update in-channel.
            scope = f" · Namespace: {namespace}" if namespace else ""
            fallback = f"{emoji} {severity.title()}: {title}{scope}\n{message[:2900]}"
        elif message.startswith(("*Deployment* `", "*DaemonSet* `", "*StatefulSet* `")):
            # Short rollout headings need context in notifications. Leave logs out.
            fallback += "\n" + sections[0].rstrip()
        return self._post(blocks=blocks, color=color, text=fallback,
                          notification_id=notification_id, raise_on_error=raise_on_error,
                          top_level=True, message_ts=message_ts, message_channel=message_channel,
                          thread_ts=thread_ts, reply_broadcast=reply_broadcast)

    def send_structured_report(
        self,
        report,
        source: str = "scheduled",
        channel: Optional[str] = None,
        thread_ts: Optional[str] = None,
        diff=None,
        report_id: Optional[str] = None,
        recovered_probe_events: list[dict] | None = None,
        notification_id: str | None = None,
        raise_on_error: bool = False,
    ) -> Optional[str]:
        """Render a typed HealthReport directly into Slack Block Kit.

        `report` is a schemas.HealthReport. Findings are grouped by severity and
        rendered directly from typed fields, which removes the regex-on-markdown
        fragility of send_health_report.

        `channel`/`thread_ts` default to the notifier's channel and no thread
        (the scheduled path). The interactive Slack path passes them to reply in
        the originating thread.

        `diff` is an optional monitor_state.ReportDiff. When supplied, findings
        are labelled First Seen / ESCALATED / ongoing-with-age and a resolved section is
        appended, so a reader can tell at a glance what actually changed since
        the last check instead of re-reading an identical wall of text. Acked
        findings are omitted entirely. `report_id` enables the Ack button.
        `recovered_probe_events` shows classified recovery evidence separately
        without changing severity or notification eligibility.
        """
        if not self.enabled:
            log.info(
                "[SLACK DISABLED] Structured report (severity=%s, findings=%d)",
                report.overall_severity, len(report.findings),
            )
            return None

        # With a diff, the headline reflects what is *currently active and not
        # acked* rather than the raw report — an all-acked report is not "critical".
        if diff is not None:
            active_sevs = {(d.finding.severity or "").lower() for d in diff.active}
            has_critical = "critical" in active_sevs
            has_issues = bool(active_sevs & {"critical", "warning", "info"})
            recovered = (not diff.active and not getattr(diff, "retained", [])
                         and any(not getattr(r, "suppressed", False) for r in diff.resolved))
        else:
            active_sevs = {(finding.severity or "").lower() for finding in report.findings}
            has_issues = bool(active_sevs & {"critical", "warning", "info"}) or report.has_issues
            has_critical = "critical" in active_sevs or report.overall_severity == "critical"
            recovered = False

        unknown = not has_issues and (
            report.overall_severity == "unknown" or not getattr(report, "analysis_valid", True)
            or any(c.status != "complete" for c in getattr(report, "coverage", []))
            or bool(diff is not None and getattr(diff, "retained", []))
        )
        ignored = not has_issues and not unknown and bool(diff is not None and diff.suppressed)
        summary = report.summary
        if ignored:
            summary = f"{len(diff.suppressed)} finding{'s' if len(diff.suppressed) != 1 else ''} {'are' if len(diff.suppressed) != 1 else 'is'} ignored or acknowledged."
        emoji = (
            ":grey_question:" if unknown
            else ":red_circle:" if has_critical
            else ":large_yellow_circle:" if has_issues or ignored
            else ":large_green_circle:"
        )
        title = "Cluster Health Report" + (
            ": Health Unknown" if unknown
            else ": Critical Issues Found" if has_critical
            else ": Issues Found" if has_issues
            else ": Issues Ignored" if ignored
            else ": Recovered" if recovered
            else ": All Clear"
        )

        def _trunc(s: str, n: int) -> str:
            return s[:n] + "\n_(truncated)_" if len(s) > n else s

        # Header + summary go in top-level blocks. When top-level `blocks` are set,
        # Slack uses `text` only as the notification fallback (not rendered in-body),
        # which avoids the title showing twice (once as text, once as the header).
        blocks = [
            {"type": "header", "text": {"type": "plain_text", "text": f"{emoji}  {title}"}},
            {"type": "section", "text": {"type": "mrkdwn", "text": _trunc("No active findings in this check." if not (has_issues or unknown or ignored or recovered) else summary, 2700)}},
        ]

        attachments = []
        incomplete = [c for c in getattr(report, "coverage", []) if c.status != "complete"]
        if incomplete:
            def coverage_label(area: str) -> str:
                if area.startswith("disk:"):
                    identity = area.removeprefix("disk:")
                    resource, _, _reason = identity.rpartition(":")
                    parts = resource.split("/", 2)
                    if len(parts) == 3:
                        namespace, kind, name = parts
                        if namespace != "-":
                            name = f"{namespace}/{name}"
                        kind = {"pvc": "PVC", "node": "Node", "persistentvolumeclaim": "PVC"}.get(
                            kind, kind.replace("_", " ").title())
                        return f"{kind} `{name}` Filesystem"
                    return "Filesystem Collection"
                return {"hpas": "HPAs", "keda": "KEDA", "storage": "PVC Usage"}.get(
                    area, area.replace("_", " ").title())

            text = "\n".join(
                f"• {coverage_label(c.area)}: {c.detail or ('No samples returned.' if c.status == 'unavailable' else 'Only part of this area was collected.')}"
                for c in incomplete
            )
            blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": _trunc("*Collection Coverage*\n" + text, 2700)}})
        if diff is not None and getattr(diff, "retained", []):
            retained = "\n".join(f"• *{r.title}* ({r.severity})" for r in diff.retained)
            blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": _trunc(
                "*Previous Findings*\nCurrent collection did not confirm these findings.\n" + retained, 2700)}})

        def _status_prefix(delta) -> str:
            """Lead each finding with what changed about it since the last check."""
            if delta.status == "new":
                repeat = (
                    f" · returned, {delta.times_seen}× total"
                    if delta.times_seen > 1 else ""
                )
                return f":new: *First Seen*{repeat}: "
            if delta.status == "escalated":
                prev = (delta.previous_severity or "?").lower()
                return f":arrow_upper_right: *ESCALATED* {prev}→{delta.finding.severity}: "
            return f"_ongoing {humanize_age(delta.age)} · seen {delta.times_seen}×_: "

        # With a diff we render the deltas (so each line carries its history);
        # without one we fall back to the plain findings list.
        grouped: dict[str, list] = {}
        if diff is not None:
            for delta in diff.active:
                grouped.setdefault((delta.finding.severity or "").lower(), []).append(delta)
        else:
            for f in report.findings:
                grouped.setdefault((f.severity or "").lower(), []).append(f)

        # Leave room for report metadata and evidence within Slack's block limit.
        finding_budget = 40
        total_findings = sum(len(group) for group in grouped.values())
        omitted_findings = max(0, total_findings - finding_budget)
        rendered_findings = 0
        # One attachment per severity group, in priority order.
        for sev in ("critical", "warning", "info"):
            group = (grouped.get(sev) or [])[:max(0, finding_budget - rendered_findings)]
            rendered_findings += len(group)
            if not group:
                continue
            sev_emoji = SEVERITY_EMOJI.get(sev, ":white_circle:")
            color = SEVERITY_COLOR.get(sev, "#718096")
            lines = []
            for item in group:
                f = item.finding if diff is not None else item
                ns = f" · `{f.namespace}`" if f.namespace else ""
                prefix = _status_prefix(item) if diff is not None else ""
                lines.append(f"*{f.title}*{ns}\n{prefix}{f.detail}")
            severity_blocks = [{"type": "section", "text": {
                "type": "mrkdwn", "text": _trunc(f"{sev_emoji} *{sev.title()}*\n" + "\n\n".join(lines), 2700)}}]
            if report_id and diff is not None:
                from finding_mutes import build_ignore_accessory
                severity_blocks = []
                for index, (item, line) in enumerate(zip(group, lines)):
                    heading = f"{sev_emoji} *{sev.title()}*\n" if index == 0 else ""
                    severity_blocks.append({"type": "section", "text": {
                        "type": "mrkdwn", "text": _trunc(heading + line, 2700)},
                        "accessory": build_ignore_accessory(report_id, item.fingerprint)})
            attachments.append({"color": color, "blocks": severity_blocks})

        visible_resolved = [r for r in diff.resolved if not getattr(r, "suppressed", False)] if diff is not None else []
        if visible_resolved:
            lines = [
                f"• *{r.title}*" + (f" · `{r.namespace}`" if r.namespace else "")
                for r in visible_resolved
            ]
            attachments.append({
                "color": "#38a169",
                "blocks": [{
                    "type": "section",
                    "text": {
                        "type": "mrkdwn",
                        "text": _trunc(
                            ":white_check_mark: *RESOLVED SINCE LAST CHECK*\n" + "\n".join(lines),
                            2700,
                        ),
                    },
                }],
            })

        if report.recovered_events:
            text = ":white_check_mark: *Recovered Container Events*\nHistorical terminations; pods are Running and Ready.\n"
            text += "\n".join(f"• {event}" for event in report.recovered_events[:11])
            attachments.append({"color": "#38a169", "blocks": [{"type": "section", "text": {
                "type": "mrkdwn", "text": _trunc(text, 2700)}}]})

        if recovered_probe_events:
            lines = []
            for event in recovered_probe_events[:10]:
                namespace = event.get("namespace") or ""
                ns = f" · `{namespace}`" if namespace else ""
                age = event.get("age_min")
                when = f"{age}m ago" if age is not None else "age unknown"
                count = event.get("count")
                occurrences = (
                    f"{count} occurrence" + ("s" if count != 1 else "")
                    if count is not None else "count unknown"
                )
                lines.append(
                    f"• *{event.get('object') or 'Pod'}*{ns} · {occurrences} · {when}: "
                    f"{_trunc(event.get('message') or '', 110)}"
                )
            attachments.append({
                "color": "#38a169",
                "blocks": [{
                    "type": "section",
                    "text": {
                        "type": "mrkdwn",
                        "text": _trunc(
                            ":white_check_mark: *Recovered Probe Events*\n"
                            "Isolated warnings; pods are healthy with no restart since the event.\n"
                            + "\n".join(lines),
                            2700,
                        ),
                    },
                }],
            })

        if report.recommended_actions:
            rec = "\n".join(f"{i}. {a}" for i, a in enumerate(report.recommended_actions, 1))
            attachments.append({
                "color": "#4a5568",
                "blocks": [{
                    "type": "section",
                    "text": {"type": "mrkdwn", "text": f":clipboard: *Recommended Actions*\n{_trunc(rec, 1200)}"},
                }],
            })

        # Ack mutes every finding in this report for a window, so a known issue
        # someone is already working on stops interrupting the channel.
        if report_id and diff is not None and diff.active:
            attachments.append({
                "color": "#4a5568",
                "blocks": [{
                    "type": "actions",
                    "elements": [{
                        "type": "button",
                        "text": {
                            "type": "plain_text",
                            "text": f"Ack these for {MONITOR_ACK_HOURS}h",
                        },
                        "action_id": "sre_ack",
                        "value": report_id,
                    }],
                }],
            })

        context_bits = [f"Source: {source}"]
        if diff is not None:
            context_bits.append(diff.summary_line())
            if diff.suppressed:
                context_bits.append(f"{len(diff.suppressed)} muted (hidden)")
        if omitted_findings:
            context_bits.append(
                f"{omitted_findings} findings omitted. Ask for incident history to see the complete report."
            )
        attachments.append({
            "color": "#2d3748",
            "blocks": [{
                "type": "context",
                "elements": [{"type": "mrkdwn", "text": " · ".join(context_bits)}],
            }],
        })

        post_kwargs = {
            "channel": channel or self.channel,
            "text": f"{emoji} {title}",
            "blocks": blocks,
            "attachments": attachments,
        }
        if thread_ts:
            post_kwargs["thread_ts"] = thread_ts
        if notification_id:
            post_kwargs["client_msg_id"] = notification_id
        try:
            resp = self._client.chat_postMessage(**post_kwargs)
            if not channel:  # posted to the default channel — cache its resolved ID
                self._channel_id = resp.get("channel") or self._channel_id
            message_ts = resp["ts"]
            self._record_outbound()
            return message_ts
        except Exception as e:
            self._record_outbound(e)
            log.error("Slack post failed (%s)", safe_error_type(e))
            if raise_on_error:
                raise delivery_error(e) from None
            return None

    def send_health_report(
        self,
        summary: str,
        has_issues: bool = False,
        source: str = "scheduled",
    ) -> Optional[str]:
        """Send a periodic health report from free text.

        Legacy path: regex-parses `[CRITICAL]`/`[WARNING]`/`[INFO]` section markers
        out of an agent-produced markdown string. Prefer send_structured_report,
        which renders from a typed HealthReport. Still used for the main agent's
        final text summary (api.py)."""
        if not self.enabled:
            log.info("[SLACK DISABLED] Health report (has_issues=%s)", has_issues)
            return None

        # Normalize markdown bold to Slack mrkdwn bold
        text = re.sub(r"\*\*(.+?)\*\*", r"*\1*", summary)

        has_critical = bool(re.search(r"critical issues?|\[CRITICAL\]", summary, re.IGNORECASE))
        emoji = ":large_green_circle:" if not has_issues else (":red_circle:" if has_critical else ":large_yellow_circle:")
        title = "Cluster Health Report" + (" — Critical Issues Found" if has_critical else " — Issues Found" if has_issues else " — All Clear")

        _section_styles = {
            "critical": (":red_circle:", "#e53e3e"),
            "warning":  (":large_yellow_circle:", "#d69e2e"),
            "info":     (":large_blue_circle:", "#3182ce"),
        }

        # Normalise free-form section headers to canonical tokens before parsing
        text = re.sub(r"\*?(Critical Issues?|CRITICAL):?\*?", "[CRITICAL]", text, flags=re.IGNORECASE)
        text = re.sub(r"\*?(Warning Issues?|Secondary Issues?|WARNING):?\*?", "[WARNING]", text, flags=re.IGNORECASE)
        text = re.sub(r"\*?(Info(?:rmation)?|Optimizations?|INFO):?\*?", "[INFO]", text, flags=re.IGNORECASE)
        text = re.sub(r"\*?(Recommendations?|Recommended actions?):?\*?", "Recommended actions:", text, flags=re.IGNORECASE)

        # Split text into labelled sections + trailing recommendations
        section_re = re.compile(
            r"\[?(CRITICAL|WARNING|INFO)\]?[ \t]*\n?(.*?)(?=\n\[?(?:CRITICAL|WARNING|INFO)\]?|"
            r"\nRecommended actions:|\Z)",
            re.IGNORECASE | re.DOTALL,
        )
        rec_re = re.compile(r"Recommended actions:\s*(.*)", re.IGNORECASE | re.DOTALL)

        sections = list(section_re.finditer(text))
        rec_match = rec_re.search(text)

        def _trunc(s: str, n: int) -> str:
            return s[:n] + "\n_(truncated)_" if len(s) > n else s

        attachments = [
            {
                "color": "#38a169" if not has_issues else "#d69e2e",
                "blocks": [{"type": "header", "text": {"type": "plain_text", "text": f"{emoji}  {title}"}}],
            }
        ]

        if sections:
            for m in sections:
                sev = m.group(1).lower()
                content = m.group(2).strip()
                if not content:
                    continue
                sev_emoji, color = _section_styles.get(sev, (":white_circle:", "#718096"))
                attachments.append({
                    "color": color,
                    "blocks": [{
                        "type": "section",
                        "text": {"type": "mrkdwn", "text": f"{sev_emoji} *{sev.upper()}*\n{_trunc(content, 2700)}"},
                    }],
                })
        else:
            # No section markers — dump the full text (minus recommendations)
            body = text[:rec_match.start()].strip() if rec_match else text
            attachments.append({
                "color": "#d69e2e" if has_issues else "#718096",
                "blocks": [{"type": "section", "text": {"type": "mrkdwn", "text": _trunc(body, 2700)}}],
            })

        if rec_match:
            rec_body = rec_match.group(1).strip()
            if rec_body:
                attachments.append({
                    "color": "#4a5568",
                    "blocks": [{
                        "type": "section",
                        "text": {"type": "mrkdwn", "text": f":clipboard: *Recommended Actions*\n{_trunc(rec_body, 1200)}"},
                    }],
                })

        attachments.append({
            "color": "#2d3748",
            "blocks": [{"type": "context", "elements": [{"type": "mrkdwn", "text": f"Source: {source}"}]}],
        })

        try:
            resp = self._client.chat_postMessage(
                channel=self.channel,
                text=f"{emoji} {title}",
                attachments=attachments,
            )
            message_ts = resp["ts"]
            self._record_outbound()
            return message_ts
        except Exception as e:
            self._record_outbound(e)
            log.error("Slack post failed (%s)", safe_error_type(e))
            return None

    def send_hitl_request(
        self,
        session_id: str,
        action_description: str,
    ) -> Optional[str]:
        """
        Post an approval request with Approve / Reject buttons.
        Returns the message ts so it can be updated after the decision.
        """
        if not self.enabled:
            log.info("[SLACK DISABLED] HITL request for session %s: %s", session_id, action_description[:100])
            return None

        blocks = [
            {
                "type": "header",
                "text": {"type": "plain_text", "text": ":warning:  SRE Bot — Approval Required"},
            },
            {
                "type": "section",
                "text": {
                    "type": "mrkdwn",
                    "text": f"The SRE bot wants to apply a change:\n```{action_description[:1200]}```",
                },
            },
            {
                "type": "actions",
                "block_id": f"hitl_{session_id}",
                "elements": [
                    {
                        "type": "button",
                        "text": {"type": "plain_text", "text": "✓  Approve"},
                        "style": "primary",
                        "action_id": "sre_approve",
                        "value": session_id,
                    },
                    {
                        "type": "button",
                        "text": {"type": "plain_text", "text": "✗  Reject"},
                        "style": "danger",
                        "action_id": "sre_reject",
                        "value": session_id,
                    },
                ],
            },
        ]
        return self._post(blocks=blocks, color="#d69e2e", text=":warning: Approval Required")

    def mark_hitl_processing(self, message_ts: str, actor: str, action: str):
        """Swap the Approve/Reject buttons for an in-flight 'processing' state.

        Called immediately on button click so the user can't double-click and gets
        instant visual feedback. update_hitl_resolved is called later with the
        final outcome.
        """
        if not self.enabled or not message_ts:
            return
        try:
            # The buttons live in an attachment (see _post). chat.update leaves
            # omitted fields intact, so we must REPLACE `attachments` (not just set
            # top-level blocks) to actually remove the buttons.
            self._client.chat_update(
                channel=self._channel_id or self.channel,
                ts=message_ts,
                text=f":hourglass_flowing_sand: {action} processing",
                blocks=[],
                attachments=[{
                    "color": "#d69e2e",
                    "blocks": [
                        {
                            "type": "section",
                            "text": {
                                "type": "mrkdwn",
                                "text": f":hourglass_flowing_sand: *{action} from* `{actor}` *received — processing…*",
                            },
                        },
                    ],
                }],
            )
            self._record_outbound()
        except Exception as e:
            self._record_outbound(e)
            log.warning("Failed to mark HITL processing (%s)", safe_error_type(e))

    def update_hitl_resolved(
        self,
        message_ts: str,
        approved: bool,
        actor: str = "",
        result: str = "",
    ):
        """Replace the HITL message with the outcome (removes buttons)."""
        if not self.enabled or not message_ts:
            return
        try:
            emoji = ":white_check_mark:" if approved else ":no_entry_sign:"
            verdict = "Approved" if approved else "Rejected"
            by_text = f" by *{actor}*" if actor else ""
            result_section = (
                [{"type": "section", "text": {"type": "mrkdwn", "text": f"Result: {result[:500]}"}}]
                if result else []
            )
            # Replace the attachment (which holds the buttons) so they're removed;
            # setting only top-level blocks would leave the buttoned attachment intact.
            self._client.chat_update(
                channel=self._channel_id or self.channel,
                ts=message_ts,
                text=f"{emoji} Change {verdict}",
                blocks=[],
                attachments=[{
                    "color": "#2f855a" if approved else "#c53030",
                    "blocks": [
                        {
                            "type": "section",
                            "text": {
                                "type": "mrkdwn",
                                "text": f"{emoji} *Change {verdict}*{by_text}",
                            },
                        },
                        *result_section,
                    ],
                }],
            )
            self._record_outbound()
        except Exception as e:
            self._record_outbound(e)
            log.warning("Failed to update HITL message (%s)", safe_error_type(e))

    # ------------------------------------------------------------------
    # Internal
    # ------------------------------------------------------------------

    def _post(
        self,
        blocks: list,
        color: str = "#718096",
        text: str = "SRE Bot notification",
        *,
        notification_id: str | None = None,
        raise_on_error: bool = False,
        top_level: bool = False,
        message_ts: str | None = None,
        message_channel: str | None = None,
        thread_ts: str | None = None,
        reply_broadcast: bool = False,
    ) -> Optional[str]:
        """Post a message and return the ts."""
        post_kwargs = {"channel": message_channel or self.channel, "text": text,
                       "attachments": [{"color": color, "blocks": blocks}]}
        if top_level:
            post_kwargs.pop("attachments")
            post_kwargs["blocks"] = blocks
        if thread_ts and not message_ts:
            post_kwargs["thread_ts"] = thread_ts
            if reply_broadcast:
                post_kwargs["reply_broadcast"] = True
        if notification_id and not message_ts:
            post_kwargs["client_msg_id"] = notification_id
        try:
            if message_ts:
                post_kwargs["channel"] = message_channel or self._channel_id or self.channel
                post_kwargs["ts"] = message_ts
                resp = self._client.chat_update(**post_kwargs)
            else:
                resp = self._client.chat_postMessage(**post_kwargs)
            if not message_channel:
                self._channel_id = resp.get("channel") or self._channel_id
            message_ts = resp["ts"]
            self._record_outbound()
            return message_ts
        except Exception as e:
            self._record_outbound(e)
            log.error("Slack post failed (%s)", safe_error_type(e))
            if raise_on_error:
                response = getattr(e, "response", None)
                if message_ts and response is not None and response.get("error") == "message_not_found":
                    raise SlackDeliveryError("MissingSlackMessage") from None
                if thread_ts and response is not None and response.get("error") == "thread_not_found":
                    raise SlackDeliveryError("MissingSlackThread") from None
                raise delivery_error(e) from None
            return None


def make_notifier() -> SlackNotifier:
    return SlackNotifier(
        bot_token=os.getenv("SLACK_BOT_TOKEN", ""),
        channel=os.getenv("SLACK_CHANNEL", "#sre-alerts"),
    )
