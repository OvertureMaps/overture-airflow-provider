"""MonitoredDAG: a DAG subclass with Slack notifications for lifecycle events.

Failure handling is deliberately thin: the callback posts the alert, records
the run's Slack thread, and triggers a triage DAG to do the slow
investigation work.

Nothing organization-specific is compiled in: the caller names the Airflow
Variables that hold the Slack channel and each user group ID. Variables are
resolved when a notification is sent (never at DAG parse time). An unset
Variable or a missing Slack connection skips the post and logs, and never
fails the DAG.

Needs the ``slack`` extra (``apache-airflow-providers-slack``). The Slack
provider is imported when a notification is sent, so DAG files that import
this module parse on installs without it.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

from overture_core.apis import slack as sb

from overture_airflow_provider._airflow_compat import DAG
from overture_airflow_provider.airflow_urls import dag_run_url, task_instance_url
from overture_airflow_provider.triage import (
    ThreadMarker,
    ThreadMarkerStore,
    triage_conf,
    trigger_triage_dag,
)

log = logging.getLogger(__name__)

SlackBlocks = list[dict[str, Any]]
SlackBlocksBuilder = Callable[[str, dict[str, Any]], tuple[SlackBlocks, SlackBlocks | None]]

SayingPicker = Callable[[str | None, str | None], str]


def _variable(name: str) -> str | None:
    """Airflow Variable ``name``, or None when it is unset or unreadable."""
    from airflow.sdk import Variable

    try:
        value = Variable.get(name, default=None)  # noqa: AIR003 — runs when a notification is sent, not at parse time
    except Exception as exc:  # noqa: BLE001 — a notification must never fail the DAG
        log.warning("Airflow Variable '%s' unreadable: %s", name, exc)
        return None
    return str(value).strip() or None if value is not None else None


def _slack_hook(conn_id: str) -> Any:
    from airflow.providers.slack.hooks.slack import SlackHook

    return SlackHook(slack_conn_id=conn_id)


@dataclass(frozen=True)
class SlackTarget:
    """Where a bot posts: a Slack connection and the channel to post to.

    The channel is ``channel_override`` when set, otherwise the value of the
    Airflow Variable named by ``channel_variable``, read each time ``channel``
    is accessed. It is None, and logged, when neither is set.
    """

    conn_id: str
    channel_variable: str | None = None
    channel_override: str | None = None

    @property
    def channel(self) -> str | None:
        if self.channel_override:
            return self.channel_override
        channel = _variable(self.channel_variable) if self.channel_variable else None
        if channel is None:
            log.warning(
                "Slack channel not configured: pass channel_override, or set the "
                "Airflow Variable named by channel_variable (%r)",
                self.channel_variable,
            )
        return channel


def user_group_mention(group_id: str | None) -> str:
    """Slack mention of a user group ID, or "" without one.

    To find a user group ID: right-click the @group mention in the Slack web
    UI, "Inspect element", and look for a string like ``S0123456789``.
    """
    return f"<!subteam^{group_id}>" if group_id else ""


def user_group_mention_from_variable(variable: str) -> str:
    """Mention of the user group whose ID is in Airflow Variable ``variable``,
    or "" when the Variable is unset."""
    return user_group_mention(_variable(variable))


class MonitoredDAG(DAG):
    """
    DAG with automatic Slack notifications on failure, success, and SLA miss.
    Posts only when the Slack connection and a channel are configured (see
    the module docstring); otherwise it logs and carries on.

    All notifications for one DAG run share a single Slack thread when
    ``thread_markers`` is set. The first alert opens it and stores a marker in
    S3 so later alerts for the same run — a cleared run failing again, a
    subsequent success, triage replies — are appended to it. Without it, each
    alert opens its own thread.

    On failure the callback also triggers the triage DAG, which reads the
    failed tasks' logs, posts the clues and a diagnosis into the thread, and
    files or updates an issue. DAG-level callbacks run inside the
    dag-processor with a hard timeout, so nothing slow happens here.

    Extra constructor kwargs:
        slack_conn_id: Slack connection for the alerts.
        slack_channel_variable: Airflow Variable holding the alert channel ID.
        slack_channel: pin the alert channel instead of reading the Variable.
        thread_markers: `ThreadMarkerStore` holding one thread marker per DAG run.
        environment_variable: Airflow Variable holding the environment name
            shown in alerts; "Unknown" without it.
        alert_on_failure / alert_on_success / alert_on_sla_miss: which events post.
        slack_blocks: custom (event, context) -> (blocks, reply_blocks) builder.
        triage_on_failure: trigger the triage DAG on failure (default True).
        triage_dag_id: the triage DAG to trigger; without one, failures are
            not triaged.
        user_group_tags: DAG tag -> Airflow Variable holding the user group ID
            to mention on failures and SLA misses; empty by default.
        saying: ``(dag_id, run_id) -> str`` picking a line for the failure
            alert's footer; omitted by default. The caller owns the text.
    """

    def __init__(self, *args, **kwargs):
        self._slack = SlackTarget(
            conn_id=kwargs.pop("slack_conn_id", None) or "",
            channel_variable=kwargs.pop("slack_channel_variable", None),
            channel_override=kwargs.pop("slack_channel", None),
        )

        self.environment_variable: str | None = kwargs.pop("environment_variable", None)
        self.thread_markers: ThreadMarkerStore | None = kwargs.pop("thread_markers", None)
        self.triage_on_failure = kwargs.pop("triage_on_failure", True)
        self.triage_dag_id = kwargs.pop("triage_dag_id", None)
        self.user_group_tags = dict(kwargs.pop("user_group_tags", None) or {})
        self.saying: SayingPicker | None = kwargs.pop("saying", None)
        self.alert_on_failure = kwargs.pop("alert_on_failure", True)
        self.alert_on_success = kwargs.pop("alert_on_success", False)
        self.alert_on_sla_miss = kwargs.pop("alert_on_sla_miss", False)
        self.slack_blocks: SlackBlocksBuilder | None = kwargs.pop("slack_blocks", None)

        if self.alert_on_failure:
            kwargs.setdefault("on_failure_callback", self._on_failure)
        if self.alert_on_success:
            kwargs.setdefault("on_success_callback", self._on_success)
        if self.alert_on_sla_miss:
            kwargs.setdefault("sla_miss_callback", self._on_sla_miss)

        super().__init__(*args, **kwargs)

    @property
    def _triage_enabled(self) -> bool:
        return bool(self.triage_on_failure and self.triage_dag_id)

    # ─────────────────────────────────────────────────────────────────────────
    # Public API
    # ─────────────────────────────────────────────────────────────────────────

    def notify_slack(
        self,
        blocks: SlackBlocks,
        reply_blocks: SlackBlocks | None = None,
        channel: str | None = None,
        slack_conn_id: str | None = None,
        reply_file: dict[str, str] | None = None,
        thread_ts: str | None = None,
        dag_run: Any | None = None,
    ) -> str | None:
        """Send a Slack message (with optional threaded reply).

        thread_ts posts the message as a reply in that thread instead of
        starting a new one; reply_blocks and reply_file always land in the
        thread (the new message's, or thread_ts).

        dag_run (compatibility with callers predating thread markers) makes
        every post for that DAG run share one thread: the run's thread marker
        is looked up and used as thread_ts, and a post that opens a new thread
        records one. Ignored when thread_ts is given or an explicit channel
        differs from the marker's.

        reply_file uploads a file into the thread (needs the `files:write`
        bot scope): {"filename": ..., "content": ..., "title": ...}. Upload
        failure is logged, never fatal.

        Returns the thread's ts (parent message) or None when nothing was
        posted: no channel configured, no Slack provider or connection, or
        Slack rejected the post.
        """
        conn_id = slack_conn_id or self._slack.conn_id
        existing = None
        if dag_run is not None and not thread_ts:
            existing = self._marker_for(dag_run)
            if existing and (not channel or channel == existing.channel):
                channel, thread_ts = existing.channel, existing.thread_ts
        channel = channel or self._slack.channel
        if not channel:
            log.warning("No Slack channel configured; skipping Slack notify")
            return None
        if not conn_id:
            log.warning("No Slack connection configured; skipping Slack notify")
            return None

        try:
            hook = _slack_hook(conn_id)
        except Exception as exc:  # missing provider or misconfigured connection
            log.warning(
                "Slack connection '%s' unavailable; skipping Slack notify: %s",
                conn_id,
                exc,
            )
            return None

        try:
            message: dict[str, Any] = {
                "channel": channel,
                "text": self._fallback_text(blocks),
                "blocks": blocks,
            }
            if thread_ts:
                message["thread_ts"] = thread_ts

            response = hook.call("chat.postMessage", json=message)
            if not thread_ts:
                thread_ts = response.get("ts")
                if dag_run is not None and thread_ts and existing is None:
                    self._record_thread(dag_run, channel, thread_ts)

            if reply_blocks:
                hook.call(
                    "chat.postMessage",
                    json={
                        "channel": channel,
                        "thread_ts": thread_ts,
                        "text": "Details",
                        "blocks": reply_blocks,
                    },
                )

            if reply_file:
                try:
                    hook.client.files_upload_v2(
                        channel=channel,
                        thread_ts=thread_ts,
                        **reply_file,
                    )
                except Exception as exc:  # noqa: BLE001 — file is best-effort
                    log.warning("Slack file upload failed (message was posted): %s", exc)
            return thread_ts
        except Exception as exc:
            log.warning(
                "Slack notify failed via conn '%s'; continuing without Slack: %s",
                conn_id,
                exc,
            )
            return None

    # ─────────────────────────────────────────────────────────────────────────
    # Callbacks
    # ─────────────────────────────────────────────────────────────────────────

    def _on_failure(self, context: dict[str, Any]) -> None:
        self._notify("failure", context)

    def _on_success(self, context: dict[str, Any]) -> None:
        self._notify("success", context)

    def _on_sla_miss(self, dag, task_list, blocking_task_list, slas, blocking_tis) -> None:
        # Note: sla_miss_callback is deprecated in Airflow 3.x (use "deadline alerts")
        self._notify(
            "sla_miss",
            {
                "dag": dag,
                "dag_id": getattr(dag, "dag_id", None),
                "task_list": task_list,
                "blocking_task_list": blocking_task_list,
                "slas": slas,
                "blocking_tis": blocking_tis,
            },
        )

    def _notify(self, event: str, context: dict[str, Any]) -> None:
        blocks, reply_blocks = self._build_blocks(event, context)
        dag_id, run_id = self._run_identity(context)

        # One thread per DAG run: a cleared run that fails again, or later
        # succeeds, lands in the thread its first alert opened.
        marker = self._read_marker(dag_id, run_id) if dag_id and run_id else None
        channel = marker.channel if marker else self._slack.channel
        # Resolved once: a Variable that reads None here must not be re-read
        # inside notify_slack and post to a channel the triage conf never saw.
        thread_ts = (
            self.notify_slack(
                blocks,
                reply_blocks,
                channel=channel,
                thread_ts=marker.thread_ts if marker else None,
            )
            if channel
            else None
        )
        log.info(
            "Dagfather notify event=%s dag_id=%s run_id=%s thread_ts=%s new_thread=%s",
            event,
            dag_id,
            run_id,
            thread_ts,
            marker is None,
        )
        if not dag_id or not run_id:
            return

        if thread_ts and marker is None and channel:
            marker = ThreadMarker(
                dag_id=dag_id,
                run_id=run_id,
                channel=channel,
                thread_ts=thread_ts,
            )
            if not self._write_marker(marker):
                # The write is conditional: a False with a marker now present
                # means an overlapping callback for this run beat us to it and
                # has already triggered triage. Any other failure (no bucket,
                # S3 down) still goes on to trigger.
                winner = self._read_marker(dag_id, run_id)
                if winner is not None:
                    log.warning(
                        "Dagfather: thread %s for %s/%s already recorded by a "
                        "concurrent callback; skipping duplicate triage",
                        winner.thread_ts,
                        dag_id,
                        run_id,
                    )
                    return

        if event == "failure" and self._triage_enabled:
            # Everything slow (logs, Glue, GitHub, the AI agent) happens in
            # the triage DAG; the callback only hands over the run identity.
            # Slack being down must not also lose the issue and the diagnosis:
            # without a thread the triage DAG's clues post opens one.
            trigger_triage_dag(
                triage_conf(
                    dag_id=dag_id,
                    run_id=run_id,
                    channel=channel or "",
                    thread_ts=marker.thread_ts if marker else "",
                    dag_run_url=self._dag_run_url(context.get("dag_run")),
                    reason=self._reason_text(context),
                    environment=self._get_environment(),
                ),
                self.triage_dag_id,
            )

    def _read_marker(self, dag_id: str, run_id: str) -> ThreadMarker | None:
        return self.thread_markers.read(dag_id, run_id) if self.thread_markers else None

    def _write_marker(self, marker: ThreadMarker) -> bool:
        return self.thread_markers.write(marker) if self.thread_markers else False

    def _marker_for(self, dag_run: Any) -> ThreadMarker | None:
        dag_id = getattr(dag_run, "dag_id", None)
        run_id = getattr(dag_run, "run_id", None)
        if not dag_id or not run_id:
            return None
        return self._read_marker(str(dag_id), str(run_id))

    def _record_thread(self, dag_run: Any, channel: str, thread_ts: str) -> None:
        dag_id = getattr(dag_run, "dag_id", None)
        run_id = getattr(dag_run, "run_id", None)
        if dag_id and run_id:
            self._write_marker(
                ThreadMarker(
                    dag_id=str(dag_id),
                    run_id=str(run_id),
                    channel=channel,
                    thread_ts=thread_ts,
                )
            )

    @staticmethod
    def _run_identity(context: dict[str, Any]) -> tuple[str | None, str | None]:
        dag_run = context.get("dag_run")
        dag_id = (
            getattr(context.get("dag"), "dag_id", None)
            or context.get("dag_id")
            or getattr(dag_run, "dag_id", None)
        )
        run_id = getattr(dag_run, "run_id", None) or context.get("run_id")
        return (str(dag_id) if dag_id else None, str(run_id) if run_id else None)

    @staticmethod
    def _reason_text(context: dict[str, Any]) -> str | None:
        """Whatever Airflow gave us about why the run failed (3.x: ``reason``)."""
        for key in ("exception", "reason"):
            value = context.get(key)
            if value:
                return str(value)[:2000]
        return None

    # ─────────────────────────────────────────────────────────────────────────
    # Block Building
    # ─────────────────────────────────────────────────────────────────────────

    def _get_user_group_mentions(self) -> str:
        """Slack user group mentions for the DAG's tags (see ``user_group_tags``).

        A tag whose Variable is unset adds no mention.
        """
        mentions = []
        for tag in self.tags or ():
            variable = self.user_group_tags.get(str(getattr(tag, "value", tag)))
            if variable and (mention := user_group_mention(_variable(variable))):
                mentions.append(mention)
        return " ".join(mentions)

    def _build_blocks(
        self, event: str, context: dict[str, Any]
    ) -> tuple[SlackBlocks, SlackBlocks | None]:
        if self.slack_blocks:
            return self.slack_blocks(event, context)

        dag_run = context.get("dag_run")
        dag_id = getattr(context.get("dag"), "dag_id", None) or context.get("dag_id")
        run_id = getattr(dag_run, "run_id", None) or context.get("run_id")

        if event == "failure":
            return self._build_failure_blocks(context, dag_id, run_id)

        icons = {"success": ":white_check_mark:", "sla_miss": ":warning:"}
        verbs = {"success": "succeeded", "sla_miss": "missed SLA"}
        main_blocks = [sb.header(f"{icons[event]} DAG {dag_id} {verbs[event]}")]

        if event == "sla_miss":
            if mentions := self._get_user_group_mentions():
                main_blocks.append(sb.section(f"*CC:* {mentions}"))

        if dag_run_url := self._dag_run_url(dag_run):
            main_blocks.append(sb.actions(sb.button("View DAG Run", dag_run_url)))

        if event != "sla_miss":
            return main_blocks, None

        event_dt, runtime = self._get_timing(event, context, dag_run)
        reply_blocks = self._build_reply_blocks(
            event_dt=event_dt,
            runtime=runtime,
            run_id=run_id,
            dag_conf=getattr(dag_run, "conf", None) or {},
        )

        return main_blocks, reply_blocks

    def _build_failure_blocks(
        self, context: dict[str, Any], dag_id: str | None, run_id: str | None
    ) -> tuple[SlackBlocks, SlackBlocks | None]:
        """Compact thread root: which DAG, when, and what Airflow reported.

        Built only from what the callback has at hand; the triage DAG follows
        up in the thread with the clues (root task, logs, params), the GitHub
        issue and the AI diagnosis.
        """
        dag_run = context.get("dag_run")
        failed_at, runtime = self._get_timing("failure", context, dag_run)
        when = self._slack_date(failed_at)
        if runtime is not None:
            when += f" after {self._fmt_duration(runtime)}"
        lines = [
            f"*When:* {when}",
            f"*Failure:* {self._failure_summary(context, dag_id, run_id)}",
            f"*Run:* `{run_id or 'Unknown'}` · {self._get_environment()}",
        ]
        if mentions := self._get_user_group_mentions():
            lines.append(f"*CC:* {mentions}")

        blocks = [
            sb.header(f":rotating_light: DAG {dag_id} failed"),
            sb.section("\n".join(lines)),
        ]
        if url := self._dag_run_url(dag_run):
            blocks.append(sb.actions(sb.button("View DAG Run", url)))
        notes = [f"_{self.saying(dag_id, run_id)}_"] if self.saying else []
        if self._triage_enabled:
            notes.append(
                ":mag: Clues, the GitHub issue and an AI diagnosis will follow in this thread."
            )
        if notes:
            blocks.append(sb.context("\n".join(notes)))

        # With triage on, the clues reply carries the DAG parameters.
        dag_conf = getattr(dag_run, "conf", None) or {}
        if self._triage_enabled or not dag_conf:
            return blocks, None
        return blocks, [sb.section("*DAG Parameters*"), sb.kv_table(dag_conf)]

    @classmethod
    def _failure_summary(
        cls, context: dict[str, Any], dag_id: str | None, run_id: str | None
    ) -> str:
        """One line from the callback's ``reason`` and task instance.

        Airflow 3 passes the last failed task for ``task_failure`` (not
        necessarily the root cause — the clues name that), the still-running
        task for ``timed_out`` and the blocked task for ``all_tasks_deadlocked``.
        """
        reason = cls._reason_text(context) or ""
        ti = context.get("ti") or context.get("task_instance")
        task = cls._task_mention(ti, dag_id, run_id)
        if reason == "task_failure":
            if not task:
                return "a task failed"
            try_number = getattr(ti, "try_number", None)
            if isinstance(try_number, int) and try_number > 1:
                return f"task {task} failed on try {try_number}"
            return f"task {task} failed"
        if reason == "timed_out":
            return "DAG run timed out" + (f" while {task} was running" if task else "")
        if reason == "all_tasks_deadlocked":
            return "tasks deadlocked" + (f" at {task}" if task else "")
        if reason:
            return f"`{sb.escape(sb.clip(reason, 300))}`"
        return "unknown"

    @staticmethod
    def _task_mention(ti: Any, dag_id: str | None, run_id: str | None) -> str | None:
        """``<task page|task_id>`` (``[n]`` for mapped tasks), or None without a task."""
        task_id = getattr(ti, "task_id", None)
        if not task_id:
            return None
        map_index = getattr(ti, "map_index", -1)
        if not isinstance(map_index, int):
            map_index = -1
        label = sb.escape(f"{task_id}[{map_index}]" if map_index >= 0 else task_id)
        url = task_instance_url(dag_id, run_id, task_id, map_index)
        return f"<{url}|{label}>" if url else f"`{label}`"

    @classmethod
    def _slack_date(cls, dt: datetime | None) -> str:
        """Slack date token (rendered in each reader's time zone), UTC fallback."""
        fallback = cls._format_datetime(dt)
        if not isinstance(dt, datetime):
            return fallback
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=UTC)
        return f"<!date^{int(dt.timestamp())}^{{date_short_pretty}} at {{time}}|{fallback}>"

    def _build_reply_blocks(
        self,
        event_dt: datetime | None,
        runtime: timedelta | None,
        run_id: str | None,
        dag_conf: dict,
    ) -> SlackBlocks:
        """Details reply for SLA misses (failures put this in the root)."""
        blocks = sb.fields(
            [
                ("Event Time", f"`{self._format_datetime(event_dt)}`"),
                ("Lifespan", f"`{self._fmt_duration(runtime)}`"),
                ("Run ID", f"`{run_id or 'Unknown'}`"),
                ("Airflow Environment", f"`{self._get_environment()}`"),
            ]
        )

        if dag_conf:
            blocks.append(sb.section("*DAG Parameters*"))
            blocks.append(sb.kv_table(dag_conf))

        return blocks

    # ─────────────────────────────────────────────────────────────────────────
    # Helpers
    # ─────────────────────────────────────────────────────────────────────────

    @staticmethod
    def _fallback_text(blocks: SlackBlocks) -> str:
        for block in blocks:
            for key in ("header", "section"):
                if block.get("type") == key:
                    text = (block.get("text") or {}).get("text", "")
                    if text.strip():
                        return text.strip()
        return "Airflow notification"

    @staticmethod
    def _dag_run_url(dag_run: Any) -> str | None:
        dag_id = getattr(dag_run, "dag_id", None)
        if not dag_id:
            return None
        return dag_run_url(str(dag_id), getattr(dag_run, "run_id", None))

    @staticmethod
    def _format_datetime(dt: Any) -> str:
        if dt is None:
            return "Unknown"
        if isinstance(dt, datetime):
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=UTC)
            return dt.strftime("%b %d, %Y — %I:%M %p %Z")
        return str(dt)

    @staticmethod
    def _fmt_duration(td: timedelta | None) -> str:
        if td is None:
            return "Unknown"
        total = abs(int(td.total_seconds()))
        h, rem = divmod(total, 3600)
        m, s = divmod(rem, 60)
        return f"{h}h {m}m" if h else f"{m}m {s}s"

    def _get_environment(self) -> str:
        """The environment name from ``environment_variable``, or "Unknown"."""
        if self.environment_variable and (value := _variable(self.environment_variable)):
            return value
        return "Unknown"

    def _get_timing(
        self, event: str, context: dict, dag_run: Any
    ) -> tuple[datetime | None, timedelta | None]:
        event_dt = None
        if event in {"failure", "success"}:
            ti = context.get("task_instance")
            event_dt = getattr(ti, "end_date", None) or getattr(dag_run, "end_date", None)
            if event_dt is None:
                event_dt = datetime.now(UTC)

        start_dt = getattr(dag_run, "start_date", None) if dag_run else None
        if isinstance(start_dt, datetime) and start_dt.tzinfo is None:
            start_dt = start_dt.replace(tzinfo=UTC)

        runtime = None
        if isinstance(start_dt, datetime) and isinstance(event_dt, datetime):
            runtime = event_dt - start_dt

        return event_dt, runtime
