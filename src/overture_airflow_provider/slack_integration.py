"""MonitoredDAG: a DAG subclass with Slack notifications for lifecycle events.

Failure handling is deliberately thin: the callback posts the alert, records
the run's Slack thread, and triggers a triage DAG to do the slow
investigation work.

Nothing organization-specific is compiled in. Channels and the pipeline
watchers user group come from Airflow Variables, resolved when a notification
is sent (never at DAG parse time); an unset Variable or a missing Slack
connection skips the post and logs, and never fails the DAG:

==================================  =======================================
Variable                            Used for
==================================  =======================================
``slack_channel_dagfather``         Failure alerts (`SlackDagFather`)
``slack_channel_bundle_watcher``    Bundle diff reports (`SlackBundleWatcher`)
``slack_channel_adjudicator``       Adjudicator posts (`SlackAdjudicator`)
``slack_user_group_pipeline_watchers``  Slack user group ID mentioned on
                                    failures and SLA misses of tagged DAGs
==================================  =======================================

Needs the ``slack`` extra (``apache-airflow-providers-slack``). The Slack
provider is imported when a notification is sent, so DAG files that import
this module parse on installs without it.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

from overture_core.apis import slack as sb

from overture_airflow_provider._airflow_compat import DAG
from overture_airflow_provider.airflow_urls import dag_run_url, task_instance_url
from overture_airflow_provider.triage import (
    ThreadMarker,
    read_thread_marker,
    triage_conf,
    trigger_triage_dag,
    write_thread_marker,
)

log = logging.getLogger(__name__)

SLACK_CHANNEL_DAGFATHER_VARIABLE = "slack_channel_dagfather"
SLACK_CHANNEL_BUNDLE_WATCHER_VARIABLE = "slack_channel_bundle_watcher"
SLACK_CHANNEL_ADJUDICATOR_VARIABLE = "slack_channel_adjudicator"
SLACK_USER_GROUP_PIPELINE_WATCHERS_VARIABLE = "slack_user_group_pipeline_watchers"

# DAG tag -> Airflow Variable holding the Slack user group ID to mention.
DEFAULT_USER_GROUP_TAGS: Mapping[str, str] = {
    "airflow-pipeline-watchers": SLACK_USER_GROUP_PIPELINE_WATCHERS_VARIABLE,
}

# Triage DAG `MonitoredDAG` triggers on failure unless told otherwise.
DEFAULT_TRIAGE_DAG_ID = "utility_dag_failure_triage_dag"

SlackBlocks = list[dict[str, Any]]
SlackBlocksBuilder = Callable[[str, dict[str, Any]], tuple[SlackBlocks, SlackBlocks | None]]

SayingPicker = Callable[[str | None, str | None], str]

_UNSET = object()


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


class _ChannelVariable:
    """Channel ID read from an Airflow Variable each time it is accessed.

    Works on the class and on instances, so ``SlackAdjudicator.channel`` and
    ``SlackAdjudicator().channel`` both resolve. An instance's
    ``channel_override`` wins when it has one.
    """

    def __init__(self, variable: str):
        self.variable = variable

    def __get__(self, instance: Any, owner: type | None = None) -> str | None:
        override = getattr(instance, "channel_override", None)
        if override:
            return override
        channel = _variable(self.variable)
        if channel is None:
            log.warning(
                "Slack channel not configured: set the Airflow Variable '%s'",
                self.variable,
            )
        return channel


@dataclass(frozen=True)
class SlackDagFather:
    """Dagfather alerts. ``channel_override`` (the ``slack_channel`` kwarg)
    pins one DAG to a fixed channel; otherwise the channel is the
    ``slack_channel_dagfather`` Variable."""

    conn_id: str = "slack_dagfather"
    channel_override: str | None = None
    channel = _ChannelVariable(SLACK_CHANNEL_DAGFATHER_VARIABLE)


@dataclass(frozen=True)
class SlackAdjudicator:
    """Adjudicator posts: channel from ``slack_channel_adjudicator``."""

    conn_id: str = "slack_adjudicator"
    channel_override: str | None = None
    channel = _ChannelVariable(SLACK_CHANNEL_ADJUDICATOR_VARIABLE)


@dataclass(frozen=True)
class SlackBundleWatcher:
    """Bundle diff monitoring reports: channel from ``slack_channel_bundle_watcher``."""

    conn_id: str = "slack_bundle_watcher"
    channel_override: str | None = None
    channel = _ChannelVariable(SLACK_CHANNEL_BUNDLE_WATCHER_VARIABLE)


def user_group_mention(group_id: str | None) -> str:
    """Slack mention of a user group ID, or "" without one.

    To find a user group ID: right-click the @group mention in the Slack web
    UI, "Inspect element", and look for a string like ``S0123456789``.
    """
    return f"<!subteam^{group_id}>" if group_id else ""


def pipeline_watchers_user_group() -> str | None:
    """Slack user group ID of the pipeline watchers, or None when the
    ``slack_user_group_pipeline_watchers`` Variable is unset."""
    return _variable(SLACK_USER_GROUP_PIPELINE_WATCHERS_VARIABLE)


class MonitoredDAG(DAG):
    """
    DAG with automatic Slack notifications on failure, success, and SLA miss.
    Posts only when the Slack connection and the channel Variable are
    configured (see the module docstring); otherwise it logs and carries on.

    All notifications for one DAG run share a single Slack thread. The first
    alert opens it and stores a marker (``dagfather/threads/`` in the scratch
    bucket) so later alerts for the same run — a cleared run failing again, a
    subsequent success, triage replies — are appended to it.

    On failure the callback also triggers the triage DAG, which reads the
    failed tasks' logs, posts the clues and a diagnosis into the thread, and
    files or updates an issue. DAG-level callbacks run inside the
    dag-processor with a hard timeout, so nothing slow happens here.

    Extra constructor kwargs:
        slack_conn_id / slack_channel: override the Dagfather connection/channel.
        alert_on_failure / alert_on_success / alert_on_sla_miss: which events post.
        slack_blocks: custom (event, context) -> (blocks, reply_blocks) builder.
        triage_on_failure: trigger the triage DAG on failure (default True).
        triage_dag_id: the triage DAG to trigger (default `DEFAULT_TRIAGE_DAG_ID`).
        user_group_tags: DAG tag -> Variable holding the user group ID to
            mention (default `DEFAULT_USER_GROUP_TAGS`).
        saying: ``(dag_id, run_id) -> str`` picking a line for the failure
            alert's footer; omitted by default. The caller owns the text.
    """

    def __init__(self, *args, **kwargs):
        slack_conn_id = kwargs.pop("slack_conn_id", _UNSET)
        slack_channel = kwargs.pop("slack_channel", _UNSET)
        self._slack = SlackDagFather(
            conn_id=(SlackDagFather.conn_id if slack_conn_id is _UNSET else slack_conn_id),
            channel_override=None if slack_channel is _UNSET else slack_channel,
        )

        self.triage_on_failure = kwargs.pop("triage_on_failure", True)
        self.triage_dag_id = kwargs.pop("triage_dag_id", DEFAULT_TRIAGE_DAG_ID)
        self.user_group_tags = dict(kwargs.pop("user_group_tags", None) or DEFAULT_USER_GROUP_TAGS)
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
        marker = read_thread_marker(dag_id, run_id) if dag_id and run_id else None
        channel = marker.channel if marker else self._slack.channel
        thread_ts = self.notify_slack(
            blocks,
            reply_blocks,
            channel=channel,
            thread_ts=marker.thread_ts if marker else None,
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
            if not write_thread_marker(marker):
                # The write is conditional: a False with a marker now present
                # means an overlapping callback for this run beat us to it and
                # has already triggered triage. Any other failure (no bucket,
                # S3 down) still goes on to trigger.
                winner = read_thread_marker(dag_id, run_id)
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

    @staticmethod
    def _marker_for(dag_run: Any) -> ThreadMarker | None:
        dag_id = getattr(dag_run, "dag_id", None)
        run_id = getattr(dag_run, "run_id", None)
        if not dag_id or not run_id:
            return None
        return read_thread_marker(str(dag_id), str(run_id))

    @staticmethod
    def _record_thread(dag_run: Any, channel: str, thread_ts: str) -> None:
        dag_id = getattr(dag_run, "dag_id", None)
        run_id = getattr(dag_run, "run_id", None)
        if dag_id and run_id:
            write_thread_marker(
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

    @staticmethod
    def _get_environment() -> str:
        for var, prefix in [
            ("managed_environment", "Managed"),
            ("airflow_env", "Legacy"),
        ]:
            if value := _variable(var):
                return f"{prefix} {value}"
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
