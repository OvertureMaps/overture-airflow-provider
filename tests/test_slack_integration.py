"""MonitoredDAG: the thin Dagfather callback."""

import enum
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest
from overture_core.apis.slack import all_text

from overture_airflow_provider import slack_integration as si
from overture_airflow_provider.slack_integration import (
    MonitoredDAG,
    SlackTarget,
    user_group_mention,
)
from overture_airflow_provider.triage import ThreadMarker

MODULE = "overture_airflow_provider.slack_integration"
DAG_ID = "my_dag"
RUN_ID = "manual__2026-01-01T00:00:00+00:00"
TRIAGE_DAG_ID = "my_triage_dag"
BLOCKS = [{"type": "section", "text": {"type": "mrkdwn", "text": "boom"}}]
# Variable names are the caller's choice; these stand in for any.
VARIABLES = {
    "slack_channel_dagfather": "C-dagfather",
    "slack_channel_bundle_watcher": "C-bundle",
    "slack_user_group_pipeline_watchers": "S1",
}


def _make_dag(**kwargs) -> MonitoredDAG:
    kwargs.setdefault("dag_id", DAG_ID)
    kwargs.setdefault("start_date", datetime(2026, 1, 1, tzinfo=UTC))
    kwargs.setdefault("schedule", None)
    kwargs.setdefault("slack_conn_id", "conn")
    kwargs.setdefault("slack_channel_variable", "slack_channel_dagfather")
    kwargs.setdefault("triage_dag_id", TRIAGE_DAG_ID)
    kwargs.setdefault(
        "user_group_tags", {"airflow-pipeline-watchers": "slack_user_group_pipeline_watchers"}
    )
    return MonitoredDAG(**kwargs)


def _dag_run(**overrides):
    """Stand-in for the Airflow 3 Task SDK DagRun datamodel in callbacks."""
    dag_run = MagicMock(spec=["dag_id", "run_id", "start_date", "end_date", "conf"])
    dag_run.dag_id = DAG_ID
    dag_run.run_id = RUN_ID
    dag_run.start_date = datetime(2026, 1, 1, 10, 0, tzinfo=UTC)
    dag_run.end_date = datetime(2026, 1, 1, 10, 42, tzinfo=UTC)
    dag_run.conf = {"region": "us"}
    for key, value in overrides.items():
        setattr(dag_run, key, value)
    return dag_run


def _failure_context(dag, dag_run=None, ti=None, reason="task_failure"):
    """What Airflow 3's dag-processor hands a DAG-level on_failure_callback:
    the template context of the failed task instance plus ``reason``."""
    if ti is None:
        ti = SimpleNamespace(task_id="load", map_index=-1, try_number=2)
    return {
        "dag": dag,
        "dag_id": dag.dag_id,
        "dag_run": dag_run if dag_run is not None else _dag_run(),
        "run_id": RUN_ID,
        "reason": reason,
        "ti": ti,
        "task_instance": ti,
    }


@pytest.fixture
def variables():
    """Airflow Variables the module reads; tests mutate the dict to unset one."""
    values = dict(VARIABLES)
    with patch(f"{MODULE}._variable", side_effect=values.get):
        yield values


@pytest.fixture
def hook(variables):
    hook = MagicMock()
    hook.call.return_value = {"ts": "111.000"}
    with patch(f"{MODULE}._slack_hook", return_value=hook) as factory:
        hook.factory = factory
        yield hook


@pytest.fixture
def plumbing(variables):
    """Thread-marker and trigger seams around _notify."""
    with (
        patch.object(MonitoredDAG, "_read_marker") as read,
        patch.object(MonitoredDAG, "_write_marker") as write,
        patch(f"{MODULE}.trigger_triage_dag") as trigger,
        patch.object(MonitoredDAG, "_get_environment", return_value="Managed dev"),
        patch.object(MonitoredDAG, "_dag_run_url", return_value="http://af/run"),
        patch(
            f"{MODULE}.task_instance_url",
            side_effect=lambda dag_id, run_id, task_id, map_index=-1: (
                f"http://af/run/tasks/{task_id}"
                + (f"/mapped/{map_index}" if map_index >= 0 else "")
            ),
        ),
    ):
        read.return_value = None
        yield MagicMock(read=read, write=write, trigger=trigger)


class TestNotifySlack:
    def test_posts_new_message_to_the_variable_channel(self, hook):
        dag = _make_dag()

        ts = dag.notify_slack(BLOCKS)

        assert ts == "111.000"
        message = hook.call.call_args.kwargs["json"]
        assert message["channel"] == "C-dagfather"
        assert message["blocks"] == BLOCKS
        assert "thread_ts" not in message

    def test_unset_channel_variable_skips_the_post(self, hook, variables, caplog):
        variables.pop("slack_channel_dagfather")
        dag = _make_dag()

        assert dag.notify_slack(BLOCKS) is None

        hook.call.assert_not_called()
        assert "No Slack channel configured" in caplog.text

    def test_thread_ts_posts_a_reply_and_returns_parent(self, hook):
        dag = _make_dag()
        reply = [{"type": "section", "text": {"type": "mrkdwn", "text": "more"}}]

        ts = dag.notify_slack(BLOCKS, reply_blocks=reply, thread_ts="99.5")

        assert ts == "99.5"
        first, second = (c.kwargs["json"] for c in hook.call.call_args_list)
        assert first["thread_ts"] == "99.5"
        assert second["thread_ts"] == "99.5"
        assert second["blocks"] == reply

    def test_reply_file_is_uploaded_into_thread(self, hook):
        dag = _make_dag()

        dag.notify_slack(BLOCKS, reply_file={"filename": "d.md", "content": "x", "title": "D"})

        kwargs = hook.client.files_upload_v2.call_args.kwargs
        assert kwargs["thread_ts"] == "111.000"
        assert kwargs["filename"] == "d.md"

    def test_file_upload_failure_does_not_lose_message(self, hook):
        dag = _make_dag()
        hook.client.files_upload_v2.side_effect = RuntimeError("missing_scope")

        assert dag.notify_slack(BLOCKS, reply_file={"filename": "d", "content": "x"})

    def test_missing_connection_returns_none(self, variables):
        dag = _make_dag()
        with patch(f"{MODULE}._slack_hook", side_effect=RuntimeError("no conn")):
            assert dag.notify_slack(BLOCKS) is None

    def test_missing_slack_provider_returns_none(self, variables):
        dag = _make_dag()
        with patch(f"{MODULE}._slack_hook", side_effect=ImportError("slack")):
            assert dag.notify_slack(BLOCKS) is None

    def test_slack_provider_is_imported_only_when_posting(self, variables):
        dag = _make_dag()
        with patch.dict("sys.modules", {"airflow.providers.slack.hooks.slack": None}):
            assert dag.notify_slack(BLOCKS) is None

    def test_blank_connection_skips_the_post(self, variables):
        dag = _make_dag(slack_conn_id="")

        with patch(f"{MODULE}._slack_hook") as factory:
            assert dag.notify_slack(BLOCKS) is None

        factory.assert_not_called()

    def test_explicit_channel_and_conn(self, hook):
        dag = _make_dag()

        dag.notify_slack(BLOCKS, channel="C9", slack_conn_id="other")

        hook.factory.assert_called_once_with("other")
        assert hook.call.call_args.kwargs["json"]["channel"] == "C9"

    def test_dag_run_joins_the_runs_thread(self, hook, plumbing):
        """Compatibility kwarg: callers that pass dag_run share the run's thread."""
        dag = _make_dag()
        plumbing.read.return_value = ThreadMarker(DAG_ID, RUN_ID, "C77", "55.5")

        ts = dag.notify_slack(BLOCKS, dag_run=_dag_run())

        assert ts == "55.5"
        plumbing.read.assert_called_once_with(DAG_ID, RUN_ID)
        message = hook.call.call_args.kwargs["json"]
        assert message["channel"] == "C77"
        assert message["thread_ts"] == "55.5"
        plumbing.write.assert_not_called()

    def test_dag_run_without_thread_opens_one_and_records_it(self, hook, plumbing):
        dag = _make_dag()

        ts = dag.notify_slack(BLOCKS, dag_run=_dag_run())

        assert ts == "111.000"
        assert "thread_ts" not in hook.call.call_args.kwargs["json"]
        marker = plumbing.write.call_args.args[0]
        assert (marker.dag_id, marker.run_id) == (DAG_ID, RUN_ID)
        assert (marker.channel, marker.thread_ts) == ("C-dagfather", "111.000")

    def test_explicit_thread_ts_wins_over_dag_run(self, hook, plumbing):
        dag = _make_dag()

        dag.notify_slack(BLOCKS, thread_ts="1.0", dag_run=_dag_run())

        plumbing.read.assert_not_called()
        plumbing.write.assert_not_called()
        assert hook.call.call_args.kwargs["json"]["thread_ts"] == "1.0"

    def test_other_channel_ignores_the_runs_thread(self, hook, plumbing):
        dag = _make_dag()
        plumbing.read.return_value = ThreadMarker(DAG_ID, RUN_ID, "C77", "55.5")

        dag.notify_slack(BLOCKS, channel="C9", dag_run=_dag_run())

        message = hook.call.call_args.kwargs["json"]
        assert message["channel"] == "C9"
        assert "thread_ts" not in message
        plumbing.write.assert_not_called()


class TestFailureCallback:
    """The callback posts, records the thread, and hands off to triage."""

    def test_first_failure_opens_thread_writes_marker_and_triggers(self, hook, plumbing):
        dag = _make_dag()

        dag._on_failure(_failure_context(dag))

        plumbing.read.assert_called_once_with(DAG_ID, RUN_ID)
        parent = hook.call.call_args_list[0].kwargs["json"]
        assert "thread_ts" not in parent
        marker = plumbing.write.call_args.args[0]
        assert marker == ThreadMarker(
            dag_id=DAG_ID,
            run_id=RUN_ID,
            channel="C-dagfather",
            thread_ts="111.000",
            created_at=marker.created_at,
        )
        conf, triage_dag_id = plumbing.trigger.call_args.args
        assert triage_dag_id == TRIAGE_DAG_ID
        assert conf["dag_id"] == DAG_ID
        assert conf["run_id"] == RUN_ID
        assert conf["channel"] == "C-dagfather"
        assert conf["thread_ts"] == "111.000"
        assert conf["dag_run_url"] == "http://af/run"
        assert conf["reason"] == "task_failure"
        assert conf["environment"] == "Managed dev"

    def test_repeat_failure_replies_in_existing_thread(self, hook, plumbing):
        dag = _make_dag()
        plumbing.read.return_value = ThreadMarker(DAG_ID, RUN_ID, "C-old", "42.0")

        dag._on_failure(_failure_context(dag))

        parent = hook.call.call_args_list[0].kwargs["json"]
        assert parent["thread_ts"] == "42.0"
        assert parent["channel"] == "C-old"
        plumbing.write.assert_not_called()
        conf = plumbing.trigger.call_args.args[0]
        assert conf["thread_ts"] == "42.0"
        assert conf["channel"] == "C-old"

    def test_success_lands_in_thread_without_triage(self, hook, plumbing):
        dag = _make_dag(alert_on_success=True)
        plumbing.read.return_value = ThreadMarker(DAG_ID, RUN_ID, "C1", "42.0")

        dag._on_success(_failure_context(dag))

        assert hook.call.call_args.kwargs["json"]["thread_ts"] == "42.0"
        plumbing.trigger.assert_not_called()

    def test_triage_can_be_disabled(self, hook, plumbing):
        dag = _make_dag(triage_on_failure=False)

        dag._on_failure(_failure_context(dag))

        hook.call.assert_called()
        plumbing.write.assert_called_once()
        plumbing.trigger.assert_not_called()

    def test_triage_dag_id_is_a_parameter(self, hook, plumbing):
        dag = _make_dag(triage_dag_id="other_triage")

        dag._on_failure(_failure_context(dag))

        assert plumbing.trigger.call_args.args[1] == "other_triage"

    def test_no_triage_dag_id_means_no_triage(self, hook, plumbing):
        dag = _make_dag(triage_dag_id=None)

        dag._on_failure(_failure_context(dag))

        plumbing.trigger.assert_not_called()

    def test_failed_post_still_triggers_triage_without_thread(self, plumbing, variables):
        """Slack down must not also lose the GitHub issue and the diagnosis."""
        dag = _make_dag()
        with patch(f"{MODULE}._slack_hook", side_effect=RuntimeError("no conn")):
            dag._on_failure(_failure_context(dag))

        plumbing.write.assert_not_called()
        conf = plumbing.trigger.call_args.args[0]
        assert conf["dag_id"] == DAG_ID
        assert conf["run_id"] == RUN_ID
        assert conf["thread_ts"] == ""
        assert conf["channel"] == "C-dagfather"

    def test_unset_channel_does_not_fail_the_callback(self, hook, plumbing, variables):
        """No Variable, no post and no marker; triage still gets the run."""
        variables.pop("slack_channel_dagfather")
        dag = _make_dag()

        dag._on_failure(_failure_context(dag))

        hook.call.assert_not_called()
        plumbing.write.assert_not_called()
        conf = plumbing.trigger.call_args.args[0]
        assert (conf["channel"], conf["thread_ts"]) == ("", "")

    def test_losing_the_marker_race_skips_triage(self, hook, plumbing):
        """Two overlapping callbacks both open a thread; only the one whose
        conditional marker write landed triggers triage."""
        dag = _make_dag()
        winner = ThreadMarker(DAG_ID, RUN_ID, "C1", "0.999")
        plumbing.read.side_effect = [None, winner]
        plumbing.write.return_value = False

        dag._on_failure(_failure_context(dag))

        plumbing.write.assert_called_once()
        assert plumbing.read.call_count == 2
        plumbing.trigger.assert_not_called()

    def test_marker_write_failure_without_a_winner_still_triggers(self, hook, plumbing):
        """S3 down (or no scratch bucket) must not lose the investigation."""
        dag = _make_dag()
        plumbing.write.return_value = False

        dag._on_failure(_failure_context(dag))

        assert plumbing.read.call_count == 2
        conf = plumbing.trigger.call_args.args[0]
        assert conf["thread_ts"] == "111.000"

    def test_missing_run_identity_posts_without_marker(self, hook, plumbing):
        dag = _make_dag()
        context = _failure_context(dag)
        context["dag_run"] = None
        context["run_id"] = None

        dag._on_failure(context)

        hook.call.assert_called()
        plumbing.read.assert_not_called()
        plumbing.write.assert_not_called()
        plumbing.trigger.assert_not_called()


FAILED_AT = datetime(2026, 1, 1, 10, 42, tzinfo=UTC)


def _root_text(blocks) -> str:
    return next(b for b in blocks if b["type"] == "section")["text"]["text"]


class TestBuildBlocks:
    def test_failure_root_is_a_compact_summary(self, plumbing):
        dag = _make_dag()

        blocks, reply = dag._build_blocks("failure", _failure_context(dag))

        assert [b["type"] for b in blocks] == [
            "header",
            "section",
            "actions",
            "context",
        ]
        assert blocks[0]["text"]["text"] == f":rotating_light: DAG {DAG_ID} failed"
        assert _root_text(blocks).split("\n") == [
            f"*When:* <!date^{int(FAILED_AT.timestamp())}^{{date_short_pretty}} "
            "at {time}|Jan 01, 2026 — 10:42 AM UTC> after 42m 0s",
            "*Failure:* task <http://af/run/tasks/load|load> failed on try 2",
            f"*Run:* `{RUN_ID}` · Managed dev",
        ]
        actions = blocks[2]
        assert actions["elements"][0]["text"]["text"] == "View DAG Run"
        assert actions["elements"][0]["url"] == "http://af/run"
        note = blocks[3]["elements"][0]["text"]
        assert "will follow in this thread" in note
        # The clues reply carries the DAG parameters; no separate details post.
        assert reply is None

    @pytest.mark.parametrize(
        ("reason", "ti", "expected"),
        [
            (
                "task_failure",
                SimpleNamespace(task_id="load", map_index=-1, try_number=1),
                "task <http://af/run/tasks/load|load> failed",
            ),
            (
                "task_failure",
                SimpleNamespace(task_id="load", map_index=3, try_number=1),
                "task <http://af/run/tasks/load/mapped/3|load[3]> failed",
            ),
            ("task_failure", SimpleNamespace(), "a task failed"),
            (
                "timed_out",
                SimpleNamespace(task_id="slow", map_index=-1, try_number=1),
                "DAG run timed out while <http://af/run/tasks/slow|slow> was running",
            ),
            ("timed_out", SimpleNamespace(), "DAG run timed out"),
            (
                "all_tasks_deadlocked",
                SimpleNamespace(task_id="stuck", map_index=-1, try_number=1),
                "tasks deadlocked at <http://af/run/tasks/stuck|stuck>",
            ),
            ("something <odd>", SimpleNamespace(), "`something &lt;odd&gt;`"),
            ("", SimpleNamespace(), "unknown"),
        ],
    )
    def test_failure_line_per_reason(self, plumbing, reason, ti, expected):
        dag = _make_dag()

        blocks, _ = dag._build_blocks("failure", _failure_context(dag, ti=ti, reason=reason))

        assert f"*Failure:* {expected}\n" in _root_text(blocks)

    def test_failure_root_mentions_the_group_of_a_tagged_dag(self, plumbing):
        dag = _make_dag(tags=["airflow-pipeline-watchers"])

        blocks, _ = dag._build_blocks("failure", _failure_context(dag))

        assert _root_text(blocks).endswith("\n*CC:* <!subteam^S1>")

    def test_untagged_dag_mentions_nobody(self, plumbing):
        dag = _make_dag(tags=["other"])

        blocks, _ = dag._build_blocks("failure", _failure_context(dag))

        assert "*CC:*" not in _root_text(blocks)

    def test_unset_group_variable_mentions_nobody(self, plumbing, variables):
        variables.pop("slack_user_group_pipeline_watchers")
        dag = _make_dag(tags=["airflow-pipeline-watchers"])

        blocks, _ = dag._build_blocks("failure", _failure_context(dag))

        assert "*CC:*" not in _root_text(blocks)

    def test_user_group_tags_map_a_tag_to_a_variable(self, plumbing, variables):
        variables["my_group"] = "S9"
        dag = _make_dag(tags=["mine"], user_group_tags={"mine": "my_group"})

        assert dag._get_user_group_mentions() == "<!subteam^S9>"

    def test_enum_tags_match_by_value(self, plumbing):
        class Tag(enum.StrEnum):
            WATCHERS = "airflow-pipeline-watchers"

        dag = _make_dag()
        dag.tags = {Tag.WATCHERS}

        assert dag._get_user_group_mentions() == "<!subteam^S1>"

    def test_sla_miss_mentions_the_group(self, plumbing):
        dag = _make_dag(tags=["airflow-pipeline-watchers"])

        blocks, _ = dag._build_blocks("sla_miss", _failure_context(dag))

        assert blocks[1]["text"]["text"] == "*CC:* <!subteam^S1>"

    def test_saying_is_opt_in(self, plumbing):
        picker = MagicMock(return_value="Leave the gun.")
        dag = _make_dag(saying=picker)

        blocks, _ = dag._build_blocks("failure", _failure_context(dag))

        picker.assert_called_once_with(DAG_ID, RUN_ID)
        assert blocks[3]["elements"][0]["text"].startswith("_Leave the gun._\n")

    def test_failure_without_saying_or_triage_has_no_footer(self, plumbing):
        dag = _make_dag(triage_on_failure=False)

        blocks, _ = dag._build_blocks("failure", _failure_context(dag))

        assert [b["type"] for b in blocks] == ["header", "section", "actions"]

    def test_failure_without_triage_replies_with_params(self, plumbing):
        dag = _make_dag(triage_on_failure=False)

        blocks, reply = dag._build_blocks("failure", _failure_context(dag))

        assert "will follow in this thread" not in "\n".join(all_text(blocks))
        assert reply[0]["text"]["text"] == "*DAG Parameters*"
        assert reply[1]["type"] == "table"

    def test_failure_without_triage_or_params_has_no_reply(self, plumbing):
        dag = _make_dag(triage_on_failure=False)
        context = _failure_context(dag, dag_run=_dag_run(conf={}))

        _, reply = dag._build_blocks("failure", context)

        assert reply is None

    def test_success_has_no_reply(self, plumbing):
        dag = _make_dag()

        blocks, reply = dag._build_blocks("success", _failure_context(dag))

        assert blocks[0]["text"]["text"] == f":white_check_mark: DAG {DAG_ID} succeeded"
        assert [b["type"] for b in blocks] == ["header", "actions"]
        assert reply is None

    def test_sla_miss_keeps_its_details_reply(self, plumbing):
        dag = _make_dag()

        blocks, reply = dag._build_blocks("sla_miss", _failure_context(dag))

        assert blocks[0]["text"]["text"] == f":warning: DAG {DAG_ID} missed SLA"
        labels = [f["text"].split("\n")[0] for f in reply[0]["fields"]]
        assert labels == [
            "*Event Time*",
            "*Lifespan*",
            "*Run ID*",
            "*Airflow Environment*",
        ]

    def test_fallback_text_uses_header(self, plumbing):
        dag = _make_dag()
        blocks, _ = dag._build_blocks("failure", _failure_context(dag))
        assert MonitoredDAG._fallback_text(blocks) == (f":rotating_light: DAG {DAG_ID} failed")

    def test_custom_builder_wins(self):
        builder = MagicMock(return_value=([{"type": "divider"}], None))
        dag = _make_dag(slack_blocks=builder)

        assert dag._build_blocks("failure", {}) == ([{"type": "divider"}], None)
        builder.assert_called_once_with("failure", {})


class TestChannelsAndVariables:
    def test_channel_comes_from_the_named_variable(self, variables):
        target = SlackTarget("conn", channel_variable="slack_channel_bundle_watcher")

        assert target.channel == "C-bundle"

    def test_unset_variable_is_none_and_logged(self, variables, caplog):
        variables.pop("slack_channel_bundle_watcher")
        target = SlackTarget("conn", channel_variable="slack_channel_bundle_watcher")

        assert target.channel is None
        assert "slack_channel_bundle_watcher" in caplog.text

    def test_no_variable_and_no_override_is_none(self, variables):
        assert SlackTarget("conn").channel is None

    def test_override_wins_over_the_variable(self, variables):
        target = SlackTarget("conn", "slack_channel_dagfather", channel_override="C-pinned")

        assert target.channel == "C-pinned"

    def test_dag_without_channel_config_skips_the_post(self, variables):
        dag = MonitoredDAG(dag_id=DAG_ID, schedule=None)

        with patch(f"{MODULE}._slack_hook") as factory:
            assert dag.notify_slack(BLOCKS) is None

        factory.assert_not_called()

    def test_slack_channel_kwarg_pins_the_channel(self, variables):
        variables.clear()
        dag = _make_dag(slack_channel="C-pinned")

        assert dag._slack.channel == "C-pinned"

    def test_markers_go_through_the_callers_store(self):
        store = MagicMock()
        dag = _make_dag(thread_markers=store)
        marker = ThreadMarker(DAG_ID, RUN_ID, "C1", "1.0")

        assert dag._read_marker(DAG_ID, RUN_ID) is store.read.return_value
        assert dag._write_marker(marker) is store.write.return_value
        store.read.assert_called_once_with(DAG_ID, RUN_ID)
        store.write.assert_called_once_with(marker)

    def test_without_a_store_there_are_no_markers(self):
        dag = _make_dag()

        assert dag._read_marker(DAG_ID, RUN_ID) is None
        assert dag._write_marker(ThreadMarker(DAG_ID, RUN_ID, "C1", "1.0")) is False

    def test_user_group_mention_from_variable(self, variables):
        assert si.user_group_mention_from_variable("slack_user_group_pipeline_watchers") == (
            "<!subteam^S1>"
        )
        variables.pop("slack_user_group_pipeline_watchers")
        assert si.user_group_mention_from_variable("slack_user_group_pipeline_watchers") == ""
        assert user_group_mention("S1") == "<!subteam^S1>"
        assert user_group_mention(None) == ""

    @pytest.mark.parametrize(
        ("value", "expected"), [("C1", "C1"), ("  C1 \n", "C1"), ("", None), (None, None)]
    )
    def test_variable_value_is_stripped_and_blank_is_unset(self, value, expected):
        with patch("airflow.sdk.Variable.get", return_value=value):
            assert si._variable("v") == expected

    def test_unreadable_variable_is_none(self):
        with patch("airflow.sdk.Variable.get", side_effect=RuntimeError("no db")):
            assert si._variable("v") is None

    def test_environment_label_comes_from_the_named_variable(self):
        dag = _make_dag(environment_variable="my_env_var")
        with patch(f"{MODULE}._variable", side_effect={"my_env_var": "dev"}.get):
            assert dag._get_environment() == "dev"
        with patch(f"{MODULE}._variable", return_value=None):
            assert dag._get_environment() == "Unknown"

    def test_environment_label_is_unknown_without_a_variable(self):
        with patch(f"{MODULE}._variable") as variable:
            assert _make_dag()._get_environment() == "Unknown"
        variable.assert_not_called()


class TestHelpers:
    def test_run_identity_prefers_dag_then_context(self):
        dag = _make_dag()
        assert MonitoredDAG._run_identity(_failure_context(dag)) == (DAG_ID, RUN_ID)
        assert MonitoredDAG._run_identity({"dag_id": "x", "run_id": "r"}) == ("x", "r")
        assert MonitoredDAG._run_identity({}) == (None, None)

    def test_reason_text_prefers_exception(self):
        assert MonitoredDAG._reason_text({"exception": ValueError("x"), "reason": "r"}) == "x"
        assert MonitoredDAG._reason_text({"reason": "task_failure"}) == "task_failure"
        assert MonitoredDAG._reason_text({}) is None

    def test_dag_run_url_is_airflow_3_run_page(self):
        dag = _make_dag()
        with patch("overture_airflow_provider.airflow_urls.conf") as conf:
            conf.get.side_effect = lambda section, key, fallback="": (
                "https://af.example/" if section == "api" else ""
            )
            url = dag._dag_run_url(_dag_run())
        assert url == (
            "https://af.example/dags/my_dag/runs/manual__2026-01-01T00%3A00%3A00%2B00%3A00"
        )
        assert "grid" not in url and "dag_run_id" not in url

    def test_dag_run_url_none_without_dag_id(self):
        assert MonitoredDAG._dag_run_url(None) is None
        assert MonitoredDAG._dag_run_url(SimpleNamespace(run_id="r")) is None

    def test_fmt_duration(self):
        assert MonitoredDAG._fmt_duration(timedelta(hours=2, minutes=5)) == "2h 5m"
        assert MonitoredDAG._fmt_duration(timedelta(seconds=75)) == "1m 15s"
        assert MonitoredDAG._fmt_duration(None) == "Unknown"
