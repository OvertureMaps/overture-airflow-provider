# Slack notifications

`MonitoredDAG` is a `DAG` subclass that posts Slack alerts for failures, successes and SLA misses, keeps one Slack thread per DAG run, and hands failures to a triage DAG.

```python
from overture_airflow_provider.slack_integration import MonitoredDAG

with MonitoredDAG(dag_id="my_dag", schedule=None, alert_on_failure=True):
    ...
```

Install the Slack provider with `pip install "airflow-provider-overture[slack]"`. It is imported when a notification is sent, so DAG files parse without it.

## Configuration

Nothing is compiled in. Channels and the user group come from Airflow Variables, read when a notification is sent and never at parse time.

| Variable | Used for |
|---|---|
| `slack_channel_dagfather` | Failure, success and SLA alerts (`SlackDagFather`) |
| `slack_channel_bundle_watcher` | Bundle diff reports (`SlackBundleWatcher`) |
| `slack_channel_adjudicator` | Adjudicator posts (`SlackAdjudicator`) |
| `slack_user_group_pipeline_watchers` | Slack user group ID mentioned on failures and SLA misses of DAGs tagged `airflow-pipeline-watchers` |

A Variable that is unset, blank or unreadable skips the post and logs a warning. It never fails the DAG. The same holds for a missing Slack connection or Slack provider.

Connection ids default to `slack_dagfather`, `slack_bundle_watcher` and `slack_adjudicator`. `MonitoredDAG(slack_conn_id=..., slack_channel=...)` overrides the connection and pins one DAG to a channel.

`user_group_tags` maps a DAG tag to the Variable holding its user group ID. The default maps `airflow-pipeline-watchers` to `slack_user_group_pipeline_watchers`. `pipeline_watchers_user_group()` returns that ID, or `None`, for code that builds its own messages.

## Failure triage

On failure the callback posts the alert, writes a thread marker to the scratch bucket (`dagfather/threads/`, bucket named by the `managed_bucket_scratch` Variable), and triggers the triage DAG through the Airflow REST API (MWAA `invoke_rest_api` when `AIRFLOW_ENV_NAME` is set, otherwise the local API server). The triage DAG is `triage_dag_id` (default `utility_dag_failure_triage_dag`); `triage_on_failure=False` turns triage off. `overture_airflow_provider.triage` exports the pieces a triage DAG needs: `ThreadMarker`, `read_thread_marker`, `write_thread_marker`, `triage_conf`, `trigger_triage_dag`, `AirflowApi`.

The Block Kit builders come from `overture_core.apis.slack`. `MonitoredDAG(saying=fn)` adds a line of flavor text, `fn(dag_id, run_id) -> str`, to the failure alert. The provider ships none.
