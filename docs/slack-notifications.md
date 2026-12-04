# Slack notifications

`MonitoredDAG` is a `DAG` subclass that posts Slack alerts for failures, successes and SLA misses, keeps one Slack thread per DAG run, and hands failures to a triage DAG.

```python
from overture_airflow_provider.slack_integration import MonitoredDAG

with MonitoredDAG(
    dag_id="my_dag",
    schedule=None,
    slack_conn_id="my_slack_connection",
    slack_channel_variable="my_alert_channel_variable",
    triage_dag_id="my_triage_dag",
    user_group_tags={"my-watchers-tag": "my_watchers_group_variable"},
):
    ...
```

Install the Slack provider with `pip install "airflow-provider-overture[slack]"`. It is imported when a notification is sent, so DAG files parse without it.

## Configuration

The provider ships no connection ids, Variable names, channels, user groups or DAG ids. The caller supplies each one.

| Argument | Meaning |
|---|---|
| `slack_conn_id` | Airflow connection holding the Slack token |
| `slack_channel_variable` | Airflow Variable holding the alert channel ID |
| `slack_channel` | Pins one DAG to a channel instead of reading the Variable |
| `triage_dag_id` | DAG triggered on failure; without one, failures are not triaged |
| `thread_markers` | `ThreadMarkerStore(bucket_variable, prefix)`: where the per-run thread markers live in S3; without one, each alert opens its own thread |
| `environment_variable` | Airflow Variable holding the environment name shown in alerts; "Unknown" without it |
| `user_group_tags` | DAG tag to the Variable holding the Slack user group ID mentioned on failures and SLA misses; empty by default |
| `saying` | `(dag_id, run_id) -> str`, a line of flavor text for the failure alert; omitted by default |

Variables are read when a notification is sent, never at DAG parse time. A Variable that is unset, blank or unreadable, no `slack_conn_id`, a missing Slack connection or a missing Slack provider skips the post and logs a warning. It never fails the DAG.

`SlackTarget(conn_id, channel_variable, channel_override)` does the same channel lookup for code that posts on its own, such as a DAG task writing a report. `user_group_mention_from_variable(variable)` returns the `<!subteam^ID>` mention for a user group ID held in a Variable, or an empty string when it is unset.

## Failure triage

On failure the callback posts the alert, writes a thread marker, and triggers `triage_dag_id` through the Airflow REST API (MWAA `invoke_rest_api` when `AIRFLOW_ENV_NAME` is set, otherwise the local API server). `triage_on_failure=False` turns triage off.

Thread markers live in S3 and are optional. Pass `thread_markers=ThreadMarkerStore(bucket_variable=..., prefix=...)` to give each DAG run one thread; the caller names the Variable holding the bucket and the key prefix. Without a store, each alert opens its own thread. `overture_airflow_provider.triage` exports the pieces a triage DAG needs: `ThreadMarker`, `ThreadMarkerStore`, `triage_conf`, `trigger_triage_dag`, `AirflowApi`.

The Block Kit builders come from `overture_core.apis.slack`.
