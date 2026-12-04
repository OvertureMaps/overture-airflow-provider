"""Deep links into the Airflow 3 UI.

The React UI routes by path — ``/dags/{dag_id}/runs/{run_id}`` and
``.../tasks/{task_id}[/mapped/{map_index}]`` — and has no redirect for the
2.x ``/dags/{dag_id}/grid?dag_run_id=`` shape, which lands on its 404 page.
The task URL mirrors ``TaskInstance.log_url`` in airflow-core.
"""

from __future__ import annotations

from urllib.parse import quote

from airflow.sdk import conf


def ui_base_url() -> str | None:
    """``[api] base_url`` (3.x), else ``[webserver] base_url``; None when unset."""
    for section in ("api", "webserver"):
        try:
            base = (conf.get(section, "base_url", fallback="") or "").rstrip("/")
        except Exception:  # noqa: BLE001
            base = ""
        if base:
            return base
    return None


def dag_run_url(
    dag_id: str | None, run_id: str | None = None, base_url: str | None = None
) -> str | None:
    """The run's grid page, or the DAG page when ``run_id`` is unknown."""
    base = base_url or ui_base_url()
    if not base or not dag_id:
        return None
    url = f"{base}/dags/{quote(str(dag_id), safe='')}"
    if run_id:
        url += f"/runs/{quote(str(run_id), safe='')}"
    return url


def task_instance_url(
    dag_id: str | None,
    run_id: str | None,
    task_id: str | None,
    map_index: int | None = -1,
    base_url: str | None = None,
) -> str | None:
    """The task instance page (logs tab); mapped instances get ``/mapped/{n}``."""
    if not run_id or not task_id:
        return None
    run = dag_run_url(dag_id, run_id, base_url)
    if not run:
        return None
    url = f"{run}/tasks/{quote(str(task_id), safe='')}"
    if map_index is not None and map_index >= 0:
        url += f"/mapped/{map_index}"
    return url
