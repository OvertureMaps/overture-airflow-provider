"""Slack alert plumbing shared by ``MonitoredDAG`` and a failure-triage DAG.

A DAG-level ``on_failure_callback`` runs inside a dag-processor subprocess
with a hard timeout and, on Airflow 3, without access to the run's task
instances or the failing exception. So the callback only posts the Slack
alert and hands the run id to a triage DAG; everything slow runs there.

This module owns the pieces the callback needs:

- the S3 thread marker that keys one Slack thread per DAG run
- the Airflow REST API transport (MWAA ``invoke_rest_api`` or a local API
  server) used to trigger the triage DAG
- the conf handed to the triage DAG

The triage DAG id is always a parameter; nothing here names one.
"""

from __future__ import annotations

import json
import logging
import os
import re
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from typing import Any
from urllib.parse import quote

logger = logging.getLogger("airflow.task.slack_notifications")


def run_id_key(run_id: str) -> str:
    """run_id as an S3 key segment: percent-encoded so distinct run ids never
    share a marker or output prefix."""
    return quote(run_id, safe="")


def utc_now_iso() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds")


# ---------------------------------------------------------------------------
# Thread markers
# ---------------------------------------------------------------------------


def _error_code(exc: Exception) -> str | None:
    """The AWS error code of a botocore error, or None for any other exception."""
    response = getattr(exc, "response", None)
    if not isinstance(response, dict):
        return None
    error = response.get("Error")
    return error.get("Code") if isinstance(error, dict) else None


@dataclass(frozen=True)
class ThreadMarker:
    """Identity of the Slack thread opened for one DAG run."""

    dag_id: str
    run_id: str
    channel: str
    thread_ts: str
    created_at: str = field(default_factory=utc_now_iso)

    def to_dict(self) -> dict[str, str]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> ThreadMarker:
        return cls(
            dag_id=str(data["dag_id"]),
            run_id=str(data["run_id"]),
            channel=str(data["channel"]),
            thread_ts=str(data["thread_ts"]),
            created_at=str(data.get("created_at") or utc_now_iso()),
        )


@dataclass(frozen=True)
class ThreadMarkerStore:
    """S3 location of the thread markers, one object per DAG run.

    Attributes:
        bucket_variable: Airflow Variable naming the bucket. Read each time a
            marker is accessed, never at DAG parse time.
        prefix: Key prefix of the marker objects within the bucket.
    """

    bucket_variable: str
    prefix: str

    def key(self, dag_id: str, run_id: str) -> str:
        return f"{self.prefix.strip('/')}/{dag_id}/{run_id_key(run_id)}.json"

    def bucket(self) -> str | None:
        """The bucket named by ``bucket_variable``, or None when unavailable."""
        try:
            from airflow.sdk import Variable

            return Variable.get(self.bucket_variable, default=None)  # noqa: AIR003 — resolved when a callback runs, not at parse time
        except Exception as exc:  # noqa: BLE001 — markers are best-effort
            logger.warning("Slack alerts: Variable %s unavailable: %s", self.bucket_variable, exc)
            return None

    def read(self, dag_id: str, run_id: str, bucket: str | None = None) -> ThreadMarker | None:
        """The run's thread marker, or None when there is none (or S3 is unavailable)."""
        bucket = bucket or self.bucket()
        if not bucket:
            return None
        try:
            import boto3

            body = (
                boto3.client("s3")
                .get_object(Bucket=bucket, Key=self.key(dag_id, run_id))["Body"]
                .read()
            )
            return ThreadMarker.from_dict(json.loads(body))
        except Exception as exc:  # noqa: BLE001 — missing marker is the common case
            code = _error_code(exc)
            if code not in ("NoSuchKey", "404"):
                logger.warning(
                    "Slack alerts: thread marker read failed for %s/%s: %s",
                    dag_id,
                    run_id,
                    exc,
                )
            return None

    def write(self, marker: ThreadMarker, bucket: str | None = None) -> bool:
        """Persist the marker unless one already exists; returns False (and logs)
        when it was not written.

        The write is conditional (``IfNoneMatch="*"``) so two overlapping
        callbacks for the same run — a retry, or a cleared run failing again
        before the first marker lands — cannot both claim the thread: the loser
        gets False and should defer to the marker that won.
        """
        bucket = bucket or self.bucket()
        if not bucket:
            return False
        try:
            import boto3

            boto3.client("s3").put_object(
                Bucket=bucket,
                Key=self.key(marker.dag_id, marker.run_id),
                Body=json.dumps(marker.to_dict()).encode(),
                ContentType="application/json",
                IfNoneMatch="*",
            )
            return True
        except Exception as exc:  # noqa: BLE001
            code = _error_code(exc)
            if code in ("PreconditionFailed", "412"):
                logger.info(
                    "Slack alerts: thread marker for %s/%s already exists; keeping it",
                    marker.dag_id,
                    marker.run_id,
                )
            else:
                logger.warning(
                    "Slack alerts: thread marker write failed for %s/%s: %s",
                    marker.dag_id,
                    marker.run_id,
                    exc,
                )
            return False


# ---------------------------------------------------------------------------
# Airflow REST API transport
# ---------------------------------------------------------------------------


class AirflowApi:
    """Minimal client for the Airflow 3 REST API, served under ``/api/v2``, for
    the dag-processor and tasks.

    Paths are relative to ``/api/v2`` (e.g. ``/dags/x/dagRuns``). Use
    `AirflowApi.from_environment()`; it picks the MWAA transport when the
    ``AIRFLOW_ENV_NAME`` env var (set on every MWAA container) is present,
    otherwise the local API server.
    """

    def request(
        self,
        method: str,
        path: str,
        body: dict[str, Any] | None = None,
        params: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        raise NotImplementedError

    @classmethod
    def from_environment(cls) -> AirflowApi:
        env_name = os.environ.get("AIRFLOW_ENV_NAME")
        if env_name:
            return MwaaApi(env_name)
        return LocalApi.from_config()


class MwaaApi(AirflowApi):
    """MWAA ``invoke_rest_api``: needs ``airflow:InvokeRestApi`` on the
    environment ARN for the execution role."""

    def __init__(self, env_name: str):
        self.env_name = env_name

    def request(self, method, path, body=None, params=None):
        import boto3

        kwargs: dict[str, Any] = {
            "Name": self.env_name,
            "Path": path,
            "Method": method,
        }
        if body is not None:
            kwargs["Body"] = body
        if params:
            kwargs["QueryParameters"] = params
        response = boto3.client("mwaa").invoke_rest_api(**kwargs)
        return response.get("RestApiResponse") or {}


class LocalApi(AirflowApi):
    """A local API server (e.g. docker-compose) authenticated with a FAB
    username/password JWT. Credentials default to ``airflow``/``airflow`` and
    can be overridden with ``TRIAGE_API_USER`` / ``TRIAGE_API_PASSWORD``."""

    def __init__(self, base_url: str, username: str, password: str):
        self.base_url = base_url.rstrip("/")
        self.username = username
        self.password = password
        self._token: str | None = None

    @classmethod
    def from_config(cls) -> LocalApi:
        from airflow.sdk import conf

        base_url = ""
        # The execution API URL is the one address every Airflow component
        # (dag-processor included) can reach the API server at.
        exec_url = conf.get("core", "execution_api_server_url", fallback="")
        if exec_url:
            base_url = re.sub(r"/execution/?$", "", exec_url.rstrip("/"))
        if not base_url:
            base_url = conf.get("api", "base_url", fallback="http://localhost:8080")
        return cls(
            base_url=base_url,
            username=os.environ.get("TRIAGE_API_USER", "airflow"),
            password=os.environ.get("TRIAGE_API_PASSWORD", "airflow"),
        )

    def _headers(self) -> dict[str, str]:
        import requests

        if not self._token:
            response = requests.post(
                f"{self.base_url}/auth/token",
                json={"username": self.username, "password": self.password},
                timeout=10,
            )
            response.raise_for_status()
            self._token = response.json()["access_token"]
        return {"Authorization": f"Bearer {self._token}"}

    def request(self, method, path, body=None, params=None):
        import requests

        response = requests.request(
            method,
            f"{self.base_url}/api/v2{path}",
            json=body,
            params=params,
            headers=self._headers(),
            timeout=30,
        )
        response.raise_for_status()
        return response.json() if response.content else {}


# ---------------------------------------------------------------------------
# Triggering the triage DAG (called from the MonitoredDAG failure callback)
# ---------------------------------------------------------------------------


def triage_conf(
    dag_id: str,
    run_id: str,
    channel: str,
    thread_ts: str,
    dag_run_url: str | None = None,
    reason: str | None = None,
    environment: str | None = None,
) -> dict[str, Any]:
    """The conf handed to the triage DAG — identity only; it collects the rest."""
    return {
        "dag_id": dag_id,
        "run_id": run_id,
        "channel": channel,
        "thread_ts": thread_ts,
        "dag_run_url": dag_run_url,
        "reason": reason,
        "environment": environment,
        "requested_at": utc_now_iso(),
    }


def trigger_triage_dag(
    conf: dict[str, Any], triage_dag_id: str, api: AirflowApi | None = None
) -> str | None:
    """Trigger ``triage_dag_id`` for a failed run; returns the new run id.

    Best-effort: any failure is logged and returns None so the Slack alert
    that already went out is never undone. Never triggers triage of the
    triage DAG itself.
    """
    if conf.get("dag_id") == triage_dag_id:
        logger.info("Slack alerts: not triaging the triage DAG")
        return None
    try:
        api = api or AirflowApi.from_environment()
        response = api.request(
            "POST",
            f"/dags/{triage_dag_id}/dagRuns",
            body={"conf": conf, "logical_date": None},
        )
        run_id = response.get("dag_run_id")
        logger.info(
            "Slack alerts: triggered %s run %s for %s/%s",
            triage_dag_id,
            run_id,
            conf.get("dag_id"),
            conf.get("run_id"),
        )
        return run_id
    except Exception as exc:  # noqa: BLE001
        logger.warning(
            "Slack alerts: could not trigger %s for %s/%s (Slack alert already posted): %s",
            triage_dag_id,
            conf.get("dag_id"),
            conf.get("run_id"),
            exc,
        )
        return None
