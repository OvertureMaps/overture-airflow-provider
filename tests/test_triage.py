"""Tests for the Dagfather plumbing: thread markers, REST transport, triage trigger."""

import json
from unittest.mock import MagicMock, patch

import pytest

from overture_airflow_provider.triage import (
    AirflowApi,
    LocalApi,
    MwaaApi,
    ThreadMarker,
    ThreadMarkerStore,
    run_id_key,
    triage_conf,
    trigger_triage_dag,
)

DAG_ID = "dataset_osm_ingest_dag"
TRIAGE_DAG_ID = "my_triage_dag"
RUN_ID = "manual__2026-10-10T00:35:00+00:00"
RUN_ID_KEY = "manual__2026-10-10T00%3A35%3A00%2B00%3A00"  # S3 keys
BUCKET = "scratch-bucket"
STORE = ThreadMarkerStore(bucket_variable="my_bucket_var", prefix="my/markers/")


class _ClientError(Exception):
    def __init__(self, code):
        self.response = {"Error": {"Code": code}}


class FakeS3:
    """Just enough S3: get/put with the conditional ``IfNoneMatch="*"`` write."""

    def __init__(self):
        self.objects = {}

    def put_object(self, Bucket, Key, Body, IfNoneMatch=None, **_):
        if Bucket != BUCKET:
            raise _ClientError("NoSuchBucket")
        if IfNoneMatch == "*" and (Bucket, Key) in self.objects:
            raise _ClientError("PreconditionFailed")
        self.objects[(Bucket, Key)] = Body

    def get_object(self, Bucket, Key):
        if (Bucket, Key) not in self.objects:
            raise _ClientError("NoSuchKey")
        return {"Body": MagicMock(read=lambda: self.objects[(Bucket, Key)])}


@pytest.fixture
def s3():
    fake = FakeS3()
    with patch("boto3.client", return_value=fake):
        yield fake


class FakeApi(AirflowApi):
    """Canned REST responses keyed by (method, path)."""

    def __init__(self, responses=None, error=None):
        self.responses = responses or {}
        self.error = error
        self.calls = []

    def request(self, method, path, body=None, params=None):
        self.calls.append((method, path, body, params))
        if self.error:
            raise self.error
        return self.responses.get((method, path), {})


class TestRunIdKeys:
    def test_s3_keys_percent_encode_the_run_id(self):
        assert run_id_key(RUN_ID) == RUN_ID_KEY
        assert STORE.key(DAG_ID, RUN_ID) == f"my/markers/{DAG_ID}/{RUN_ID_KEY}.json"

    def test_distinct_run_ids_never_share_a_key(self):
        assert run_id_key("manual:a") != run_id_key("manual_a")
        assert run_id_key("a/b") != run_id_key("a_b")


class TestThreadMarkerStore:
    def test_bucket_is_read_from_the_named_variable(self):
        with patch("airflow.sdk.Variable.get", return_value="b") as get:
            assert STORE.bucket() == "b"
        get.assert_called_once_with("my_bucket_var", default=None)

    def test_unreadable_variable_is_none(self):
        with patch("airflow.sdk.Variable.get", side_effect=RuntimeError("no db")):
            assert STORE.bucket() is None

    def test_roundtrip(self, s3):
        marker = ThreadMarker(DAG_ID, RUN_ID, "C123", "1700000000.000100")

        assert STORE.write(marker, bucket=BUCKET) is True
        assert STORE.read(DAG_ID, RUN_ID, bucket=BUCKET) == marker

        stored = json.loads(s3.objects[(BUCKET, STORE.key(DAG_ID, RUN_ID))])
        assert stored["thread_ts"] == "1700000000.000100"
        assert stored["created_at"]

    def test_missing_marker_is_none(self, s3):
        assert STORE.read(DAG_ID, "other_run", bucket=BUCKET) is None

    def test_first_write_wins(self, s3):
        """Overlapping callbacks: the second write is rejected and the first
        marker stands, so only one of them triggers triage."""
        first = ThreadMarker(DAG_ID, RUN_ID, "C1", "1.0")
        second = ThreadMarker(DAG_ID, RUN_ID, "C1", "2.0")

        assert STORE.write(first, bucket=BUCKET) is True
        assert STORE.write(second, bucket=BUCKET) is False
        assert STORE.read(DAG_ID, RUN_ID, bucket=BUCKET) == first

    def test_no_bucket_is_a_noop(self):
        with patch.object(ThreadMarkerStore, "bucket", return_value=None):
            assert STORE.read(DAG_ID, RUN_ID) is None
            assert STORE.write(ThreadMarker(DAG_ID, RUN_ID, "C", "1")) is False

    def test_s3_failure_does_not_raise(self, s3):
        marker = ThreadMarker(DAG_ID, RUN_ID, "C", "1")
        assert STORE.write(marker, bucket="no-such-bucket") is False
        assert STORE.read(DAG_ID, RUN_ID, bucket="no-such-bucket") is None

    def test_errors_without_a_response_do_not_raise(self):
        """Non-botocore errors (``response`` missing or None) are plain failures."""
        error = RuntimeError("boom")
        error.response = None
        client = MagicMock()
        client.get_object.side_effect = error
        client.put_object.side_effect = error
        with patch("boto3.client", return_value=client):
            assert STORE.read(DAG_ID, RUN_ID, bucket=BUCKET) is None
            assert STORE.write(ThreadMarker(DAG_ID, RUN_ID, "C", "1"), bucket=BUCKET) is False

    def test_from_dict_tolerates_missing_created_at(self):
        marker = ThreadMarker.from_dict(
            {"dag_id": "d", "run_id": "r", "channel": "C", "thread_ts": 12.5}
        )
        assert marker.thread_ts == "12.5"
        assert marker.created_at


class TestAirflowApi:
    def test_from_environment_picks_mwaa_when_env_name_set(self, monkeypatch):
        monkeypatch.setenv("AIRFLOW_ENV_NAME", "overture-dev")
        api = AirflowApi.from_environment()
        assert isinstance(api, MwaaApi)
        assert api.env_name == "overture-dev"

    def test_from_environment_picks_local_otherwise(self, monkeypatch):
        monkeypatch.delenv("AIRFLOW_ENV_NAME", raising=False)
        monkeypatch.setenv("DAGFATHER_API_USER", "me")
        monkeypatch.setenv("DAGFATHER_API_PASSWORD", "secret")
        conf = MagicMock()
        conf.get.side_effect = lambda section, key, fallback="": {
            ("core", "execution_api_server_url"): "http://api-server:8080/execution/",
        }.get((section, key), fallback)

        with patch("airflow.sdk.conf", conf):
            api = AirflowApi.from_environment()

        assert isinstance(api, LocalApi)
        assert api.base_url == "http://api-server:8080"
        assert (api.username, api.password) == ("me", "secret")

    def test_local_falls_back_to_api_base_url(self, monkeypatch):
        monkeypatch.delenv("AIRFLOW_ENV_NAME", raising=False)
        conf = MagicMock()
        conf.get.side_effect = lambda section, key, fallback="": {
            ("api", "base_url"): "http://localhost:8080/",
        }.get((section, key), fallback)

        with patch("airflow.sdk.conf", conf):
            api = LocalApi.from_config()

        assert api.base_url == "http://localhost:8080"
        assert (api.username, api.password) == ("airflow", "airflow")

    def test_mwaa_request_unwraps_rest_api_response(self):
        client = MagicMock()
        client.invoke_rest_api.return_value = {"RestApiResponse": {"dag_run_id": "manual__x"}}
        with patch("boto3.client", return_value=client):
            result = MwaaApi("env").request(
                "POST", "/dags/x/dagRuns", body={"conf": {}}, params={"a": 1}
            )

        assert result == {"dag_run_id": "manual__x"}
        client.invoke_rest_api.assert_called_once_with(
            Name="env",
            Path="/dags/x/dagRuns",
            Method="POST",
            Body={"conf": {}},
            QueryParameters={"a": 1},
        )

    def test_local_request_authenticates_once(self):
        api = LocalApi("http://af:8080", "u", "p")
        token_resp = MagicMock()
        token_resp.json.return_value = {"access_token": "tok"}
        data_resp = MagicMock(content=b"{}")
        data_resp.json.return_value = {"ok": True}

        with (
            patch("requests.post", return_value=token_resp) as post,
            patch("requests.request", return_value=data_resp) as request,
        ):
            api.request("GET", "/dags")
            api.request("GET", "/dags")

        post.assert_called_once()
        assert post.call_args.args[0] == "http://af:8080/auth/token"
        assert request.call_count == 2
        assert request.call_args.args[1] == "http://af:8080/api/v2/dags"
        assert request.call_args.kwargs["headers"] == {"Authorization": "Bearer tok"}


class TestTriggerTriageDag:
    def test_posts_conf_to_the_given_dag_and_returns_run_id(self):
        api = FakeApi({("POST", f"/dags/{TRIAGE_DAG_ID}/dagRuns"): {"dag_run_id": "manual__t"}})
        conf = triage_conf(DAG_ID, RUN_ID, "C1", "1.0", "http://af", "task_failure", "dev")

        assert trigger_triage_dag(conf, TRIAGE_DAG_ID, api=api) == "manual__t"
        _, _, body, _ = api.calls[0]
        assert body["conf"] == conf
        assert body["logical_date"] is None
        assert conf["requested_at"]

    def test_never_triages_itself(self):
        api = FakeApi()
        conf = triage_conf(TRIAGE_DAG_ID, "r", "C1", "1.0")

        assert trigger_triage_dag(conf, TRIAGE_DAG_ID, api=api) is None
        assert api.calls == []

    def test_api_failure_returns_none(self):
        api = FakeApi(error=RuntimeError("AccessDenied"))
        conf = triage_conf(DAG_ID, RUN_ID, "C", "1")
        assert trigger_triage_dag(conf, TRIAGE_DAG_ID, api=api) is None

    def test_transport_construction_failure_returns_none(self):
        with patch.object(AirflowApi, "from_environment", side_effect=RuntimeError("no conf")):
            conf = triage_conf(DAG_ID, RUN_ID, "C", "1")
            assert trigger_triage_dag(conf, TRIAGE_DAG_ID) is None
