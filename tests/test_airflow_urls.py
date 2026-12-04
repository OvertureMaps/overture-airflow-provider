"""Tests for Airflow 3 UI deep links used in Slack alert posts."""

from unittest.mock import patch

import pytest

from overture_airflow_provider.airflow_urls import (
    dag_run_url,
    task_instance_url,
    ui_base_url,
)

CONF = "overture_airflow_provider.airflow_urls.conf"
RUN_ID = "manual__2026-01-01T00:00:00+00:00"
RUN_Q = "manual__2026-01-01T00%3A00%3A00%2B00%3A00"


def _conf(api="", webserver=""):
    def get(section, key, fallback=""):
        assert key == "base_url"
        return {"api": api, "webserver": webserver}.get(section, fallback)

    return get


class TestUiBaseUrl:
    def test_prefers_api_section_and_strips_slash(self):
        with patch(CONF) as conf:
            conf.get.side_effect = _conf(api="https://af.example/", webserver="x")
            assert ui_base_url() == "https://af.example"

    def test_falls_back_to_webserver(self):
        with patch(CONF) as conf:
            conf.get.side_effect = _conf(webserver="https://old.example")
            assert ui_base_url() == "https://old.example"

    def test_none_when_unset_or_erroring(self):
        with patch(CONF) as conf:
            conf.get.side_effect = _conf()
            assert ui_base_url() is None
        with patch(CONF) as conf:
            conf.get.side_effect = RuntimeError("no config")
            assert ui_base_url() is None


class TestDagRunUrl:
    def test_run_page_quotes_run_id(self):
        assert (
            dag_run_url("my_dag", RUN_ID, base_url="https://af")
            == f"https://af/dags/my_dag/runs/{RUN_Q}"
        )

    def test_dag_page_without_run_id(self):
        assert dag_run_url("my_dag", None, base_url="https://af") == ("https://af/dags/my_dag")

    def test_none_without_base_or_dag_id(self):
        with patch(CONF) as conf:
            conf.get.side_effect = _conf()
            assert dag_run_url("my_dag", RUN_ID) is None
        assert dag_run_url(None, RUN_ID, base_url="https://af") is None

    def test_uses_configured_base_by_default(self):
        with patch(CONF) as conf:
            conf.get.side_effect = _conf(api="https://af.example")
            assert dag_run_url("d", "r") == "https://af.example/dags/d/runs/r"


class TestTaskInstanceUrl:
    def test_task_page(self):
        assert (
            task_instance_url("my_dag", RUN_ID, "grp.task", base_url="https://af")
            == f"https://af/dags/my_dag/runs/{RUN_Q}/tasks/grp.task"
        )

    def test_mapped_task_page(self):
        assert task_instance_url("d", "r", "t", map_index=3, base_url="https://af") == (
            "https://af/dags/d/runs/r/tasks/t/mapped/3"
        )

    @pytest.mark.parametrize("map_index", [-1, None])
    def test_unmapped_has_no_mapped_segment(self, map_index):
        url = task_instance_url("d", "r", "t", map_index=map_index, base_url="https://af")
        assert url == "https://af/dags/d/runs/r/tasks/t"

    def test_none_without_run_or_task(self):
        assert task_instance_url("d", None, "t", base_url="https://af") is None
        assert task_instance_url("d", "r", None, base_url="https://af") is None
        with patch(CONF) as conf:
            conf.get.side_effect = _conf()
            assert task_instance_url("d", "r", "t") is None
