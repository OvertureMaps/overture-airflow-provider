"""Tests for SparkPlatformHandler subclasses."""

import hashlib
import json
from collections.abc import Mapping
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from overture_airflow_provider._airflow_compat import AirflowException
from overture_airflow_provider.spark import SparkFamily, SparkImpl
from overture_airflow_provider.spark_platform_handlers import (
    DatabricksPlatformHandler,
    GluePlatformHandler,
    WherobotsPlatformHandler,
    get_platform_handler,
    registered_catalog_names,
)

_ICEBERG_WHEROBOTS_KEY = "spark.sql.catalog.iceberg_catalog.catalog-impl"
_ICEBERG_WHEROBOTS_IMPL = "org.apache.iceberg.aws.glue.GlueCatalog"


class _AirflowContext(Mapping):
    """A Mapping that is NOT a dict subclass.

    Simulates the Airflow 3.x task Context, which is a Mapping but fails
    ``isinstance(ctx, dict)`` (regression guard for issue #33).
    """

    def __init__(self, data):
        self._data = dict(data)

    def __getitem__(self, key):
        return self._data[key]

    def __iter__(self):
        return iter(self._data)

    def __len__(self):
        return len(self._data)


_DEFAULT_PROVIDER_KEYS = {
    "force_pip_packages": [],
    "databricks_extra_libraries": [],
    "databricks_dbfs_root_template": "dbfs:/FileStore/deploy/{s3_assets_root}",
    "databricks_workspace_scripts_path_template": "/Workspace/Shared/{s3_assets_root}",
    "databricks_cluster_init_script_name": "agnostic_operator_cluster_init_databricks.sh",
    # Opt-out keeps setup_cluster offline; staging has its own tests.
    "databricks_stage_workspace_assets": False,
    "databricks_custom_tags": {},
    "databricks_spark_conf": {},
    "databricks_spark_env_vars": {},
    "codeartifact_domain_owner": "",
    "codeartifact_domain": "",
    "codeartifact_repository": "",
    "codeartifact_region": "us-east-1",
    "codeartifact_maven_repository": "",
    "codeartifact_maven_repository_path": "",
}


def _glue_setup_info(spark_impl_name="GLUE_v5", sedona_version="1.7.0"):
    impl = SparkImpl.from_str(spark_impl_name)
    return {
        **_DEFAULT_PROVIDER_KEYS,
        "job_name": "test.Job",
        "spark_impl": impl,
        "spark_impl_name": spark_impl_name,
        "spark_family": SparkFamily.GLUE,
        "spark_version": impl.get_spark_version(),
        "scala_version": impl.get_scala_version(),
        "python_version": impl.get_python_version(),
        "sedona_version": sedona_version,
        "spark_version_for_sedona": "3.5",
        "geotools_wrapper_version": "28.5",
        "run_identifier": "test.Job/20240101",
        "py_pi_client": MagicMock(),
        "parameters": '{"s3_input": "s3://bucket/in", "s3_output": "s3://bucket/out"}',
        "spark_jar_paths": [],
        "s3_assets_bucket": "test-bucket",
        "s3_assets_root": "spark-agnostic-operator",
        "job_runner_wheel_prefix": None,
        "wherobots_external_id": "",
        "wherobots_role_arn": "",
        "aws_region": "us-east-1",
        "databricks_conf": None,
        "glue_execution_class": "STANDARD",
        "iam_role_name": "AWSGlueServiceRole",
    }


def _databricks_setup_info():
    impl = SparkImpl.DATABRICKS_v15
    return {
        **_DEFAULT_PROVIDER_KEYS,
        "job_name": "test.Job",
        "spark_impl": impl,
        "spark_impl_name": "DATABRICKS_v15",
        "spark_family": SparkFamily.DATABRICKS,
        "spark_version": impl.get_spark_version(),
        "scala_version": impl.get_scala_version(),
        "python_version": impl.get_python_version(),
        "sedona_version": "1.7.0",
        "spark_version_for_sedona": "3.5",
        "geotools_wrapper_version": "28.5",
        "run_identifier": "test.Job/20240101",
        "py_pi_client": MagicMock(),
        "parameters": '{"key": "value"}',
        "spark_jar_paths": [],
        "s3_assets_bucket": "test-bucket",
        "s3_assets_root": "spark-agnostic-operator",
        "job_runner_wheel_prefix": None,
        "wherobots_external_id": "",
        "aws_region": "us-east-1",
        "databricks_conf": {"databricks_conn_id": "databricks_default"},
        "databricks_cloud": "azure",
        "glue_execution_class": "STANDARD",
        "iam_role_name": "AWSGlueServiceRole",
    }


def _wherobots_setup_info():
    impl = SparkImpl.WHEROBOTS_v1_5_0
    return {
        **_DEFAULT_PROVIDER_KEYS,
        "job_name": "test.Job",
        "spark_impl": impl,
        "spark_impl_name": "WHEROBOTS_v1_5_0",
        "spark_family": SparkFamily.WHEROBOTS,
        "spark_version": impl.get_spark_version(),
        "scala_version": impl.get_scala_version(),
        "python_version": impl.get_python_version(),
        "sedona_version": "1.7.0",
        "spark_version_for_sedona": "3.5",
        "geotools_wrapper_version": "28.5",
        "run_identifier": "test.Job/20240101",
        "py_pi_client": MagicMock(),
        "parameters": '{"key": "value"}',
        "spark_jar_paths": [],
        "s3_assets_bucket": "test-bucket",
        "s3_assets_root": "spark-agnostic-operator",
        "job_runner_wheel_prefix": None,
        "wherobots_external_id": "test-external-id",
        "wherobots_role_arn": "arn:aws:iam::123456789012:role/test-role",
        "wherobots_version": "latest",
        "aws_region": "us-east-1",
        "databricks_conf": None,
        "glue_execution_class": "STANDARD",
        "iam_role_name": "AWSGlueServiceRole",
    }


def _mock_iceberg_rest():
    return {
        "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        "spark.sql.defaultCatalog": "iceberg_catalog",
        "spark.sql.catalog.iceberg_catalog": "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.iceberg_catalog.catalog-impl": "org.apache.iceberg.rest.RESTCatalog",
        "spark.sql.catalog.iceberg_catalog.uri": "https://glue.us-west-2.amazonaws.com/iceberg",
        "spark.sql.catalog.iceberg_catalog.warehouse": "123456789012",
        "spark.sql.catalog.iceberg_catalog.rest.sigv4-enabled": "true",
        "spark.sql.catalog.iceberg_catalog.rest.signing-name": "glue",
        "spark.sql.catalog.iceberg_catalog.http-client.apache.max-connections": 3000,
    }


def _mock_iceberg_wherobots(warehouse_path):
    return {
        "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        "spark.sql.defaultCatalog": "iceberg_catalog",
        "spark.sql.catalog.iceberg_catalog": "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.iceberg_catalog.catalog-impl": "org.apache.iceberg.aws.glue.GlueCatalog",
        "spark.sql.catalog.iceberg_catalog.warehouse": warehouse_path,
        "spark.sql.catalog.iceberg_catalog.glue.account-id": "123456789012",
        "spark.sql.catalog.iceberg_catalog.http-client.apache.max-connections": 3000,
    }


class TestRegisteredCatalogNames:
    def test_no_catalogs_returns_empty_set(self):
        assert registered_catalog_names({"spark.sql.extensions": "..."}) == set()

    def test_single_registered_catalog(self):
        conf = {
            "spark.sql.catalog.iceberg_catalog": "org.apache.iceberg.spark.SparkCatalog",
            "spark.sql.catalog.iceberg_catalog.warehouse": "s3://bucket/warehouse",
        }
        assert registered_catalog_names(conf) == {"iceberg_catalog"}

    def test_registration_key_and_default_catalog_are_deduped(self):
        conf = {
            "spark.sql.defaultCatalog": "iceberg_catalog",
            "spark.sql.catalog.iceberg_catalog": "org.apache.iceberg.spark.SparkCatalog",
        }
        assert registered_catalog_names(conf) == {"iceberg_catalog"}

    def test_default_catalog_without_registration_key_still_counted(self):
        conf = {"spark.sql.defaultCatalog": "iceberg_catalog"}
        assert registered_catalog_names(conf) == {"iceberg_catalog"}

    def test_multiple_catalogs_including_s3tables(self):
        conf = {
            "spark.sql.defaultCatalog": "iceberg_catalog",
            "spark.sql.catalog.iceberg_catalog": "org.apache.iceberg.spark.SparkCatalog",
            "spark.sql.catalog.s3tables_catalog": "org.apache.iceberg.spark.SparkCatalog",
            "spark.sql.catalog.s3tables_catalog.warehouse": "arn:aws:s3tables:...",
        }
        assert registered_catalog_names(conf) == {"iceberg_catalog", "s3tables_catalog"}

    def test_dotted_sub_keys_are_not_mistaken_for_registrations(self):
        conf = {
            "spark.sql.catalog.iceberg_catalog": "org.apache.iceberg.spark.SparkCatalog",
            "spark.sql.catalog.iceberg_catalog.catalog-impl": "org.apache.iceberg.aws.glue.GlueCatalog",
            "spark.sql.catalog.iceberg_catalog.warehouse.nested.path": "s3://bucket/warehouse",
        }
        assert registered_catalog_names(conf) == {"iceberg_catalog"}


class TestGetPlatformHandler:
    def test_glue_returns_glue_handler(self):
        handler = get_platform_handler(SparkFamily.GLUE, _glue_setup_info())
        assert isinstance(handler, GluePlatformHandler)

    def test_databricks_returns_databricks_handler(self):
        handler = get_platform_handler(SparkFamily.DATABRICKS, _databricks_setup_info())
        assert isinstance(handler, DatabricksPlatformHandler)

    def test_wherobots_returns_wherobots_handler(self):
        handler = get_platform_handler(SparkFamily.WHEROBOTS, _wherobots_setup_info())
        assert isinstance(handler, WherobotsPlatformHandler)

    def test_unknown_family_raises(self):
        with pytest.raises(ValueError, match="Unsupported"):
            get_platform_handler(SparkFamily.SYNAPSE, _glue_setup_info())


class TestHandlerSubmitJobMaxTimeoutHours:
    def _submit_job_kwargs(self, **overrides):
        base = dict(
            package_info={},
            jar_info={},
            cluster_info=None,
            module_name="my_module",
            class_name="MyClass",
            parameters="{}",
            extra_spark_conf={},
            extra_spark_env_vars="{}",
            spark_cluster_size_name="",
            spark_cluster_desired_worker_cores=None,
            spark_cluster_desired_workers=None,
            max_timeout_hours=8,
            iam_role_name="AWSGlueServiceRole",
            wherobots_role_arn="",
            task_id="execute_spark_job",
            context={},
        )
        base.update(overrides)
        return base

    def test_glue_forwards_max_timeout_hours(self):
        handler = GluePlatformHandler(_glue_setup_info())
        with patch("overture_airflow_provider._glue.submit_glue_job") as mock_submit:
            mock_submit.return_value = {"trigger": MagicMock(), "run_id": "jr_1"}
            handler.submit_job(**self._submit_job_kwargs(max_timeout_hours=3))
        assert mock_submit.call_args.kwargs["max_timeout_hours"] == 3

    def test_wherobots_forwards_max_timeout_hours(self):
        handler = WherobotsPlatformHandler(_wherobots_setup_info())
        with patch("overture_airflow_provider._wherobots.execute_wherobots_job") as mock_execute:
            mock_execute.return_value = {"job_url": "https://wherobots/run/1"}
            handler.submit_job(**self._submit_job_kwargs(max_timeout_hours=2))
        assert mock_execute.call_args.kwargs["max_timeout_hours"] == 2

    def test_databricks_forwards_max_timeout_hours(self):
        handler = DatabricksPlatformHandler(_databricks_setup_info())
        with patch("overture_airflow_provider._databricks.submit_databricks_job") as mock_submit:
            mock_submit.return_value = {"trigger": MagicMock(), "run_id": "run_1"}
            handler.submit_job(**self._submit_job_kwargs(max_timeout_hours=1))
        assert mock_submit.call_args.kwargs["max_timeout_hours"] == 1


class TestGlueSetupCluster:
    def _run(self, extra_spark_conf=None, iceberg_spark_config=None):
        handler = GluePlatformHandler(_glue_setup_info())
        return handler.setup_cluster(
            python_packages="overture-spark==1.0",
            spark_jar_paths="",
            extra_spark_conf=extra_spark_conf or {},
            extra_spark_env_vars="{}",
            spark_cluster_desired_worker_cores="40",
            spark_cluster_desired_workers="",
            iceberg_spark_config=iceberg_spark_config or _mock_iceberg_rest(),
        )

    def test_returns_merged_spark_conf(self):
        result = self._run()
        assert "merged_spark_conf" in result

    def test_default_config_keys_present(self):
        result = self._run()
        conf = result["merged_spark_conf"]
        assert "spark.driver.extraJavaOptions" in conf
        assert "spark.executor.extraJavaOptions" in conf
        assert "spark.driver.maxResultSize" in conf

    def test_iceberg_keys_merged(self):
        result = self._run()
        conf = result["merged_spark_conf"]
        assert "spark.sql.extensions" in conf
        assert "spark.sql.defaultCatalog" in conf

    def test_user_override_takes_precedence(self):
        result = self._run(extra_spark_conf={"spark.driver.maxResultSize": "20g"})
        assert result["merged_spark_conf"]["spark.driver.maxResultSize"] == "20g"

    def test_user_can_add_new_key(self):
        result = self._run(extra_spark_conf={"spark.custom.setting": "myval"})
        assert result["merged_spark_conf"]["spark.custom.setting"] == "myval"

    def test_empty_user_conf_does_not_remove_defaults(self):
        result = self._run(extra_spark_conf={})
        assert "spark.driver.maxResultSize" in result["merged_spark_conf"]


class TestGlueDownloadJarsMavenDomain:
    """``download_jars_glue`` must build the Maven URL from the Maven domain, not the pip one."""

    def _run(self, setup_info):
        from overture_airflow_provider._glue import download_jars_glue
        from overture_airflow_provider.spark_agnostic_helpers import SparkAgnosticHelper

        with (
            patch.object(
                SparkAgnosticHelper, "get_codeartifact_maven_repo", return_value=""
            ) as get_repo,
            pytest.raises(AirflowException, match="Maven repo URL is empty"),
        ):
            download_jars_glue(setup_info, spark_jar_paths=[])
        return get_repo.call_args.kwargs

    def test_uses_maven_domain_when_set(self):
        info = _glue_setup_info()
        info.update(
            {
                "codeartifact_domain_owner": "111111111111",
                "codeartifact_domain": "pip-domain",
                "codeartifact_maven_domain_owner": "222222222222",
                "codeartifact_maven_domain": "maven-domain",
                "codeartifact_maven_repository_path": "maven/overture",
            }
        )
        kwargs = self._run(info)
        assert kwargs["domain"] == "maven-domain"
        assert kwargs["domain_owner"] == "222222222222"

    def test_falls_back_to_pip_domain_for_older_xcoms(self):
        info = _glue_setup_info()
        info.update(
            {
                "codeartifact_domain_owner": "111111111111",
                "codeartifact_domain": "pip-domain",
                "codeartifact_maven_repository_path": "maven/overture-maven",
            }
        )
        kwargs = self._run(info)
        assert kwargs["domain"] == "pip-domain"
        assert kwargs["domain_owner"] == "111111111111"


class TestGlueExecuteJob:
    def _make_context(self, mapping=False, real_ti=False):
        data = {
            "ti": MagicMock(),
            "dag": MagicMock(dag_id="test_dag"),
        }
        data["ti"].task_id = "execute_spark_job"
        if real_ti:
            # String identity so _retry_guard.task_instance_key yields a key
            # (a bare MagicMock ti opts the stale-run guard out).
            data["ti"].dag_id = "test_dag"
            data["ti"].run_id = "manual__2026-01-01"
            data["ti"].map_index = -1
        return _AirflowContext(data) if mapping else data

    def _run_glue(
        self,
        module_name="my_module",
        class_name="MyClass",
        extra_spark_conf=None,
        desired_worker_cores="40",
        desired_workers="",
        max_timeout_hours="8",
        iam_role_name="AWSGlueServiceRole",
        simulate_submit=False,
        mapping_context=False,
        real_ti=False,
        job_exists=True,
    ):
        from overture_airflow_provider._glue import submit_glue_job

        setup_info = _glue_setup_info()
        package_info = {
            "py_files": "s3://bucket/pkg.whl",
            "script_location": "s3://bucket/job_runner_glue.py",
            "scala_script_location": "s3://bucket/job_runner_glue.scala",
            "s3_bucket": "test-bucket",
            "s3_prefix": "overture-airflow-operator/test.Job/20240101",
            "native_packages": [],
        }
        jar_info = {
            "jars_s3": "s3://bucket/sedona.jar,s3://bucket/geotools.jar",
            "sedona_packages": "org.apache.sedona:sedona-spark-shaded-3.5_2.12:1.7.0",
            "sedona_module": "apache-sedona==1.7.0",
        }

        captured = {}

        from overture_airflow_provider._airflow_compat import TaskDeferred

        # deferrable=True -> GlueJobOperator.execute() submits then raises
        # TaskDeferred carrying its own trigger. Recorded in ``calls`` so tests
        # can assert the stale-run stop lands *before* the submit.
        mock_trigger = MagicMock(name="GlueJobCompleteTrigger", run_id="jr_early123")
        calls = []

        def _execute(ctx):
            calls.append("execute")
            raise TaskDeferred(trigger=mock_trigger, method_name="execute_complete")

        mock_operator = MagicMock()
        mock_operator._job_run_id = "jr_early123"
        mock_operator.aws_conn_id = "aws_default"
        mock_operator.execute.side_effect = _execute

        class _EntityNotFound(Exception):
            pass

        mock_glue_client = MagicMock()
        mock_glue_client.exceptions.EntityNotFoundException = _EntityNotFound
        if not job_exists:
            mock_glue_client.get_job.side_effect = _EntityNotFound("no such job")

        def _stop(client, job_name, key, *, max_timeout_hours, max_queue_wait_hours):
            calls.append(("stop_stale", job_name, key))
            captured["stop_max_timeout_hours"] = max_timeout_hours
            captured["stop_max_queue_wait_hours"] = max_queue_wait_hours
            return []

        with (
            patch(
                "airflow.providers.amazon.aws.operators.glue.GlueJobOperator",
                return_value=mock_operator,
            ) as MockOperator,
            patch(
                "overture_airflow_provider._glue.boto3.client",
                return_value=mock_glue_client,
            ),
            patch("overture_airflow_provider._glue.record_launched_run"),
            patch("overture_airflow_provider._glue.stop_stale_glue_runs", side_effect=_stop),
        ):
            context = self._make_context(mapping=mapping_context, real_ti=real_ti)
            result = submit_glue_job(
                setup_info=setup_info,
                package_info=package_info,
                jar_info=jar_info,
                module_name=module_name,
                class_name=class_name,
                extra_spark_conf=extra_spark_conf or {},
                spark_cluster_desired_worker_cores=desired_worker_cores,
                spark_cluster_desired_workers=desired_workers,
                max_timeout_hours=max_timeout_hours,
                iam_role_name=iam_role_name,
                task_id="execute_spark_job",
                context=context,
            )
            captured["call_kwargs"] = MockOperator.call_args[1]
            captured["context"] = context
            captured["calls"] = calls

        return result, captured

    def test_pyspark_job_uses_py_script_location(self):
        _, captured = self._run_glue(module_name="my_module", class_name="MyClass")
        assert captured["call_kwargs"]["script_location"] == "s3://bucket/job_runner_glue.py"

    def test_scala_job_uses_scala_script_location(self):
        _, captured = self._run_glue(module_name="", class_name="com.example.Main")
        assert captured["call_kwargs"]["script_location"] == "s3://bucket/job_runner_glue.scala"

    def test_pyspark_script_args_contain_module_name(self):
        _, captured = self._run_glue(module_name="my_module", class_name="MyClass")
        operator_kwargs = captured["call_kwargs"]
        script_args = operator_kwargs["script_args"]
        assert "--module_name" in script_args
        assert script_args["--module_name"] == "my_module"

    def test_scala_job_args_contain_class(self):
        _, captured = self._run_glue(module_name="", class_name="com.example.Main")
        create_kwargs = captured["call_kwargs"]["create_job_kwargs"]
        assert create_kwargs["DefaultArguments"]["--class"] == "com.example.Main"

    def test_scala_job_language_set(self):
        _, captured = self._run_glue(module_name="", class_name="com.example.Main")
        create_kwargs = captured["call_kwargs"]["create_job_kwargs"]
        assert create_kwargs["DefaultArguments"]["--job-language"] == "scala"

    def test_sedona_module_in_additional_python_modules(self):
        _, captured = self._run_glue()
        default_args = captured["call_kwargs"]["create_job_kwargs"]["DefaultArguments"]
        assert "--additional-python-modules" in default_args
        assert "apache-sedona==1.7.0" in default_args["--additional-python-modules"]

    def test_extra_jars_in_default_args(self):
        _, captured = self._run_glue()
        default_args = captured["call_kwargs"]["create_job_kwargs"]["DefaultArguments"]
        assert "--extra-jars" in default_args
        assert "sedona.jar" in default_args["--extra-jars"]

    # -- stale-run guard (issue #104) -------------------------------------

    # sha256 of canonical JSON ["test_dag","execute_spark_job","manual__2026-01-01",-1];
    # mirrors the real_ti identity in _make_context.
    _TI_KEY = hashlib.sha256(
        b'["test_dag","execute_spark_job","manual__2026-01-01",-1]'
    ).hexdigest()

    def test_stamps_task_instance_marker_on_run_arguments(self):
        from overture_airflow_provider._glue import TASK_INSTANCE_ARG

        _, captured = self._run_glue(real_ti=True)
        assert captured["call_kwargs"]["script_args"][TASK_INSTANCE_ARG] == self._TI_KEY

    def test_stamps_marker_on_scala_run_arguments_too(self):
        from overture_airflow_provider._glue import TASK_INSTANCE_ARG

        _, captured = self._run_glue(module_name="", class_name="com.example.Main", real_ti=True)
        assert captured["call_kwargs"]["script_args"][TASK_INSTANCE_ARG] == self._TI_KEY

    def test_stops_stale_runs_before_submitting(self):
        _, captured = self._run_glue(real_ti=True)
        assert captured["calls"] == [("stop_stale", "test.Job", self._TI_KEY), "execute"]

    def test_stale_run_scan_uses_this_jobs_timeout(self):
        # The lookback is derived from the job's own Timeout, so the scan must
        # see the same max_timeout_hours the job is being created/updated with.
        _, captured = self._run_glue(real_ti=True, max_timeout_hours="3")
        assert captured["stop_max_timeout_hours"] == "3"

    def test_stale_run_scan_defaults_queue_wait_for_older_setup_info(self):
        # setup_info pushed to XCom before glue_max_queue_wait_hours existed.
        _, captured = self._run_glue(real_ti=True)
        assert captured["stop_max_queue_wait_hours"] == 16

    def test_stale_run_scan_works_with_mapping_context(self):
        _, captured = self._run_glue(real_ti=True, mapping_context=True)
        assert captured["calls"][0] == ("stop_stale", "test.Job", self._TI_KEY)

    def test_skips_stale_run_scan_without_task_instance_identity(self):
        from overture_airflow_provider._glue import TASK_INSTANCE_ARG

        _, captured = self._run_glue(real_ti=False)
        assert captured["calls"] == ["execute"]
        assert TASK_INSTANCE_ARG not in captured["call_kwargs"]["script_args"]

    def test_skips_stale_run_scan_for_brand_new_job(self):
        # No job definition yet -> nothing could be running; the submit path
        # only sets Tags for creation and goes straight to execute.
        _, captured = self._run_glue(real_ti=True, job_exists=False)
        assert captured["calls"] == ["execute"]

    def test_stale_run_failure_aborts_before_submit(self):
        from overture_airflow_provider._airflow_compat import AirflowException
        from overture_airflow_provider._glue import submit_glue_job

        mock_operator = MagicMock()
        mock_glue_client = MagicMock()
        with (
            patch(
                "airflow.providers.amazon.aws.operators.glue.GlueJobOperator",
                return_value=mock_operator,
            ),
            patch("overture_airflow_provider._glue.boto3.client", return_value=mock_glue_client),
            patch(
                "overture_airflow_provider._glue.stop_stale_glue_runs",
                side_effect=AirflowException("did not stop"),
            ),
            pytest.raises(AirflowException, match="did not stop"),
        ):
            submit_glue_job(
                setup_info=_glue_setup_info(),
                package_info={
                    "py_files": "s3://bucket/pkg.whl",
                    "script_location": "s3://bucket/job_runner_glue.py",
                    "scala_script_location": "s3://bucket/job_runner_glue.scala",
                    "s3_bucket": "test-bucket",
                    "s3_prefix": "p",
                    "native_packages": [],
                },
                jar_info={
                    "jars_s3": "s3://bucket/a.jar",
                    "sedona_packages": "x",
                    "sedona_module": "m",
                },
                module_name="my_module",
                class_name="MyClass",
                extra_spark_conf={},
                spark_cluster_desired_worker_cores="40",
                spark_cluster_desired_workers="",
                max_timeout_hours="8",
                iam_role_name="AWSGlueServiceRole",
                task_id="execute_spark_job",
                context=self._make_context(real_ti=True),
            )
        mock_operator.execute.assert_not_called()

    def test_glue_version_set_from_impl(self):
        _, captured = self._run_glue()
        create_kwargs = captured["call_kwargs"]["create_job_kwargs"]
        assert create_kwargs["GlueVersion"] == "5.0"

    def test_timeout_defaults_to_eight_hours(self):
        _, captured = self._run_glue()
        create_kwargs = captured["call_kwargs"]["create_job_kwargs"]
        assert create_kwargs["Timeout"] == 60 * 8

    @staticmethod
    def _build_glue_kwargs(max_timeout_hours, setup_info_overrides=None):
        from overture_airflow_provider._glue import build_glue_operator_kwargs

        return build_glue_operator_kwargs(
            setup_info={**_glue_setup_info(), **(setup_info_overrides or {})},
            package_info={
                "py_files": "s3://bucket/pkg.whl",
                "script_location": "s3://bucket/job_runner_glue.py",
                "scala_script_location": "s3://bucket/job_runner_glue.scala",
                "s3_bucket": "test-bucket",
                "s3_prefix": "overture-airflow-operator/test.Job/20240101",
                "native_packages": [],
            },
            jar_info={
                "jars_s3": "s3://bucket/sedona.jar",
                "sedona_packages": "org.apache.sedona:sedona-spark-shaded-3.5_2.12:1.7.0",
                "sedona_module": "apache-sedona==1.7.0",
            },
            module_name="my_module",
            class_name="MyClass",
            extra_spark_conf={},
            spark_cluster_desired_worker_cores="40",
            spark_cluster_desired_workers="",
            iam_role_name="AWSGlueServiceRole",
            task_id="execute_spark_job",
            max_timeout_hours=max_timeout_hours,
        )

    def test_timeout_honors_override(self):
        built = self._build_glue_kwargs("2")
        assert built["create_job_kwargs"]["Timeout"] == 60 * 2

    def test_waiter_polls_every_minute_through_timeout_plus_queue_wait(self):
        _, captured = self._run_glue()
        kwargs = captured["call_kwargs"]
        assert kwargs["waiter_delay"] == 60
        assert kwargs["waiter_max_attempts"] == (8 + 16) * 60

    def test_waiter_honors_configured_queue_wait(self):
        built = self._build_glue_kwargs("2", {"glue_max_queue_wait_hours": 1})
        assert built["operator_kwargs"]["waiter_max_attempts"] == (2 + 1) * 60

    def test_waiter_honors_configured_delay(self):
        built = self._build_glue_kwargs("8", {"glue_waiter_delay_seconds": 30})
        kwargs = built["operator_kwargs"]
        assert kwargs["waiter_delay"] == 30
        assert kwargs["waiter_max_attempts"] == (8 + 16) * 120

    def test_waiter_with_zero_queue_wait_covers_only_timeout(self):
        built = self._build_glue_kwargs("8", {"glue_max_queue_wait_hours": 0})
        assert built["operator_kwargs"]["waiter_max_attempts"] == 8 * 60

    def test_operator_kwargs_include_deferrable_true(self):
        _, captured = self._run_glue()
        assert captured["call_kwargs"]["deferrable"] is True

    def test_result_contains_trigger_and_run_id(self):
        result, _ = self._run_glue()
        assert result["run_id"] == "jr_early123"
        assert result["trigger"] is not None

    def test_pushes_spark_agnostic_xcom_after_submission(self):
        _, captured = self._run_glue()
        calls = captured["context"]["ti"].xcom_push.call_args_list
        spark_agnostic_calls = [c for c in calls if c.kwargs.get("key") == "spark_agnostic"]
        assert spark_agnostic_calls
        payload = json.loads(spark_agnostic_calls[0].kwargs["value"])
        assert payload["job_url"].endswith("/run/jr_early123")
        assert payload["status"] == "RUNNING"

    def test_early_xcom_push_fires_with_non_dict_context(self):
        # Airflow 3.x passes a Mapping Context (not a dict). Regression for #33.
        _, captured = self._run_glue(mapping_context=True)
        assert not isinstance(captured["context"], dict)
        calls = captured["context"]["ti"].xcom_push.call_args_list
        spark_agnostic_calls = [c for c in calls if c.kwargs.get("key") == "spark_agnostic"]
        assert spark_agnostic_calls

    # ------------------------------------------------------------------
    # Scala --conf injection (Iceberg catalog registration)
    # ------------------------------------------------------------------

    def test_scala_iceberg_conf_injected_into_default_args(self):
        # Iceberg catalog conf must land in DefaultArguments["--conf"] so Glue
        # applies it at session-creation time before any user code runs.
        iceberg_conf = {
            "spark.sql.catalog.iceberg_catalog": "org.apache.iceberg.spark.SparkCatalog",
            "spark.sql.catalog.iceberg_catalog.catalog-impl": "org.apache.iceberg.rest.RESTCatalog",
            "spark.sql.catalog.iceberg_catalog.uri": "https://glue.us-west-2.amazonaws.com/iceberg",
        }
        _, captured = self._run_glue(
            module_name="", class_name="com.example.Main", extra_spark_conf=iceberg_conf
        )
        default_args = captured["call_kwargs"]["create_job_kwargs"]["DefaultArguments"]
        assert "--conf" in default_args
        conf_str = default_args["--conf"]
        assert "spark.sql.catalog.iceberg_catalog=org.apache.iceberg.spark.SparkCatalog" in conf_str
        assert (
            "spark.sql.catalog.iceberg_catalog.catalog-impl=org.apache.iceberg.rest.RESTCatalog"
            in conf_str
        )
        assert (
            "spark.sql.catalog.iceberg_catalog.uri=https://glue.us-west-2.amazonaws.com/iceberg"
            in conf_str
        )

    @pytest.mark.parametrize("module_name", ["my_module", ""])
    def test_conf_also_passed_per_run(self, module_name):
        _, captured = self._run_glue(
            module_name=module_name,
            class_name="com.example.Main",
            extra_spark_conf={"spark.sql.shuffle.partitions": "200"},
        )
        conf = captured["call_kwargs"]["script_args"]["--conf"]
        assert "spark.sql.shuffle.partitions=200" in conf
        assert conf == captured["call_kwargs"]["create_job_kwargs"]["DefaultArguments"]["--conf"]

    @pytest.mark.parametrize("module_name", ["my_module", ""])
    def test_archives_kept_out_of_conf_only_when_glue_builds_a_python_venv(self, module_name):
        # Glue 5 ships --additional-python-modules via spark.archives, so a
        # --conf spark.archives=... would replace that venv on executors.
        _, captured = self._run_glue(
            module_name=module_name,
            class_name="com.example.Main",
            extra_spark_conf={"spark.archives": "s3://b/lp.tar.gz#lp"},
        )
        default_args = captured["call_kwargs"]["create_job_kwargs"]["DefaultArguments"]
        script_args = captured["call_kwargs"]["script_args"]
        is_pyspark = bool(module_name)
        assert ("--additional-python-modules" in default_args) is is_pyspark
        assert (
            "spark.archives=s3://b/lp.tar.gz#lp" in default_args.get("--conf", "")
        ) is not is_pyspark
        assert script_args.get("--conf") == default_args.get("--conf")
        if is_pyspark:
            extra = json.loads(script_args["--extra_spark_conf"])
            assert extra["spark.archives"] == "s3://b/lp.tar.gz#lp"

    def test_scala_conf_format_uses_glue_delimiter(self):
        # Multi-conf string must use " --conf " as delimiter so Glue parses it correctly.
        iceberg_conf = {
            "spark.sql.catalog.iceberg_catalog": "org.apache.iceberg.spark.SparkCatalog",
            "spark.sql.catalog.iceberg_catalog.type": "rest",
        }
        _, captured = self._run_glue(
            module_name="", class_name="com.example.Main", extra_spark_conf=iceberg_conf
        )
        conf_str = captured["call_kwargs"]["create_job_kwargs"]["DefaultArguments"]["--conf"]
        # Two entries → exactly one " --conf " delimiter between them.
        # The jar_info["sedona_packages"] key (spark.jars.packages) is excluded, so the
        # only entries are the two iceberg_conf keys + any non-excluded platform defaults.
        entries = conf_str.split(" --conf ")
        assert len(entries) >= 2, "Expected at least two --conf entries for a multi-key conf"
        for entry in entries:
            assert "=" in entry, f"conf entry missing '=': {entry!r}"

    def test_scala_conf_excludes_spark_jars_packages(self):
        # spark.jars.packages must not appear in --conf: Glue can't resolve Maven coords
        # at runtime; JARs are pre-staged via --extra-jars.
        _, captured = self._run_glue(module_name="", class_name="com.example.Main")
        default_args = captured["call_kwargs"]["create_job_kwargs"]["DefaultArguments"]
        if "--conf" in default_args:
            assert "spark.jars.packages" not in default_args["--conf"]

    def test_scala_conf_excludes_java_options(self):
        # driver/executor extraJavaOptions are handled by --driver-java-options /
        # --executor-java-options; duplicating them in --conf would override those args
        # and lose the sedona charset setting.
        conf_with_java_opts = {
            "spark.driver.extraJavaOptions": "-Dfoo=bar",
            "spark.executor.extraJavaOptions": "-Dfoo=bar",
            "spark.sql.catalog.iceberg_catalog": "org.apache.iceberg.spark.SparkCatalog",
        }
        _, captured = self._run_glue(
            module_name="", class_name="com.example.Main", extra_spark_conf=conf_with_java_opts
        )
        conf_str = captured["call_kwargs"]["create_job_kwargs"]["DefaultArguments"]["--conf"]
        assert "spark.driver.extraJavaOptions" not in conf_str
        assert "spark.executor.extraJavaOptions" not in conf_str
        # The iceberg key must still be present.
        assert "spark.sql.catalog.iceberg_catalog" in conf_str

    def test_scala_conf_no_conf_key_when_only_excluded_keys(self):
        # When extra_spark_conf is empty (only spark.jars.packages from jar_info is in
        # spark_conf_dict), there is nothing to inject and --conf must not be added at all.
        _, captured = self._run_glue(
            module_name="", class_name="com.example.Main", extra_spark_conf={}
        )
        default_args = captured["call_kwargs"]["create_job_kwargs"]["DefaultArguments"]
        # spark.jars.packages is excluded; if platform defaults also end up excluded,
        # --conf should be absent. Assert it's either absent OR, if platform defaults
        # contributed conf, they are present but jars.packages is not.
        if "--conf" in default_args:
            assert "spark.jars.packages" not in default_args["--conf"]

    def test_pyspark_iceberg_conf_injected_into_default_args(self):
        # PySpark jobs must also register catalogs at SparkSession bootstrap via Glue's
        # native --conf. Glue builds the session before user code runs, so legacy
        # SparkSedonaJob.run() implementations without a `spark` kwarg still get catalogs.
        iceberg_conf = {
            "spark.sql.catalog.iceberg_catalog": "org.apache.iceberg.spark.SparkCatalog",
            "spark.sql.catalog.s3tables_catalog": "org.apache.iceberg.spark.SparkCatalog",
        }
        _, captured = self._run_glue(
            module_name="my_module", class_name="MyClass", extra_spark_conf=iceberg_conf
        )
        default_args = captured["call_kwargs"]["create_job_kwargs"]["DefaultArguments"]
        assert "--conf" in default_args
        conf_str = default_args["--conf"]
        assert "spark.sql.catalog.iceberg_catalog=org.apache.iceberg.spark.SparkCatalog" in conf_str
        assert (
            "spark.sql.catalog.s3tables_catalog=org.apache.iceberg.spark.SparkCatalog" in conf_str
        )
        # Maven coords can't be resolved at runtime; JARs are pre-staged via --extra-jars.
        assert "spark.jars.packages" not in conf_str

    def test_pyspark_no_conf_key_when_only_excluded_keys(self):
        # With no extra conf, only the excluded spark.jars.packages remains → no --conf.
        _, captured = self._run_glue(module_name="my_module", class_name="MyClass")
        default_args = captured["call_kwargs"]["create_job_kwargs"]["DefaultArguments"]
        if "--conf" in default_args:
            assert "spark.jars.packages" not in default_args["--conf"]


class TestCompleteGlueJob:
    def _run(self, job_state):
        from overture_airflow_provider._glue import complete_glue_job

        context = {"ti": MagicMock(task_id="execute_spark_job")}

        mock_glue = MagicMock()
        mock_glue.get_job_run.return_value = {"JobRun": {"JobRunState": job_state}}

        with patch(
            "overture_airflow_provider._glue.boto3.client",
            return_value=mock_glue,
        ):
            return complete_glue_job(_glue_setup_info(), "jr_abc123", context)

    def test_succeeded_returns_result(self):
        result = self._run("SUCCEEDED")
        assert "job_url" in result
        assert "status" in result

    def test_job_url_contains_run_id(self):
        result = self._run("SUCCEEDED")
        assert result["job_url"].endswith("/run/jr_abc123")

    @pytest.mark.parametrize("state", ["FAILED", "STOPPED", "TIMEOUT", "ERROR"])
    def test_non_succeeded_state_raises(self, state):
        with pytest.raises(AirflowException, match="did not succeed"):
            self._run(state)

    def test_failed_with_handler_emits_classified_message(self):
        from overture_airflow_provider._glue import complete_glue_job

        handler = GluePlatformHandler(_glue_setup_info())
        context = {"ti": MagicMock(task_id="execute_spark_job")}
        mock_glue = MagicMock()
        mock_glue.get_job_run.return_value = {
            "JobRun": {
                "JobRunState": "FAILED",
                "ErrorMessage": "S3 AccessDenied on DeleteObject",
            }
        }
        # This mock also stands in for the "logs" client, so it needs the
        # shutdown marker or the poll loop waits in real time for one.
        mock_glue.get_log_events.return_value = {
            "events": [{"message": "Running autoDebugger shutdown hook.", "timestamp": 0}]
        }
        with patch(
            "overture_airflow_provider._glue.boto3.client",
            return_value=mock_glue,
        ):
            with pytest.raises(AirflowException) as exc:
                complete_glue_job(_glue_setup_info(), "jr_abc123", context, handler=handler)
        msg = str(exc.value)
        assert "Spark job FAILED on GLUE" in msg
        assert "downstream job error" in msg
        assert "AccessDenied" in msg
        assert "hint:" in msg
        from overture_airflow_provider._exceptions import RetryableJobFailure

        assert not isinstance(exc.value, RetryableJobFailure)

    def _run_failed_with_handler(self, job_run: dict):
        from overture_airflow_provider._glue import complete_glue_job

        handler = GluePlatformHandler(_glue_setup_info())
        context = {"ti": MagicMock(task_id="execute_spark_job")}
        mock_client = MagicMock()
        mock_client.get_job_run.return_value = {"JobRun": job_run}
        mock_client.get_log_events.return_value = {
            "events": [{"message": "Running autoDebugger shutdown hook.", "timestamp": 0}]
        }
        with patch("overture_airflow_provider._glue.boto3.client", return_value=mock_client):
            with pytest.raises(AirflowException) as exc:
                complete_glue_job(_glue_setup_info(), "jr_abc123", context, handler=handler)
        return exc.value

    def test_capacity_rejection_before_start_is_retryable(self):
        from overture_airflow_provider._exceptions import RetryableJobFailure

        exc = self._run_failed_with_handler(
            {
                "JobRunState": "FAILED",
                "ErrorMessage": "Exceeded maximum concurrent compute",
                "ExecutionTime": 0,
                "Attempt": 0,
            }
        )
        assert isinstance(exc, RetryableJobFailure)
        msg = str(exc)
        assert "platform capacity failure: the run never started, safe to retry" in msg
        assert "Exceeded maximum concurrent compute" in msg
        assert "hint:    Glue capacity:" in msg

    def test_capacity_message_after_the_job_ran_is_not_retryable(self):
        from overture_airflow_provider._exceptions import RetryableJobFailure

        exc = self._run_failed_with_handler(
            {
                "JobRunState": "FAILED",
                "ErrorMessage": "Exceeded maximum concurrent compute",
                "ExecutionTime": 900,
            }
        )
        assert type(exc) is AirflowException
        assert not isinstance(exc, RetryableJobFailure)
        assert "downstream job error" in str(exc)

    def test_executed_and_failed_is_not_retryable(self):
        from overture_airflow_provider._exceptions import RetryableJobFailure

        exc = self._run_failed_with_handler(
            {
                "JobRunState": "FAILED",
                "ErrorMessage": "Job run failed with exit code 1",
                "ExecutionTime": 1234,
            }
        )
        assert type(exc) is AirflowException
        assert not isinstance(exc, RetryableJobFailure)

    def _run_with_logs_client(self, job_run: dict, log_events: list[dict] | None):
        """Run complete_glue_job with distinct "glue" and "logs" client mocks,
        needed here since these tests exercise the CloudWatch fallback."""
        from overture_airflow_provider._glue import complete_glue_job

        handler = GluePlatformHandler(_glue_setup_info())
        context = {"ti": MagicMock(task_id="execute_spark_job")}

        mock_glue = MagicMock()
        mock_glue.get_job_run.return_value = {"JobRun": job_run}
        mock_logs = MagicMock()
        if log_events is None:
            mock_logs.get_log_events.side_effect = RuntimeError("stream not found")
        else:
            mock_logs.get_log_events.return_value = {"events": log_events}

        def _client(service_name, **kwargs):
            return {"glue": mock_glue, "logs": mock_logs}[service_name]

        with patch("overture_airflow_provider._glue.boto3.client", side_effect=_client):
            with pytest.raises(AirflowException) as exc:
                complete_glue_job(_glue_setup_info(), "jr_abc123", context, handler=handler)
        return str(exc.value), mock_logs

    def test_fetches_output_log_tail_when_log_tail_empty(self):
        """When Glue's own LogTail is empty, the run's CloudWatch output log
        supplies the root cause, e.g. a validation job's full error report."""
        msg, mock_logs = self._run_with_logs_client(
            job_run={
                "JobRunState": "FAILED",
                "ErrorMessage": "ValueError: Schema mismatch for buildings/building_part:",
            },
            log_events=[
                {"message": "Schema mismatch for buildings/building_part:", "timestamp": 0},
                {
                    "message": "  sources[].provider: expected StringType, got missing",
                    "timestamp": 1,
                },
                {"message": "Running autoDebugger shutdown hook.", "timestamp": 2},
            ],
        )
        assert "sources[].provider: expected StringType, got missing" in msg
        mock_logs.get_log_events.assert_called_once()
        call_kwargs = mock_logs.get_log_events.call_args.kwargs
        assert call_kwargs["logGroupName"] == "/aws-glue/jobs/output"
        assert call_kwargs["logStreamName"] == "jr_abc123"

    def test_uses_configured_log_group_override(self):
        """A consumer's GlueConfig.output_log_group flows through setup_info
        to the CloudWatch fetch, for jobs that write continuous logging
        output to a group other than Glue's own default."""
        from overture_airflow_provider._glue import complete_glue_job

        setup_info = {
            **_glue_setup_info(),
            "glue_output_log_group": "/custom/glue-output",
        }
        handler = GluePlatformHandler(setup_info)
        context = {"ti": MagicMock(task_id="execute_spark_job")}

        mock_glue = MagicMock()
        mock_glue.get_job_run.return_value = {
            "JobRun": {"JobRunState": "FAILED", "ErrorMessage": "boom"}
        }
        mock_logs = MagicMock()
        mock_logs.get_log_events.return_value = {
            "events": [{"message": "Running autoDebugger shutdown hook.", "timestamp": 0}]
        }

        def _client(service_name, **kwargs):
            return {"glue": mock_glue, "logs": mock_logs}[service_name]

        with patch("overture_airflow_provider._glue.boto3.client", side_effect=_client):
            with pytest.raises(AirflowException):
                complete_glue_job(setup_info, "jr_abc123", context, handler=handler)

        call_kwargs = mock_logs.get_log_events.call_args.kwargs
        assert call_kwargs["logGroupName"] == "/custom/glue-output"

    def test_output_log_fetch_failure_still_renders_message(self):
        """A CloudWatch fetch failure (missing stream, throttling, permissions)
        never breaks failure reporting, so the message just has no cause line."""
        msg, _ = self._run_with_logs_client(
            job_run={"JobRunState": "FAILED", "ErrorMessage": "boom"},
            log_events=None,
        )
        assert "Spark job FAILED on GLUE" in msg
        assert "cause:" not in msg

    def test_prefers_glue_log_tail_when_present(self):
        """Glue's own LogTail, on the rare run where it is populated, is used
        as-is, so the CloudWatch output log is never queried."""
        msg, mock_logs = self._run_with_logs_client(
            job_run={
                "JobRunState": "FAILED",
                "ErrorMessage": "boom",
                "LogTail": "some stderr tail from Glue itself",
            },
            log_events=[{"message": "should not appear"}],
        )
        assert "some stderr tail from Glue itself" in msg
        assert "should not appear" not in msg
        mock_logs.get_log_events.assert_not_called()

    def test_polls_until_shutdown_marker_appears(self):
        """A first fetch that lands before Glue's own shutdown line has been
        delivered to CloudWatch is discarded once a later fetch catches it."""
        from overture_airflow_provider._glue import _fetch_glue_output_log_tail

        early = {"events": [{"message": "Installed packages", "timestamp": 0}]}
        caught_up = {
            "events": [
                {"message": "Schema mismatch for buildings/building", "timestamp": 1},
                {"message": "Running autoDebugger shutdown hook.", "timestamp": 2},
            ]
        }
        mock_logs = MagicMock()
        mock_logs.get_log_events.side_effect = [early, caught_up]
        mock_sleep = MagicMock()

        with patch("overture_airflow_provider._glue.boto3.client", return_value=mock_logs):
            result = _fetch_glue_output_log_tail(
                "us-west-2", "jr_abc123", poll=True, sleep=mock_sleep
            )

        assert result == (
            "Schema mismatch for buildings/building\nRunning autoDebugger shutdown hook."
        )
        assert mock_logs.get_log_events.call_count == 2
        mock_sleep.assert_called_once()

    def test_stops_polling_after_max_attempts(self):
        """A log that never shows the shutdown line still returns the best
        tail seen once the poll attempts run out."""
        from overture_airflow_provider._glue import (
            _LOG_TAIL_POLL_ATTEMPTS,
            _fetch_glue_output_log_tail,
        )

        stale = {"events": [{"message": "still bootstrapping", "timestamp": 0}]}
        mock_logs = MagicMock()
        mock_logs.get_log_events.return_value = stale
        mock_sleep = MagicMock()

        with patch("overture_airflow_provider._glue.boto3.client", return_value=mock_logs):
            result = _fetch_glue_output_log_tail(
                "us-west-2", "jr_abc123", poll=True, sleep=mock_sleep
            )

        assert result == "still bootstrapping"
        assert mock_logs.get_log_events.call_count == _LOG_TAIL_POLL_ATTEMPTS
        assert mock_sleep.call_count == _LOG_TAIL_POLL_ATTEMPTS - 1

    def test_no_poll_by_default_is_a_single_fetch(self):
        """poll=False (the default) makes exactly one fetch, matching the
        original one-shot behavior for callers that don't opt into polling."""
        from overture_airflow_provider._glue import _fetch_glue_output_log_tail

        mock_logs = MagicMock()
        mock_logs.get_log_events.return_value = {
            "events": [{"message": "Installed packages", "timestamp": 0}]
        }
        mock_sleep = MagicMock()

        with patch("overture_airflow_provider._glue.boto3.client", return_value=mock_logs):
            result = _fetch_glue_output_log_tail("us-west-2", "jr_abc123", sleep=mock_sleep)

        assert result == "Installed packages"
        mock_logs.get_log_events.assert_called_once()
        mock_sleep.assert_not_called()

    def test_tolerates_events_missing_expected_keys(self):
        """A malformed CloudWatch event (missing timestamp or message) can't
        break the "returns None on any failure" contract with a KeyError."""
        from overture_airflow_provider._glue import _fetch_glue_output_log_tail

        malformed = {
            "events": [
                {"message": "Running autoDebugger shutdown hook.", "timestamp": 1},
                {"timestamp": 2},
                {"message": "no timestamp here"},
            ]
        }
        mock_logs = MagicMock()
        mock_logs.get_log_events.return_value = malformed

        with patch("overture_airflow_provider._glue.boto3.client", return_value=mock_logs):
            result = _fetch_glue_output_log_tail("us-west-2", "jr_abc123")

        assert result is not None
        assert "Running autoDebugger shutdown hook." in result

    def test_sorts_events_by_timestamp_before_joining(self):
        """The API can return complete events out of their own timestamp
        order, so sorting before joining keeps bounded_tail's truncation
        landing on the real end of the log."""
        from overture_airflow_provider._glue import _fetch_glue_output_log_tail

        out_of_order = {
            "events": [
                {"message": "Running autoDebugger shutdown hook.", "timestamp": 300},
                {"message": "Installed packages: ...", "timestamp": 100},
                {"message": "Schema mismatch for buildings/building", "timestamp": 200},
            ]
        }
        mock_logs = MagicMock()
        mock_logs.get_log_events.return_value = out_of_order

        with patch("overture_airflow_provider._glue.boto3.client", return_value=mock_logs):
            result = _fetch_glue_output_log_tail("us-west-2", "jr_abc123", poll=True)

        assert result == (
            "Installed packages: ...\n"
            "Schema mismatch for buildings/building\n"
            "Running autoDebugger shutdown hook."
        )


class TestGlueHandlerCompleteJobEventContract:
    """GlueJobCompleteTrigger emits the run id under "value" (AwsBaseWaiterTrigger
    contract), not "run_id" like the Databricks trigger. Regression for the live
    KeyError: 'run_id' bug.
    """

    def _complete(self, event):
        handler = GluePlatformHandler(_glue_setup_info())
        captured = {}

        def _fake_complete(setup_info, run_id, context, handler=None):
            captured["run_id"] = run_id
            return {"job_url": "https://example/run/x", "status": "SUCCEEDED"}

        with patch(
            "overture_airflow_provider._glue.complete_glue_job",
            side_effect=_fake_complete,
        ):
            handler.complete_job(event, {"ti": MagicMock()})
        return captured["run_id"]

    def test_reads_value_key_from_glue_trigger_event(self):
        # Shape emitted live by GlueJobCompleteTrigger.
        event = {"status": "success", "message": "Job done", "value": "jr_34fddb5c"}
        assert self._complete(event) == "jr_34fddb5c"

    def test_falls_back_to_run_id_key(self):
        assert self._complete({"run_id": "jr_legacy"}) == "jr_legacy"

    def test_none_event_yields_none_run_id(self):
        assert self._complete(None) is None


class TestNormalizeWorkspacePath:
    def test_strips_workspace_prefix(self):
        from overture_airflow_provider._databricks import _normalize_workspace_path

        assert _normalize_workspace_path("/Workspace/Shared/x") == "/Shared/x"

    def test_bare_path_unchanged(self):
        from overture_airflow_provider._databricks import _normalize_workspace_path

        assert _normalize_workspace_path("/Shared/x") == "/Shared/x"
        assert _normalize_workspace_path("/Users/me/x") == "/Users/me/x"

    def test_bare_workspace_root_becomes_slash(self):
        from overture_airflow_provider._databricks import _normalize_workspace_path

        assert _normalize_workspace_path("/Workspace") == "/"

    def test_does_not_strip_substring_match(self):
        from overture_airflow_provider._databricks import _normalize_workspace_path

        # "/WorkspaceShared" is not the "/Workspace/" mount prefix.
        assert _normalize_workspace_path("/WorkspaceShared/x") == "/WorkspaceShared/x"


class TestDatabricksSetupCluster:
    def _run(
        self,
        extra_spark_conf=None,
        iceberg_spark_config=None,
        python_packages="overture-spark==1.0",
        databricks_spark_conf=None,
        databricks_spark_env_vars=None,
        extra_spark_env_vars=None,
    ):
        handler = DatabricksPlatformHandler(_databricks_setup_info())
        handler.setup_info["py_pi_client"].get_url.return_value = "https://fake-pypi/simple/"
        if databricks_spark_conf:
            handler.setup_info["databricks_spark_conf"] = databricks_spark_conf
        if databricks_spark_env_vars:
            handler.setup_info["databricks_spark_env_vars"] = databricks_spark_env_vars
        return handler.setup_cluster(
            python_packages=python_packages,
            spark_jar_paths="",
            extra_spark_conf=extra_spark_conf or {},
            extra_spark_env_vars=extra_spark_env_vars or "{}",
            spark_cluster_desired_worker_cores="40",
            spark_cluster_desired_workers="",
            iceberg_spark_config=iceberg_spark_config or _mock_iceberg_rest(),
        )

    def test_returns_merged_spark_conf(self):
        result = self._run()
        assert "merged_spark_conf" in result

    def test_default_config_keys_present(self):
        conf = self._run()["merged_spark_conf"]
        assert "spark.driver.maxResultSize" in conf
        assert "spark.driver.extraJavaOptions" in conf

    def test_user_override_takes_precedence(self):
        conf = self._run(extra_spark_conf={"spark.driver.maxResultSize": "20g"})[
            "merged_spark_conf"
        ]
        assert conf["spark.driver.maxResultSize"] == "20g"

    def test_iceberg_keys_in_merged_conf(self):
        conf = self._run()["merged_spark_conf"]
        assert "spark.sql.extensions" in conf

    def test_workspace_path_normalized_strips_workspace_prefix(self):
        # Fixture template is "/Workspace/Shared/{s3_assets_root}"; the Workspace
        # REST/Jobs APIs want the bare path, so setup_cluster must strip it.
        result = self._run()
        assert result["databricks_deployed_scripts_path"] == "/Shared/spark-agnostic-operator"
        init_dest = result["new_cluster"]["init_scripts"][0]["workspace"]["destination"]
        assert init_dest == (
            "/Shared/spark-agnostic-operator/agnostic_operator_cluster_init_databricks.sh"
        )
        assert not init_dest.startswith("/Workspace/")

    def test_libraries_contain_python_packages(self):
        result = self._run(python_packages="overture-spark==1.0 numba")
        libs = result["libraries"]
        pypi_pkgs = [lib["pypi"]["package"] for lib in libs if "pypi" in lib]
        assert "overture-spark==1.0" in pypi_pkgs
        assert "numba" in pypi_pkgs

    def test_libraries_always_contain_sedona(self):
        result = self._run()
        libs = result["libraries"]
        pypi_pkgs = [lib["pypi"]["package"] for lib in libs if "pypi" in lib]
        assert any("apache-sedona" in p for p in pypi_pkgs)

    def test_new_cluster_contains_spark_version(self):
        result = self._run()
        assert "new_cluster" in result
        assert (
            result["new_cluster"]["spark_version"] == SparkImpl.DATABRICKS_v15.get_native_version()
        )

    def test_databricks_spark_conf_merged_into_new_cluster(self):
        conf = self._run(databricks_spark_conf={"spark.custom.platform": "dbx-only"})
        assert conf["new_cluster"]["spark_conf"]["spark.custom.platform"] == "dbx-only"

    def test_extra_spark_conf_overrides_databricks_spark_conf(self):
        conf = self._run(
            databricks_spark_conf={"spark.custom.platform": "dbx-only"},
            extra_spark_conf={"spark.custom.platform": "from-extra"},
        )
        assert conf["new_cluster"]["spark_conf"]["spark.custom.platform"] == "from-extra"

    def _cluster(self, jars="", **overrides):
        handler = DatabricksPlatformHandler({**_databricks_setup_info(), **overrides})
        handler.setup_info["py_pi_client"].get_url.return_value = "https://fake-pypi/simple/"
        return handler.setup_cluster(
            python_packages="",
            spark_jar_paths=jars,
            extra_spark_conf={},
            extra_spark_env_vars="{}",
            spark_cluster_desired_worker_cores="40",
            spark_cluster_desired_workers="",
            iceberg_spark_config=_mock_iceberg_rest(),
        )

    def test_default_cluster_security_unchanged(self):
        nc = self._cluster()["new_cluster"]
        assert nc["data_security_mode"] == "NONE"
        assert "single_user_name" not in nc
        assert "policy_id" not in nc

    def test_security_overrides_land_on_new_cluster(self):
        nc = self._cluster(
            databricks_data_security_mode="SINGLE_USER",
            databricks_single_user_name="app-id-123",
            databricks_policy_id="POL1",
        )["new_cluster"]
        assert nc["data_security_mode"] == "SINGLE_USER"
        assert nc["single_user_name"] == "app-id-123"
        assert nc["policy_id"] == "POL1"

    def test_jar_prefix_default_and_override(self):
        jars = "a.jar,s3://b/c.jar,dbfs:/x/d.jar"
        default = [x["jar"] for x in self._cluster(jars)["libraries"] if "jar" in x]
        assert default == ["dbfs:/FileStore/deploy/a.jar", "s3://b/c.jar", "dbfs:/x/d.jar"]
        custom = self._cluster(jars, databricks_jar_path_prefix="/Volumes/c/s/v/")["libraries"]
        assert [x["jar"] for x in custom if "jar" in x] == [
            "/Volumes/c/s/v/a.jar",
            "s3://b/c.jar",
            "dbfs:/x/d.jar",
        ]

    def test_init_script_cache_dir_overridable_and_dbfs_default(self):
        from overture_airflow_provider.runner_assets import get_databricks_init_script_path

        script = get_databricks_init_script_path().read_text()
        default_line = (
            'CACHE_DIR="${SEDONA_CACHE_DIR:-/dbfs/databricks/shared/sedona/${SEDONA_VERSION}}"'
        )
        assert default_line in script
        # /dbfs is only reachable through the overridable default.
        code = [ln for ln in script.splitlines() if not ln.lstrip().startswith("#")]
        assert [ln for ln in code if "/dbfs/" in ln] == [default_line]

    def test_databricks_spark_env_vars_merged_into_new_cluster(self):
        ev = self._run(databricks_spark_env_vars={"PLATFORM_TOKEN": "dbx-only"})
        assert ev["new_cluster"]["spark_env_vars"]["PLATFORM_TOKEN"] == "dbx-only"

    def test_extra_spark_env_vars_override_databricks_spark_env_vars(self):
        ev = self._run(
            databricks_spark_env_vars={"PLATFORM_TOKEN": "dbx-only"},
            extra_spark_env_vars='{"PLATFORM_TOKEN": "from-extra"}',
        )
        assert ev["new_cluster"]["spark_env_vars"]["PLATFORM_TOKEN"] == "from-extra"

    def test_gpu_overrides_applied_to_new_cluster(self):
        handler = DatabricksPlatformHandler(_databricks_setup_info())
        handler.setup_info["py_pi_client"].get_url.return_value = "https://fake-pypi/simple/"
        handler.setup_info["databricks_worker_instance_types"] = {"Standard_NC8as_T4_v3": 8}
        handler.setup_info["databricks_driver_node_type"] = "Standard_NC8as_T4_v3"
        handler.setup_info["databricks_spark_version"] = "15.4.x-gpu-ml-scala2.12"
        result = handler.setup_cluster(
            python_packages="overture-spark==1.0",
            spark_jar_paths="",
            extra_spark_conf={},
            extra_spark_env_vars="{}",
            spark_cluster_desired_worker_cores="32",
            spark_cluster_desired_workers="",
            iceberg_spark_config=_mock_iceberg_rest(),
        )
        cluster = result["new_cluster"]
        assert cluster["node_type_id"] == "Standard_NC8as_T4_v3"
        assert cluster["driver_node_type_id"] == "Standard_NC8as_T4_v3"
        assert cluster["spark_version"] == "15.4.x-gpu-ml-scala2.12"

    def test_gpu_discovery_fills_new_cluster(self, monkeypatch):
        import overture_airflow_provider._databricks as dbx

        monkeypatch.setattr(
            dbx,
            "discover_gpu_cluster_options",
            lambda conn_id, *, need_nodes=True, need_runtime=True: {
                "worker_instance_types": {"Standard_NC8as_T4_v3": 8},
                "driver_node_type": "Standard_NC8as_T4_v3",
                "spark_version": "15.4.x-gpu-ml-scala2.12",
            },
        )
        handler = DatabricksPlatformHandler(_databricks_setup_info())
        handler.setup_info["py_pi_client"].get_url.return_value = "https://fake-pypi/simple/"
        handler.setup_info["databricks_gpu"] = True
        result = handler.setup_cluster(
            python_packages="overture-spark==1.0",
            spark_jar_paths="",
            extra_spark_conf={},
            extra_spark_env_vars="{}",
            spark_cluster_desired_worker_cores="32",
            spark_cluster_desired_workers="",
            iceberg_spark_config=_mock_iceberg_rest(),
        )
        cluster = result["new_cluster"]
        assert cluster["node_type_id"] == "Standard_NC8as_T4_v3"
        assert cluster["driver_node_type_id"] == "Standard_NC8as_T4_v3"
        assert cluster["spark_version"] == "15.4.x-gpu-ml-scala2.12"

    def test_aws_cloud_sets_aws_attributes_and_ec2_worker_type(self):
        # Regression for #78: the cluster builder used to hardcode
        # azure_attributes with no aws_attributes branch, which Databricks
        # rejects outright on an AWS workspace.
        handler = DatabricksPlatformHandler(_databricks_setup_info())
        handler.setup_info["py_pi_client"].get_url.return_value = "https://fake-pypi/simple/"
        handler.setup_info["databricks_cloud"] = "aws"
        result = handler.setup_cluster(
            python_packages="overture-spark==1.0",
            spark_jar_paths="",
            extra_spark_conf={},
            extra_spark_env_vars="{}",
            spark_cluster_desired_worker_cores="40",
            spark_cluster_desired_workers="",
            iceberg_spark_config=_mock_iceberg_rest(),
        )
        cluster = result["new_cluster"]
        assert "aws_attributes" in cluster
        assert "azure_attributes" not in cluster
        assert cluster["node_type_id"].startswith("m5d.")

    def test_aws_cloud_sets_s3_cluster_log_conf(self):
        # Regression for #86: the cluster builder used to hardcode a `dbfs`
        # cluster_log_conf destination with no cloud branch, which UC-first AWS
        # workspaces reject (no legacy DBFS root access).
        handler = DatabricksPlatformHandler(_databricks_setup_info())
        handler.setup_info["py_pi_client"].get_url.return_value = "https://fake-pypi/simple/"
        handler.setup_info["databricks_cloud"] = "aws"
        result = handler.setup_cluster(
            python_packages="overture-spark==1.0",
            spark_jar_paths="",
            extra_spark_conf={},
            extra_spark_env_vars="{}",
            spark_cluster_desired_worker_cores="40",
            spark_cluster_desired_workers="",
            iceberg_spark_config=_mock_iceberg_rest(),
        )
        cluster_log_conf = result["new_cluster"]["cluster_log_conf"]
        assert "s3" in cluster_log_conf
        assert "dbfs" not in cluster_log_conf
        assert cluster_log_conf["s3"]["destination"].startswith("s3://test-bucket/")

    def test_aws_cloud_sets_s3_cluster_log_conf_region(self, monkeypatch):
        # Regression: Databricks' S3StorageInfo requires `region` or `endpoint`
        # to be set, or cluster creation fails with INVALID_PARAMETER_VALUE
        # ("S3 cluster log destination is provided but neither region nor
        # endpoint is set."). `region` is resolved via
        # `boto3.Session().region_name` (the standard AWS SDK chain).
        import overture_airflow_provider._databricks as dbx

        monkeypatch.setattr(
            dbx.boto3,
            "Session",
            lambda: SimpleNamespace(region_name="us-west-2"),
        )
        handler = DatabricksPlatformHandler(_databricks_setup_info())
        handler.setup_info["py_pi_client"].get_url.return_value = "https://fake-pypi/simple/"
        handler.setup_info["databricks_cloud"] = "aws"
        result = handler.setup_cluster(
            python_packages="overture-spark==1.0",
            spark_jar_paths="",
            extra_spark_conf={},
            extra_spark_env_vars="{}",
            spark_cluster_desired_worker_cores="40",
            spark_cluster_desired_workers="",
            iceberg_spark_config=_mock_iceberg_rest(),
        )
        cluster_log_conf = result["new_cluster"]["cluster_log_conf"]
        assert cluster_log_conf["s3"]["region"] == "us-west-2"

    def test_aws_cluster_log_region_override_skips_boto3(self, monkeypatch):
        # DatabricksConfig.aws_cluster_log_region overrides boto3 auto-detection.
        import overture_airflow_provider._databricks as dbx

        monkeypatch.setattr(
            dbx.boto3,
            "Session",
            lambda: (_ for _ in ()).throw(AssertionError("boto3.Session() should not be called")),
        )
        handler = DatabricksPlatformHandler(_databricks_setup_info())
        handler.setup_info["py_pi_client"].get_url.return_value = "https://fake-pypi/simple/"
        handler.setup_info["databricks_cloud"] = "aws"
        handler.setup_info["databricks_aws_cluster_log_region"] = "eu-west-1"
        result = handler.setup_cluster(
            python_packages="overture-spark==1.0",
            spark_jar_paths="",
            extra_spark_conf={},
            extra_spark_env_vars="{}",
            spark_cluster_desired_worker_cores="40",
            spark_cluster_desired_workers="",
            iceberg_spark_config=_mock_iceberg_rest(),
        )
        cluster_log_conf = result["new_cluster"]["cluster_log_conf"]
        assert cluster_log_conf["s3"]["region"] == "eu-west-1"

    def test_aws_cluster_log_endpoint_is_set_when_configured(self):
        # DatabricksConfig.aws_cluster_log_endpoint sets s3.endpoint for
        # S3-compatible destinations (e.g. MinIO).
        handler = DatabricksPlatformHandler(_databricks_setup_info())
        handler.setup_info["py_pi_client"].get_url.return_value = "https://fake-pypi/simple/"
        handler.setup_info["databricks_cloud"] = "aws"
        handler.setup_info["databricks_aws_cluster_log_endpoint"] = "https://minio.internal:9000"
        result = handler.setup_cluster(
            python_packages="overture-spark==1.0",
            spark_jar_paths="",
            extra_spark_conf={},
            extra_spark_env_vars="{}",
            spark_cluster_desired_worker_cores="40",
            spark_cluster_desired_workers="",
            iceberg_spark_config=_mock_iceberg_rest(),
        )
        cluster_log_conf = result["new_cluster"]["cluster_log_conf"]
        assert cluster_log_conf["s3"]["endpoint"] == "https://minio.internal:9000"

    def test_azure_cloud_keeps_dbfs_cluster_log_conf(self):
        handler = DatabricksPlatformHandler(_databricks_setup_info())
        handler.setup_info["py_pi_client"].get_url.return_value = "https://fake-pypi/simple/"
        handler.setup_info["databricks_cloud"] = "azure"
        result = handler.setup_cluster(
            python_packages="overture-spark==1.0",
            spark_jar_paths="",
            extra_spark_conf={},
            extra_spark_env_vars="{}",
            spark_cluster_desired_worker_cores="40",
            spark_cluster_desired_workers="",
            iceberg_spark_config=_mock_iceberg_rest(),
        )
        cluster_log_conf = result["new_cluster"]["cluster_log_conf"]
        assert "dbfs" in cluster_log_conf
        assert "s3" not in cluster_log_conf
        assert cluster_log_conf["dbfs"]["destination"].startswith("dbfs:/FileStore/deploy/")

    def test_cloud_discovery_fills_in_when_unset(self, monkeypatch):
        import overture_airflow_provider._databricks as dbx

        monkeypatch.setattr(dbx, "discover_databricks_cloud", lambda conn_id: "aws")
        handler = DatabricksPlatformHandler(_databricks_setup_info())
        handler.setup_info["py_pi_client"].get_url.return_value = "https://fake-pypi/simple/"
        handler.setup_info["databricks_cloud"] = ""
        result = handler.setup_cluster(
            python_packages="overture-spark==1.0",
            spark_jar_paths="",
            extra_spark_conf={},
            extra_spark_env_vars="{}",
            spark_cluster_desired_worker_cores="40",
            spark_cluster_desired_workers="",
            iceberg_spark_config=_mock_iceberg_rest(),
        )
        assert "aws_attributes" in result["new_cluster"]

    def test_download_python_packages_returns_none(self):
        handler = DatabricksPlatformHandler(_databricks_setup_info())
        assert handler.download_python_packages("anything") is None

    def test_download_jars_returns_none(self):
        handler = DatabricksPlatformHandler(_databricks_setup_info())
        assert handler.download_jars() is None


class TestDatabricksSubmitJob:
    _CLUSTER_INFO = {
        "new_cluster": {"spark_version": "15.4.x-scala2.12"},
        "libraries": [],
        "databricks_conf": {"databricks_conn_id": "databricks_default"},
        "databricks_deployed_scripts_path": "/Workspace/Shared/spark-agnostic-operator",
    }

    def _run(self, context):
        from overture_airflow_provider._airflow_compat import TaskDeferred
        from overture_airflow_provider._databricks import submit_databricks_job

        mock_trigger = MagicMock(
            name="DatabricksExecutionTrigger",
            run_page_url="https://dbc.example/runs/12345",
        )

        mock_operator = MagicMock()
        mock_operator.run_id = "12345"
        mock_operator.execute.side_effect = TaskDeferred(
            trigger=mock_trigger, method_name="execute_complete"
        )

        mock_hook = MagicMock()
        mock_hook.get_run_page_url.return_value = "https://dbc.example/runs/12345"

        with (
            patch(
                "airflow.providers.databricks.operators.databricks.DatabricksSubmitRunOperator",
                return_value=mock_operator,
            ),
            patch(
                "airflow.providers.databricks.hooks.databricks.DatabricksHook",
                return_value=mock_hook,
            ),
            patch("overture_airflow_provider._databricks.record_launched_run"),
        ):
            result = submit_databricks_job(
                setup_info=_databricks_setup_info(),
                cluster_info=self._CLUSTER_INFO,
                module_name="my_module",
                class_name="MyClass",
                parameters='{"key":"value"}',
                task_id="execute_spark_job",
                context=context,
                max_timeout_hours="8",
            )
        return result

    def test_returns_trigger_and_run_id(self):
        result = self._run({"ti": MagicMock()})
        assert result["run_id"] == "12345"
        assert result["trigger"] is not None
        assert result["run_page_url"] == "https://dbc.example/runs/12345"

    def test_pushes_spark_agnostic_xcom_after_submission(self):
        context = {"ti": MagicMock()}
        self._run(context)
        calls = context["ti"].xcom_push.call_args_list
        spark_agnostic_calls = [c for c in calls if c.kwargs.get("key") == "spark_agnostic"]
        assert spark_agnostic_calls
        payload = json.loads(spark_agnostic_calls[0].kwargs["value"])
        assert payload["job_url"] == "https://dbc.example/runs/12345"
        assert payload["status"] == "RUNNING"

    def test_early_xcom_push_fires_with_non_dict_context(self):
        # Airflow 3.x passes a Mapping Context (not a dict). Regression for #33.
        context = _AirflowContext({"ti": MagicMock()})
        self._run(context)
        assert not isinstance(context, dict)
        calls = context["ti"].xcom_push.call_args_list
        spark_agnostic_calls = [c for c in calls if c.kwargs.get("key") == "spark_agnostic"]
        assert spark_agnostic_calls

    def test_operator_kwargs_include_deferrable_true(self):
        from overture_airflow_provider._databricks import build_databricks_operator_kwargs

        result = build_databricks_operator_kwargs(
            setup_info=_databricks_setup_info(),
            cluster_info=self._CLUSTER_INFO,
            module_name="my_module",
            class_name="MyClass",
            task_id="execute_spark_job",
            max_timeout_hours="8",
        )
        assert result["operator_kwargs"]["deferrable"] is True
        # Databricks only defers when wait_for_termination is True.
        assert result["operator_kwargs"]["wait_for_termination"] is True

    def test_synchronous_completion_returns_result_without_trigger(self):
        # If the run reaches a terminal (successful) state within the submit
        # window, DatabricksSubmitRunOperator.execute() returns normally instead
        # of raising TaskDeferred. We must finalize with a result, not crash.
        from overture_airflow_provider._databricks import submit_databricks_job

        mock_operator = MagicMock()
        mock_operator.run_id = "12345"
        mock_operator.execute.return_value = None  # no TaskDeferred -> synchronous

        mock_hook = MagicMock()
        mock_hook.get_run_page_url.return_value = "https://dbc.example/runs/12345"
        mock_hook.get_run.return_value = {"state": {"result_state": "SUCCESS"}}

        with (
            patch(
                "airflow.providers.databricks.operators.databricks.DatabricksSubmitRunOperator",
                return_value=mock_operator,
            ),
            patch(
                "airflow.providers.databricks.hooks.databricks.DatabricksHook",
                return_value=mock_hook,
            ),
        ):
            result = submit_databricks_job(
                setup_info=_databricks_setup_info(),
                cluster_info=self._CLUSTER_INFO,
                module_name="my_module",
                class_name="MyClass",
                parameters='{"key":"value"}',
                task_id="execute_spark_job",
                context={"ti": MagicMock()},
                max_timeout_hours="8",
            )

        assert result["trigger"] is None
        assert result["result"]["job_url"] == "https://dbc.example/runs/12345"
        assert "status" in result["result"]


class TestCompleteDatabricksJob:
    _CLUSTER_INFO = {
        "databricks_conf": {"databricks_conn_id": "databricks_default"},
    }

    def _run(self, *, successful):
        from overture_airflow_provider._databricks import complete_databricks_job

        event = {
            "run_id": "12345",
            "run_page_url": "https://dbc.example/runs/12345",
            "run_state": '{"life_cycle_state": "TERMINATED"}',
            "errors": [],
        }

        mock_run_state = MagicMock()
        mock_run_state.is_successful = successful
        mock_run_state_cls = MagicMock()
        mock_run_state_cls.from_json.return_value = mock_run_state

        mock_hook = MagicMock()
        mock_hook.get_run.return_value = {"state": {"result_state": "SUCCESS"}}

        with (
            patch(
                "airflow.providers.databricks.hooks.databricks.DatabricksHook",
                return_value=mock_hook,
            ),
            patch(
                "airflow.providers.databricks.hooks.databricks.RunState",
                mock_run_state_cls,
            ),
        ):
            return complete_databricks_job(
                _databricks_setup_info(), self._CLUSTER_INFO, event, {"ti": MagicMock()}
            )

    def test_success_returns_result(self):
        result = self._run(successful=True)
        assert result["job_url"] == "https://dbc.example/runs/12345"
        assert "status" in result

    def test_failure_raises(self):
        with pytest.raises(AirflowException, match="failed"):
            self._run(successful=False)

    def test_failure_with_handler_emits_classified_message(self):
        from overture_airflow_provider._databricks import complete_databricks_job

        handler = DatabricksPlatformHandler(_databricks_setup_info())
        event = {
            "run_id": "12345",
            "run_page_url": "https://dbc.example/runs/12345",
            "run_state": (
                '{"life_cycle_state": "INTERNAL_ERROR", "result_state": "FAILED",'
                ' "state_message": "infra blip"}'
            ),
            "errors": [],
        }
        mock_run_state = MagicMock()
        mock_run_state.is_successful = False
        mock_run_state_cls = MagicMock()
        mock_run_state_cls.from_json.return_value = mock_run_state

        with patch(
            "airflow.providers.databricks.hooks.databricks.RunState",
            mock_run_state_cls,
        ):
            with pytest.raises(AirflowException) as exc:
                complete_databricks_job(
                    _databricks_setup_info(),
                    self._CLUSTER_INFO,
                    event,
                    {"ti": MagicMock()},
                    handler=handler,
                )
        msg = str(exc.value)
        assert "Spark job INTERNAL_ERROR on DATABRICKS" in msg
        assert "platform/infra" in msg
        assert "infra blip" in msg


class TestWherobotsSetupCluster:
    def _run(self, extra_spark_conf=None, iceberg_spark_config=None):
        handler = WherobotsPlatformHandler(_wherobots_setup_info())
        return handler.setup_cluster(
            python_packages="overture-spark==1.0",
            spark_jar_paths="",
            extra_spark_conf=extra_spark_conf or {},
            extra_spark_env_vars="{}",
            spark_cluster_desired_worker_cores="40",
            spark_cluster_desired_workers="",
            iceberg_spark_config=iceberg_spark_config,
        )

    def test_returns_merged_spark_conf(self):
        assert "merged_spark_conf" in self._run()

    def test_default_keys_present(self):
        conf = self._run()["merged_spark_conf"]
        assert "mapreduce.fileoutputcommitter.marksuccessfuljobs" in conf

    def test_no_iceberg_when_no_config(self):
        conf = self._run(iceberg_spark_config=None)["merged_spark_conf"]
        assert "spark.sql.defaultCatalog" not in conf

    def test_iceberg_injected_when_config_provided(self):
        iceberg_conf = _mock_iceberg_wherobots("s3://my-iceberg-bucket/")
        conf = self._run(iceberg_spark_config=iceberg_conf)["merged_spark_conf"]
        assert "spark.sql.defaultCatalog" in conf
        assert conf[_ICEBERG_WHEROBOTS_KEY] == _ICEBERG_WHEROBOTS_IMPL

    def test_user_override_takes_precedence(self):
        conf = self._run(
            extra_spark_conf={"mapreduce.fileoutputcommitter.marksuccessfuljobs": "true"}
        )["merged_spark_conf"]
        assert conf["mapreduce.fileoutputcommitter.marksuccessfuljobs"] == "true"

    def test_glue_java_options_not_in_wherobots_defaults(self):
        conf = self._run()["merged_spark_conf"]
        assert "spark.driver.extraJavaOptions" not in conf
        assert "spark.executor.extraJavaOptions" not in conf


class TestWherobotsExecuteJob:
    _UNSUPPORTED = [
        "spark.driver.extraJavaOptions",
        "spark.executor.extraJavaOptions",
        "sedona.join.numpartition",
        "spark.kryoserializer.buffer",
        "spark.driver.maxResultSize",
        "spark.sql.sources.partitionOverwriteMode",
    ]

    def _run(
        self,
        module_name="my_module",
        class_name="MyClass",
        extra_spark_conf=None,
        spark_cluster_size="",
        desired_cores="40",
        max_timeout_hours="8",
        package_info=None,
        jar_info=None,
        parameters='{"key": "value"}',
        simulate_submit=False,
        mapping_context=False,
        ti=None,
    ):
        from overture_airflow_provider._wherobots import execute_wherobots_job

        setup_info = _wherobots_setup_info()
        setup_info["parameters"] = parameters

        if package_info is None:
            package_info = {
                "py_files": ["s3://bucket/pkg.whl"],
                "script_location": "s3://bucket/job_runner_wherobots.py",
                "python_packages_or_jars_list": [
                    {"sourceType": "FILE", "filePath": "s3://bucket/pkg.whl"}
                ],
            }
        if jar_info is None:
            jar_info = {"jars_s3": []}

        captured_operator_kwargs = {}
        if ti is None:
            ti = MagicMock()
        context = _AirflowContext({"ti": ti}) if mapping_context else {"ti": ti}

        mock_operator = MagicMock()
        if simulate_submit:
            mock_operator.execute.side_effect = lambda ctx: ctx["ti"].xcom_push(
                key="run_id", value="wb_run_123"
            )
        else:
            mock_operator.execute.return_value = None

        mock_sts = MagicMock()
        mock_sts.get_caller_identity.return_value = {"Account": "123456789012"}

        with (
            patch(
                "overture_airflow_provider._wherobots.WHEROBOTS_AVAILABLE",
                True,
            ),
            patch(
                "overture_airflow_provider._wherobots.WherobotsRunOperator",
                return_value=mock_operator,
            ) as MockWherobots,
            patch(
                "overture_airflow_provider._wherobots.Region",
                MagicMock(AWS_US_WEST_2="us-west-2"),
            ),
            patch(
                "overture_airflow_provider._wherobots._resolve_wherobots_region",
                return_value="us-east-1",
            ),
            patch(
                "overture_airflow_provider._airflow_compat.BaseHook.get_connection",
                return_value=MagicMock(host="api.cloud.wherobots.com"),
            ),
            patch("overture_airflow_provider._wherobots.record_launched_run"),
        ):
            result = execute_wherobots_job(
                setup_info=setup_info,
                package_info=package_info,
                jar_info=jar_info,
                module_name=module_name,
                class_name=class_name,
                extra_spark_conf=extra_spark_conf or {},
                spark_cluster_size=spark_cluster_size,
                spark_cluster_desired_worker_cores=desired_cores,
                spark_cluster_desired_workers="",
                max_timeout_hours=max_timeout_hours,
                wherobots_role_arn="arn:aws:iam::123456789012:role/wherobots-access",
                task_id="execute_spark_job",
                context=context,
            )
            if MockWherobots.called:
                captured_operator_kwargs.update(MockWherobots.call_args[1])
        captured_operator_kwargs["context"] = context
        if mock_operator.execute.called:
            (executed_context,) = mock_operator.execute.call_args[0]
            captured_operator_kwargs["operator_execute_context"] = executed_context

        return result, captured_operator_kwargs

    @pytest.mark.parametrize("unsupported_key", _UNSUPPORTED)
    def test_unsupported_spark_configs_stripped(self, unsupported_key):
        _, kwargs = self._run(
            extra_spark_conf={unsupported_key: "some_value", "spark.safe.key": "kept"}
        )
        spark_configs = kwargs["environment"]["sparkConfigs"]
        assert unsupported_key not in spark_configs

    def test_supported_configs_retained(self):
        _, kwargs = self._run(extra_spark_conf={"spark.safe.key": "kept"})
        spark_configs = kwargs["environment"]["sparkConfigs"]
        assert spark_configs.get("spark.safe.key") == "kept"

    def test_python_job_uses_run_python(self):
        _, kwargs = self._run(module_name="my_module", class_name="MyClass")
        assert "run_python" in kwargs
        assert "run_jar" not in kwargs

    def test_scala_job_uses_run_jar(self):
        jar_info = {"jars_s3": ["s3://bucket/my-pipeline-1.0.jar"]}
        package_info = {
            "py_files": [],
            "script_location": "",
            "python_packages_or_jars_list": [
                {"sourceType": "FILE", "filePath": "s3://bucket/my-pipeline-1.0.jar"}
            ],
        }
        _, kwargs = self._run(
            module_name="",
            class_name="com.example.Main",
            jar_info=jar_info,
            package_info=package_info,
        )
        assert "run_jar" in kwargs
        assert "run_python" not in kwargs

    def test_scala_job_run_jar_main_class(self):
        jar_info = {"jars_s3": ["s3://bucket/my-pipeline-1.0.jar"]}
        package_info = {
            "py_files": [],
            "script_location": "",
            "python_packages_or_jars_list": [
                {"sourceType": "FILE", "filePath": "s3://bucket/my-pipeline-1.0.jar"}
            ],
        }
        _, kwargs = self._run(
            module_name="",
            class_name="com.example.Main",
            jar_info=jar_info,
            package_info=package_info,
        )
        assert kwargs["run_jar"]["mainClass"] == "com.example.Main"

    def test_scala_job_skips_sedona_jar_for_main(self):
        jar_info = {"jars_s3": []}
        package_info = {
            "py_files": [],
            "script_location": "",
            "python_packages_or_jars_list": [
                {
                    "sourceType": "FILE",
                    "filePath": "s3://bucket/sedona-spark-shaded-3.5_2.12-1.7.0.jar",
                },
                {
                    "sourceType": "FILE",
                    "filePath": "s3://bucket/geotools-wrapper-1.7.0-28.5.jar",
                },
                {"sourceType": "FILE", "filePath": "s3://bucket/my-pipeline-1.0.jar"},
            ],
        }
        _, kwargs = self._run(
            module_name="",
            class_name="com.example.Main",
            jar_info=jar_info,
            package_info=package_info,
        )
        assert "my-pipeline-1.0.jar" in kwargs["run_jar"]["uri"]

    def test_iceberg_catalog_configs_injected_when_default_catalog_present(self):
        _, kwargs = self._run(extra_spark_conf={"spark.sql.defaultCatalog": "iceberg_catalog"})
        spark_configs = kwargs["environment"]["sparkConfigs"]
        assert any("client.factory" in k for k in spark_configs)

    def test_no_iceberg_injection_without_default_catalog(self):
        _, kwargs = self._run(extra_spark_conf={})
        spark_configs = kwargs["environment"]["sparkConfigs"]
        assert not any("client.factory" in k for k in spark_configs)

    def test_s3tables_catalog_injected_without_default_catalog(self):
        """Regression: an S3-Tables-only job (no primary catalog, so no
        ``spark.sql.defaultCatalog``) must still get Wherobots credential
        delegation for its catalog. Previously the injection only fired when
        ``spark.sql.defaultCatalog`` was present, so an S3-Tables-only
        Wherobots job silently reached the platform with an unauthenticated
        catalog client.
        """
        _, kwargs = self._run(
            extra_spark_conf={
                "spark.sql.catalog.s3tables_catalog": "org.apache.iceberg.spark.SparkCatalog",
                "spark.sql.catalog.s3tables_catalog.catalog-impl": (
                    "software.amazon.s3tables.iceberg.S3TablesCatalog"
                ),
            }
        )
        spark_configs = kwargs["environment"]["sparkConfigs"]
        assert spark_configs["spark.sql.catalog.s3tables_catalog.client.factory"] == (
            "com.wherobots.iceberg.aws.WherobotsStIntCredentialsFactory"
        )
        assert (
            spark_configs["spark.sql.catalog.s3tables_catalog.client.assume-role.arn"]
            == "arn:aws:iam::123456789012:role/wherobots-access"
        )

    def test_s3tables_and_default_catalog_both_get_credentials(self):
        """Regression: when a primary catalog and an S3 Tables catalog
        coexist, both must get their own Wherobots credential delegation, not
        just the catalog named by ``spark.sql.defaultCatalog``.
        """
        _, kwargs = self._run(
            extra_spark_conf={
                "spark.sql.defaultCatalog": "iceberg_catalog",
                "spark.sql.catalog.iceberg_catalog": "org.apache.iceberg.spark.SparkCatalog",
                "spark.sql.catalog.s3tables_catalog": "org.apache.iceberg.spark.SparkCatalog",
                "spark.sql.catalog.s3tables_catalog.catalog-impl": (
                    "software.amazon.s3tables.iceberg.S3TablesCatalog"
                ),
            }
        )
        spark_configs = kwargs["environment"]["sparkConfigs"]
        assert "spark.sql.catalog.iceberg_catalog.client.factory" in spark_configs
        assert "spark.sql.catalog.s3tables_catalog.client.factory" in spark_configs

    def test_python_job_args_contain_module_and_class(self):
        _, kwargs = self._run(module_name="my_module", class_name="MyClass")
        args = kwargs["run_python"]["args"]
        assert "--module_name" in args
        assert "my_module" in args
        assert "--class_name" in args
        assert "MyClass" in args

    def test_scala_job_args_built_from_parameters(self):
        jar_info = {"jars_s3": ["s3://bucket/my-pipeline-1.0.jar"]}
        package_info = {
            "py_files": [],
            "script_location": "",
            "python_packages_or_jars_list": [
                {"sourceType": "FILE", "filePath": "s3://bucket/my-pipeline-1.0.jar"}
            ],
        }
        params = json.dumps({"s3_input": "s3://bucket/in", "s3_output": "s3://bucket/out"})
        _, kwargs = self._run(
            module_name="",
            class_name="com.example.Main",
            jar_info=jar_info,
            package_info=package_info,
            parameters=params,
        )
        args = kwargs["run_jar"]["args"]
        assert "--s3_input" in args
        assert "s3://bucket/in" in args

    def test_wherobots_unavailable_raises(self):
        from overture_airflow_provider._wherobots import execute_wherobots_job

        with patch("overture_airflow_provider._wherobots.WHEROBOTS_AVAILABLE", False):
            with pytest.raises(ImportError, match="Wherobots"):
                execute_wherobots_job(
                    setup_info=_wherobots_setup_info(),
                    package_info={},
                    jar_info={},
                    module_name="mod",
                    class_name="Cls",
                    extra_spark_conf={},
                    spark_cluster_size="",
                    spark_cluster_desired_worker_cores="40",
                    spark_cluster_desired_workers="",
                    max_timeout_hours="8",
                    wherobots_role_arn="arn:aws:iam::123456789012:role/test",
                    task_id="t",
                    context={},
                )

    def test_pushes_spark_agnostic_xcom_after_submission(self):
        _, kwargs = self._run(simulate_submit=True)
        calls = kwargs["context"]["ti"].xcom_push.call_args_list
        spark_agnostic_calls = [c for c in calls if c.kwargs.get("key") == "spark_agnostic"]
        assert spark_agnostic_calls
        payload = json.loads(spark_agnostic_calls[0].kwargs["value"])
        assert payload["job_url"].endswith("/runs/wb_run_123")
        assert "api." not in payload["job_url"]
        assert payload["status"] == "RUNNING"

    def test_early_xcom_push_fires_with_non_dict_context(self):
        # Airflow 3.x passes a Mapping Context (not a dict). Regression for #33.
        _, kwargs = self._run(simulate_submit=True, mapping_context=True)
        assert not isinstance(kwargs["context"], dict)
        calls = kwargs["context"]["ti"].xcom_push.call_args_list
        spark_agnostic_calls = [c for c in calls if c.kwargs.get("key") == "spark_agnostic"]
        assert spark_agnostic_calls

    def test_early_xcom_push_works_with_pydantic_task_instance(self):
        # Airflow 3's RuntimeTaskInstance is a pydantic model: assigning
        # ``ti.xcom_push = ...`` raises ``"RuntimeTaskInstance" object has no
        # field "xcom_push"``. The interception must not mutate the real ti.
        from pydantic import BaseModel, ConfigDict

        class _RuntimeTaskInstance(BaseModel):
            model_config = ConfigDict(arbitrary_types_allowed=True)
            task_id: str = "execute_spark_job"
            pushed: list = []

            def xcom_push(self, key, value):
                self.pushed.append((key, value))

        ti = _RuntimeTaskInstance()
        with pytest.raises(ValueError, match='has no field "xcom_push"'):
            ti.xcom_push = lambda *a, **k: None

        result, kwargs = self._run(simulate_submit=True, mapping_context=True, ti=ti)

        assert result["job_url"].endswith("/runs/wb_run_123")
        keys = [key for key, _ in ti.pushed]
        assert keys == ["run_id", "spark_agnostic"]
        # The operator saw a context whose ti still exposes the real instance's
        # attributes, and the original context/ti were left untouched.
        operator_context = kwargs["operator_execute_context"]
        assert operator_context["ti"].task_id == "execute_spark_job"
        assert operator_context["task_instance"] is operator_context["ti"]
        assert kwargs["context"]["ti"] is ti
        assert "xcom_push" not in ti.__dict__

    def test_returns_job_url_in_result_after_execution(self):
        # Regression: execute_wherobots_job must return job_url so the final
        # spark_agnostic XCom push (in spark_agnostic_task_group) preserves it.
        result, _ = self._run(simulate_submit=True)
        assert "job_url" in result
        assert result["job_url"].endswith("/runs/wb_run_123")
        assert "api." not in result["job_url"]

    def test_returns_no_job_url_when_run_id_never_pushed(self):
        # When the operator never pushes run_id (e.g. dry-run / mock with no submit),
        # job_url should be absent rather than present with a None/empty value.
        result, _ = self._run(simulate_submit=False)
        assert "job_url" not in result

    def test_ga_impl_targets_latest_runtime_by_default(self):
        # Regression for #81: version="preview" was hardcoded, submitting
        # Scala 2.12 JARs to the WherobotsDB 2.x (Spark 4 / Scala 2.13)
        # runtime. The default must target the stable channel ("latest").
        _, kwargs = self._run()
        assert kwargs["version"] == "latest"

    def test_runtime_override_reaches_operator(self, fake_wherobots_runtime):
        _, kwargs = self._run(spark_cluster_size="large-himem", desired_cores="1000")
        assert kwargs["runtime"] is fake_wherobots_runtime.LARGE_HIMEM


class TestWherobotsRunVersion:
    """The Wherobots run-API ``version`` field: "latest" by default, opt-in override (#81)."""

    def _build(self, setup_info=None, **overrides):
        from overture_airflow_provider._wherobots import build_wherobots_operator_kwargs

        kwargs = dict(
            setup_info=setup_info or _wherobots_setup_info(),
            package_info={
                "py_files": [],
                "script_location": "",
                "python_packages_or_jars_list": [
                    {"sourceType": "FILE", "filePath": "s3://bucket/my-pipeline-1.0.jar"}
                ],
            },
            jar_info={"jars_s3": []},
            module_name="",
            class_name="com.example.Main",
            extra_spark_conf={},
            spark_cluster_size="",
            spark_cluster_desired_worker_cores="40",
            spark_cluster_desired_workers="",
            max_timeout_hours="8",
            wherobots_role_arn="arn:aws:iam::123456789012:role/test",
            task_id="execute_spark_job",
            resolve_region=False,
        )
        kwargs.update(overrides)
        return build_wherobots_operator_kwargs(**kwargs)

    def test_default_targets_latest(self):
        built = self._build()
        assert built["operator_kwargs"]["version"] == "latest"
        assert built["submit_payload"]["version"] == "latest"

    def test_wherobots_config_version_override_is_used(self):
        # WherobotsConfig.version flows through setup_info as wherobots_version.
        setup_info = {**_wherobots_setup_info(), "wherobots_version": "preview"}
        built = self._build(setup_info=setup_info)
        assert built["operator_kwargs"]["version"] == "preview"
        assert built["submit_payload"]["version"] == "preview"

    def test_none_config_version_omits_field(self):
        setup_info = {**_wherobots_setup_info(), "wherobots_version": None}
        built = self._build(setup_info=setup_info)
        assert "version" not in built["operator_kwargs"]
        assert "version" not in built["submit_payload"]

    def test_empty_config_version_omits_field(self):
        setup_info = {**_wherobots_setup_info(), "wherobots_version": ""}
        built = self._build(setup_info=setup_info)
        assert "version" not in built["operator_kwargs"]
        assert "version" not in built["submit_payload"]

    def test_missing_config_key_omits_field(self):
        # Older serialized setup_info (pre-upgrade XCom) lacks the key; the
        # field is omitted and the API's own default ("latest") applies.
        setup_info = _wherobots_setup_info()
        del setup_info["wherobots_version"]
        built = self._build(setup_info=setup_info)
        assert "version" not in built["operator_kwargs"]
        assert "version" not in built["submit_payload"]

    def test_timeout_defaults_to_eight_hours(self):
        built = self._build()
        assert built["operator_kwargs"]["timeout_seconds"] == 3600 * 8

    def test_timeout_honors_override(self):
        built = self._build(max_timeout_hours="1")
        assert built["operator_kwargs"]["timeout_seconds"] == 3600 * 1


class TestWherobotsRuntimeSelection:
    """``spark_cluster_size`` picks the runtime, including himem; cores are the fallback."""

    def _build(self, **overrides):
        return TestWherobotsRunVersion._build(self, **overrides)

    def test_native_runtime_wins_over_desired_cores(self, fake_wherobots_runtime):
        built = self._build(
            spark_cluster_size="large-himem", spark_cluster_desired_worker_cores="1000"
        )
        assert built["operator_kwargs"]["runtime"] is fake_wherobots_runtime.LARGE_HIMEM
        assert built["submit_payload"]["runtime"] is fake_wherobots_runtime.LARGE_HIMEM

    def test_cluster_size_name_still_wins_over_desired_cores(self, fake_wherobots_runtime):
        built = self._build(spark_cluster_size="XL", spark_cluster_desired_worker_cores="1000")
        assert built["operator_kwargs"]["runtime"] is fake_wherobots_runtime.X_LARGE

    def test_desired_cores_used_when_size_unset(self, fake_wherobots_runtime):
        built = self._build(spark_cluster_desired_worker_cores="1000")
        assert built["operator_kwargs"]["runtime"] is fake_wherobots_runtime.LARGE

    def test_unknown_runtime_name_raises(self, fake_wherobots_runtime):
        with pytest.raises(ValueError, match="not a valid Wherobots runtime"):
            self._build(spark_cluster_size="large-hugemem")

    def test_cluster_size_name_is_trimmed(self, fake_wherobots_runtime):
        built = self._build(spark_cluster_size=" l ")
        assert built["operator_kwargs"]["runtime"] is fake_wherobots_runtime.LARGE


class TestSparkJobLink:
    """Tests for SparkJobLink.get_link."""

    def _make_link(self):
        from overture_airflow_provider.links import SparkJobLink

        return SparkJobLink()

    def _make_operator(self, dag_id="test_dag", task_id="execute_spark_job"):
        op = MagicMock()
        op.dag_id = dag_id
        op.task_id = task_id
        return op

    def test_returns_url_from_xcom_via_ti_key(self):
        link = self._make_link()
        operator = self._make_operator()
        ti_key = MagicMock()
        payload = json.dumps({"job_url": "https://example.com/runs/123"})

        with patch("overture_airflow_provider.links.XCom.get_value", return_value=payload):
            url = link.get_link(operator, ti_key=ti_key)

        assert url == "https://example.com/runs/123"

    def test_returns_url_from_dict_xcom(self):
        """Airflow 3.x may deserialize the XCom value to a dict directly."""
        link = self._make_link()
        operator = self._make_operator()
        ti_key = MagicMock()

        with patch(
            "overture_airflow_provider.links.XCom.get_value",
            return_value={"job_url": "https://example.com/runs/789"},
        ):
            url = link.get_link(operator, ti_key=ti_key)

        assert url == "https://example.com/runs/789"

    def test_returns_empty_string_when_xcom_absent(self):
        link = self._make_link()
        operator = self._make_operator()

        with patch("overture_airflow_provider.links.XCom.get_value", return_value=None):
            url = link.get_link(operator, ti_key=MagicMock())

        assert url == ""

    def test_returns_empty_string_when_job_url_missing_from_payload(self):
        link = self._make_link()
        operator = self._make_operator()
        payload = json.dumps({"status": "RUNNING"})

        with patch("overture_airflow_provider.links.XCom.get_value", return_value=payload):
            url = link.get_link(operator, ti_key=MagicMock())

        assert url == ""

    def test_returns_empty_string_on_malformed_json(self):
        link = self._make_link()
        operator = self._make_operator()

        with patch("overture_airflow_provider.links.XCom.get_value", return_value="not-json{"):
            url = link.get_link(operator, ti_key=MagicMock())

        assert url == ""


class TestReportIssueLink:
    """Tests for ReportIssueLink.get_link."""

    def _make_link(self):
        from overture_airflow_provider.links import ReportIssueLink

        return ReportIssueLink()

    def _make_operator(self, dag_id="test_dag", task_id="grp.execute_spark_job"):
        op = MagicMock()
        op.dag_id = dag_id
        op.task_id = task_id
        return op

    def _xcom(self, mapping):
        def _get(key, ti_key=None, **kwargs):
            return mapping.get(key)

        return _get

    def test_returns_empty_when_config_absent(self):
        link = self._make_link()
        with patch(
            "overture_airflow_provider.links.XCom.get_value",
            side_effect=self._xcom({}),
        ):
            url = link.get_link(self._make_operator(), ti_key=MagicMock(run_id="r1"))
        assert url == ""

    def test_builds_github_url_with_run_context(self):
        link = self._make_link()
        mapping = {
            "report_issue": json.dumps(
                {"provider": "github", "target": "owner/repo", "labels": ["bug"], "extra": {}}
            ),
            "spark_agnostic": json.dumps(
                {"spark_impl": "GLUE_SEDONA", "job_url": "https://console/jr1"}
            ),
        }
        ti_key = MagicMock()
        ti_key.run_id = "run1"
        with patch(
            "overture_airflow_provider.links.XCom.get_value",
            side_effect=self._xcom(mapping),
        ):
            url = link.get_link(self._make_operator(), ti_key=ti_key)
        assert url.startswith("https://github.com/owner/repo/issues/new?")
        assert "GLUE_SEDONA" in url
        assert "run1" in url
        assert "labels=bug" in url

    def test_unknown_provider_returns_empty(self):
        link = self._make_link()
        mapping = {"report_issue": json.dumps({"provider": "zzz", "target": "owner/repo"})}
        with patch(
            "overture_airflow_provider.links.XCom.get_value",
            side_effect=self._xcom(mapping),
        ):
            url = link.get_link(self._make_operator(), ti_key=MagicMock(run_id="r1"))
        assert url == ""

    def test_missing_target_returns_empty(self):
        link = self._make_link()
        mapping = {"report_issue": json.dumps({"provider": "github", "target": ""})}
        with patch(
            "overture_airflow_provider.links.XCom.get_value",
            side_effect=self._xcom(mapping),
        ):
            url = link.get_link(self._make_operator(), ti_key=MagicMock(run_id="r1"))
        assert url == ""

    def test_builds_url_without_spark_context(self):
        link = self._make_link()
        mapping = {
            "report_issue": json.dumps({"provider": "github", "target": "owner/repo"}),
        }
        with patch(
            "overture_airflow_provider.links.XCom.get_value",
            side_effect=self._xcom(mapping),
        ):
            url = link.get_link(self._make_operator(), ti_key=MagicMock(run_id="r1"))
        assert url.startswith("https://github.com/owner/repo/issues/new?")


class TestCancelRun:
    """Each platform handler's cancel_run must delegate to its module-level
    cancel_*_run helper, which the retry guard calls when a zombie-killed
    prior try's run needs to be stopped before a retry resubmits."""

    def test_glue_delegates_to_cancel_glue_run(self):
        handler = GluePlatformHandler(_glue_setup_info())
        with patch("overture_airflow_provider._glue.cancel_glue_run") as mock_cancel:
            handler.cancel_run("jr_123", {"job_name": "job", "region": "us-west-2"})
        mock_cancel.assert_called_once_with("jr_123", {"job_name": "job", "region": "us-west-2"})

    def test_databricks_delegates_to_cancel_databricks_run(self):
        handler = DatabricksPlatformHandler(_databricks_setup_info())
        with patch("overture_airflow_provider._databricks.cancel_databricks_run") as mock_cancel:
            handler.cancel_run("12345", {"databricks_conn_id": "databricks_default"})
        mock_cancel.assert_called_once_with("12345", {"databricks_conn_id": "databricks_default"})

    def test_wherobots_delegates_to_cancel_wherobots_run(self):
        handler = WherobotsPlatformHandler(_wherobots_setup_info())
        with patch("overture_airflow_provider._wherobots.cancel_wherobots_run") as mock_cancel:
            handler.cancel_run("wb_run_123", {"wherobots_conn_id": "wherobots_default"})
        mock_cancel.assert_called_once_with(
            "wb_run_123", {"wherobots_conn_id": "wherobots_default"}
        )


class TestDatabricksWorkspaceAssetStaging:
    """setup_cluster stages bundled assets to hashed paths and references them."""

    _SCRIPTS = "/Shared/spark-agnostic-operator"

    def _run(self, *, stage=True, init_script_name=None, uploader=None):
        from overture_airflow_provider._databricks import build_databricks_operator_kwargs

        info = _databricks_setup_info()
        info["py_pi_client"].get_url.return_value = "https://fake-pypi/simple/"
        info["databricks_stage_workspace_assets"] = stage
        info["databricks_conf"] = {"databricks_conn_id": "dbx_conn"}
        if init_script_name:
            info["databricks_cluster_init_script_name"] = init_script_name
        handler = DatabricksPlatformHandler(info)

        hook_cls = MagicMock(name="DatabricksSdkHook")
        client = hook_cls.return_value.get_workspace_client.return_value.__enter__.return_value
        uploader = uploader or MagicMock(name="upload_databricks_assets_to_workspace")
        with (
            patch("overture_airflow_provider.hooks.DatabricksSdkHook", hook_cls),
            patch(
                "overture_airflow_provider.runner_assets.upload_databricks_assets_to_workspace",
                uploader,
            ),
        ):
            cluster_info = handler.setup_cluster(
                python_packages="",
                spark_jar_paths="",
                extra_spark_conf={},
                extra_spark_env_vars="{}",
                spark_cluster_desired_worker_cores="40",
                spark_cluster_desired_workers="",
                iceberg_spark_config=_mock_iceberg_rest(),
            )
        built = build_databricks_operator_kwargs(
            setup_info=info,
            cluster_info=cluster_info,
            module_name="my.module",
            class_name="MyJob",
            task_id="execute_spark_job",
            max_timeout_hours="1",
        )
        init_dest = cluster_info["new_cluster"]["init_scripts"][0]["workspace"]["destination"]
        return {
            "cluster_info": cluster_info,
            "notebook_path": built["notebook_task"]["notebook_path"],
            "init_dest": init_dest,
            "hook_cls": hook_cls,
            "client": client,
            "uploader": uploader,
        }

    def test_default_stages_both_assets_via_submit_connection(self):
        out = self._run()
        out["hook_cls"].assert_called_once_with("dbx_conn")
        out["uploader"].assert_called_once_with(
            out["client"], self._SCRIPTS, assets=["notebook", "init_script"]
        )

    def test_default_references_hashed_paths(self):
        from overture_airflow_provider.runner_assets import databricks_workspace_asset_path

        out = self._run()
        assert out["notebook_path"] == databricks_workspace_asset_path("notebook", self._SCRIPTS)
        assert out["init_dest"] == databricks_workspace_asset_path("init_script", self._SCRIPTS)
        assert out["notebook_path"].startswith(f"{self._SCRIPTS}/runners/")
        assert out["notebook_path"].endswith("-job_runner_databricks")
        assert out["init_dest"].endswith("-agnostic_operator_cluster_init_databricks.sh")

    def test_referenced_paths_match_uploaded_paths(self, mocker):
        from overture_airflow_provider.runner_assets import (
            upload_databricks_assets_to_workspace as real_upload,
        )

        mocker.patch(
            "overture_airflow_provider.runner_assets._workspace_import_enums",
            return_value=(MagicMock(), MagicMock()),
        )
        captured = {}

        def _upload(client, scripts_path, *, assets):
            captured.update(real_upload(client, scripts_path, assets=assets))
            return captured

        out = self._run(uploader=_upload)
        assert captured == {"notebook": out["notebook_path"], "init_script": out["init_dest"]}

    def test_opt_out_uses_fixed_paths_without_workspace_calls(self):
        out = self._run(stage=False)
        out["hook_cls"].assert_not_called()
        out["uploader"].assert_not_called()
        assert out["notebook_path"] == f"{self._SCRIPTS}/job_runner_databricks"
        assert out["init_dest"] == (f"{self._SCRIPTS}/agnostic_operator_cluster_init_databricks.sh")

    def test_custom_init_script_name_is_not_staged(self):
        out = self._run(init_script_name="my_init.sh")
        out["uploader"].assert_called_once_with(out["client"], self._SCRIPTS, assets=["notebook"])
        assert out["init_dest"] == f"{self._SCRIPTS}/my_init.sh"
        assert "/runners/" in out["notebook_path"]

    def test_render_path_never_uploads(self):
        from overture_airflow_provider._databricks import setup_databricks_cluster

        info = _databricks_setup_info()
        info["py_pi_client"].get_url.return_value = "https://fake-pypi/simple/"
        info["databricks_stage_workspace_assets"] = True
        with patch("overture_airflow_provider.hooks.DatabricksSdkHook") as hook_cls:
            cluster_info = setup_databricks_cluster(
                setup_info=info,
                python_packages="",
                spark_jar_paths="",
                extra_spark_conf={},
                extra_spark_env_vars="{}",
                spark_cluster_desired_worker_cores="40",
                spark_cluster_desired_workers="",
            )
        hook_cls.assert_not_called()
        assert cluster_info["databricks_staged_assets"] == ["notebook", "init_script"]
        assert "/runners/" in cluster_info["databricks_notebook_path"]

    def test_legacy_cluster_info_without_notebook_path(self):
        from overture_airflow_provider._databricks import build_databricks_operator_kwargs

        built = build_databricks_operator_kwargs(
            setup_info=_databricks_setup_info(),
            cluster_info={
                "new_cluster": {},
                "libraries": [],
                "databricks_conf": {"databricks_conn_id": "dbx_conn"},
                "databricks_deployed_scripts_path": self._SCRIPTS,
            },
            module_name="my.module",
            class_name="MyJob",
            task_id="execute_spark_job",
            max_timeout_hours="1",
        )
        assert built["notebook_task"]["notebook_path"] == f"{self._SCRIPTS}/job_runner_databricks"


@pytest.mark.parametrize(
    "spark_impl_name, archive_paths, raises",
    [
        ("DATABRICKS_v15", "s3://b/lp.tar.gz", True),
        ("DATABRICKS_v15", "{{ params.archives }}", False),
        ("DATABRICKS_v15", "{% if params.lp %}s3://b/lp.tar.gz{% endif %}", False),
        ("GLUE_v5", "s3://b/lp.tar.gz", False),
        ("{{ params.SparkImpl }}", "s3://b/lp.tar.gz", False),
    ],
)
def test_check_archive_support(spark_impl_name, archive_paths, raises):
    from overture_airflow_provider.spark_platform_handlers import check_archive_support

    if raises:
        with pytest.raises(ValueError, match="not supported on Databricks"):
            check_archive_support(spark_impl_name, archive_paths)
    else:
        check_archive_support(spark_impl_name, archive_paths)
