"""Tests for the Airflow-free render module."""

import json
import os
import re

import pytest

from overture_airflow_provider.config import (
    ArtifactStoreConfig,
    IcebergConfig,
    PackageRegistryConfig,
    WherobotsConfig,
)
from overture_airflow_provider.render import (
    RenderResult,
    _jsonify,
    render_spark_job,
)
from overture_airflow_provider.spark import SparkFamily, SparkImpl

_COMMON_KWARGS = dict(
    module_name="my_module",
    class_name="MyJob",
    parameters={"date": "2024-01-01"},
    job_name="snapshot",
)


def _rest_catalog_config():
    return {
        "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        "spark.sql.defaultCatalog": "iceberg_catalog",
        "spark.sql.catalog.iceberg_catalog": "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.iceberg_catalog.catalog-impl": "org.apache.iceberg.rest.RESTCatalog",
        "spark.sql.catalog.iceberg_catalog.uri": "https://glue.us-west-2.amazonaws.com/iceberg",
    }


def _s3tables_catalog_config():
    return {
        "spark.sql.catalog.s3tables_catalog": "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.s3tables_catalog.catalog-impl": "org.apache.iceberg.rest.RESTCatalog",
        "spark.sql.catalog.s3tables_catalog.uri": "https://s3tables.us-west-2.amazonaws.com/iceberg",
        "spark.sql.catalog.s3tables_catalog.warehouse": "arn:aws:s3tables:us-west-2:123456789012:bucket/my-bucket",
        "spark.sql.catalog.s3tables_catalog.rest.signing-name": "s3tables",
    }


def _wherobots_catalog_config():
    return {
        "spark.sql.catalog.iceberg_catalog": "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.iceberg_catalog.catalog-impl": "org.apache.iceberg.aws.glue.GlueCatalog",
        "spark.sql.catalog.iceberg_catalog.warehouse": "s3://my-bucket/warehouse",
    }


def _wherobots_s3tables_catalog_config():
    return {
        "spark.sql.catalog.s3tables_catalog": "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.s3tables_catalog.catalog-impl": "org.apache.iceberg.aws.glue.GlueCatalog",
        "spark.sql.catalog.s3tables_catalog.warehouse": "s3://my-bucket/s3tables-warehouse",
    }


@pytest.mark.parametrize(
    "spark_impl_name, platform",
    [
        ("GLUE_v5", "glue"),
        ("DATABRICKS_v15", "databricks"),
        ("WHEROBOTS_v1_5_0", "wherobots"),
    ],
)
def test_render_returns_complete_result(spark_impl_name, platform):
    result = render_spark_job(spark_impl_name=spark_impl_name, **_COMMON_KWARGS)

    assert isinstance(result, RenderResult)
    assert result.platform == platform
    assert result.spark_impl_name == spark_impl_name
    assert isinstance(result.operator_kwargs, dict) and result.operator_kwargs
    assert isinstance(result.merged_spark_conf, dict)
    assert result.submit_payload is not None
    assert isinstance(result.cli, list) and result.cli

    # to_dict must be JSON-serialisable (enums coerced via _jsonify).
    json.dumps(result.to_dict(), default=str)


def test_render_glue_emits_create_job_and_script_args():
    result = render_spark_job(spark_impl_name="GLUE_v5", **_COMMON_KWARGS)

    payload = result.submit_payload
    assert "create_job_kwargs" in payload
    assert "script_args" in payload
    assert payload["script_location"].startswith("s3://")
    # Parameters propagate as JSON string in script args.
    assert "--params" in payload["script_args"]
    assert json.loads(payload["script_args"]["--params"])["date"] == "2024-01-01"


def test_render_glue_v6_uses_spark4_runtime():
    result = render_spark_job(
        spark_impl_name="GLUE_v6",
        sedona_version="1.9.1",
        **_COMMON_KWARGS,
    )

    payload = result.submit_payload
    assert payload["create_job_kwargs"]["GlueVersion"] == "6.0"
    assert result.setup_info["spark_version"] == "4.1.1"
    assert result.setup_info["scala_version"] == "2.13"
    assert result.setup_info["python_version"] == "3.13"


def test_render_glue_v6_rejects_incompatible_default_sedona():
    with pytest.raises(RuntimeError, match="Use Sedona 1.9.1 or newer"):
        render_spark_job(spark_impl_name="GLUE_v6", **_COMMON_KWARGS)


def test_render_glue_verbose_defaults_true():
    result = render_spark_job(spark_impl_name="GLUE_v5", **_COMMON_KWARGS)
    assert result.operator_kwargs["verbose"] is True


def test_render_glue_verbose_toggle_off():
    from overture_airflow_provider.config import GlueConfig

    result = render_spark_job(
        spark_impl_name="GLUE_v5",
        glue_config=GlueConfig(verbose=False),
        **_COMMON_KWARGS,
    )
    assert result.operator_kwargs["verbose"] is False


@pytest.mark.parametrize(
    "glue_config_kwargs, cores, workers, expected",
    [
        # Default is FLEX on Flex-capable workers...
        ({}, "40", "5", ("G.2X", "FLEX")),
        # ...and STANDARD where Glue doesn't support Flex.
        ({}, "900", "57", ("G.4X", "STANDARD")),
        # An explicit STANDARD is honored without changing the worker type.
        ({"execution_class": "STANDARD"}, "40", "5", ("G.2X", "STANDARD")),
    ],
)
def test_render_glue_execution_class(glue_config_kwargs, cores, workers, expected):
    from overture_airflow_provider.config import GlueConfig

    result = render_spark_job(
        spark_impl_name="GLUE_v5",
        spark_cluster_desired_worker_cores=cores,
        spark_cluster_desired_workers=workers,
        glue_config=GlueConfig(**glue_config_kwargs),
        **_COMMON_KWARGS,
    )
    create_job_kwargs = result.submit_payload["create_job_kwargs"]
    assert (create_job_kwargs["WorkerType"], create_job_kwargs["ExecutionClass"]) == expected


def test_render_glue_max_queue_wait_hours_sets_waiter_budget():
    from overture_airflow_provider.config import GlueConfig

    result = render_spark_job(
        spark_impl_name="GLUE_v5",
        glue_config=GlueConfig(max_queue_wait_hours=4),
        **_COMMON_KWARGS,
    )
    assert result.operator_kwargs["waiter_max_attempts"] == (8 + 4) * 60


def test_render_glue_waiter_delay_seconds_sets_poll_interval():
    from overture_airflow_provider.config import GlueConfig

    result = render_spark_job(
        spark_impl_name="GLUE_v5",
        glue_config=GlueConfig(waiter_delay_seconds=15),
        **_COMMON_KWARGS,
    )
    assert result.operator_kwargs["waiter_delay"] == 15
    assert result.operator_kwargs["waiter_max_attempts"] == (8 + 16) * 240


def test_render_glue_max_timeout_hours_defaults_to_eight():
    result = render_spark_job(spark_impl_name="GLUE_v5", **_COMMON_KWARGS)
    assert result.submit_payload["create_job_kwargs"]["Timeout"] == 60 * 8


def test_render_glue_max_timeout_hours_op_kwarg_override():
    result = render_spark_job(
        spark_impl_name="GLUE_v5",
        max_timeout_hours="2",
        **_COMMON_KWARGS,
    )
    assert result.submit_payload["create_job_kwargs"]["Timeout"] == 60 * 2


def test_render_databricks_emits_submit_payload():
    result = render_spark_job(spark_impl_name="DATABRICKS_v15", **_COMMON_KWARGS)

    payload = result.submit_payload
    assert "new_cluster" in payload
    assert payload["new_cluster"]["spark_version"] == "15.4.x-scala2.12"
    assert payload["run_name"].endswith("_render")


def test_render_databricks_max_timeout_hours_defaults_to_eight():
    result = render_spark_job(spark_impl_name="DATABRICKS_v15", **_COMMON_KWARGS)
    assert result.operator_kwargs["timeout_seconds"] == 3600 * 8


def test_render_databricks_max_timeout_hours_op_kwarg_override():
    result = render_spark_job(
        spark_impl_name="DATABRICKS_v15",
        max_timeout_hours="2",
        **_COMMON_KWARGS,
    )
    assert result.operator_kwargs["timeout_seconds"] == 3600 * 2


def test_render_wherobots_skips_region_resolution():
    """Render mode must work even when the wherobots SDK is unavailable."""
    result = render_spark_job(spark_impl_name="WHEROBOTS_v1_5_0", **_COMMON_KWARGS)
    # Wherobots payload has no AWS Region enum — region stays a plain string.
    region = result.operator_kwargs.get("region") or result.submit_payload.get("region")
    assert isinstance(region, str)


def test_render_wherobots_targets_latest_by_default():
    # Regression for #81: rendered output must match the real submission —
    # the stable "latest" channel, never a hardcoded "preview".
    result = render_spark_job(spark_impl_name="WHEROBOTS_v1_5_0", **_COMMON_KWARGS)
    assert result.operator_kwargs["version"] == "latest"
    assert result.submit_payload["version"] == "latest"


def test_render_wherobots_honors_config_version_override():
    result = render_spark_job(
        spark_impl_name="WHEROBOTS_v1_5_0",
        wherobots_config=WherobotsConfig(version="preview"),
        **_COMMON_KWARGS,
    )
    assert result.operator_kwargs["version"] == "preview"
    assert result.submit_payload["version"] == "preview"


def test_render_wherobots_runtime_override(fake_wherobots_runtime):
    result = render_spark_job(
        spark_impl_name="WHEROBOTS_v1_5_0",
        spark_cluster_size="large-himem",
        spark_cluster_desired_worker_cores="1000",
        **_COMMON_KWARGS,
    )
    assert result.operator_kwargs["runtime"] is fake_wherobots_runtime.LARGE_HIMEM


def test_render_wherobots_max_timeout_hours_defaults_to_eight():
    result = render_spark_job(spark_impl_name="WHEROBOTS_v1_5_0", **_COMMON_KWARGS)
    assert result.operator_kwargs["timeout_seconds"] == 3600 * 8


def test_render_wherobots_max_timeout_hours_op_kwarg_override():
    result = render_spark_job(
        spark_impl_name="WHEROBOTS_v1_5_0",
        max_timeout_hours="1",
        **_COMMON_KWARGS,
    )
    assert result.operator_kwargs["timeout_seconds"] == 3600 * 1


_WHEROBOTS_CONFIG_WITH_ROLE = WherobotsConfig(role_arn="arn:aws:iam::123456789012:role/wb-access")


@pytest.mark.parametrize(
    "spark_impl_name, iceberg_config, expected_primary, expected_s3tables, wherobots_config",
    [
        (
            "GLUE_v5",
            IcebergConfig(
                spark_config=json.dumps(_rest_catalog_config()),
                s3tables_spark_config=json.dumps(_s3tables_catalog_config()),
            ),
            _rest_catalog_config(),
            _s3tables_catalog_config(),
            None,
        ),
        (
            "DATABRICKS_v15",
            IcebergConfig(
                spark_config=json.dumps(_rest_catalog_config()),
                s3tables_spark_config=json.dumps(_s3tables_catalog_config()),
            ),
            _rest_catalog_config(),
            _s3tables_catalog_config(),
            None,
        ),
        (
            "WHEROBOTS_v1_5_0",
            IcebergConfig(
                wherobots_spark_config=json.dumps(_wherobots_catalog_config()),
                wherobots_s3tables_spark_config=json.dumps(_wherobots_s3tables_catalog_config()),
            ),
            _wherobots_catalog_config(),
            _wherobots_s3tables_catalog_config(),
            # Both catalogs require Wherobots credential delegation, which
            # requires a role_arn (see test_platform_handlers.py for the
            # dedicated coverage of that injection).
            _WHEROBOTS_CONFIG_WITH_ROLE,
        ),
    ],
)
def test_render_merges_primary_and_s3tables_iceberg_configs(
    spark_impl_name, iceberg_config, expected_primary, expected_s3tables, wherobots_config
):
    result = render_spark_job(
        spark_impl_name=spark_impl_name,
        iceberg_config=iceberg_config,
        wherobots_config=wherobots_config,
        **_COMMON_KWARGS,
    )

    assert result.merged_spark_conf.items() >= expected_primary.items()
    assert result.merged_spark_conf.items() >= expected_s3tables.items()


@pytest.mark.parametrize(
    "spark_impl_name, iceberg_config, expected_s3tables, wherobots_config",
    [
        (
            "GLUE_v5",
            IcebergConfig(s3tables_spark_config=json.dumps(_s3tables_catalog_config())),
            _s3tables_catalog_config(),
            None,
        ),
        (
            "DATABRICKS_v15",
            IcebergConfig(s3tables_spark_config=json.dumps(_s3tables_catalog_config())),
            _s3tables_catalog_config(),
            None,
        ),
        (
            "WHEROBOTS_v1_5_0",
            IcebergConfig(
                wherobots_s3tables_spark_config=json.dumps(_wherobots_s3tables_catalog_config())
            ),
            _wherobots_s3tables_catalog_config(),
            # S3-Tables-only (no primary catalog / no spark.sql.defaultCatalog)
            # still requires a role_arn: the S3 Tables catalog now gets
            # Wherobots credential delegation even without a default catalog.
            _WHEROBOTS_CONFIG_WITH_ROLE,
        ),
    ],
)
def test_render_preserves_s3tables_only_iceberg_configs(
    spark_impl_name, iceberg_config, expected_s3tables, wherobots_config
):
    result = render_spark_job(
        spark_impl_name=spark_impl_name,
        iceberg_config=iceberg_config,
        wherobots_config=wherobots_config,
        **_COMMON_KWARGS,
    )

    assert result.merged_spark_conf.items() >= expected_s3tables.items()
    assert "spark.sql.catalog.iceberg_catalog" not in result.merged_spark_conf


@pytest.mark.parametrize(
    "spark_impl_name, iceberg_config, expected_error",
    [
        (
            "GLUE_v5",
            IcebergConfig(spark_config="[]"),
            "IcebergConfig.spark_config must decode to a JSON object, got list",
        ),
        (
            "DATABRICKS_v15",
            IcebergConfig(s3tables_spark_config='{"bad"'),
            "Invalid JSON in IcebergConfig.s3tables_spark_config",
        ),
        (
            "WHEROBOTS_v1_5_0",
            IcebergConfig(wherobots_s3tables_spark_config='"bad"'),
            "IcebergConfig.wherobots_s3tables_spark_config must decode to a JSON object, got str",
        ),
    ],
)
def test_render_rejects_invalid_iceberg_json(spark_impl_name, iceberg_config, expected_error):
    with pytest.raises(ValueError, match=re.escape(expected_error)):
        render_spark_job(
            spark_impl_name=spark_impl_name,
            iceberg_config=iceberg_config,
            **_COMMON_KWARGS,
        )


_SCALA_KWARGS = dict(
    module_name="",
    class_name="com.example.Main",
    parameters={"date": "2024-01-01"},
    job_name="snapshot",
)


def test_render_glue_scala_emits_conf_in_default_args():
    """Glue Scala render must include Iceberg catalog conf in DefaultArguments['--conf']."""
    result = render_spark_job(
        spark_impl_name="GLUE_v5",
        iceberg_config=IcebergConfig(
            spark_config=json.dumps(_rest_catalog_config()),
            s3tables_spark_config=json.dumps(_s3tables_catalog_config()),
        ),
        **_SCALA_KWARGS,
    )
    default_args = result.submit_payload["create_job_kwargs"]["DefaultArguments"]
    assert "--conf" in default_args, "Glue Scala job must inject Iceberg conf via --conf"
    conf_str = default_args["--conf"]
    assert "spark.sql.catalog.iceberg_catalog=org.apache.iceberg.spark.SparkCatalog" in conf_str
    assert "spark.sql.catalog.s3tables_catalog" in conf_str
    # Excluded keys must not appear.
    assert "spark.jars.packages" not in conf_str
    assert "spark.driver.extraJavaOptions" not in conf_str
    assert "spark.executor.extraJavaOptions" not in conf_str


def test_render_glue_pyspark_emits_conf_in_default_args():
    """Glue PySpark render must inject Iceberg catalog conf via DefaultArguments['--conf'].

    Glue builds the SparkSession before user code runs, so catalogs must be registered at
    bootstrap (matching the Scala path) — otherwise legacy SparkSedonaJob.run() classes that
    don't accept a `spark` kwarg hit a catalog namespace error.
    """
    result = render_spark_job(
        spark_impl_name="GLUE_v5",
        iceberg_config=IcebergConfig(spark_config=json.dumps(_rest_catalog_config())),
        **_COMMON_KWARGS,
    )
    default_args = result.submit_payload["create_job_kwargs"]["DefaultArguments"]
    assert "--conf" in default_args, "PySpark Glue job must inject Iceberg conf via --conf"
    conf_str = default_args["--conf"]
    assert "spark.sql.catalog.iceberg_catalog=org.apache.iceberg.spark.SparkCatalog" in conf_str
    assert "spark.jars.packages" not in conf_str


def test_render_write_to_creates_files(tmp_path):
    result = render_spark_job(spark_impl_name="GLUE_v5", **_COMMON_KWARGS)
    written = result.write_to(str(tmp_path))

    assert set(written) >= {"operator_kwargs.json", "merged_spark_conf.json", "cli.sh"}
    for name, path in written.items():
        assert os.path.exists(path)
        if name.endswith(".json"):
            with open(path) as fh:
                json.load(fh)  # must be valid JSON
        if name == "cli.sh":
            with open(path) as fh:
                content = fh.read()
            assert content.startswith("#!/usr/bin/env bash")


def test_render_accepts_pre_resolved_package_info():
    overrides = {
        "py_files": "s3://my-bucket/wheels/my-pkg-1.0.0.whl",
        "script_location": "s3://my-bucket/scripts/runner.py",
        "scala_script_location": "s3://my-bucket/scripts/runner.scala",
        "s3_bucket": "my-bucket",
        "s3_prefix": "prefix",
        "native_packages": [],
    }
    result = render_spark_job(
        spark_impl_name="GLUE_v5",
        pre_resolved_package_info=overrides,
        **_COMMON_KWARGS,
    )
    assert result.submit_payload["script_location"] == "s3://my-bucket/scripts/runner.py"


def test_jsonify_handles_enums_and_nesting():
    obj = {
        "family": SparkFamily.GLUE,
        "impl": SparkImpl.GLUE_v5,
        "nested": [{"x": SparkFamily.WHEROBOTS}],
        "plain": "string",
    }
    out = _jsonify(obj)
    assert out["family"] == "GLUE"
    assert out["impl"] == "GLUE_v5"
    assert out["nested"][0]["x"] == "WHEROBOTS"
    assert out["plain"] == "string"
    # Result must round-trip through JSON.
    json.dumps(out)


_CA_ARCHIVE = (
    "https://d-111111111111.d.codeartifact.us-west-2.amazonaws.com/"
    "maven/repo/org/lp/2.0/lp-2.0.tar.gz#lp"
)
_STAGED_ARCHIVE = (
    "s3://assets/archives/codeartifact_cache/d-111111111111.d.codeartifact.us-west-2.amazonaws.com/"
    "maven/repo/org/lp/2.0/lp-2.0.tar.gz#lp"
)
_ARCHIVE_KWARGS = {
    **_COMMON_KWARGS,
    "artifact_store": ArtifactStoreConfig(s3_bucket="assets"),
    "package_registry": PackageRegistryConfig(
        domain_owner="111111111111",
        domain="d",
        repository="pypi",
        region="us-west-2",
        maven_repository="repo",
    ),
}


@pytest.mark.parametrize("spark_impl_name", ["GLUE_v5", "WHEROBOTS_v1_5_0"])
def test_render_appends_staged_archives_to_spark_archives(spark_impl_name):
    result = render_spark_job(
        spark_impl_name=spark_impl_name,
        spark_archive_paths=_CA_ARCHIVE,
        extra_spark_conf={"spark.archives": "s3://b/mine.tar.gz#mine"},
        **_ARCHIVE_KWARGS,
    )
    expected = f"s3://b/mine.tar.gz#mine,{_STAGED_ARCHIVE}"
    if spark_impl_name == "GLUE_v5":
        conf = result.submit_payload["create_job_kwargs"]["DefaultArguments"]["--conf"]
        assert f"spark.archives={expected}" in conf
    else:
        assert result.operator_kwargs["environment"]["sparkConfigs"]["spark.archives"] == expected


def test_render_rejects_archives_on_databricks():
    with pytest.raises(ValueError, match="not supported on Databricks"):
        render_spark_job(
            spark_impl_name="DATABRICKS_v15", spark_archive_paths=_CA_ARCHIVE, **_COMMON_KWARGS
        )


def test_render_rejects_archives_from_other_repositories():
    other = _CA_ARCHIVE.replace("maven/repo/", "maven/other/")
    with pytest.raises(ValueError, match="configured CodeArtifact Maven repository"):
        render_spark_job(spark_impl_name="GLUE_v5", spark_archive_paths=other, **_ARCHIVE_KWARGS)


def test_render_preserves_archives_when_pre_resolved_jar_info_omits_them():
    result = render_spark_job(
        spark_impl_name="WHEROBOTS_v1_5_0",
        spark_archive_paths=_CA_ARCHIVE,
        pre_resolved_jar_info={"jars_s3": ["s3://assets/custom.jar"]},
        **_ARCHIVE_KWARGS,
    )
    assert (
        result.operator_kwargs["environment"]["sparkConfigs"]["spark.archives"] == _STAGED_ARCHIVE
    )
