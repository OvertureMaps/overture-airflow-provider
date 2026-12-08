"""Tests for SparkImpl, SparkFamily, and SparkSedona."""

import pickle

import pytest

from overture_airflow_provider.spark import SparkFamily, SparkImpl, SparkSedona


class TestSparkImplFromStr:
    def test_known_values_round_trip(self):
        for name in SparkImpl.__members__:
            assert SparkImpl.from_str(name).name == name

    def test_glue_v4_is_legacy_override(self):
        assert "GLUE_v4" not in SparkImpl.__members__
        assert "GLUE_v4" not in [impl.name for impl in SparkImpl]

        with pytest.deprecated_call(match="GLUE_v4 is deprecated"):
            impl = SparkImpl.from_str("GLUE_v4")

        assert impl is SparkImpl.GLUE_v4
        assert impl.get_native_version() == "4.0"

    def test_glue_v4_round_trips_through_pickle(self):
        restored = pickle.loads(pickle.dumps(SparkImpl.GLUE_v4))

        assert restored is SparkImpl.GLUE_v4
        assert "GLUE_v4" not in SparkImpl.__members__

    def test_unknown_raises(self):
        with pytest.raises(ValueError, match="not a valid SparkImpl"):
            SparkImpl.from_str("GLUE_v99")

    def test_case_sensitive(self):
        with pytest.raises(ValueError):
            SparkImpl.from_str("glue_v5")


class TestSparkImplMetadata:
    def test_glue_v5_family(self):
        assert SparkImpl.GLUE_v5.get_family() == SparkFamily.GLUE

    def test_glue_v6_family(self):
        assert SparkImpl.GLUE_v6.get_family() == SparkFamily.GLUE

    def test_databricks_v15_family(self):
        assert SparkImpl.DATABRICKS_v15.get_family() == SparkFamily.DATABRICKS

    def test_wherobots_family(self):
        assert SparkImpl.WHEROBOTS_v1_5_0.get_family() == SparkFamily.WHEROBOTS

    @pytest.mark.parametrize(
        "impl, expected_spark",
        [
            (SparkImpl.GLUE_v4, "3.3.0"),
            (SparkImpl.GLUE_v5, "3.5.2"),
            (SparkImpl.GLUE_v6, "4.1.1"),
            (SparkImpl.DATABRICKS_v14, "3.5.0"),
            (SparkImpl.DATABRICKS_v15, "3.5.0"),
            (SparkImpl.WHEROBOTS_v1_5_0, "3.5.0"),
        ],
    )
    def test_spark_version(self, impl, expected_spark):
        assert impl.get_spark_version() == expected_spark

    @pytest.mark.parametrize(
        "impl, expected_python",
        [
            (SparkImpl.GLUE_v4, "3.10"),
            (SparkImpl.GLUE_v5, "3.11"),
            (SparkImpl.GLUE_v6, "3.13"),
            (SparkImpl.DATABRICKS_v15, "3.11.0"),
            (SparkImpl.WHEROBOTS_v1_5_0, "3.11"),
        ],
    )
    def test_python_version(self, impl, expected_python):
        assert impl.get_python_version() == expected_python

    def test_supported_impl_scala_versions(self):
        expected = {
            SparkImpl.GLUE_v6: "2.13",
            SparkImpl.DATABRICKS_v14: "2.12",
            SparkImpl.DATABRICKS_v15: "2.12",
            SparkImpl.GLUE_v5: "2.12",
            SparkImpl.SYNAPSE_v3_3_1: "2.12",
            SparkImpl.SYNAPSE_v3_4_1: "2.12",
            SparkImpl.WHEROBOTS_v1_5_0: "2.12",
        }

        assert {impl: impl.get_scala_version() for impl in SparkImpl} == expected


class TestSparkSedonaVersionForSedona:
    @pytest.mark.parametrize(
        "spark_v, sedona_v, expected",
        [
            ("3.3.0", "1.5.3", "3.0"),
            ("3.3.0", "1.6.1", "3.0"),
            ("3.3.0", "1.7.0", "3.3"),
            ("3.4.1", "1.6.1", "3.4"),
            ("3.4.1", "1.7.0", "3.4"),
            ("3.5.0", "1.7.0", "3.5"),
            ("3.5.2", "1.7.1", "3.5"),
            ("3.3.0", "1.7.2", "3.3"),
            ("3.4.1", "1.8.1", "3.4"),
            ("3.5.2", "1.8.1", "3.5"),
            ("3.5.2", "1.9.0", "3.5"),
            ("3.5.2", "1.9.1", "3.5"),
            ("4.1.1", "1.9.1", "4.1"),
        ],
    )
    def test_spark_version_for_sedona(self, spark_v, sedona_v, expected):
        result = SparkSedona.getSparkVersionForSedona(spark_v, sedona_v)
        assert result == expected

    @pytest.mark.parametrize("sedona_v", ["1.8.1", "1.9.0", "1.9.1"])
    def test_sedona_1_8_plus_drops_spark_3_3(self, sedona_v):
        with pytest.raises(RuntimeError, match="dropped Spark 3.3 support"):
            SparkSedona.getSparkVersionForSedona("3.3.0", sedona_v)

    def test_unsupported_spark_major_raises(self):
        with pytest.raises(RuntimeError, match="Spark 3 and 4 are supported"):
            SparkSedona.getSparkVersionForSedona("2.4.0", "1.7.0")

    @pytest.mark.parametrize("sedona_v", ["1.7.0", "1.8.1", "1.9.0"])
    def test_spark_4_requires_sedona_1_9_1(self, sedona_v):
        with pytest.raises(RuntimeError, match="Use Sedona 1.9.1 or newer"):
            SparkSedona.getSparkVersionForSedona("4.1.1", sedona_v)


class TestSparkSedonaGeotoolsVersion:
    @pytest.mark.parametrize(
        "sedona_v, expected_geotools",
        [
            ("1.5.3", "28.2"),
            ("1.6.1", "28.2"),
            ("1.7.0", "28.5"),
            ("1.7.1", "28.5"),
            ("1.7.2", "28.5"),
            ("1.8.1", "33.1"),
            ("1.9.0", "33.5"),
            ("1.9.1", "33.5"),
        ],
    )
    def test_known_versions(self, sedona_v, expected_geotools):
        assert SparkSedona.getGeotoolsWrapperVersion(sedona_v) == expected_geotools

    def test_unknown_version_raises(self):
        with pytest.raises(KeyError):
            SparkSedona.getGeotoolsWrapperVersion("9.9.9")


class TestSparkSedonaJarPackages:
    def test_package_count(self):
        pkgs = SparkSedona.getSedonaJarPackages("1.7.0", "3.5.2", "2.12")
        assert len(pkgs) == 2

    def test_sedona_jar_coordinate(self):
        pkgs = SparkSedona.getSedonaJarPackages("1.7.0", "3.5.2", "2.12")
        sedona_pkg = next(p for p in pkgs if "sedona" in p)
        assert "sedona-spark-shaded-3.5_2.12:1.7.0" in sedona_pkg

    def test_geotools_jar_coordinate(self):
        pkgs = SparkSedona.getSedonaJarPackages("1.7.0", "3.5.2", "2.12")
        geotools_pkg = next(p for p in pkgs if "geotools" in p)
        assert "geotools-wrapper" in geotools_pkg
        assert "1.7.0-28.5" in geotools_pkg

    def test_old_sedona_uses_compressed_spark_version(self):
        pkgs = SparkSedona.getSedonaJarPackages("1.6.1", "3.3.0", "2.12")
        sedona_pkg = next(p for p in pkgs if "sedona" in p)
        assert "3.0_2.12" in sedona_pkg

    def test_spark4_uses_matching_scala_coordinate(self):
        pkgs = SparkSedona.getSedonaJarPackages("1.9.1", "4.1.1", "2.13")
        assert "sedona-spark-shaded-4.1_2.13:1.9.1" in pkgs[0]
