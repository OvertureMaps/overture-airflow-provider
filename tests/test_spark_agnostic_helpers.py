"""Tests for SparkAgnosticHelper."""

import io
import os
import tempfile
from unittest.mock import MagicMock, patch

import pytest
import requests
from botocore.exceptions import ClientError

from overture_airflow_provider.spark_agnostic_helpers import SparkAgnosticHelper


def _make_s3_mock(existing_keys: set = None):
    existing_keys = set(existing_keys or [])
    uploaded = []

    mock_s3 = MagicMock()

    def head_object(Bucket, Key):
        if Key in existing_keys:
            return {"ContentLength": 100}
        raise ClientError({"Error": {"Code": "404", "Message": "Not Found"}}, "HeadObject")

    def upload_file(local_path, bucket, key, **kwargs):
        uploaded.append((bucket, key))
        existing_keys.add(key)

    mock_s3.head_object.side_effect = head_object
    mock_s3.upload_file.side_effect = upload_file
    mock_s3.exceptions.ClientError = ClientError

    mock_s3._uploaded = uploaded
    mock_s3._existing_keys = existing_keys
    return mock_s3


def _make_helper(s3_mock, bucket="test-glue-assets", force_pip_packages=None):
    helper = SparkAgnosticHelper(
        job_name="test.Job",
        run_identifier="test.Job/20240101120000",
        s3_bucket=bucket,
        force_pip_packages=force_pip_packages,
    )
    helper.s3_client = s3_mock
    return helper


class TestParseWheelFilename:
    def test_native_linux_wheel(self):
        name, ver = SparkAgnosticHelper._parse_wheel_filename(
            "numba-0.59.0-cp311-cp311-manylinux_2_17_x86_64.whl"
        )
        assert name == "numba"
        assert ver == "0.59.0"

    def test_pure_python_wheel(self):
        name, ver = SparkAgnosticHelper._parse_wheel_filename("requests-2.31.0-py3-none-any.whl")
        assert name == "requests"
        assert ver == "2.31.0"

    def test_underscore_to_hyphen(self):
        name, ver = SparkAgnosticHelper._parse_wheel_filename(
            "overture_spark-1.0.0-py3-none-any.whl"
        )
        assert name == "overture-spark"
        assert ver == "1.0.0"

    @pytest.mark.parametrize("filename", ["invalid", ""])
    def test_bad_filename_returns_none(self, filename):
        assert SparkAgnosticHelper._parse_wheel_filename(filename) == (None, None)


class TestHasNativeDependencies:
    def test_pure_python_false(self):
        assert SparkAgnosticHelper._has_native_dependencies("pkg-1.0-py3-none-any.whl") is False

    def test_py2_py3_false(self):
        assert (
            SparkAgnosticHelper._has_native_dependencies("six-1.16.0-py2.py3-none-any.whl") is False
        )

    def test_manylinux_true(self):
        assert (
            SparkAgnosticHelper._has_native_dependencies(
                "numpy-1.24.0-cp311-cp311-manylinux_2_17_x86_64.whl"
            )
            is True
        )

    def test_macos_true(self):
        assert (
            SparkAgnosticHelper._has_native_dependencies(
                "numpy-1.24.0-cp311-cp311-macosx_11_0_arm64.whl"
            )
            is True
        )


class TestForcePipInstall:
    def _helper(self, force_pip_packages=None):
        h = SparkAgnosticHelper.__new__(SparkAgnosticHelper)
        h.force_pip_packages = list(force_pip_packages or [])
        return h

    def test_configured_substring_forced(self):
        h = self._helper(force_pip_packages=["sentence-transformers"])
        assert h._force_pip_install("sentence-transformers==2.2.0") is True

    def test_regular_package_not_forced(self):
        h = self._helper(force_pip_packages=["sentence-transformers"])
        assert h._force_pip_install("numba==0.59.0") is False

    def test_empty_list_never_forces(self):
        h = self._helper(force_pip_packages=[])
        assert h._force_pip_install("sentence-transformers==2.2.0") is False


class TestDownloadAndCachePythonPackages:
    def _run(
        self,
        wheel_files,
        requested_packages,
        existing_s3_keys=None,
        job_runner_wheel_prefix=None,
        force_pip_packages=None,
    ):
        s3_mock = _make_s3_mock(existing_s3_keys)
        helper = _make_helper(s3_mock, force_pip_packages=force_pip_packages)

        mock_client = MagicMock()

        tmp_dir = tempfile.mkdtemp()
        for fname in wheel_files:
            open(os.path.join(tmp_dir, fname), "wb").close()

        def fake_download(packages, python_version):
            pass

        with (
            patch(
                "overture_airflow_provider.spark_agnostic_helpers.PyPiDownloader"
            ) as MockDownloader,
            patch(
                "overture_airflow_provider.spark_agnostic_helpers.tempfile.mkdtemp",
                return_value=tmp_dir,
            ),
        ):
            MockDownloader.return_value.download_packages.side_effect = fake_download
            result = helper.download_and_cache_python_packages(
                py_pi_client=mock_client,
                packages=list(requested_packages),
                python_version="3.11",
                job_runner_wheel_prefix=job_runner_wheel_prefix,
            )

        result_with_meta = result + (s3_mock,)
        return result_with_meta

    def test_pure_python_wheel_uploaded_on_cache_miss(self):
        py_files, _, _, native, s3 = self._run(
            wheel_files=["requests-2.31.0-py3-none-any.whl"],
            requested_packages=["requests"],
        )
        assert len(s3._uploaded) == 1
        assert (
            "python_wheels/codeartifact_cache/requests-2.31.0-py3-none-any.whl"
            in s3._uploaded[0][1]
        )

    def test_pure_python_wheel_not_uploaded_on_cache_hit(self):
        py_files, _, _, native, s3 = self._run(
            wheel_files=["requests-2.31.0-py3-none-any.whl"],
            requested_packages=["requests"],
            existing_s3_keys={"python_wheels/codeartifact_cache/requests-2.31.0-py3-none-any.whl"},
        )
        assert len(s3._uploaded) == 0
        assert "requests-2.31.0-py3-none-any.whl" in py_files

    def test_cache_hit_path_in_py_files(self):
        py_files, _, _, native, s3 = self._run(
            wheel_files=["requests-2.31.0-py3-none-any.whl"],
            requested_packages=["requests"],
            existing_s3_keys={"python_wheels/codeartifact_cache/requests-2.31.0-py3-none-any.whl"},
        )
        assert (
            "s3://test-glue-assets/python_wheels/codeartifact_cache/requests-2.31.0-py3-none-any.whl"
            in py_files
        )

    def test_native_wheel_not_uploaded_to_s3(self):
        _, _, _, native, s3 = self._run(
            wheel_files=["numba-0.59.0-cp311-cp311-manylinux_2_17_x86_64.whl"],
            requested_packages=["numba"],
        )
        assert len(s3._uploaded) == 0

    def test_explicit_native_package_tracked(self):
        _, _, _, native, s3 = self._run(
            wheel_files=["numba-0.59.0-cp311-cp311-manylinux_2_17_x86_64.whl"],
            requested_packages=["numba"],
        )
        assert any("numba" in p for p in native)

    def test_transitive_native_dep_not_tracked(self):
        _, _, _, native, _ = self._run(
            wheel_files=[
                "numba-0.59.0-cp311-cp311-manylinux_2_17_x86_64.whl",
                "numpy-1.24.0-cp311-cp311-manylinux_2_17_x86_64.whl",
            ],
            requested_packages=["numba"],
        )
        assert any("numba" in p for p in native)
        assert not any("numpy" in p for p in native)

    def test_mixed_cache_hit_and_miss(self):
        _, _, _, native, s3 = self._run(
            wheel_files=[
                "requests-2.31.0-py3-none-any.whl",
                "six-1.16.0-py2.py3-none-any.whl",
            ],
            requested_packages=["requests", "six"],
            existing_s3_keys={"python_wheels/codeartifact_cache/requests-2.31.0-py3-none-any.whl"},
        )
        assert len(s3._uploaded) == 1
        assert "six-1.16.0-py2.py3-none-any.whl" in s3._uploaded[0][1]

    def test_overture_spark_wheel_tracked_when_requested(self):
        _, overture_spark_whl, _, _, _ = self._run(
            wheel_files=["overture_spark-1.0.0-py3-none-any.whl"],
            requested_packages=["overture-spark==1.0.0"],
            job_runner_wheel_prefix="overture_spark",
        )
        assert overture_spark_whl is not None
        assert "overture_spark" in overture_spark_whl

    def test_empty_packages_returns_empty(self):
        py_files, _, _, native, s3 = self._run(
            wheel_files=[],
            requested_packages=[],
        )
        assert py_files == ""
        assert native == []
        assert len(s3._uploaded) == 0

    def test_transitive_pure_python_dep_routed_to_pip_when_force_pip_matches(self):
        """Regression test for #96: boto3/botocore break when run directly out of
        a zipped wheel on sys.path (can't read their bundled data files), so a
        transitive pure-Python dep matching force_pip_packages must be routed to
        --additional-python-modules like an explicitly requested native package,
        not uploaded to the S3 wheel cache / --extra-py-files."""
        _, _, _, native, s3 = self._run(
            wheel_files=["boto3-1.35.0-py3-none-any.whl"],
            requested_packages=["overture-core"],
            force_pip_packages=["boto3"],
        )
        assert native == ["boto3==1.35.0"]
        assert len(s3._uploaded) == 0

    def test_transitive_pure_python_dep_not_forced_without_match(self):
        _, _, _, native, s3 = self._run(
            wheel_files=["boto3-1.35.0-py3-none-any.whl"],
            requested_packages=["overture-core"],
            force_pip_packages=[],
        )
        assert native == []
        assert len(s3._uploaded) == 1


_CA_HOST = "d-111111111111.d.codeartifact.us-west-2.amazonaws.com"
_CA_REPO = f"https://aws:TOKEN@{_CA_HOST}/maven/repo"
_RUN_PREFIX = "spark-agnostic-operator/test.Job/20240101120000"
_REQUESTS_GET = "overture_airflow_provider.spark_agnostic_helpers.requests.get"


def _stage_jars(jar_urls, existing_keys=None, pre_provisioned=None, repo=""):
    s3 = _make_s3_mock(existing_keys)
    with patch(_REQUESTS_GET) as get:
        result = _make_helper(s3).download_and_cache_jars(jar_urls, pre_provisioned, repo)
    return result, s3, get


def _uploaded_keys(s3):
    return [call.args[2] for call in s3.upload_fileobj.call_args_list]


class TestDownloadAndCacheJars:
    def test_codeartifact_jar_cached_on_hit(self):
        key = "scala_jars/codeartifact_cache/x-1.0.jar"
        result, _, get = _stage_jars([f"https://{_CA_HOST}/maven/repo/x-1.0.jar"], {key})
        get.assert_not_called()
        assert result == f"s3://test-glue-assets/{key}"

    def test_codeartifact_jar_uploaded_to_cache_on_miss(self):
        _, s3, _ = _stage_jars([f"https://{_CA_HOST}/maven/repo/x-1.0.jar"])
        assert _uploaded_keys(s3) == ["scala_jars/codeartifact_cache/x-1.0.jar"]

    def test_other_jar_uploaded_to_run_prefix(self):
        _, s3, _ = _stage_jars(["https://repo1.maven.org/maven2/x/sedona.jar"])
        assert _uploaded_keys(s3) == [f"{_RUN_PREFIX}/jars/sedona.jar"]

    def test_spoofed_codeartifact_path_not_cached_globally(self):
        _, s3, _ = _stage_jars(["https://attacker.example/codeartifact/sedona.jar"], repo=_CA_REPO)
        assert _uploaded_keys(s3) == [f"{_RUN_PREFIX}/jars/sedona.jar"]

    def test_blank_urls_skipped_and_pre_provisioned_appended(self):
        result, _, get = _stage_jars(["", "  "], pre_provisioned=["s3://b/a.jar", "s3://b/b.jar"])
        get.assert_not_called()
        assert result == "s3://b/a.jar,s3://b/b.jar"


class TestCodeArtifactCredentials:
    def test_repo_credentials_sent_as_auth_to_same_host(self):
        url = f"https://{_CA_HOST}/maven/repo/x-1.0.jar"
        _, _, get = _stage_jars([url], repo=_CA_REPO)
        get.assert_called_once_with(url, auth=("aws", "TOKEN"), stream=True, timeout=300)

    def test_credentials_not_sent_to_other_hosts(self):
        other = "https://e-222222222222.d.codeartifact.us-west-2.amazonaws.com/maven/r/x.jar"
        _, _, get = _stage_jars([other], repo=_CA_REPO)
        get.assert_called_once_with(other, auth=None, stream=True, timeout=300)

    @pytest.mark.parametrize(
        "url",
        [
            f"http://{_CA_HOST}/maven/repo/x.jar",
            f"https://{_CA_HOST}:8443/maven/repo/x.jar",
        ],
    )
    def test_credentials_not_sent_over_http_or_other_port(self, url):
        _, _, get = _stage_jars([url], repo=_CA_REPO)
        get.assert_called_once_with(url, auth=None, stream=True, timeout=300)

    def test_credentials_sent_to_explicit_default_port(self):
        url = f"https://{_CA_HOST}:443/maven/repo/x.jar"
        _, _, get = _stage_jars([url], repo=_CA_REPO)
        get.assert_called_once_with(url, auth=("aws", "TOKEN"), stream=True, timeout=300)

    def test_download_error_does_not_include_token(self):
        def not_found(url, **kwargs):
            response = requests.Response()
            response.status_code, response.reason, response.url = 404, "Not Found", url
            response.raw = io.BytesIO()
            return response

        helper = _make_helper(_make_s3_mock())
        with (
            patch(_REQUESTS_GET, side_effect=not_found),
            pytest.raises(requests.HTTPError) as exc,
        ):
            helper.download_and_cache_jars([f"https://aws:TOKEN@{_CA_HOST}/maven/repo/x.jar"])
        assert _CA_HOST in str(exc.value)
        assert "TOKEN" not in str(exc.value)

    def test_embedded_username_and_percent_encoded_credentials_stripped(self):
        _, _, get = _stage_jars([f"https://user%40org:p%40ss@{_CA_HOST}/maven/repo/x.jar"])
        get.assert_called_once_with(
            f"https://{_CA_HOST}/maven/repo/x.jar",
            auth=("user@org", "p@ss"),
            stream=True,
            timeout=300,
        )

    def test_username_only_credentials_stripped(self):
        _, _, get = _stage_jars([f"https://tokenonly@{_CA_HOST}/maven/repo/x.jar"])
        get.assert_called_once_with(
            f"https://{_CA_HOST}/maven/repo/x.jar",
            auth=("tokenonly", ""),
            stream=True,
            timeout=300,
        )

    def test_presigned_query_omitted_from_logs_and_errors(self, capsys):
        url = "https://files.example.com/model.tar.gz?X-Amz-Signature=SECRET_SIG"
        _, _, _ = _stage_jars([url])
        out = capsys.readouterr().out
        assert "SECRET_SIG" not in out
        assert "https://files.example.com/model.tar.gz" in out

        def forbidden(req_url, **kwargs):
            response = requests.Response()
            response.status_code, response.reason, response.url = 403, "Forbidden", req_url
            response.raw = io.BytesIO()
            return response

        helper = _make_helper(_make_s3_mock())
        with (
            patch(_REQUESTS_GET, side_effect=forbidden),
            pytest.raises(requests.HTTPError) as exc,
        ):
            helper.download_and_cache_jars([url])
        assert "SECRET_SIG" not in str(exc.value)

    def test_maven_repo_log_masks_token(self, capsys):
        client = MagicMock()
        client.get_authorization_token.return_value = {"authorizationToken": "TOKEN"}
        with patch(
            "overture_airflow_provider.spark_agnostic_helpers.boto3.client", return_value=client
        ):
            url = _make_helper(MagicMock()).get_codeartifact_maven_repo(
                "d", "111111111111", "us-west-2", "maven/repo"
            )
        assert url == _CA_REPO
        assert "TOKEN" not in capsys.readouterr().out


class TestDownloadAndCacheArchives:
    _URL = f"https://{_CA_HOST}/maven/repo/org/lp/2.0/lp-2.0.tar.gz"
    _KEY = f"archives/codeartifact_cache/{_CA_HOST}/maven/repo/org/lp/2.0/lp-2.0.tar.gz"

    def _stage(self, entries, existing_keys=None, **kwargs):
        s3 = _make_s3_mock(existing_keys)
        with patch(_REQUESTS_GET) as get:
            uris = _make_helper(s3).download_and_cache_archives(entries, _CA_REPO, **kwargs)
        return uris, s3, get

    def test_codeartifact_archive_streamed_to_versioned_key(self):
        uris, s3, get = self._stage([f"{self._URL}#lp"])
        get.assert_called_once_with(self._URL, auth=("aws", "TOKEN"), stream=True, timeout=300)
        assert _uploaded_keys(s3) == [self._KEY]
        assert uris == [f"s3://test-glue-assets/{self._KEY}#lp"]

    def test_cached_archive_not_downloaded(self):
        uris, _, get = self._stage([self._URL], {self._KEY})
        get.assert_not_called()
        assert uris == [f"s3://test-glue-assets/{self._KEY}"]

    def test_snapshot_archive_restaged_under_run_prefix(self):
        url = f"https://{_CA_HOST}/maven/repo/org/lp/2.0-SNAPSHOT/lp-2.0-SNAPSHOT.tar.gz"
        uris, s3, _ = self._stage([url])
        s3.head_object.assert_not_called()
        key = f"{_RUN_PREFIX}/archives/{_CA_HOST}/maven/repo/org/lp/2.0-SNAPSHOT/lp-2.0-SNAPSHOT.tar.gz"
        assert _uploaded_keys(s3) == [key]
        assert uris == [f"s3://test-glue-assets/{key}"]

    def test_archive_rejected_without_configured_repo(self):
        with pytest.raises(ValueError, match="configured CodeArtifact Maven repository"):
            _make_helper(_make_s3_mock()).download_and_cache_archives([self._URL])

    def test_s3_archive_passes_through(self):
        uris, _, get = self._stage(["s3a://b/lp.tar.gz#lp"])
        get.assert_not_called()
        assert uris == ["s3a://b/lp.tar.gz#lp"]

    def test_upload_false_does_not_touch_s3(self):
        uris, s3, get = self._stage([f"{self._URL}#lp"], upload=False)
        get.assert_not_called()
        s3.head_object.assert_not_called()
        assert uris == [f"s3://test-glue-assets/{self._KEY}#lp"]

    @pytest.mark.parametrize(
        "bad_entry",
        [
            f"http://{_CA_HOST}/maven/repo/lp.tar.gz",
            "http://169.254.169.254/latest/meta-data/",
            "https://files.example.com/maven/repo/lp.tar.gz",
            f"https://{_CA_HOST}:8443/maven/repo/lp.tar.gz",
            f"https://{_CA_HOST}/maven/other/lp.tar.gz",
            f"https://{_CA_HOST}/maven/repository/lp.tar.gz",
            f"https://{_CA_HOST}/maven/repo/../../scala_jars/x.jar",
            f"https://{_CA_HOST}/maven/repo/%2e%2e/other/lp.tar.gz",
            "s3://b/lp.tar.gz#lp --conf spark.driver.extraJavaOptions=-Dx",
            "s3://b/lp.tar.gz#../escape",
            "s3://b/lp.tar.gz#a/b",
            "s3://b/lp.tar.gz#%2e%2e%2fescape",
            "s3://b/lp.tar.gz#a%20b",
        ],
    )
    def test_invalid_archive_entries_rejected(self, bad_entry):
        with pytest.raises(ValueError) as exc:
            self._stage([f"{bad_entry}?X-Amz-Signature=SECRET"])
        assert "SECRET" not in str(exc.value)
