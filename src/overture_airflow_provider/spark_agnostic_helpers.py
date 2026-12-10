"""Shared helpers for Spark-agnostic operator/TaskGroup.

Common logic for downloading, caching, and managing Python packages and JAR
files from a private package registry (CodeArtifact) and Maven repositories.
"""

import datetime
import os
import shutil
import tempfile
import zipfile
from urllib.parse import unquote, urlparse

import boto3
import requests
from overture_core.cloud.aws.object import object_exists, upload_directory
from overture_core.pypi import PyPiDownloader, mask_url_credentials


def split_csv(value: str) -> list[str]:
    """Split a comma-separated string, dropping blanks."""
    return [part.strip() for part in (value or "").split(",") if part.strip()]


def _is_codeartifact_host(hostname: str | None, codeartifact_maven_repo: str = "") -> bool:
    """Return True if ``hostname`` is the configured CodeArtifact host."""
    if not hostname:
        return False
    repo_host = urlparse(codeartifact_maven_repo).hostname
    if repo_host:
        return hostname == repo_host
    return hostname.endswith(".amazonaws.com") and ".d.codeartifact." in hostname


def _split_auth(url: str, codeartifact_maven_repo: str = "") -> tuple[str, tuple[str, str] | None]:
    """Move credentials out of ``url`` and into a ``requests`` auth tuple.

    HTTPS URLs without credentials borrow the Maven repo's when they share
    its host and port.
    """
    parts = urlparse(url)
    if parts.username is not None:
        clean = parts._replace(netloc=parts.netloc.rpartition("@")[2]).geturl()
        return clean, (unquote(parts.username), unquote(parts.password or ""))
    source = urlparse(codeartifact_maven_repo)
    if (
        parts.scheme != "https"
        or source.username is None
        or source.hostname != parts.hostname
        or (source.port or 443) != (parts.port or 443)
    ):
        return url, None
    return url, (unquote(source.username), unquote(source.password or ""))


class SparkAgnosticHelper:
    """Shared logic for Spark-agnostic operations (package + JAR caching)."""

    def __init__(
        self,
        job_name: str,
        run_identifier: str,
        s3_bucket: str,
        s3_root: str = "spark-agnostic-operator",
        force_pip_packages: list[str] | None = None,
    ):
        """Initialize the helper.

        Args:
            job_name: Spark job name.
            run_identifier: Unique identifier for this run.
            s3_bucket: S3 bucket for storing assets.
            s3_root: Key prefix root for all assets written by this operator.
            force_pip_packages: Substrings of package names forced through pip
                on the cluster (instead of being uploaded as wheels).
        """
        self.job_name = job_name
        self.run_identifier = run_identifier
        self.s3_bucket = s3_bucket
        self.s3_root = s3_root
        self.s3_prefix = f"{self.s3_root}/{run_identifier}"
        self.force_pip_packages = list(force_pip_packages or [])
        self._s3_client = None

    @property
    def s3_client(self):
        """Lazily construct the S3 client so tests/imports don't need AWS creds."""
        if self._s3_client is None:
            self._s3_client = boto3.client("s3")
        return self._s3_client

    @s3_client.setter
    def s3_client(self, value):
        self._s3_client = value

    @staticmethod
    def generate_run_identifier(job_name: str) -> str:
        timestamp = datetime.datetime.now().strftime("%Y%m%d%H%M%S")
        return f"{job_name}/{timestamp}"

    @staticmethod
    def _has_native_dependencies(wheel_filename: str) -> bool:
        """Detect native deps via PEP 427 filename tagging.

        Pure-Python wheels always include ``-none-any`` in the platform tag
        (e.g. ``pkg-1.0-py3-none-any.whl``). Anything else is platform-specific.
        """
        if "-none-any.whl" in wheel_filename.lower():
            return False
        return True

    @staticmethod
    def _parse_wheel_filename(wheel_filename: str) -> tuple[str | None, str | None]:
        """Extract ``(package_name, version)`` from a PEP 427 wheel filename.

        Filename format: ``{dist}-{version}(-{build})?-{py}-{abi}-{platform}.whl``
        Returns ``(None, None)`` on parse failure.
        """
        name = wheel_filename[:-4] if wheel_filename.endswith(".whl") else wheel_filename
        parts = name.split("-")
        if len(parts) >= 2:
            # Wheel filenames use underscores; pip uses hyphens.
            package_name = parts[0].replace("_", "-")
            version = parts[1]
            return package_name, version
        return None, None

    def _force_pip_install(self, package: str) -> bool:
        for force_pkg in self.force_pip_packages:
            if force_pkg in package:
                return True
        return False

    def download_and_cache_python_packages(
        self,
        py_pi_client,
        packages: list[str],
        python_version: str,
        job_runner_wheel_prefix: str | None = None,
    ) -> tuple[str, str | None, str, list[str]]:
        """Download Python packages and cache them in S3.

        Native deps are detected from wheel filenames and excluded from S3
        uploads. Only **explicitly requested** packages (in ``packages``) are
        tracked and returned for install via ``--additional-python-modules``
        on Glue. Transitive native deps that exist in the target environment
        (e.g. numpy/shapely) are not included. Pure-Python wheels, including
        transitive ones, are additionally routed to ``--additional-python-modules``
        when their name matches ``force_pip_packages`` (e.g. boto3/botocore,
        whose data-file loaders can't read from inside a zipped wheel on
        ``sys.path``).

        Returns:
            Tuple of:
              - comma-separated S3 paths of cached pure-Python wheels,
              - job-runner wheel local path (or None),
              - temp folder path (caller cleans up),
              - list of package specs to install via pip (explicitly requested
                native packages, plus any pure-Python package matching
                ``force_pip_packages``, e.g. ``['numba==0.59.0']``).
        """
        # Force-install via pip for caller-configured complex packages.
        excluded_native_packages = [pkg for pkg in packages if self._force_pip_install(pkg)]
        for pkg in excluded_native_packages:
            print(f"Force install required for {pkg} -> will install via pip: {pkg}")
            packages.remove(pkg)

        # Build set of explicitly-requested package names (normalized).
        # Handles formats: "pkg==1.0.0", "pkg>=1.0", "pkg", "pkg[extras]".
        requested_package_names = set()
        for pkg in packages:
            name = (
                pkg.split("==")[0]
                .split(">=")[0]
                .split("<=")[0]
                .split("<")[0]
                .split(">")[0]
                .split("[")[0]
                .strip()
            )
            requested_package_names.add(name.lower().replace("_", "-"))

        # Download all packages into a temp folder.
        tmp_folder_pypi = tempfile.mkdtemp()
        py_pi_downloader = PyPiDownloader(py_pi_client, tmp_folder_pypi)
        py_pi_downloader.download_packages(packages, python_version=python_version)

        # Shared S3 cache location for Python wheels from the private registry.
        s3_pypi_cache_prefix = "python_wheels/codeartifact_cache"

        cached_wheels: list[str] = []
        wheels_to_upload: list[str] = []
        job_runner_whl: str | None = None

        for file in os.listdir(tmp_folder_pypi):
            if not file.endswith(".whl"):
                continue

            wheel_path = os.path.join(tmp_folder_pypi, file)

            if job_runner_wheel_prefix and file.startswith(job_runner_wheel_prefix):
                job_runner_whl = wheel_path

            pkg_name, version = self._parse_wheel_filename(file)

            if self._has_native_dependencies(file):
                if pkg_name:
                    if pkg_name.lower() in requested_package_names:
                        if pkg_name not in excluded_native_packages:
                            excluded_native_packages.append(f"{pkg_name}=={version}")
                            print(
                                f"Native package (explicitly requested): {file} -> "
                                f"will install via pip: {pkg_name}=={version}"
                            )
                    else:
                        print(f"Native package (transitive dep, skipping): {file}")
                else:
                    print(f"Native package (could not parse name): {file}")
                os.remove(wheel_path)
                continue

            # Pure-Python wheel, but still route it to --additional-python-modules
            # if it (or a transitive dep sharing this name, e.g. boto3 pulled in
            # by overture-core) matches a caller-configured force_pip_packages
            # substring. Some pure-Python packages (boto3/botocore) ship data
            # files their loaders can't read from inside a zipped wheel on
            # sys.path, so they need a real pip install, not --extra-py-files.
            if pkg_name and self._force_pip_install(pkg_name):
                pkg_spec = f"{pkg_name}=={version}" if version else pkg_name
                if pkg_spec not in excluded_native_packages:
                    excluded_native_packages.append(pkg_spec)
                    print(
                        f"Pure-Python package matches force_pip_packages: {file} -> "
                        f"will install via pip: {pkg_spec}"
                    )
                os.remove(wheel_path)
                continue

            cached_s3_key = f"{s3_pypi_cache_prefix}/{file}"
            cached_s3_path = f"s3://{self.s3_bucket}/{cached_s3_key}"

            if object_exists(self.s3_bucket, cached_s3_key, client=self.s3_client):
                print(f"Found cached Python wheel in S3: {cached_s3_path}")
                cached_wheels.append(cached_s3_path)
                # Keep the job runner wheel locally for script extraction.
                if not (job_runner_wheel_prefix and file.startswith(job_runner_wheel_prefix)):
                    os.remove(wheel_path)
            else:
                print(f"Python wheel not in cache, will upload: {file}")
                wheels_to_upload.append(file)

        uploaded_wheels: list[str] = []
        for wheel_file in wheels_to_upload:
            wheel_path = os.path.join(tmp_folder_pypi, wheel_file)
            s3_key = f"{s3_pypi_cache_prefix}/{wheel_file}"
            self.s3_client.upload_file(wheel_path, self.s3_bucket, s3_key)
            uri = f"s3://{self.s3_bucket}/{s3_key}"
            print(f"Uploaded Python wheel to shared cache: {uri}")
            uploaded_wheels.append(uri)

        py_files = ",".join(cached_wheels + uploaded_wheels)
        print(f"Using Python wheels from cache and uploads: {py_files}")

        if excluded_native_packages:
            print(f"Native packages to install via pip: {excluded_native_packages}")

        return py_files, job_runner_whl, tmp_folder_pypi, excluded_native_packages

    def extract_job_runner_scripts(
        self,
        job_runner_whl: str,
        script_names: list[str],
    ) -> dict[str, str]:
        """Extract job-runner scripts from a wheel and upload to S3."""
        if not job_runner_whl or not os.path.exists(job_runner_whl):
            print("No job runner wheel found for script extraction")
            return {}

        script_dir = tempfile.mkdtemp()
        script_locations: dict[str, str] = {}

        extracted_files: list[str] = []
        with zipfile.ZipFile(job_runner_whl, "r") as wheel:
            for file_info in wheel.filelist:
                for script_name in script_names:
                    if file_info.filename.endswith(script_name):
                        wheel.extract(file_info, script_dir)
                        extracted_files.append(file_info.filename)

        print(f"Extracted job runner files: {extracted_files}")

        if extracted_files:
            uploaded_scripts = upload_directory(script_dir, self.s3_bucket, prefix=self.s3_prefix)
            for uploaded_path in uploaded_scripts:
                for script_name in script_names:
                    if uploaded_path.endswith(script_name):
                        script_locations[script_name] = uploaded_path
                        print(f"Job runner uploaded to: {uploaded_path}")

        shutil.rmtree(script_dir)

        return script_locations

    def split_jar_paths(self, spark_jar_paths: list[str]) -> tuple[list[str], list[str]]:
        """Split JAR paths into S3 URIs and HTTPS URLs.

        Bare names resolve to ``s3://<bucket>/scala_jars/<name>``.
        """
        s3_paths: list[str] = []
        urls: list[str] = []
        for path in spark_jar_paths:
            path = path.strip()
            if path.startswith("https://"):
                urls.append(path)
            elif path.startswith("s3://"):
                s3_paths.append(path)
            elif path:
                s3_paths.append(f"s3://{self.s3_bucket}/scala_jars/{path}")
        return s3_paths, urls

    def download_and_cache_jars(
        self,
        jar_urls: list[str],
        pre_provisioned_jars: list[str] | None = None,
        codeartifact_maven_repo: str = "",
    ) -> str:
        """Stream JARs to S3 and return their S3 paths, comma-separated.

        CodeArtifact JARs are cached by file name and reused across runs.
        Other JARs go under this run's prefix. ``codeartifact_maven_repo`` is
        the URL from ``get_codeartifact_maven_repo``; its credentials are used
        for JARs on the same host.
        """
        jars: list[str] = []
        for jar_url in jar_urls:
            if not jar_url.strip():
                continue
            parts = urlparse(jar_url)
            filename = os.path.basename(parts.path)
            if _is_codeartifact_host(parts.hostname, codeartifact_maven_repo):
                key = f"scala_jars/codeartifact_cache/{filename}"
                if object_exists(self.s3_bucket, key, client=self.s3_client):
                    print(f"Found cached JAR in S3: s3://{self.s3_bucket}/{key}")
                    jars.append(f"s3://{self.s3_bucket}/{key}")
                    continue
            else:
                key = f"{self.s3_prefix}/jars/{filename}"
            jars.append(self._stream_to_s3(jar_url, key, codeartifact_maven_repo))
        return ",".join(jars + (pre_provisioned_jars or []))

    def download_and_cache_archives(
        self,
        archive_paths: list[str],
        codeartifact_maven_repo: str = "",
        *,
        upload: bool = True,
    ) -> list[str]:
        """Stage archives in S3 and return their URIs for ``spark.archives``.

        Archives must be S3 URIs or files in the configured CodeArtifact Maven
        repository. S3 URIs pass through unchanged. CodeArtifact archives are
        cached by repository path, which includes the version. SNAPSHOT
        versions are staged under this run's prefix instead. A ``#alias``
        suffix is kept, so Spark unpacks the archive under that name. With
        ``upload=False`` the URIs are computed without touching S3.
        """
        repo = urlparse(codeartifact_maven_repo)
        repo_path = repo.path.rstrip("/") + "/"
        uris: list[str] = []
        for entry in archive_paths:
            if any(c.isspace() or ord(c) < 32 for c in entry):
                raise ValueError("Archive entry must not contain whitespace or control characters")
            url, _, alias = entry.partition("#")
            decoded = unquote(alias)
            if alias and (
                decoded in (".", "..")
                or any(c in decoded for c in ("/", "\\", "#"))
                or any(c.isspace() or ord(c) < 32 for c in decoded)
            ):
                raise ValueError("Invalid archive alias")
            if url.startswith(("s3://", "s3a://")):
                uris.append(entry)
                continue
            parts = urlparse(url)
            path = unquote(parts.path)
            if not (
                parts.scheme == "https"
                and repo.hostname
                and parts.hostname == repo.hostname
                and (parts.port or 443) == (repo.port or 443)
                and path.startswith(repo_path)
                and "\\" not in path
                and not any(seg in (".", "..") for seg in path.split("/"))
            ):
                raise ValueError(
                    "Archives must be s3:// URIs or files in the configured "
                    "CodeArtifact Maven repository"
                )
            cacheable = "SNAPSHOT" not in path
            base = "archives/codeartifact_cache" if cacheable else f"{self.s3_prefix}/archives"
            key = f"{base}/{parts.hostname}{parts.path}"
            if upload and not (
                cacheable and object_exists(self.s3_bucket, key, client=self.s3_client)
            ):
                self._stream_to_s3(url, key, codeartifact_maven_repo)
            uri = f"s3://{self.s3_bucket}/{key}"
            uris.append(f"{uri}#{alias}" if alias else uri)
        return uris

    def _stream_to_s3(self, url: str, key: str, codeartifact_maven_repo: str = "") -> str:
        """Stream ``url`` into this bucket at ``key`` without writing to local disk.

        Credentials travel in the auth header rather than the URL, and query
        strings are omitted from logs and errors so tokens and presigned
        signatures stay out of task logs.
        """
        url, auth = _split_auth(url, codeartifact_maven_repo)
        safe_url = url.partition("?")[0]
        try:
            with requests.get(url, auth=auth, stream=True, timeout=300) as response:
                response.raise_for_status()
                response.raw.decode_content = True
                self.s3_client.upload_fileobj(response.raw, self.s3_bucket, key)
        except requests.HTTPError as exc:
            status = exc.response.status_code if exc.response is not None else "HTTP"
            reason = exc.response.reason if exc.response is not None else "error"
            raise requests.HTTPError(
                f"{status} {reason} for url: {safe_url}", response=exc.response
            ) from None
        except requests.RequestException:
            raise requests.RequestException(f"Download failed for url: {safe_url}") from None
        uri = f"s3://{self.s3_bucket}/{key}"
        print(f"Uploaded {safe_url} to {uri}")
        return uri

    def get_codeartifact_maven_repo(
        self,
        domain: str,
        domain_owner: str,
        region: str,
        repository_path: str,
        *,
        with_token: bool = True,
    ) -> str:
        """Return a CodeArtifact Maven repo URL with an embedded auth token.

        Returns an empty string when ``domain``, ``domain_owner``, or
        ``repository_path`` is empty (no Maven mirror configured). With
        ``with_token=False`` the URL has no credentials and AWS isn't called.
        """
        if not domain or not domain_owner or not repository_path:
            print("CodeArtifact Maven repository not configured; skipping")
            return ""

        host = f"{domain}-{domain_owner}.d.codeartifact.{region}.amazonaws.com"
        if not with_token:
            return f"https://{host}/{repository_path.lstrip('/')}"

        codeartifact_client = boto3.client("codeartifact", region_name=region)
        token_response = codeartifact_client.get_authorization_token(
            domain=domain, domainOwner=domain_owner
        )
        token = token_response["authorizationToken"]

        url = f"https://aws:{token}@{host}/{repository_path.lstrip('/')}"
        print(f"CodeArtifact Maven repository available: {mask_url_credentials(url)}")
        return url

    def maven_repo_from_setup_info(self, setup_info: dict, *, with_token: bool = True) -> str:
        """Call ``get_codeartifact_maven_repo`` with the registry fields in ``setup_info``."""
        return self.get_codeartifact_maven_repo(
            domain=setup_info.get("codeartifact_maven_domain") or setup_info["codeartifact_domain"],
            domain_owner=(
                setup_info.get("codeartifact_maven_domain_owner")
                or setup_info["codeartifact_domain_owner"]
            ),
            region=setup_info["codeartifact_region"],
            repository_path=setup_info["codeartifact_maven_repository_path"],
            with_token=with_token,
        )
