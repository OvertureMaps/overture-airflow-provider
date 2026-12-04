"""ECS Fargate task group that runs an AI agent on the ``runner-agent`` image.

``runner-agent`` is a runtime with no agent code: when it starts it installs
the Python packages named in ``PYTHON_PACKAGES`` from a CodeArtifact PyPI
index and runs ``AGENT_MODULE`` with ``python -m``. The DAG pins the image at
an exact ``major.minor.patch`` version and the agent code at exact ``==``
pins, so upgrading either is a reviewed change.

What this module adds on top of ``overture_serverless``'s generic
``fargate_task_group``:

- the ``runner-agent`` image reference and its ``image`` DAG param override
- the container environment the image reads (`agent_environment`)
- a run operator that mints a CodeArtifact ``PIP_INDEX_URL`` on the worker
  (masked in logs, never stored) and trusts the agent's exit code over an
  OOM kill of one of its child processes

Everything deployment-specific is passed in by the caller: the ECS cluster,
network configuration, task builder, image registry, CodeArtifact
coordinates and GitHub App settings.
"""

from __future__ import annotations

import datetime
import json
import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any, Literal

from airflow.providers.amazon.aws.operators.ecs import EcsRunTaskOperator
from airflow.sdk import Param

from overture_airflow_provider._airflow_compat import AirflowException
from overture_airflow_provider.config import PackageRegistryConfig

_SEMVER = re.compile(r"(0|[1-9][0-9]*)(\.(0|[1-9][0-9]*)){2}", re.ASCII)

# How the container obtains its repo checkout. ``clone``: fresh shallow clone
# authenticated with a GitHub App (the task role must read the PEM). ``none``:
# no checkout and no GitHub credentials, for agents that read untrusted text
# (task logs) with shell access, so a prompt injection has no secret to
# exfiltrate.
RepoContext = Literal["clone", "none"]

# ECS sets a container's ``reason`` to this when the kernel OOM-kills *any*
# process in it — including an ad-hoc query subprocess the agent recovers
# from — even if the container itself then exits 0.
OOM_REASON_PREFIX = "OutOfMemoryError"


def exited_cleanly_after_child_oom(response: dict) -> bool:
    """True when an ECS ``describe_tasks`` response shows every container
    exited 0 on its own and the only error reported is an OOM kill.

    The agent entrypoint exits 0 only after its required outputs are written
    and uploaded; an OOM kill of the entrypoint itself exits non-zero. So exit
    0 alongside an OOM reason means a child process was killed and the agent
    still finished.
    """
    tasks = response.get("tasks") or []
    if response.get("failures") or not tasks:
        return False
    saw_oom = False
    for task in tasks:
        if task.get("stopCode") != "EssentialContainerExited":
            return False
        for container in task.get("containers", []):
            if container.get("lastStatus") != "STOPPED" or container.get("exitCode") != 0:
                return False
            reason = container.get("reason", "")
            if reason.startswith(OOM_REASON_PREFIX):
                saw_oom = True
            elif "error" in reason.lower():
                return False
    return saw_oom


class AgentRunTaskOperator(EcsRunTaskOperator):
    """`EcsRunTaskOperator` that trusts the agent's exit code over a child OOM.

    The provider fails the task on any container ``reason`` containing
    "error", even with exit code 0, so a recovered OOM kill of one of the
    agent's query subprocesses discarded an otherwise complete run. Any
    other failure still raises; downstream tasks validate the outputs.
    """

    def _check_success_task(self) -> None:
        try:
            super()._check_success_task()
        except AirflowException:
            response = self.client.describe_tasks(cluster=self.cluster, tasks=[self.arn])
            if not exited_cleanly_after_child_oom(response):
                raise
            self.log.warning(
                "Agent container exited 0 but ECS reports an OOM kill inside it "
                "(a child process the agent recovered from); treating the run as "
                "successful."
            )


def _validate_image_version(version: str) -> None:
    if not _SEMVER.fullmatch(version):
        raise ValueError(
            f"runner-agent image_version must be an exact major.minor.patch, got {version!r}"
        )


@dataclass(frozen=True)
class AgentPackage:
    """Agent code for the ``runner-agent`` image, which installs it at start.

    Attributes:
        image_version: Exact ``runner-agent`` version (``major.minor.patch``).
            A DAG holds it as a constant, so upgrading is a reviewed change.
        module: Dotted module the image runs with ``python -m``.
        python_packages: Space-separated requirements, each an exact ``==``
            pin. Templated, so a version can come from an Airflow Variable.
    """

    image_version: str
    module: str
    python_packages: str

    def __post_init__(self) -> None:
        _validate_image_version(self.image_version)


@dataclass(frozen=True)
class GitHubAppConfig:
    """GitHub App the container uses to clone repo context.

    The container mints a short-lived installation token from the app's PEM
    key. None of these values is secret: the PEM stays in Secrets Manager and
    the task role reads it.

    Attributes:
        app_id: GitHub App ID.
        installation_id: The app's installation on the organization.
        pem_secret_id: Secrets Manager name or ARN of the app's PEM key.
            Templated, so it can come from an Airflow Variable.
    """

    app_id: str
    installation_id: str
    pem_secret_id: str


class PackageAgentRunTaskOperator(AgentRunTaskOperator):
    """`AgentRunTaskOperator` for the ``runner-agent`` image.

    The image installs its agent package from CodeArtifact when it starts, so
    this mints ``PIP_INDEX_URL`` on the worker, masked in logs and never
    stored in XCom, the metadata DB or a templated field. The URL comes from
    ``overture_core``'s `CodeArtifactPyPiClient`.

    Args:
        package_registry: CodeArtifact PyPI repository to install from.
        target_container_name: Container in ``containerOverrides`` that
            receives ``PIP_INDEX_URL``.
    """

    def __init__(
        self,
        *,
        package_registry: PackageRegistryConfig,
        target_container_name: str,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self._package_registry = package_registry
        self._target_container_name = target_container_name

    def _inject_pip_index_url(self) -> None:
        from airflow.sdk.log import mask_secret
        from overture_core.cloud.aws.codeartifact import CodeArtifactPyPiClient

        registry = self._package_registry
        client = CodeArtifactPyPiClient(
            domain_owner=registry.domain_owner,
            repository=registry.repository,
            domain=registry.domain,
            region_name=registry.region,
        )
        mask_secret(client.get_auth_token())
        pip_index_url = client.get_url()
        mask_secret(pip_index_url)

        containers = self.overrides.get("containerOverrides", [])
        target = next(
            (c for c in containers if c.get("name") == self._target_container_name),
            None,
        )
        if target is None:
            raise ValueError(
                f"target_container_name={self._target_container_name!r} not found "
                "in containerOverrides; cannot inject PIP_INDEX_URL"
            )
        environment = target.setdefault("environment", [])
        # A native-typed template can render a value as a non-string.
        for entry in environment:
            if not isinstance(entry.get("value"), str):
                entry["value"] = json.dumps(entry["value"])
        # A retry re-runs _start_task() on this operator instance; drop the
        # URL injected on the prior attempt so the container sees one entry.
        environment[:] = [e for e in environment if e.get("name") != "PIP_INDEX_URL"]
        environment.append({"name": "PIP_INDEX_URL", "value": pip_index_url})

    def _start_task(self):
        # Only a fresh launch needs a token: when ``reattach`` finds a running
        # task, ``_start_task`` is skipped, so a CodeArtifact outage cannot
        # block reconnecting to it.
        self._inject_pip_index_url()
        result = super()._start_task()
        if self.arn:
            # arn:aws:ecs:<region>:<account>:task/<cluster>/<task-id>
            region = self.arn.split(":")[3]
            task_id = self.arn.rsplit("/", 1)[-1]
            self.log.info(
                "Job console: https://%s.console.aws.amazon.com/ecs/v2/clusters/%s/tasks/%s?region=%s",
                region,
                self.cluster,
                task_id,
                region,
            )
        return result


def agent_image_param() -> Param:
    """``image`` DAG param; empty means the image the DAG runs by default.

    Nullable so the trigger form accepts it blank (Airflow 3 rejects an empty
    value for a plain ``string`` param). The default is resolved at run time
    by `runner_agent_image_template()` rather than here, so no Variable is
    read on every DAG parse.
    """
    return Param(
        default=None,
        type=["null", "string"],
        title="Agent image URI",
        description="Container image URI for the agent ECS task; leave empty to use "
        "the image this DAG runs by default. Override to test another build "
        "(e.g. '<account>.dkr.ecr.<region>.amazonaws.com/<repository>:<tag>').",
    )


def runner_agent_image_template(
    version: str,
    registry: str | Mapping[str, str],
    repository: str,
    registry_variable: str | None = None,
) -> str:
    """Jinja for a ``runner-agent`` image: the ``image`` param, or the exact
    ``version`` in the caller's ECR repository.

    Args:
        version: Exact ``major.minor.patch`` image version.
        registry: ECR registry host (``<account>.dkr.ecr.<region>.amazonaws.com``),
            or a mapping from the value of ``registry_variable`` to the
            registry of that environment.
        repository: ECR repository holding the ``runner-agent`` image.
        registry_variable: Airflow Variable whose value selects the entry of
            ``registry``. Required with a mapping, rejected without one.

    Raises:
        ValueError: If ``version`` is not an exact ``major.minor.patch``, or
            ``registry`` and ``registry_variable`` do not go together.
    """
    _validate_image_version(version)
    # ``trim``: a URI pasted into the trigger form often carries whitespace,
    # which ECS rejects ("Container.image contains invalid characters").
    override = "((params.get('image') or '') | trim)"

    def image(host: str) -> str:
        return f"{host}/{repository}:{version}"

    if isinstance(registry, str):
        if registry_variable:
            raise ValueError("registry_variable needs a registry mapping")
        return f"{{{{ {override} or {json.dumps(image(registry))} }}}}"
    if not registry_variable:
        raise ValueError("a registry mapping needs registry_variable")
    images = {key: image(host) for key, host in registry.items()}
    lookup = f"var.value.get({json.dumps(registry_variable)})"
    return f"{{{{ {override} or {json.dumps(images)}[{lookup}] }}}}"


def agent_environment(
    bedrock_profile_var: str,
    package: AgentPackage,
    repo_context: RepoContext = "clone",
    github_app: GitHubAppConfig | None = None,
) -> dict[str, str]:
    """Container environment for `agent_runner_task_group` (templated values).

    Raises:
        ValueError: If ``repo_context`` is unknown, or is ``clone`` without
            ``github_app``.
    """
    if repo_context not in ("clone", "none"):
        raise ValueError(f"unknown repo_context {repo_context!r}")
    environment = {
        "MODEL": f"{{{{ var.value.get({json.dumps(bedrock_profile_var)}, '') }}}}",
        "REPO_CONTEXT": repo_context,
        "AGENT_MODULE": package.module,
        "PYTHON_PACKAGES": package.python_packages,
    }
    if repo_context == "clone":
        if github_app is None:
            raise ValueError("repo_context 'clone' needs github_app")
        # The image reads the secret under this name; boto3 SecretId accepts
        # a name as well as an ARN.
        environment["GITHUB_APP_PEM_SECRET_ARN"] = github_app.pem_secret_id
        environment["GITHUB_APP_ID"] = github_app.app_id
        environment["GITHUB_APP_INSTALLATION_ID"] = github_app.installation_id
    return environment


def agent_runner_task_group(
    group_id: str,
    *,
    agent: str,
    command: Any,
    task_role_arn: Any,
    bedrock_profile_var: str,
    timeout: datetime.timedelta,
    package: AgentPackage,
    package_registry: PackageRegistryConfig,
    network_config: dict[str, Any],
    ecs_task_builder_factory: Callable[..., Any],
    ecs_cluster: str,
    image_registry: str | Mapping[str, str],
    image_repository: str,
    image_registry_variable: str | None = None,
    image_uri: str | None = None,
    repo_context: RepoContext = "clone",
    github_app: GitHubAppConfig | None = None,
    region: str | None = None,
    cpu: str = "4096",
    memory: str = "30720",
    ephemeral_storage_gib: int = 100,
):
    """Run one agent as a register → run → teardown task group on ``runner-agent``.

    Args:
        group_id: Airflow task group id.
        agent: Name of the per-DAG ECS resources: the task definition family
            and container are ``<agent>``, the log group ``/ecs/<agent>``.
        command: The agent subcommand and its arguments. Usually an XCom
            built at runtime, so it is injected into the run operator rather
            than passed through the group's parse-time ``command`` parameter.
        task_role_arn: Task role ARN (an XCom or a string).
        bedrock_profile_var: Airflow Variable holding the model (Bedrock
            inference profile ARN) the task role may invoke, passed as
            ``MODEL``. Empty or unset means the agent's default model.
        timeout: Execution timeout of the ECS run task.
        package: Agent code and the exact image version to run it on.
        package_registry: CodeArtifact PyPI repository the container installs
            ``package`` from.
        network_config: ECS ``networkConfiguration`` for the run.
        ecs_task_builder_factory: The deployment's ECS task-definition
            builder, as ``overture_serverless.backends.fargate.fargate_task_group``
            expects.
        ecs_cluster: ECS cluster name.
        image_registry: ECR registry host, or a mapping selected by
            ``image_registry_variable``. See `runner_agent_image_template`.
        image_repository: ECR repository holding the ``runner-agent`` image.
        image_registry_variable: Airflow Variable selecting the registry.
        image_uri: Container image; defaults to the ``image`` DAG param from
            `agent_image_param()`, or when that is empty the ``runner-agent``
            image at ``package.image_version``.
        repo_context: See `RepoContext`. With ``none`` no GitHub App
            configuration reaches the container and its task role needs no
            Secrets Manager access.
        github_app: GitHub App settings; required for ``repo_context="clone"``.
        region: AWS region for ECS and logs; defaults to the caller's region.
        cpu, memory, ephemeral_storage_gib: Fargate sizing.
    """
    from overture_core.cloud.aws.core import get_region
    from overture_serverless.backends.fargate import fargate_task_group

    def _run_operator(**kwargs) -> EcsRunTaskOperator:
        kwargs["overrides"]["containerOverrides"][0]["command"] = command
        # The operator needs the ``prefix/container`` stream prefix to tail
        # awslogs; the container definition itself uses the bare prefix.
        kwargs["awslogs_stream_prefix"] = f"ecs/{agent}"
        # Long-running agent: reattach so a transient polling error does not
        # orphan the running ECS task. Older overture-serverless releases do
        # not pass it.
        kwargs.setdefault("reattach", True)
        return PackageAgentRunTaskOperator(
            **kwargs,
            package_registry=package_registry,
            target_container_name=agent,
            execution_timeout=timeout,
        )

    return fargate_task_group(
        group_id=group_id,
        family=agent,
        image_uri=image_uri
        or runner_agent_image_template(
            package.image_version, image_registry, image_repository, image_registry_variable
        ),
        task_role_arn=task_role_arn,
        network_config=network_config,
        ecs_task_builder_factory=ecs_task_builder_factory,
        environment=agent_environment(bedrock_profile_var, package, repo_context, github_app),
        cpu=cpu,
        memory=memory,
        ephemeral_storage_gib=ephemeral_storage_gib,
        region=region or get_region(),
        ecs_cluster=ecs_cluster,
        log_group=f"/ecs/{agent}",
        container_name=agent,
        awslogs_stream_prefix="ecs",
        run_operator_factory=_run_operator,
    )
