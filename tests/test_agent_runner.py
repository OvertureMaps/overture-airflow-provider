"""Tests for the ``runner-agent`` task group: image, environment, run operators."""

import datetime
from unittest.mock import MagicMock, patch

import jinja2
import pytest

from overture_airflow_provider._airflow_compat import AirflowException
from overture_airflow_provider.agent_runner import (
    AgentPackage,
    AgentRunTaskOperator,
    GitHubAppConfig,
    PackageAgentRunTaskOperator,
    agent_environment,
    agent_image_param,
    agent_runner_task_group,
    exited_cleanly_after_child_oom,
    runner_agent_image_template,
)
from overture_airflow_provider.config import PackageRegistryConfig

MODULE = "overture_airflow_provider.agent_runner"
REGISTRY = "111.dkr.ecr.us-west-2.amazonaws.com"
REPOSITORY = "my-runner-image"
PACKAGE = AgentPackage(
    image_version="1.2.3",
    module="overture_agents.runner",
    python_packages="overture_agents=={{ var.value.agents_version }}",
)
GITHUB_APP = GitHubAppConfig(app_id="42", installation_id="7", pem_secret_id="/secrets/app-pem")
PACKAGE_REGISTRY = PackageRegistryConfig(
    domain_owner="999", domain="dom", repository="repo", region="us-west-2"
)


def _describe(exit_code=0, reason="", stop_code="EssentialContainerExited", failures=()):
    return {
        "failures": list(failures),
        "tasks": [
            {
                "stopCode": stop_code,
                "stoppedReason": "Essential container in task exited",
                "containers": [
                    {
                        "name": "bundle-diff-agent",
                        "lastStatus": "STOPPED",
                        "exitCode": exit_code,
                        "reason": reason,
                    }
                ],
            }
        ],
    }


OOM = "OutOfMemoryError: container killed due to memory usage"


def _task_group(**overrides):
    kwargs = {
        "group_id": "g",
        "agent": "agent",
        "command": ["run"],
        "task_role_arn": "arn",
        "bedrock_profile_var": "v",
        "timeout": datetime.timedelta(hours=1),
        "package": PACKAGE,
        "package_registry": PACKAGE_REGISTRY,
        "network_config": {"awsvpcConfiguration": {}},
        "ecs_task_builder_factory": MagicMock(),
        "ecs_cluster": "cluster",
        "region": "us-west-2",
        "image_registry": REGISTRY,
        "image_repository": REPOSITORY,
        "github_app": GITHUB_APP,
        **overrides,
    }
    with patch("overture_serverless.backends.fargate.fargate_task_group") as group:
        agent_runner_task_group(**kwargs)
    return group.call_args.kwargs


class TestExitedCleanlyAfterChildOom:
    def test_exit_zero_with_oom_reason(self):
        assert exited_cleanly_after_child_oom(_describe(exit_code=0, reason=OOM))

    def test_entrypoint_oom_killed(self):
        assert not exited_cleanly_after_child_oom(_describe(exit_code=137, reason=OOM))

    def test_missing_exit_code(self):
        response = _describe(reason=OOM)
        del response["tasks"][0]["containers"][0]["exitCode"]
        assert not exited_cleanly_after_child_oom(response)

    def test_other_error_reason(self):
        assert not exited_cleanly_after_child_oom(
            _describe(reason="CannotPullContainerError: pull access denied")
        )

    def test_no_oom_to_excuse(self):
        assert not exited_cleanly_after_child_oom(_describe(reason=""))

    def test_not_stopped_by_container_exit(self):
        assert not exited_cleanly_after_child_oom(
            _describe(reason=OOM, stop_code="TaskFailedToStart")
        )

    def test_api_failures(self):
        assert not exited_cleanly_after_child_oom(
            _describe(reason=OOM, failures=[{"reason": "MISSING"}])
        )


class TestAgentRunTaskOperator:
    @staticmethod
    def _operator(response: dict) -> AgentRunTaskOperator:
        op = AgentRunTaskOperator(
            task_id="execute_job",
            task_definition="bundle-diff-agent",
            cluster="c",
            overrides={},
        )
        op.client = MagicMock()
        op.client.describe_tasks.return_value = response
        op.arn = "arn:aws:ecs:us-west-2:123:task/c/abc"
        return op

    def test_child_oom_with_exit_zero_succeeds(self):
        self._operator(_describe(exit_code=0, reason=OOM))._check_success_task()

    def test_entrypoint_oom_still_fails(self):
        with pytest.raises(AirflowException):
            self._operator(_describe(exit_code=137, reason=OOM))._check_success_task()

    def test_other_error_reason_still_fails(self):
        with pytest.raises(AirflowException):
            self._operator(
                _describe(reason="CannotPullContainerError: pull access denied")
            )._check_success_task()


class TestPipIndexUrl:
    """The CodeArtifact index URL is minted on the worker, masked, never stored."""

    @staticmethod
    def _operator(environment=None) -> PackageAgentRunTaskOperator:
        container = {"name": "agent"}
        if environment is not None:
            container["environment"] = environment
        return PackageAgentRunTaskOperator(
            task_id="execute_job",
            task_definition="td",
            cluster="c",
            overrides={"containerOverrides": [container]},
            package_registry=PACKAGE_REGISTRY,
            target_container_name="agent",
        )

    @staticmethod
    def _client():
        client = MagicMock()
        client.get_auth_token.return_value = "tok"
        client.get_url.return_value = "https://aws:tok@host/pypi/repo/simple/"
        return client

    def test_injects_the_masked_url_into_the_agent_container(self):
        op = self._operator([{"name": "MODEL", "value": "m"}])
        client = self._client()

        with (
            patch(
                "overture_core.cloud.aws.codeartifact.CodeArtifactPyPiClient",
                return_value=client,
            ) as client_class,
            patch("airflow.sdk.log.mask_secret") as mask,
        ):
            op._inject_pip_index_url()

        client_class.assert_called_once_with(
            domain_owner="999", repository="repo", domain="dom", region_name="us-west-2"
        )
        mask.assert_any_call("tok")
        mask.assert_any_call("https://aws:tok@host/pypi/repo/simple/")
        env = op.overrides["containerOverrides"][0]["environment"]
        assert env == [
            {"name": "MODEL", "value": "m"},
            {"name": "PIP_INDEX_URL", "value": "https://aws:tok@host/pypi/repo/simple/"},
        ]

    def test_a_retry_replaces_the_prior_url(self):
        op = self._operator([{"name": "PIP_INDEX_URL", "value": "stale"}])

        with (
            patch(
                "overture_core.cloud.aws.codeartifact.CodeArtifactPyPiClient",
                return_value=self._client(),
            ),
            patch("airflow.sdk.log.mask_secret"),
        ):
            op._inject_pip_index_url()

        env = op.overrides["containerOverrides"][0]["environment"]
        assert [e["name"] for e in env] == ["PIP_INDEX_URL"]
        assert "stale" not in env[0]["value"]

    def test_unknown_target_container_is_an_error(self):
        op = self._operator()
        op._target_container_name = "other"

        with (
            patch(
                "overture_core.cloud.aws.codeartifact.CodeArtifactPyPiClient",
                return_value=self._client(),
            ),
            patch("airflow.sdk.log.mask_secret"),
            pytest.raises(ValueError, match="not found"),
        ):
            op._inject_pip_index_url()

    def test_url_is_minted_only_for_a_fresh_launch(self):
        op = self._operator()
        with (
            patch.object(op, "_inject_pip_index_url") as inject,
            patch(
                "airflow.providers.amazon.aws.operators.ecs.EcsRunTaskOperator._start_task"
            ) as start,
        ):
            op._start_task()

        inject.assert_called_once()
        start.assert_called_once()


class TestAgentEnvironment:
    def test_clone_passes_package_model_and_github_app(self):
        env = agent_environment("bedrock_profile_x", PACKAGE, github_app=GITHUB_APP)

        assert env == {
            "MODEL": "{{ var.value.get(\"bedrock_profile_x\", '') }}",
            "REPO_CONTEXT": "clone",
            "AGENT_MODULE": PACKAGE.module,
            "PYTHON_PACKAGES": PACKAGE.python_packages,
            "GITHUB_APP_ID": "42",
            "GITHUB_APP_INSTALLATION_ID": "7",
            "GITHUB_APP_PEM_SECRET_ARN": "/secrets/app-pem",
        }

    def test_none_passes_no_credentials(self):
        env = agent_environment("x", PACKAGE, repo_context="none")

        assert env["REPO_CONTEXT"] == "none"
        assert not [name for name in env if name.startswith("GITHUB_APP")]

    def test_clone_needs_the_github_app(self):
        with pytest.raises(ValueError, match="needs github_app"):
            agent_environment("x", PACKAGE)

    @pytest.mark.parametrize("repo_context", ["anonymous", "embedded"])
    def test_unknown_repo_context_rejected(self, repo_context):
        with pytest.raises(ValueError, match="unknown repo_context"):
            agent_environment("x", PACKAGE, repo_context=repo_context)


class TestPythonPackages:
    @pytest.mark.parametrize(
        "spec",
        [
            "my-agent>=1",
            "my-agent==1.*",
            "my-agent~=1.2",
            "my-agent",
            "my-agent==1.0 other>=2",
            "",
        ],
    )
    def test_only_exact_pins_are_accepted(self, spec):
        with pytest.raises(ValueError, match="exact pins"):
            AgentPackage(image_version="1.2.3", module="m", python_packages=spec)

    @pytest.mark.parametrize(
        "spec",
        [
            "my-agent==1.2.3",
            "my-agent[extra]==1.2.3 other_pkg==2.0.0",
            "overture_agents=={{ var.value.agents_version }}",
        ],
    )
    def test_exact_pins_and_templated_versions_are_accepted(self, spec):
        AgentPackage(image_version="1.2.3", module="m", python_packages=spec)


class TestImageVersion:
    @pytest.mark.parametrize(
        "version", ["latest-dev", "stable-prod", "1.0", "1.0.0-rc.1", "v1.0.0", ""]
    )
    def test_only_exact_image_versions_are_accepted(self, version):
        with pytest.raises(ValueError, match="major.minor.patch"):
            AgentPackage(image_version=version, module="m", python_packages="p==1")
        with pytest.raises(ValueError, match="major.minor.patch"):
            runner_agent_image_template(version, REGISTRY, REPOSITORY)


class TestRunnerAgentImage:
    """The image default is resolved at run time, so parsing the DAG reads no
    Airflow Variable (AIR003)."""

    @staticmethod
    def _render(template: str, image=None, **variables) -> str:
        return jinja2.Template(template).render(params={"image": image}, var={"value": variables})

    def test_default_is_the_pinned_version_in_the_callers_repository(self):
        template = runner_agent_image_template("1.2.3", REGISTRY, REPOSITORY)

        assert self._render(template) == f"{REGISTRY}/{REPOSITORY}:1.2.3"
        assert self._render(template, image="") == f"{REGISTRY}/{REPOSITORY}:1.2.3"

    def test_registry_mapping_is_selected_by_a_variable(self):
        template = runner_agent_image_template(
            "1.2.3", {"dev": "d.example", "prod": "p.example"}, REPOSITORY, "env"
        )

        assert self._render(template, env="prod") == f"p.example/{REPOSITORY}:1.2.3"

    def test_renders_under_airflows_strict_undefined_without_an_image_param(self):
        env = jinja2.Environment(undefined=jinja2.StrictUndefined)
        template = runner_agent_image_template("1.2.3", REGISTRY, REPOSITORY)

        assert env.from_string(template).render(params={}) == f"{REGISTRY}/{REPOSITORY}:1.2.3"

    def test_variable_names_are_string_literals_not_template_code(self):
        template = runner_agent_image_template(
            "1.2.3", {"dev-a": "d.example"}, REPOSITORY, "my-env"
        )
        model = agent_environment("it's-a-var", PACKAGE, repo_context="none")["MODEL"]

        assert self._render(template, **{"my-env": "dev-a"}) == f"d.example/{REPOSITORY}:1.2.3"
        assert jinja2.Template(model).render(var={"value": {"it's-a-var": "m"}}) == "m"

    def test_override_wins_and_is_trimmed(self):
        custom = "123.dkr.ecr.us-west-2.amazonaws.com/other:sha-abc"
        template = runner_agent_image_template("1.2.3", REGISTRY, REPOSITORY)

        assert self._render(template, image=f"  {custom}\n") == custom

    def test_whitespace_only_override_uses_default(self):
        template = runner_agent_image_template("1.2.3", REGISTRY, REPOSITORY)

        assert self._render(template, image="   ").endswith(f"{REPOSITORY}:1.2.3")

    def test_mapping_and_variable_go_together(self):
        with pytest.raises(ValueError, match="needs registry_variable"):
            runner_agent_image_template("1.2.3", {"dev": "d"}, REPOSITORY)
        with pytest.raises(ValueError, match="needs a registry mapping"):
            runner_agent_image_template("1.2.3", REGISTRY, REPOSITORY, "env")

    def test_param_default_is_empty_and_optional(self):
        assert agent_image_param().value is None
        # Optional in the trigger form: Airflow 3 rejects "" for a plain string.
        assert "null" in agent_image_param().schema["type"]


class TestTaskGroup:
    def test_runs_runner_agent_with_the_callers_deployment(self):
        kwargs = _task_group()

        assert f"{REPOSITORY}:1.2.3" in kwargs["image_uri"]
        assert kwargs["ecs_cluster"] == "cluster"
        assert kwargs["network_config"] == {"awsvpcConfiguration": {}}
        assert kwargs["log_group"] == "/ecs/agent"
        assert kwargs["environment"]["AGENT_MODULE"] == PACKAGE.module

    def test_image_uri_overrides_the_default(self):
        assert _task_group(image_uri="img")["image_uri"] == "img"

    def test_region_reaches_the_run_operator(self):
        factory = _task_group(region="eu-west-1")["run_operator_factory"]

        op = factory(
            task_id="execute_job",
            cluster="c",
            task_definition="td",
            overrides={"containerOverrides": [{"name": "agent"}]},
        )

        assert op.region_name == "eu-west-1"

    def test_run_operator_mints_the_index_url_and_reattaches(self):
        factory = _task_group()["run_operator_factory"]

        op = factory(
            task_id="execute_job",
            cluster="c",
            task_definition="td",
            overrides={"containerOverrides": [{"name": "agent"}]},
        )

        assert type(op) is PackageAgentRunTaskOperator
        assert op.reattach is True
        assert op.overrides["containerOverrides"][0]["command"] == ["run"]
        assert op.awslogs_stream_prefix == "ecs/agent"

    def test_reattach_passed_by_overture_serverless_is_kept(self):
        factory = _task_group()["run_operator_factory"]

        op = factory(
            task_id="execute_job",
            cluster="c",
            task_definition="td",
            overrides={"containerOverrides": [{"name": "agent"}]},
            reattach=False,
        )

        assert op.reattach is False
