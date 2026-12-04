# Agent task group

`agent_runner_task_group` runs an AI agent on a `runner-agent` image (a runtime that installs the agent package when it starts) as a register, run, teardown ECS Fargate task group. The caller names the ECR registry and repository.

`runner-agent` contains no agent code. At start it installs `PYTHON_PACKAGES` from a CodeArtifact PyPI index and runs `AGENT_MODULE` with `python -m`.

```python
from overture_airflow_provider.agent_runner import (
    AgentPackage,
    GitHubAppConfig,
    agent_image_param,
    agent_runner_task_group,
)
from overture_airflow_provider.config import PackageRegistryConfig

agent_runner_task_group(
    "bundle_diff_agent",
    agent="bundle-diff-agent",
    command=command_xcom,
    task_role_arn=role_arn_xcom,
    bedrock_profile_var="bedrock_profile_bundle_diff",
    timeout=timedelta(hours=2),
    package=AgentPackage(
        image_version="1.2.3",
        module="overture_agents.runner",
        python_packages="overture_agents==2.4.0",
    ),
    package_registry=PackageRegistryConfig(
        domain_owner=..., domain=..., repository=..., region=...
    ),
    github_app=GitHubAppConfig(app_id=..., installation_id=..., pem_secret_id=...),
    network_config=...,
    ecs_task_builder_factory=...,
    ecs_cluster=...,
    region="<aws region>",
    image_registry="<account>.dkr.ecr.<region>.amazonaws.com",
    image_repository="<ecr repository holding the runner-agent image>",
)
```

- `image_version` must be an exact `major.minor.patch`; anything else raises `ValueError`. `python_packages` entries are exact `==` pins.
- The container receives `AGENT_MODULE`, `PYTHON_PACKAGES`, `REPO_CONTEXT`, `MODEL` (the Variable named by `bedrock_profile_var`) and, for `repo_context="clone"`, `GITHUB_APP_ID`, `GITHUB_APP_INSTALLATION_ID` and `GITHUB_APP_PEM_SECRET_ARN`. `repo_context="none"` passes no GitHub settings.
- `PIP_INDEX_URL` is minted on the worker through `overture_core.cloud.aws.codeartifact.CodeArtifactPyPiClient`, masked in logs, and never stored in XCom, the metadata DB or a templated field. A reattached task does not mint one.
- The URL carries a CodeArtifact token (the domain default lifetime, 12 hours) in the ECS container environment overrides. Airflow's log masking does not cover the ECS `DescribeTasks` response, so anyone allowed to call it for the task can read the token while it is valid. Restrict `ecs:DescribeTasks` accordingly. Minting the token inside the container would avoid this but changes the image contract.
- The image defaults to `<registry>/<image_repository>:<image_version>`. `image_registry` may be a mapping selected by the Variable `image_registry_variable`, for one registry per environment. Add `agent_image_param()` to the DAG's `params` to let a trigger override the whole image URI.
- A child process OOM-killed inside a container that still exits 0 counts as success (`AgentRunTaskOperator`). Any other failure raises.
- The ECS cluster, network configuration, task builder and registry are the caller's. `ecs_task_builder_factory` is the contract of `overture_serverless.backends.fargate.fargate_task_group`.
