"""Plan a Harbor job over saved Braintrust datasets without downloading their rows."""

import json
import sys
from urllib.parse import unquote, urlsplit
from uuid import UUID, uuid4

from harbor.job_plan import JobPlan
from harbor.models.job.config import JobConfig
from harbor.models.trial.config import TaskConfig
from pydantic import ValidationError


def fields(obj, *supported):
    if not isinstance(obj, dict):
        raise ValueError("Expected a Harbor configuration object")
    unknown = obj.keys() - set(supported)
    if unknown:
        raise ValueError(f"Unsupported hosted Harbor options: {', '.join(sorted(unknown))}")
    return obj


def reference(uri, kind, *, row=False):
    url = urlsplit(uri if isinstance(uri, str) else "")
    parts = [unquote(part) for part in url.path.split("/")[1:]]
    if (
        url.scheme != "braintrust"
        or url.netloc != kind
        or url.query
        or url.fragment
        or not all(part.strip() for part in parts)
        or len(parts) != (3 if row else 1)
        or (row and parts[1] != "rows")
    ):
        suffix = "/rows/<row_id>" if row else ""
        raise ValueError(f"Expected braintrust://{kind}/<name>{suffix}")
    return parts


def agent_config(agent):
    if agent.kwargs:
        fields(agent.kwargs, "repository", "ref", "command", "environment", "working_dir", "protocol")
        if not agent.name or agent.name.startswith("braintrust://") or agent.name in ("codex", "pi"):
            raise ValueError("Give a repository agent its own name")
        command = agent.kwargs.get("command")
        if not agent.kwargs.get("repository") or not isinstance(command, list) or not command:
            raise ValueError("Specify repository and command in agent kwargs")
        sandbox = {"name": agent.name, **agent.kwargs}
        if agent.model_name is not None:
            sandbox["model_name"] = agent.model_name
        return {"sandbox": sandbox}
    if agent.name in ("codex", "pi"):
        if not agent.model_name or not agent.model_name.strip():
            raise ValueError("Specify model_name for a built-in agent")
        return {"model": {"harness": agent.name, "model": agent.model_name}}
    if agent.model_name is not None:
        raise ValueError("Saved agents use their configured model")
    (name,) = reference(agent.name, "agents")
    try:
        return {"id": str(UUID(name))}
    except ValueError:
        return {"slug": name}


def plan_world(value):
    if not isinstance(value, dict):
        dataset, _, row = reference(value, "datasets", row=True)
        return {"dataset": dataset, "row_id": row}

    fields(value, "name", "read_only", "services")
    services = value.get("services")
    if value.get("read_only") is not True or not isinstance(services, dict) or not services:
        raise ValueError("Inline Worlds require read_only: true and a nonempty services map")
    for role, binding in services.items():
        fields(binding, "service", "config", "seed")
        service = binding.get("service")
        if isinstance(service, str):
            (name,) = reference(service, "services")
            binding["service"] = f"service:{name}"
        elif not isinstance(service, dict):
            raise ValueError(f"Expected a service definition for {role}")
        seed = binding.get("seed")
        if isinstance(seed, dict) and "dataset" in seed:
            fields(seed, "dataset", "filter", "transform")
            (seed["dataset"],) = reference(seed["dataset"], "datasets")
    return value


def plan(raw):
    fields(
        raw,
        "schema_version",
        "job_name",
        "datasets",
        "agents",
        "environment",
        "verifier",
        "n_samples",
        "n_concurrent_trials",
    )
    for key in ("datasets", "agents"):
        if not isinstance(raw.get(key), list) or not raw[key]:
            raise ValueError(f"Expected a nonempty list of {key}")
    for dataset in raw["datasets"]:
        fields(dataset, "name", "version")
    for agent in raw["agents"]:
        fields(agent, "name", "model_name", "kwargs")
    env = fields(raw.get("environment", {}), "kwargs")
    fields(env.get("kwargs", {}), "world")
    verifier = fields(raw.get("verifier", {}), "kwargs")
    fields(verifier.get("kwargs", {}), "scores")
    job = JobConfig.model_validate(raw, extra="forbid")
    world = None
    if "world" in job.environment.kwargs:
        world = plan_world(job.environment.kwargs["world"])
    scores = []
    refs = job.verifier.kwargs.get("scores")
    if not isinstance(refs, list) or not refs:
        raise ValueError("Set verifier.kwargs.scores to a list of saved scorers")
    for ref in refs:
        (slug,) = reference(ref, "scorers")
        scores.append(slug)

    # Braintrust streams the rows and repeats each one trial_count times.
    tasks = [TaskConfig(name=d.name, ref=d.version) for d in job.datasets]
    trials = JobPlan.build_trial_configs(job.model_copy(update={"n_samples": 1}), tasks, job_id=uuid4())
    experiments = []
    for trial in trials:
        (dataset,) = reference(trial.task.name, "datasets")
        agent = agent_config(trial.agent)
        label = agent.get("slug") or agent.get("id") or trial.agent.name
        if trial.agent.model_name:
            label = f"{label} · {trial.agent.model_name}"
        experiments.append(
            {
                "name": f"{job.job_name} · {label} · {dataset}",
                "dataset": dataset,
                "version": trial.task.ref,
                "agent": agent,
            }
        )
    return {
        "world": world,
        "experiments": experiments,
        "scores": scores,
        "job_name": job.job_name,
        "trial_count": job.n_samples,
        "max_concurrency": job.n_concurrent_trials,
    }


if __name__ == "__main__":
    try:
        print(json.dumps(plan(json.load(sys.stdin))))
    except ValidationError as error:
        raise SystemExit(error.errors(include_input=False, include_url=False))
    except ValueError as error:
        raise SystemExit(str(error))
