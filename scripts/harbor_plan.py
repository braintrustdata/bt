"""Plan a Harbor job over saved Braintrust datasets without downloading their rows."""

import json
import sys
from importlib.metadata import PackageNotFoundError, version
from urllib.parse import unquote, urlsplit
from uuid import UUID, uuid4

try:
    if version("harbor") != "0.30.0":
        raise SystemExit("Hosted evals require harbor==0.30.0 in the active Python environment")
except PackageNotFoundError:
    raise SystemExit("Install harbor==0.30.0 in the active Python environment")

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


def by_id_or_slug(value, id_key, **by_slug):
    try:
        return {id_key: str(UUID(value))}
    except ValueError:
        return by_slug


def agent_task(agent):
    if agent.name in ("codex", "pi"):
        if not agent.model_name or not agent.model_name.strip():
            raise ValueError("Specify model_name for a built-in agent")
        return {"model": {"harness": agent.name, "model": agent.model_name}}
    if agent.model_name is not None:
        raise ValueError("Saved agents use their configured model")
    (name,) = reference(agent.name, "agents")
    return by_id_or_slug(name, "agent_id", agent_slug=name)


def plan(raw, project_override=None):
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
        fields(agent, "name", "model_name")
    env = fields(raw.get("environment", {}), "kwargs")
    fields(env.get("kwargs", {}), "project", "world")
    verifier = fields(raw.get("verifier", {}), "kwargs")
    fields(verifier.get("kwargs", {}), "scores")
    job = JobConfig.model_validate(raw, extra="forbid")
    project = project_override or job.environment.kwargs.get("project")
    if not isinstance(project, str) or not project.strip():
        raise ValueError("Set environment.kwargs.project or pass --project")
    world = None
    if "world" in job.environment.kwargs:
        dataset, _, row = reference(job.environment.kwargs["world"], "datasets", row=True)
        world = {"dataset": dataset, "row_id": row}
    scores = []
    refs = job.verifier.kwargs.get("scores")
    if not isinstance(refs, list) or not refs:
        raise ValueError("Set verifier.kwargs.scores to a list of saved scorers")
    for ref in refs:
        (slug,) = reference(ref, "scorers")
        scores.append(by_id_or_slug(slug, "function_id", project_name=project, slug=slug))

    # Braintrust streams the rows and repeats each one trial_count times.
    tasks = [TaskConfig(name=d.name, ref=d.version) for d in job.datasets]
    trials = JobPlan.build_trial_configs(job.model_copy(update={"n_samples": 1}), tasks, job_id=uuid4())
    experiments = []
    for trial in trials:
        (dataset,) = reference(trial.task.name, "datasets")
        agent = agent_task(trial.agent)
        label = agent.get("agent_slug") or agent.get("agent_id") or (f"{trial.agent.name} · {trial.agent.model_name}")
        experiments.append(
            {
                "name": f"{job.job_name} · {label} · {dataset}",
                "dataset": dataset,
                "version": trial.task.ref,
                "task": {"type": "world_agent", **agent},
            }
        )
    return {
        "project": project,
        "world": world,
        "experiments": experiments,
        "scores": scores,
        "job_name": job.job_name,
        "trial_count": job.n_samples,
        "max_concurrency": job.n_concurrent_trials,
    }


if __name__ == "__main__":
    try:
        print(json.dumps(plan(json.load(sys.stdin), *sys.argv[1:])))
    except ValidationError as error:
        raise SystemExit(error.errors(include_input=False, include_url=False))
    except ValueError as error:
        raise SystemExit(str(error))
