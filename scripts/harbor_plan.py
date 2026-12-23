"""Plan a hosted Harbor job over saved datasets or repository files."""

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


def local_path(value):
    return isinstance(value, str) and value.startswith(("./", "../"))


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


def world_source(source):
    if local_path(source):
        return {"path": source}
    dataset, _, row = reference(source, "datasets", row=True)
    return {"dataset": dataset, "row_id": row}


def job_worlds(kwargs):
    fields(kwargs, "world", "worlds")
    if "worlds" not in kwargs:
        return {None: world_source(kwargs["world"]) if "world" in kwargs else None}
    if "world" in kwargs:
        raise ValueError("Set either environment.kwargs.world or environment.kwargs.worlds")
    worlds = kwargs["worlds"]
    if not isinstance(worlds, dict) or not worlds:
        raise ValueError("Set environment.kwargs.worlds to a nonempty mapping of names to Worlds")
    if any(not isinstance(name, str) or not name or name != name.strip() for name in worlds):
        raise ValueError("World names cannot be blank or have surrounding whitespace")
    return {name: world_source(source) for name, source in worlds.items()}


def agent_config(agent):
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
        fields(dataset, "name", "version", "path")
        if "path" in dataset and "version" in dataset:
            raise ValueError("A local dataset cannot have a saved version")
    for agent in raw["agents"]:
        fields(agent, "name", "model_name")
    fields(raw.get("environment", {}), "kwargs")
    verifier = fields(raw.get("verifier", {}), "kwargs")
    fields(verifier.get("kwargs", {}), "scores")
    job = JobConfig.model_validate(raw, extra="forbid")
    worlds = job_worlds(job.environment.kwargs)
    scores = []
    refs = job.verifier.kwargs.get("scores")
    if not isinstance(refs, list) or not refs:
        raise ValueError("Set verifier.kwargs.scores to a list of scorer references or file paths")
    for ref in refs:
        if local_path(ref):
            scores.append({"path": ref})
            continue
        (slug,) = reference(ref, "scorers")
        scores.append(slug)

    # Braintrust streams the rows and repeats each one trial_count times.
    tasks = [TaskConfig(name=d.name, path=d.path, ref=d.version) for d in job.datasets]
    trials = JobPlan.build_trial_configs(job.model_copy(update={"n_samples": 1}), tasks, job_id=uuid4())
    experiments = []
    for trial in trials:
        path = trial.task.path
        dataset = path.stem if path else reference(trial.task.name, "datasets")[0]
        agent = agent_config(trial.agent)
        label = agent.get("slug") or agent.get("id") or (f"{trial.agent.name} · {trial.agent.model_name}")
        name = f"{job.job_name} · {label} · {dataset}"
        for world_name, world in worlds.items():
            experiments.append(
                {
                    "name": f"{name} · {world_name}" if world_name else name,
                    "dataset": dataset,
                    "path": str(path) if path else None,
                    "version": trial.task.ref,
                    "agent": agent,
                    "world_name": world_name,
                    "world": world,
                }
            )
    return {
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
