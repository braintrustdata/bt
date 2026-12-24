"""Plan a hosted Harbor job over saved datasets or repository files."""

import asyncio
import json
import re
import sys
import tarfile
from pathlib import Path
from urllib.parse import unquote, urlsplit
from uuid import UUID, uuid4

from harbor.job_plan import JobPlan
from harbor.constants import MAIN_SERVICE_NAME
from harbor.models.task.artifacts import convention_source_for_os, sidecar_services, with_convention_entry
from harbor.models.task.config import NetworkMode
from harbor.models.task.task import Task
from harbor.models.task.verifier_mode import resolve_task_verifier_mode, resolve_verifier_environment_definition
from harbor.trial.network_policy import resolve_trial_network_plan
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


SCORE = """set -eo pipefail
mkdir -p /tests /logs/verifier
if [[ ${1:-} != bundled ]]; then tar -xzf - -C /tests; fi
rm -f /logs/verifier/{reward.txt,reward.json,ctrf.json}
chmod +x /tests/test.sh
status=0
/tests/test.sh >/logs/verifier/test-stdout.txt 2>&1 || status=$?
cd /logs/verifier
if test -f reward.json; then
    cat reward.json
elif test -f reward.txt; then
    printf '{"reward":%s}' "$(cat reward.txt)"
else
    echo "Scorer exited $status without a reward" >&2
    tail -25 test-stdout.txt >&2
    exit 1
fi
"""


def package_directory(task, directory, artifacts):
    archive = artifacts / f"{uuid4()}.tgz"
    with tarfile.open(archive, mode="w:gz") as bundle:
        for path in sorted(directory.rglob("*")):
            if task.file_filter.is_excluded(path):
                continue
            if path.is_symlink():
                raise ValueError(f"Cannot upload a symlink: {path.name}")
            if path.is_file() or path.is_dir():
                bundle.add(path, arcname=path.relative_to(directory), recursive=False)
    return {
        "type": "braintrust_deferred_attachment",
        "filename": f"{directory.name}.tgz",
        "content_type": "application/gzip",
        "path": str(archive),
    }


def timeout_ms(base, job, multiplier, overrides=None):
    if overrides is not None:
        base = overrides.override_timeout_sec or base
        if base is not None and overrides.max_timeout_sec is not None:
            base = min(base, overrides.max_timeout_sec)
    if base is None:
        return None
    duration = int(base * (job.timeout_multiplier if multiplier is None else multiplier) * 1000)
    if duration < 1:
        raise ValueError("Expected a positive trial timeout")
    return duration


def environment_options(task, job, env):
    cfg = task.config
    if env.gpus or env.tpu or env.os.value != "linux":
        raise ValueError(f"{task.name} requires unsupported hardware or operating system")
    if env.mcp_servers or env.skills_dir or env.healthcheck or cfg.agent.user is not None or cfg.verifier.user is not None:
        raise ValueError(f"{task.name} requires unsupported environment or user settings")
    cpus = job.environment.override_cpus if job.environment.override_cpus is not None else env.cpus
    if cpus is not None and (int(cpus) != cpus or not 1 <= cpus <= 255):
        raise ValueError("Expected a positive whole number of CPUs")
    if env.env:
        raise ValueError(f"{task.name} requires environment variables in its task image")
    return {
        "vcpu_count": int(cpus) if cpus is not None else None,
        "memory_mib": job.environment.override_memory_mb or env.memory_mb,
        "workdir": env.workdir,
        "build_timeout_ms": timeout_ms(env.build_timeout_sec, job, job.environment_build_timeout_multiplier),
    }


def network_policy(network):
    match network.network_mode:
        case NetworkMode.PUBLIC:
            return {"type": "unrestricted"}
        case NetworkMode.NO_NETWORK:
            return {"type": "disabled"}
        case NetworkMode.ALLOWLIST:
            return {"type": "limited", "allowed_hosts": network.allowed_hosts}


def image_source(task, env, directory, artifacts, force_build=False):
    if any((directory / name).exists() for name in ("docker-compose.yaml", "docker-compose.yml", "compose.yaml", "compose.yml")):
        raise ValueError(f"{task.name} requires Docker Compose")
    if not force_build and env.docker_image:
        return {"image": env.docker_image}
    if not (directory / "Dockerfile").is_file():
        raise ValueError(f"{task.name} needs {directory.name}/Dockerfile to build the task image")
    return {"build": package_directory(task, directory, artifacts)}


def task_options(task, job, artifacts):
    cfg = task.config
    mode = resolve_task_verifier_mode(cfg)
    separate = resolve_verifier_environment_definition(cfg, task.paths)
    verifier_env = {**cfg.verifier.env, **job.verifier.env}
    if any("${" in value for value in verifier_env.values()):
        raise ValueError("Sandbox scorer variables must be explicit values")
    options = {
        **environment_options(task, job, cfg.environment),
        "artifacts": "/logs/verifier",
        "env": verifier_env,
        "timeout_ms": timeout_ms(cfg.verifier.timeout_sec, job, job.verifier_timeout_multiplier, job.verifier),
        "command": ["bash", "-c", SCORE, "score"],
    }
    if separate and separate.bundled_tests:
        options["command"].append("bundled")
    else:
        if not (task.paths.tests_dir / "test.sh").is_file():
            raise ValueError(f"{task.name} needs tests/test.sh")
        options["files"] = package_directory(task, task.paths.tests_dir, artifacts)
    if cfg.verifier.collect:
        if any(h.service != MAIN_SERVICE_NAME or h.user is not None for h in cfg.verifier.collect):
            raise ValueError("Only main service collection commands without a user override are supported")
        options["collect"] = [
            {"command": ["bash", "-c", h.command], "timeout_ms": int(h.timeout_sec * 1000)}
            for h in cfg.verifier.collect
        ]
    if separate:
        scorer = environment_options(task, job, separate.config)
        if separate.bundled_tests:
            scorer.update(image_source(task, separate.config, separate.directory, artifacts))
        options["scorer_sandbox"] = {k: v for k, v in scorer.items() if v is not None}
        output_dir = convention_source_for_os(cfg.environment.os)
        inputs = with_convention_entry([*cfg.artifacts, *job.artifacts], convention_source=output_dir)
        if sidecar_services(inputs):
            raise ValueError("Scorer inputs from sidecars require Compose")
        options["output_dir"] = output_dir
        options["inputs"] = [{"source": entry.source, "exclude": entry.exclude} for entry in inputs]
    elif job.artifacts:
        raise ValueError("Job artifacts require a separate scorer sandbox")
    for agent in job.agents:
        policy = resolve_trial_network_plan(cfg, agent, job.environment, job.verifier, None, verifier_mode=mode)
        if separate:
            options["scorer_sandbox"]["network"] = network_policy(policy.verifier_phase)
        elif policy.agent_phase != policy.verifier_phase:
            raise ValueError(f"{task.name} requires a network policy change between phases")
        agent_options = {
            "agent_timeout_ms": timeout_ms(cfg.agent.timeout_sec, job, job.agent_timeout_multiplier, agent),
            "network": network_policy(policy.agent_phase),
        }
        if any(key in options and options[key] != value for key, value in agent_options.items()):
            raise ValueError("Use separate jobs for different network policies or timeouts")
        options.update(agent_options)
    return {key: value for key, value in options.items() if value is not None}


def package_task(task, task_id, revision, artifacts, job):
    if task.has_steps:
        raise ValueError(f"{task.name} needs a single-step task")
    source = image_source(task, task.config.environment, task.paths.environment_dir, artifacts, job.environment.force_build)
    row = {
        "input": {"id": task_id, "question": task.instruction},
        "metadata": {"task": task.name, "revision": revision},
    }
    return row, {**source, **task_options(task, job, artifacts)}


async def plan_tasks(raw, job_dir, filters, artifacts):
    patterns = []
    for filt in filters:
        if filt["path"] != ["input", "id"]:
            raise ValueError("Harbor tasks support --filter 'input.id=REGEX'")
        patterns.append(re.compile(filt["pattern"]))
    fields(
        raw, "schema_version", "job_name", "datasets", "tasks", "agents", "n_samples", "n_concurrent_trials",
        "environment", "verifier", "timeout_multiplier", "agent_timeout_multiplier", "verifier_timeout_multiplier",
        "environment_build_timeout_multiplier", "artifacts",
    )
    fields(raw.get("environment", {}), "force_build", "override_cpus", "override_memory_mb", "extra_allowed_hosts")
    fields(raw.get("verifier", {}), "override_timeout_sec", "max_timeout_sec", "extra_allowed_hosts", "env")
    for agent in raw["agents"]:
        fields(agent, "name", "model_name", "override_timeout_sec", "max_timeout_sec", "extra_allowed_hosts")
        if agent.get("name") not in ("codex", "pi"):
            raise ValueError("Hosted Harbor tasks currently support codex and pi")
    for source in [*raw.get("tasks", []), *raw.get("datasets", [])]:
        if "registry_path" in source and not source.get("repo"):
            source["registry_path"] = job_dir / source["registry_path"]
        if "path" in source and not (source.get("git_url") or source.get("repo")):
            source["path"] = job_dir / source["path"]
    job = JobConfig.model_validate(raw, extra="forbid")
    configs = await JobPlan.resolve_task_configs(job)
    for pattern in patterns:
        configs = [config for config in configs if pattern.search(config.get_task_id().get_name())]
    if not configs:
        raise ValueError("No Harbor tasks matched --filter")
    downloads = await JobPlan.cache_tasks(configs)
    rows = []
    commands = {}
    for config in configs:
        task_id = config.get_task_id()
        name = task_id.get_name()
        if name in commands:
            raise ValueError(f"Duplicate task name: {name}")
        resolved = downloads[task_id]
        row, commands[name] = package_task(Task(resolved.path), name, resolved.resolved_git_commit_id, artifacts, job)
        rows.append(row)
    label = rows[0]["input"]["id"] if len(rows) == 1 else f"{len(rows)} tasks"
    return {
        "job_name": job.job_name,
        "rows": rows,
        "scorer": {
            "inline_function": {"type": "global", "name": "sandbox", "function_type": "scorer", "config": commands},
        },
        "experiments": [
            {
                "dataset": label,
                "name": f"{job.job_name} · {label} · {agent.model_name or agent.name}",
                "agent": agent_config(agent) if agent.model_name else {"slug": f"builtin-{agent.name}"},
            }
            for agent in job.agents
        ],
        "world": None,
        "scores": [],
        "trial_count": job.n_samples,
        "max_concurrency": job.n_concurrent_trials,
    }


def plan(raw, *, job_dir=Path("."), filters=(), artifacts=None):
    datasets = raw.get("datasets", [])
    if raw.get("tasks") or any(
        not str(d.get("name", "")).startswith("braintrust://") and not ("path" in d and Path(d["path"]).suffix in (".json", ".jsonl")) for d in datasets
    ):
        if not raw.get("agents"):
            raise ValueError("Expected a nonempty list of agents")
        return asyncio.run(plan_tasks(raw, job_dir, filters, artifacts))
    if filters:
        raise ValueError("--filter is only supported for Harbor tasks in hosted evals")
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
        job, filters = json.load(sys.stdin)
        print(json.dumps(plan(job, job_dir=Path(sys.argv[1]).resolve().parent, filters=filters, artifacts=Path(sys.argv[2]))))
    except ValidationError as error:
        raise SystemExit(error.errors(include_input=False, include_url=False))
    except (ValueError, OSError, re.error) as error:
        raise SystemExit(str(error))
