import json
import os
import subprocess
import tarfile
import tempfile
from pathlib import Path
import unittest

from scripts.harbor_plan import SCORE, plan


class HostedHarborTest(unittest.TestCase):
    def test_registry_filter_and_local_task_package_the_same_verifier(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            task = root / "selected"
            (task / "tests").mkdir(parents=True)
            (task / "instruction.md").write_text("Report the available files.")
            (task / "task.toml").write_text(
                'version = "1.0"\n[environment]\ndocker_image = "test/image:1"\n'
                '[agent]\ntimeout_sec = 60\n[verifier]\ntimeout_sec = 20\n'
            )
            (task / "tests/test.sh").write_text("test -f /tmp/files")
            (task / "tests/fixture.bin").write_bytes(bytes(range(256)))
            (task / "solution").mkdir()
            (task / "solution/solve.sh").write_text("ls > /tmp/files")
            (root / "registry.json").write_text(json.dumps([{
                "name": "example", "version": "1", "description": "test",
                "tasks": [
                    {"name": "unselected", "path": str(root / "unselected")},
                    {"name": "selected", "path": str(task)},
                ],
            }]))
            dataset = {"name": "example", "version": "1", "registry_path": "registry.json"}
            for source, filters in (
                ({"tasks": [{"path": "selected"}]}, []),
                ({"datasets": [{**dataset, "task_names": ["selected"]}]}, []),
                ({"datasets": [dataset]}, [{"path": ["input", "id"], "pattern": "^selected$"}]),
            ):
                result = plan({
                    "schema_version": 2, "agents": [{"name": "codex", "model_name": "test-model"}],
                    "n_samples": 2, "n_concurrent_trials": 1, **source,
                }, job_dir=root, filters=filters, artifacts=root)
                self.assertEqual(result["trial_count"], 2)
                self.assertEqual(result["max_concurrency"], 1)
                row, = result["rows"]
                task_data = row["input"]
                self.assertEqual(task_data["id"], "selected")
                self.assertEqual(list(result["scorer"]["inline_function"]["config"]), ["selected"])
                scorer = result["scorer"]["inline_function"]["config"]["selected"]
                self.assertEqual(task_data["question"], "Report the available files.")
                self.assertEqual(scorer["image"], "test/image:1")
                self.assertEqual(scorer["timeout_ms"], 20000)
                with tarfile.open(scorer["files"]["path"]) as bundle:
                    self.assertEqual(set(bundle.getnames()), {"test.sh", "fixture.bin"})
                    self.assertEqual(bundle.extractfile("fixture.bin").read(), bytes(range(256)))

    def test_build_context_does_not_include_tests_or_solution(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            task = root / "build"
            for directory in ("tests", "environment", "solution"):
                (task / directory).mkdir(parents=True)
            (task / "task.toml").write_text('version = "1.0"\n')
            (task / "instruction.md").write_text("Run the program")
            (task / "environment/Dockerfile").write_text("FROM scratch")
            (task / "tests/test.sh").write_text("exit 0")
            (task / "solution/solve.sh").write_text("exit 0")
            job = {"schema_version": 2, "agents": [{"name": "codex"}], "tasks": [{"path": "build"}]}
            result = plan(job, job_dir=root, artifacts=root)
            self.assertIn("build", result["scorer"]["inline_function"]["config"]["build"])
            (task / "task.toml").write_text('version = "1.0"\n[environment]\ndocker_image = "test/image:1"\n')
            result = plan(job, job_dir=root, artifacts=root)
            self.assertEqual(result["scorer"]["inline_function"]["config"]["build"]["image"], "test/image:1")
            job["environment"] = {"force_build": True}
            result = plan(job, job_dir=root, artifacts=root)
            config = result["scorer"]["inline_function"]["config"]["build"]
            with tarfile.open(config["build"]["path"]) as archive:
                self.assertEqual(archive.getnames(), ["Dockerfile"])

    @unittest.skipIf(os.name == "nt", "Linux scorer runs under bash")
    def test_verifier_uses_written_rewards_even_after_nonzero_exit(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            script = root / "test.sh"
            archive = root / "tests.tgz"
            command = SCORE.replace("/tests", "./tests").replace("/logs/verifier", "./logs/verifier")
            for body, expected in (
                ("echo 0 > ./logs/verifier/reward.txt; exit 1", {"reward": 0}),
                ("echo 0 > ./logs/verifier/reward.txt; echo '{\"quality\":1}' > ./logs/verifier/reward.json", {"quality": 1}),
                ("exit 0", None),
                ("exit 2", None),
            ):
                with self.subTest(body=body):
                    script.write_text("#!/bin/bash\n" + body)
                    with tarfile.open(archive, "w:gz") as bundle:
                        bundle.add(script, arcname="test.sh")
                    result = subprocess.run(
                        ["bash", "-c", command], cwd=root, input=archive.read_bytes(), capture_output=True,
                    )
                    if expected is None:
                        self.assertNotEqual(result.returncode, 0)
                    else:
                        self.assertEqual(result.returncode, 0, result.stderr)
                        self.assertEqual(json.loads(result.stdout), expected)

    def test_trial_settings_and_phase_timeouts_follow_harbor_precedence(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "tests").mkdir()
            (root / "tests/test.sh").write_text("exit 0")
            (root / "instruction.md").write_text("Count the rows.")
            (root / "task.toml").write_text(
                'version = "1.0"\n[environment]\ndocker_image = "test/image:1"\n'
                'cpus = 2\nmemory = "1G"\nworkdir = "/task"\nallow_internet = false\n'
                '[agent]\ntimeout_sec = 60\n[verifier]\ntimeout_sec = 20\n'
            )
            result = plan({
                "schema_version": 2,
                "agents": [{"name": "codex", "max_timeout_sec": 30}],
                "tasks": [{"path": "."}],
                "environment": {"override_cpus": 1},
                "verifier": {"override_timeout_sec": 40, "env": {"CHECK": "all"}},
                "timeout_multiplier": 2,
                "agent_timeout_multiplier": 0.5,
            }, job_dir=root, artifacts=root)
            spec = next(iter(result["scorer"]["inline_function"]["config"].values()))
            self.assertEqual(spec["env"], {"CHECK": "all"})
            self.assertEqual(spec["vcpu_count"], 1)
            self.assertEqual(spec["memory_mib"], 1024)
            self.assertEqual(spec["workdir"], "/task")
            self.assertEqual(spec["network"], {"type": "disabled"})
            self.assertEqual(spec["agent_timeout_ms"], 15000)
            self.assertEqual(spec["timeout_ms"], 80000)
            self.assertEqual(spec["build_timeout_ms"], 1200000)

    def test_separate_verifier_collects_outputs_and_resolves_its_own_image(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            task = root / "case"
            (task / "tests").mkdir(parents=True)
            (task / "instruction.md").write_text("Write the report.")
            (task / "tests/test.sh").write_text("test -s /app/report")
            cfg = task / "task.toml"
            cfg.write_text(
                'version = "1.0"\nartifacts = ["/app/report"]\n'
                '[environment]\ndocker_image = "test/task:1"\nnetwork_mode = "no-network"\n'
                '[verifier]\nenvironment_mode = "separate"\n'
                '[[verifier.collect]]\ncommand = "cp result /app/report"\n'
            )
            job = {"schema_version": 2, "agents": [{"name": "codex"}], "tasks": [{"path": "case"}]}

            def options():
                result = plan(job, job_dir=root, artifacts=root)
                return result["scorer"]["inline_function"]["config"]["case"]

            fresh = options()
            self.assertIn("files", fresh)
            self.assertNotIn("image", fresh["scorer_sandbox"])
            self.assertEqual([item["source"] for item in fresh["inputs"]], ["/logs/artifacts", "/app/report"])
            self.assertEqual(fresh["collect"][0]["command"][-1], "cp result /app/report")
            (task / "tests/Dockerfile").write_text("FROM test/scorer:1\nCOPY . /tests\n")
            bundled = options()
            self.assertNotIn("files", bundled)
            with tarfile.open(bundled["scorer_sandbox"]["build"]["path"]) as archive:
                self.assertEqual(archive.getnames(), ["Dockerfile", "test.sh"])
            cfg.write_text(cfg.read_text().replace('environment_mode = "separate"', '') +
                          '[verifier.environment]\ndocker_image = "test/scorer:2"\nnetwork_mode = "public"\n')
            explicit = options()
            self.assertEqual(explicit["image"], "test/task:1")
            self.assertEqual(explicit["network"], {"type": "disabled"})
            self.assertEqual(explicit["scorer_sandbox"]["image"], "test/scorer:2")
            self.assertEqual(explicit["scorer_sandbox"]["network"], {"type": "unrestricted"})
            self.assertNotIn("files", explicit)

    def test_filters_intersect_before_downloading_harbor_tasks(self):
        job = {
            "schema_version": 2,
            "agents": [{"name": "codex"}],
            "tasks": [{"path": "alpha"}, {"path": "beta"}],
        }
        with self.assertRaisesRegex(ValueError, "No Harbor tasks matched"):
            plan(job, filters=[
                {"path": ["input", "id"], "pattern": "^a"},
                {"path": ["input", "id"], "pattern": "^b"},
            ])

    def setUp(self):
        self.job = {
            "schema_version": 2,
            "datasets": [
                {"name": "braintrust://datasets/test-questions", "version": "123"},
                {"name": "braintrust://datasets/test%20tasks"},
            ],
            "agents": [
                {"name": "codex", "model_name": "test-model"},
                {"name": "braintrust://agents/test-agent"},
            ],
            "environment": {"kwargs": {"world": "braintrust://datasets/test-worlds/rows/test-row"}},
            "verifier": {"kwargs": {"scores": ["braintrust://scorers/test-score"]}},
            "n_samples": 3,
        }

    def test_samples_run_on_the_server_for_each_dataset_and_agent(self):
        result = plan(self.job)
        self.assertEqual(result["trial_count"], 3)
        for experiment in result["experiments"]:
            self.assertIsNone(experiment["world_name"])
            self.assertEqual(experiment["world"], {"dataset": "test-worlds", "row_id": "test-row"})
        self.assertEqual(result["scores"], ["test-score"])
        experiments = result["experiments"]
        self.assertCountEqual(
            [(e["dataset"], e["version"], e["agent"].get("slug")) for e in experiments],
            [
                ("test-questions", "123", None),
                ("test-questions", "123", "test-agent"),
                ("test tasks", None, None),
                ("test tasks", None, "test-agent"),
            ],
        )

    def test_repo_files_can_be_combined_with_saved_scorers(self):
        result = plan({
            **self.job,
            "datasets": [{"path": "../fixtures/examples.jsonl"}],
            "environment": {"kwargs": {"world": "./test/world.yaml"}},
            "verifier": {"kwargs": {"scores": ["./test/grade.ts", "braintrust://scorers/test-score"]}},
        })
        self.assertEqual(result["experiments"][0]["world"], {"path": "./test/world.yaml"})
        self.assertEqual(result["scores"], [{"path": "./test/grade.ts"}, "test-score"])
        self.assertEqual([e["path"] for e in result["experiments"]], ["../fixtures/examples.jsonl"] * 2)

    def test_named_worlds_compare_every_agent_on_every_dataset(self):
        self.job["environment"]["kwargs"] = {"worlds": {
            "baseline": "braintrust://datasets/test-worlds/rows/shared",
            "candidate": "./test/world.yaml",
        }}
        result = plan(self.job)
        experiments = result["experiments"]
        self.assertEqual(len(experiments), 8)
        self.assertEqual(len({e["name"] for e in experiments}), 8)
        self.assertEqual(result["trial_count"], 3)
        for label, world in [
            ("baseline", {"dataset": "test-worlds", "row_id": "shared"}),
            ("candidate", {"path": "./test/world.yaml"}),
        ]:
            group = [e for e in experiments if e["world_name"] == label]
            self.assertEqual(len(group), 4)
            self.assertTrue(all(e["world"] == world and label in e["name"] for e in group))
            self.assertEqual(len({(e["dataset"], e["agent"].get("slug")) for e in group}), 4)

    def test_rejects_conflicting_or_invalid_worlds(self):
        for kwargs in [
            {"world": "./x.yaml", "worlds": {"a": "./y.yaml"}},
            {"worlds": {}},
            {"worlds": ["./x.yaml"]},
            {"worlds": {"  ": "./x.yaml"}},
            {"worlds": {"a": "braintrust://datasets/missing-row"}},
        ]:
            with self.subTest(kwargs=kwargs), self.assertRaises(ValueError):
                plan({**self.job, "environment": {"kwargs": kwargs}})

    def test_unsupported_harbor_settings_are_not_silently_ignored(self):
        for change in [
            {"tasks": [{"path": "."}]},
            {"datasets": [{"name": "test-registry"}]},
            {"datasets": [{"path": "questions.json", "version": "123"}]},
            {"environment": {"world": "./world.yaml"}},
            {"verifier": {"scores": ["./grade.ts"]}},
            {"agents": [{"name": "pi", "model_name": "test", "env": {"KEY": "value"}}]},
            {"environment": {"kwargs": {"world": {"services": {}}}}},
            {"environment": {"kwargs": {"project": "wrong-project"}}},
            {"n_samples": 0},
        ]:
            with self.subTest(change=change), self.assertRaises(ValueError):
                plan({**self.job, **change})
