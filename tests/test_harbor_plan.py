import unittest

from scripts.harbor_plan import plan


class HostedHarborTest(unittest.TestCase):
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
        self.assertEqual(result["world"], {"dataset": "test-worlds", "row_id": "test-row"})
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

    def test_repository_and_builtin_agents_share_an_inline_world(self):
        source = {"repository": "test-org/test-reader", "command": ["python3", "main.py"]}
        self.job["agents"].append({"name": "test-reader", "kwargs": source})
        service = {"name": "files", "mode": "sandboxed", "command": ["serve"], "protocol": "http", "expose": [8080]}
        world = {"read_only": True, "services": {"files": {"service": service}}}
        self.job["environment"]["kwargs"]["world"] = world
        result = plan(self.job)
        self.assertEqual(result["world"], world)
        experiments = result["experiments"]
        self.assertEqual(len(experiments), 6)
        readers = [e["agent"]["sandbox"] for e in experiments if "sandbox" in e["agent"]]
        self.assertEqual(readers, [{"name": "test-reader", **source}] * 2)

    def test_inline_world_resolves_service_and_seed_references(self):
        self.job["environment"]["kwargs"]["world"] = {
            "read_only": True,
            "services": {"api": {
                "service": "braintrust://services/test-api",
                "seed": {"dataset": "braintrust://datasets/test%20seeds"},
            }},
        }
        self.assertEqual(plan(self.job)["world"]["services"]["api"], {
            "service": "service:test-api", "seed": {"dataset": "test seeds"},
        })

    def test_unsupported_harbor_settings_are_not_silently_ignored(self):
        for change in [
            {"tasks": [{"path": "."}]},
            {"datasets": [{"name": "test-registry"}]},
            {"agents": [{"name": "pi", "model_name": "test", "env": {"KEY": "value"}}]},
            {"environment": {"kwargs": {"world": {"services": {}}}}},
            {"environment": {"kwargs": {"project": "wrong-project"}}},
            {"agents": [{"name": "test-reader", "kwargs": {"repository": "test-org/test-reader"}}]},
            {"agents": [{"name": "pi", "model_name": "test", "kwargs": {"command": ["serve"]}}]},
            {"environment": {"kwargs": {"world": {"read_only": False, "services": {"a": {}}}}}},
            {"n_samples": 0},
        ]:
            with self.subTest(change=change), self.assertRaises(ValueError):
                plan({**self.job, **change})
