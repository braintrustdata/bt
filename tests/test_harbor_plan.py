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
