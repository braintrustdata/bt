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
            "environment": {
                "kwargs": {"project": "test-project", "world": "braintrust://datasets/test-worlds/rows/test-row"}
            },
            "verifier": {"kwargs": {"scores": ["braintrust://scorers/test-score"]}},
            "n_samples": 3,
        }

    def test_samples_run_on_the_server_for_each_dataset_and_agent(self):
        result = plan(self.job, "test-override")
        self.assertEqual(result["trial_count"], 3)
        self.assertEqual(result["world"], {"dataset": "test-worlds", "row_id": "test-row"})
        self.assertEqual(result["scores"], [{"project_name": "test-override", "slug": "test-score"}])
        experiments = result["experiments"]
        self.assertCountEqual(
            [(e["dataset"], e["version"], e["task"].get("agent_slug")) for e in experiments],
            [
                ("test-questions", "123", None),
                ("test-questions", "123", "test-agent"),
                ("test tasks", None, None),
                ("test tasks", None, "test-agent"),
            ],
        )

    def test_unsupported_harbor_settings_are_not_silently_ignored(self):
        for change in [
            {"tasks": [{"path": "."}]},
            {"datasets": [{"name": "test-registry"}]},
            {"agents": [{"name": "pi", "model_name": "test", "env": {"KEY": "value"}}]},
            {"environment": {"kwargs": {"world": {"services": {}}}}},
            {"n_samples": 0},
        ]:
            with self.subTest(change=change), self.assertRaises(ValueError):
                plan({**self.job, **change})
