"""Karar servisi ve Grafana sorguları için gerileme testleri."""
import json
import unittest
from pathlib import Path

from services.decision_engine.engine import validate_window_message


class StreamContractTests(unittest.TestCase):
    def test_bad_types_are_rejected_before_density_or_state_lookup(self):
        msg = dict(run_id="test", scenario="S2", seed=42, sim_time=60,
                   source_emitted_at_ms=1000, active_plan="FIXED_28", control_mode="adaptive",
                   intersection_id="K1", queue_length=1, occupancy=.12, avg_wait_time=2.5)
        self.assertTrue(validate_window_message(msg, {"K1"})[0])
        for name, bad in [("run_id", []), ("scenario", {}), ("seed", True), ("seed", 1.5),
                          ("intersection_id", []), ("queue_length", "4.5"), ("sim_time", float("nan")),
                          ("avg_wait_time", float("inf")), ("occupancy", -1), ("occupancy", 1.01),
                          ("source_emitted_at_ms", False), ("queue_length", 10**400)]:
            with self.subTest(name=name, bad=bad):
                self.assertFalse(validate_window_message({**msg, name: bad}, {"K1"})[0])

    def test_comparison_sql_no_aggregate_alias_collision(self):
        path = Path("grafana/provisioning/dashboards/comparison_dashboard.json")
        dashboard = json.loads(path.read_text(encoding="utf-8"))
        queries = [t["rawSql"] for p in dashboard["panels"] for t in p["targets"]]
        paired = [q for q in queries if "latest_runs" in q]
        self.assertEqual(len(paired), 5)
        for query in paired:
            self.assertIn("AS latest_run_id", query)
            self.assertIn("m.run_id = r.latest_run_id", query)
            self.assertNotRegex(query, r"(?i)argMax\([^)]*\)\s+AS\s+run_id\b")
