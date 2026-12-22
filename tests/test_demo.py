import json
import unittest
from pathlib import Path
from unittest.mock import patch

from check_demo import inspect_run, reference_diff
from run_experiments import load_experiment_config
from verify_results import csv_rows

CURRENT = Path("report_results/current")


class DemoTests(unittest.TestCase):
    def setUp(self):
        self.summary = next(x for x in csv_rows(CURRENT / "run_details_raw.csv")
                            if x["scenario"] == "S2" and x["control_mode"] == "adaptive" and x["seed"] == "42")
        for key in ("acked_records", "expected_records", "failed_records"):
            self.summary[key] = int(self.summary[key])
        self.cfg = load_experiment_config()

    def test_compare_checks_route_and_traffic_but_not_wall_time(self):
        archive = CURRENT / "run_details.csv"
        self.summary["wall_duration_sec"] = 9999
        self.assertEqual(reference_diff(self.summary, archive), [])
        self.summary.update(route_sha256="other", arrived_vehicles=0)
        self.assertEqual(set(reference_diff(self.summary, archive)), {"route_sha256", "arrived_vehicles"})

    def test_lost_records_fail_before_network(self):
        self.summary["acked_records"] -= 1
        with self.assertRaisesRegex(ValueError, "Kafka"):
            inspect_run(self.cfg, self.summary, "", False)

    def test_plan_mismatch(self):
        event = dict(intersection_id="K1", sim_time=60, previous_plan="FIXED_28", new_plan="PLAN_MEDIUM")
        with patch("check_demo.read_metrics", return_value=({}, [])), \
             patch("check_demo.query_clickhouse", side_effect=[[event], []]), \
             self.assertRaisesRegex(ValueError, "tarihçeleri"):
            inspect_run(self.cfg, self.summary, "", False)

    def test_dashboard_link_matches_provisioned_dashboard(self):
        dashboard = json.loads(Path("grafana/provisioning/dashboards/traffic_dashboard.json").read_text("utf8"))
        self.assertEqual(dashboard["uid"], "adaptive-traffic-live")
        self.assertTrue(all(p["datasource"]["uid"] == "clickhouse-traffic" for p in dashboard["panels"]))
