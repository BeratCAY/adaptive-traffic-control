import csv
import json
import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from unittest.mock import patch

import build_dashboard
import run_experiments
import run_overnight
from experiment_lock import exclusive_experiment
from verify_results import csv_rows, verify

CURRENT = Path(__file__).resolve().parents[1] / "report_results" / "current"


class ExperimentTests(unittest.TestCase):
    def test_exclusive_experiment(self):
        with tempfile.TemporaryDirectory() as tmp:
            lock = Path(tmp) / "test.lock"
            with exclusive_experiment(path=lock):
                with self.assertRaises(RuntimeError):
                    with exclusive_experiment(path=lock):
                        self.fail("İkinci deney kilidi aldı.")
                with self.assertRaises(TimeoutError):
                    with exclusive_experiment(deadline=datetime.now(), path=lock):
                        self.fail("Bekleme süresi aşıldı.")
            with exclusive_experiment(path=lock):
                pass

    def test_resume_rejects_mismatch_before_docker(self):
        with tempfile.TemporaryDirectory() as tmp:
            (Path(tmp) / "experiment.json").write_text('{"seeds": [1]}', encoding="utf-8")
            with patch("sys.argv", ["run_experiments.py", "--resume", tmp]), \
                 patch.object(run_experiments, "prepare") as start, \
                 patch.object(run_experiments, "exclusive_experiment"), \
                 patch("sys.stderr"), self.assertRaises(SystemExit):
                run_experiments.main()
            start.assert_not_called()

    def test_overnight_only_resumes_same_config(self):
        with tempfile.TemporaryDirectory() as tmp, \
             patch.object(run_overnight, "RAW_CSV", Path(tmp) / "raw.csv"):
            run_overnight.record(42, "plan_only", "S2", 10, {"avg_wait": 4}, [], "x", "cfg1")
            self.assertIn((42, "plan_only", "2"), run_overnight.completed_rows("cfg1"))
            self.assertFalse(run_overnight.completed_rows("cfg2"))


class ArchiveTests(unittest.TestCase):
    def test_integrity(self):
        result = verify(CURRENT)
        self.assertEqual(result["matched_routes"] * 2, result["runs"])
        self.assertEqual(result["records"], result["runs"] * 10800)
        self.assertEqual(result["windows"], result["runs"] * 180)

    def test_offline_dashboard(self):
        with tempfile.TemporaryDirectory() as tmp:
            destination = Path(tmp) / "demo.html"
            build_dashboard.build(CURRENT, destination)
            page = destination.read_text(encoding="utf-8")
            self.assertNotIn("__EXPERIMENT__", page)
            self.assertNotIn("<script src=", page)
            records = json.loads(page.split('id="data">', 1)[1].split("</script>", 1)[0])
            self.assertEqual(len(records["items"]), records["totals"]["runs"])
            self.assertEqual(set(records["network"]["centers"]), {"K1", "K2", "K3"})
            for run in records["items"]:
                self.assertTrue(all(len(w) == 60 for w in run["windows"].values()))

    def assert_rejected(self, file, column, replacement, message):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            for src in CURRENT.glob("*"):
                if src.is_file():
                    (directory / src.name).write_bytes(src.read_bytes())
            path = directory / file
            rows = csv_rows(path)
            rows[0][column] = replacement
            with path.open("w", encoding="utf-8", newline="") as out:
                writer = csv.DictWriter(out, fieldnames=list(rows[0]))
                writer.writeheader()
                writer.writerows(rows)
            with self.assertRaisesRegex(ValueError, message):
                verify(directory)

    def test_lost_measurement(self):
        self.assert_rejected("intersection_metrics.csv", "sample_count", "59", "Akışta kayıp")

    def test_wrong_phase(self):
        self.assert_rejected("intersection_metrics.csv", "active_plan", "UNKNOWN", "Plan izi")

    def test_summary_differs_from_runs(self):
        self.assert_rejected("experiment_summary.csv", "Ort_Seyahat_Sn", "0", "Özet uyuşmuyor")

    def test_invalid_latency(self):
        self.assert_rejected("system_latency_logs.csv", "e2e_latency_ms", "nan", "Geçersiz gecikme")

    def test_wrong_route(self):
        self.assert_rejected("run_details.csv", "route_sha256", "", "Rotalar farklı")
