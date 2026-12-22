import csv
import io
import json
import os
import shutil
import tempfile
import time
import unittest
import xml.etree.ElementTree as et
from contextlib import redirect_stdout
from itertools import product
from pathlib import Path
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import Mock, patch

import rebuild_reference
import run_experiments as exp
from services.decision_engine import engine
from services.sumo_bridge import bridge
from sumo_net.generate_scenarios import generate_scenario_files

CFG = exp.load_experiment_config()
DE = CFG["decision_engine"]


class ControlTests(unittest.TestCase):
    def test_thresholds(self):
        def level(q=0, w=0, occ=0, current="LOW"):
            return engine.evaluate_density_with_hysteresis(
                dict(queue_length=q, avg_wait_time=w, occupancy=occ),
                current, DE["thresholds"], DE["hysteresis_ratio"])[0]
        self.assertEqual(level(q=4), "MEDIUM")
        self.assertEqual(level(w=42), "HIGH")
        self.assertEqual(level(occ=.16), "HIGH")
        self.assertEqual(level(q=11, current="HIGH"), "HIGH")
        self.assertEqual(level(q=11), "MEDIUM")
        self.assertEqual(level(q=3.5, current="MEDIUM"), "MEDIUM")
        self.assertEqual(level(q=3), "LOW")

    def test_consecutive_windows_and_run_isolation(self):
        def msg(run, t, q):
            return SimpleNamespace(value=dict(run_id=run, intersection_id="K1", sim_time=t,
                scenario="S1", seed=42, control_mode="adaptive", window_end=datetime.fromtimestamp(t, timezone.utc).isoformat(),
                source_emitted_at_ms=time.time()*1000, queue_length=q, avg_wait_time=0, occupancy=0))
        consumer = Mock()
        consumer.assignment.return_value = {"one"}
        consumer.__iter__ = Mock(return_value=iter([
            msg("a", 5, 15), msg("a", 5, 15), msg("a", 15, 15), msg("b", 5, 15), msg("b", 10, 15),
            msg("b", 15, 0), msg("b", 20, 0), msg("b", 35, 0), msg("b", 40, 0)]))
        producer = Mock()
        with patch.dict(os.environ, CONFIG_PATH="config/config.yaml", CONTROL_MODE="adaptive",
                        SCENARIO="S1", RANDOM_SEED="42"), patch.object(engine, "Path"), \
             patch.object(engine, "connect_kafka_producer", return_value=producer), \
             patch.object(engine, "connect_kafka_consumer", return_value=consumer), \
             patch.object(engine, "connect_clickhouse"):
            engine.main()
        emitted = [c.kwargs["value"] for c in producer.send.call_args_list]
        self.assertEqual([(c["run_id"], c["sim_time"], c["density_level"]) for c in emitted],
                         [("b", 10, "HIGH"), ("b", 40, "LOW")])

    def test_green_budget_and_bounds(self):
        for plan, n in product(DE["signal_plans"].values(), range(1, 8)):
            phases = list(range(n))
            for loads in (None, dict.fromkeys(phases, 0), {i: 10 ** i for i in phases}):
                result = bridge.allocate_green_durations(phases, plan, loads)
                self.assertEqual(sum(result.values()), plan["main_green_sec"] + (n-1)*plan["side_green_sec"])
                self.assertTrue(all(plan["min_green_sec"] <= t <= plan["max_green_sec"] for t in result.values()))

    def test_clickhouse_missing_window(self):
        cfg = exp.load_experiment_config()
        cfg["experiment"]["drain_timeout_sec"] = 0
        row = dict(ch_window_rows=3, distinct_windows=3, samples=5, junctions=3)
        with patch.object(exp, "query_clickhouse", return_value=[row]), self.assertRaises(TimeoutError):
            exp.read_metrics(cfg, dict(run_id="f"*32, expected_records=3))

    def test_closed_windows(self):
        row = dict(ch_window_rows=6, distinct_windows=6, samples=6, junctions=3, last_ms=2500)
        summary = dict(run_id="a"*32, expected_records=3, first_emitted_at_ms=1000, plan_updates_count=0)
        with patch.object(exp, "query_clickhouse", side_effect=[[row], []]):
            exp.read_metrics(CFG, summary)
        self.assertEqual(summary["processed_records"], 3)
        self.assertEqual(summary["spark_records_per_sec"], 2)

    def test_duplicate_windows(self):
        row = dict(ch_window_rows=6, distinct_windows=5, samples=6, junctions=3)
        with patch.object(exp, "query_clickhouse", return_value=[row]), self.assertRaises(RuntimeError):
            exp.read_metrics(CFG, dict(run_id="a"*32, expected_records=3))

    def test_overnight_plan_only(self):
        case = dict(scenario="S2", seed=42, control_mode="adaptive", adaptive_split=False,
                    expected_records=10800, acked_records=10800, failed_records=0)
        with patch.object(exp, "run_cmd"), patch.object(exp, "wait_for_services_ready"), \
             patch.object(exp, "run_bridge_and_capture_summary", return_value=case) as start, \
             patch.object(exp, "read_metrics", return_value=({}, [])):
            run, _, _ = exp.run_case(CFG, "S2", "plan_only", 42)
        self.assertEqual(start.call_args.args[0]["ADAPTIVE_SPLIT"], "false")
        self.assertEqual(run["control_mode"], "plan_only")

    def test_reference(self):
        with tempfile.TemporaryDirectory() as out:
            rebuild_reference.rebuild(out)
            with (Path(out)/"experiment_summary.csv").open(encoding="utf-8") as f:
                rows = list(csv.DictReader(f))
            self.assertEqual(len(rows), 6)
            self.assertEqual(sum(int(r["E2E_Ornek_Sayisi"]) for r in rows), 52)
            self.assertEqual(rows[2]["Ort_Kuyruk"], "7.69")
            self.assertEqual(rows[3]["Seyahat_Iyilesme_%"], "-11.3")

    def test_routes(self):
        metadata = json.loads(Path(CFG["map"]["metadata_file"]).read_text())
        with tempfile.TemporaryDirectory(dir="sumo_net") as out:
            for sc, seed in product(CFG["experiment"]["scenarios"], CFG["experiment"]["seeds"]):
                route = Path(out) / f"{sc}_seed{seed}.rou.xml"
                generate_scenario_files(sc, seed, out)
                first = route.read_bytes()
                generate_scenario_files(sc, seed, out)
                self.assertEqual(first, route.read_bytes())
                self.assertTrue(any(all(set(r.get("edges").split()) & set(i["incoming_edges"])
                                        for i in metadata["intersections"].values())
                                    for r in et.parse(route).iter("route")))
                if sc == "S3":
                    interval = et.parse(Path(out)/f"{sc}_seed{seed}.add.xml").find(".//interval")
                    self.assertEqual(interval.attrib, {"begin": "900", "end": "2700"})
                    self.assertIsNotNone(interval.find("closingLaneReroute"))

    @unittest.skipUnless(shutil.which("sumo"), "SUMO gerekli")
    def test_sumo_and_traci(self):
        # Gerçek SUMO ile kısa çalışma. Kafka ve ClickHouse yerine bellek içi karşılıklar.
        with tempfile.TemporaryDirectory(dir="sumo_net") as out:
            cfg = exp.load_experiment_config()
            cfg["simulation"].update(duration_sec=60, generated_dir=out, realtime_step_delay_sec=0)
            generate_scenario_files("S1", 42, out)
            for mode in ["fixed", "adaptive"]:
                sent = []
                db = Mock()
                def send(topic, value):
                    sent.append(value)
                    ack = Mock()
                    ack.add_callback.side_effect = lambda f: f(None)
                    return ack
                def listen(broker, topic, group, queue, stop):
                    while not sent and not stop.is_set():
                        time.sleep(.001)
                    for rid, level in [("wrong", "LOW"), (sent[0]["run_id"], "HIGH")]:
                        queue.put(dict(run_id=rid, scenario="S1", control_mode="adaptive", seed=42,
                                       source_emitted_at_ms=time.time()*1000, intersection_id="K1",
                                       density_level=level, reason="test"))
                buf = io.StringIO()
                with patch.dict(os.environ, CONTROL_MODE=mode, SCENARIO="S1", RANDOM_SEED="42", ADAPTIVE_SPLIT=""), \
                     patch.object(bridge, "load_yaml", return_value=cfg), \
                     patch.object(bridge, "seconds", return_value=0), \
                     patch.object(bridge, "connect_kafka_producer", return_value=Mock(send=send)), \
                     patch.object(bridge, "connect_clickhouse", return_value=db), \
                     patch.object(bridge, "start_command_listener", side_effect=listen), redirect_stdout(buf):
                    bridge.main()
                summary = exp.extract_summary_from_text(buf.getvalue())
                self.assertEqual(summary["acked_records"], 180)
                self.assertEqual(summary["plan_updates_count"], int(mode == "adaptive"))
                self.assertEqual(db.insert.call_count, int(mode == "adaptive"))
                self.assertEqual(sent[-4]["active_plan"], "PLAN_HIGH" if mode == "adaptive" else "PLAN_MEDIUM")
                self.assertNotIn("intersection_id", sent[-1])


if __name__ == "__main__":
    unittest.main()
