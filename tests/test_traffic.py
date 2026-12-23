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

    def test_dlq_deserialization_and_validation(self):
        msg, err = engine.safe_deserialize_message(b'{"run_id":"r1","intersection_id":"K1"}')
        self.assertIsNone(err)
        self.assertEqual(msg["run_id"], "r1")

        bad, err = engine.safe_deserialize_message(b"{not-json")
        self.assertIsNone(bad)
        self.assertIn("JSON", err)

        none_msg, err = engine.safe_deserialize_message(None)
        self.assertIsNone(none_msg)
        self.assertIsNotNone(err)

        valid_payload = {
            "run_id": "r1",
            "intersection_id": "K1",
            "sim_time": 60,
            "scenario": "S1",
            "control_mode": "adaptive",
            "seed": 42,
            "active_plan": "FIXED_28",
            "source_emitted_at_ms": 1000.0,
            "queue_length": 2.0,
            "avg_wait_time": 5.0,
            "occupancy": 0.05,
        }
        ok, err = engine.validate_window_message(valid_payload, {"K1", "K2", "K3"})
        self.assertTrue(ok)
        self.assertIsNone(err)

        missing = dict(valid_payload)
        missing.pop("queue_length")
        ok, err = engine.validate_window_message(missing, {"K1", "K2", "K3"})
        self.assertFalse(ok)
        self.assertIn("queue_length", err)

        bad_k = dict(valid_payload, intersection_id="K9")
        ok, err = engine.validate_window_message(bad_k, {"K1", "K2", "K3"})
        self.assertFalse(ok)
        self.assertIn("K9", err)

        producer = Mock()
        ack = Mock()
        producer.send.return_value = ack
        rec = engine.send_to_dlq(producer, "traffic.dlq", "decision-engine", b"corrupt", "bad json")
        producer.send.assert_called_once()
        self.assertEqual(producer.send.call_args.args[0], "traffic.dlq")
        self.assertEqual(rec["source"], "decision-engine")
        self.assertEqual(rec["raw_payload"], "corrupt")

    def test_consecutive_windows_and_minimum_interval(self):
        cfg = exp.load_experiment_config()
        cfg["decision_engine"]["min_control_interval_sec"] = 180
        controller = engine.WindowController(cfg)
        def visit(t, q, old="PLAN_MEDIUM"):
            return controller.decide(dict(control_mode="adaptive",sim_time=t,queue_length=q,
                                          avg_wait_time=0,occupancy=0,active_plan=old))
        self.assertEqual(visit(60, 15, "FIXED_28")[:3], ("SWITCH", "MEDIUM", "PLAN_MEDIUM"))
        self.assertIsNone(visit(60, 15))
        self.assertEqual(visit(120, 15)[0], "HOLD")
        self.assertEqual(visit(240, 15)[0], "HOLD")  # kayıp pencere
        self.assertEqual(visit(300, 15)[:2], ("SWITCH", "HIGH"))
        self.assertEqual(visit(360, 0, "PLAN_HIGH")[0], "HOLD")
        self.assertEqual(visit(420, 0, "PLAN_HIGH")[0], "HOLD")
        self.assertEqual(visit(480, 0, "PLAN_HIGH")[:2], ("SWITCH", "LOW"))

    def test_no_switch_on_fixed_or_last_window(self):
        for mode,t in [("fixed",60),("adaptive",3600)]:
            decision = engine.WindowController(CFG).decide(
                dict(sim_time=t,active_plan="FIXED_28",control_mode=mode))
            self.assertEqual(decision[:3],("HOLD", "MEDIUM","FIXED_28"))

    def test_feedback_isolates_runs_and_steps(self):
        run = dict(run_id="x", scenario="S1", seed=42, control_mode="adaptive")
        def cmd(k, **override):
            data = dict(run, intersection_id=k, action="HOLD", source_emitted_at_ms=time.time()*1000,
                        sim_time=60, plan_id="PLAN_LOW")
            data.update(override)
            return SimpleNamespace(value=data)
        consumer=Mock()
        consumer.poll.return_value={0:[cmd("K1",run_id="old"),cmd("K1",seed=13),cmd("K1",sim_time=120),
                                      cmd("K2"),cmd("K1"),cmd("K3")]}
        result=bridge.wait_for_feedback(consumer,run,60,["K1","K2","K3"],1,30000)
        self.assertEqual(result["K1"]["run_id"],"x")
        self.assertEqual(result["K1"]["sim_time"],60)
        self.assertEqual(result["K1"]["seed"],42)
        consumer.poll.return_value={0:[cmd("K1"),cmd("K1",action="SWITCH")]}
        with self.assertRaises(ValueError):
            bridge.wait_for_feedback(consumer,run,60,["K1"],1,30000)
        with self.assertRaises(TimeoutError):
            bridge.wait_for_feedback(consumer,run,60,["K1"],0,30000)
        consumer.poll.return_value={0:[cmd("K1",source_emitted_at_ms=0)]}
        with self.assertRaises(TimeoutError):
            bridge.wait_for_feedback(consumer,run,60,["K1"],1,1000)

    def test_green_budget_and_bounds(self):
        for plan, n in product(DE["signal_plans"].values(), range(1, 8)):
            phases = list(range(n))
            for loads in (None, dict.fromkeys(phases, 0), {i: 10 ** i for i in phases}):
                result = bridge.allocate_green_durations(phases, plan, loads)
                self.assertEqual(sum(result.values()), n*plan["green_sec"])
                self.assertTrue(all(plan["min_green_sec"] <= t <= plan["max_green_sec"] for t in result.values()))

    def test_corridor_offset_helpers(self):
        self.assertFalse(bridge.should_apply_corridor_offset("LOW", "MEDIUM"))
        self.assertTrue(bridge.should_apply_corridor_offset("MEDIUM", "MEDIUM"))
        self.assertTrue(bridge.should_apply_corridor_offset("HIGH", "MEDIUM"))

        # Hedefte zaten hizalı -> düzeltme 0
        new_rem, adj = bridge.compute_corridor_offset_adjustment(
            sim_time=60, cycle_sec=28, cur_pos_sec=4, offset_sec=0, rem_dur_sec=8, max_adjust_sec=5.0
        )
        self.assertEqual(adj, 0.0)
        self.assertEqual(new_rem, 8.0)

        # Büyük fark -> max_adjust_sec ile sınırlandırılmalı
        new_rem, adj = bridge.compute_corridor_offset_adjustment(
            sim_time=60, cycle_sec=28, cur_pos_sec=0, offset_sec=12, rem_dur_sec=10, max_adjust_sec=5.0
        )
        self.assertLessEqual(abs(adj), 5.0)
        self.assertGreaterEqual(new_rem, 1.0)

        # Güvenlik tabanı -> kalan süre asla 1 saniyenin altına inmemeli
        new_rem, adj = bridge.compute_corridor_offset_adjustment(
            sim_time=60, cycle_sec=28, cur_pos_sec=10, offset_sec=0, rem_dur_sec=2.0, max_adjust_sec=5.0
        )
        self.assertGreaterEqual(new_rem, 1.0)

    def test_clickhouse_missing_window(self):
        cfg = exp.load_experiment_config()
        cfg["experiment"]["drain_timeout_sec"] = 0
        row = dict(invalid=0, ch_window_rows=3, distinct_windows=3, samples=180, junctions=3)
        with patch.object(exp, "query_clickhouse", return_value=[row]), self.assertRaises(TimeoutError):
            exp.read_metrics(cfg, dict(run_id="f"*32, expected_records=10800))

    def test_closed_windows(self):
        row = dict(invalid=0, ch_window_rows=180, distinct_windows=180, samples=10800, junctions=3, last_ms=2500)
        summary = dict(run_id="a"*32, expected_records=10800, first_emitted_at_ms=1000, plan_updates_count=0)
        with patch.object(exp, "query_clickhouse", side_effect=[[row], []]):
            exp.read_metrics(CFG, summary)
        self.assertEqual(summary["processed_records"], 10800)
        self.assertEqual(summary["spark_records_per_sec"], 7200)

    def test_duplicate_windows(self):
        row = dict(invalid=0, ch_window_rows=6, distinct_windows=5, samples=6, junctions=3)
        with patch.object(exp, "query_clickhouse", return_value=[row]), self.assertRaises(RuntimeError):
            exp.read_metrics(CFG, dict(run_id="a"*32, expected_records=10800))

    def test_overnight_plan_only(self):
        case = dict(scenario="S2", seed=42, control_mode="adaptive", adaptive_split=False, fixed_green_sec=28,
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
            cfg["simulation"].update(duration_sec=120, generated_dir=out, realtime_step_delay_sec=0)
            generate_scenario_files("S1", 42, out)
            for mode in ["fixed", "adaptive"]:
                sent = []
                db = Mock()
                def send(topic, value):
                    sent.append(value)
                    ack = Mock()
                    ack.add_callback.side_effect = lambda f: f(None)
                    return ack
                def feedback(timeout_ms):
                    latest = sent[-1]
                    step = latest["sim_time"]
                    do_change = mode == "adaptive" and step == 60
                    return {0:[SimpleNamespace(value=dict(
                        run_id=latest["run_id"], scenario="S1", control_mode=mode, seed=42,
                        sim_time=step, source_emitted_at_ms=time.time()*1000, intersection_id=k,
                        density_level="MEDIUM", action="SWITCH" if do_change else "HOLD",
                        plan_id="PLAN_MEDIUM" if mode=="adaptive" else "FIXED_28",
                        reason="test")) for k in ("K1", "K2", "K3")]}
                consumer = Mock()
                consumer.poll.side_effect = feedback
                buf = io.StringIO()
                with patch.dict(os.environ, CONTROL_MODE=mode, SCENARIO="S1", RANDOM_SEED="42", ADAPTIVE_SPLIT=""), \
                     patch.object(bridge, "load_yaml", return_value=cfg), \
                     patch.object(bridge, "connect_kafka_producer", return_value=Mock(send=send)), \
                     patch.object(bridge, "connect_clickhouse", return_value=db), \
                     patch.object(bridge, "open_feedback_consumer", return_value=consumer), redirect_stdout(buf):
                    bridge.main()
                summary = exp.extract_summary_from_text(buf.getvalue())
                self.assertEqual(summary["acked_records"], 360)
                self.assertEqual(summary["plan_updates_count"], 3 * int(mode == "adaptive"))
                self.assertEqual(db.insert.call_count, 3 * int(mode == "adaptive"))
                self.assertEqual(sent[-1]["active_plan"], "PLAN_MEDIUM" if mode == "adaptive" else "FIXED_28")
                self.assertEqual(sent[179]["active_plan"], "FIXED_28")
                self.assertEqual(consumer.poll.call_count, 2)


if __name__ == "__main__":
    unittest.main()
