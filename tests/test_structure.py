"""Proje yapısı, yapılandırma, şema ve Grafana panel bütünlüğü testleri.

Yeni özellik veya değişiklik eklendiğinde mevcut mimari sözleşmelerinin
bozulmadığını doğrulamak için çalışır:
    python -m unittest tests/test_structure.py -v
"""
import ast
import json
import unittest
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]


class ProjectStructureTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.cfg_path = ROOT / "config" / "config.yaml"
        with cls.cfg_path.open(encoding="utf-8") as f:
            cls.cfg = yaml.safe_load(f)

    def test_required_files_exist(self):
        required = [
            "docker-compose.yml",
            "config/config.yaml",
            "clickhouse/init.sql",
            "README.md",
            "requirements.txt",
            "requirements-test.txt",
            "services/sumo_bridge/bridge.py",
            "services/spark_processor/stream_processor.py",
            "services/decision_engine/engine.py",
            "grafana/provisioning/dashboards/traffic_dashboard.json",
            "grafana/provisioning/datasources/clickhouse.yml",
            "sumo_net/network_metadata.json",
            "sumo_net/manhattan.net.xml",
            "sumo_net/manhattan.osm",
        ]
        missing = [p for p in required if not (ROOT / p).is_file()]
        self.assertEqual(missing, [], f"Eksik zorunlu dosyalar: {missing}")

    def test_all_python_files_parse(self):
        py_files = [
            p for p in ROOT.rglob("*.py")
            if ".git" not in p.parts and "__pycache__" not in p.parts
        ]
        self.assertGreater(len(py_files), 0)
        errors = []
        for path in py_files:
            try:
                ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
            except SyntaxError as exc:
                errors.append(f"{path.relative_to(ROOT)}:{exc.lineno}: {exc.msg}")
        self.assertEqual(errors, [], f"Sözdizimi hatası olan dosyalar:\n" + "\n".join(errors))

    def test_config_sections_and_simulation_math(self):
        expected_sections = {
            "map",
            "scenarios",
            "simulation",
            "kafka",
            "clickhouse",
            "spark",
            "decision_engine",
            "experiment",
        }
        self.assertTrue(expected_sections.issubset(self.cfg.keys()))

        # Harita dosyaları diskte mevcut olmalı
        map_cfg = self.cfg["map"]
        for key in ("osm_file", "net_file", "metadata_file"):
            self.assertTrue((ROOT / map_cfg[key]).is_file(), f"Bulunamadı: {map_cfg[key]}")

        # Pencere ve simülasyon süresi birbirine tam bölünmeli
        sim = self.cfg["simulation"]
        span = int(self.cfg["spark"]["simulation_window_sec"])
        step = float(sim["step_length_sec"])
        self.assertGreater(span, 0)
        self.assertGreater(step, 0)
        self.assertEqual(span % step, 0, "simulation_window_sec, step_length_sec'e tam bölünmeli")
        self.assertEqual(sim["duration_sec"] % span, 0, "duration_sec, simulation_window_sec'e tam bölünmeli")

        # Deneyde listelenen tüm senaryolar tanımlı olmalı
        for sc in self.cfg["experiment"]["scenarios"]:
            self.assertIn(sc, self.cfg["scenarios"], f"Tanımsız senaryo: {sc}")

    def test_kafka_topics_unique_and_complete(self):
        topics = self.cfg["kafka"]["topics"]
        required_keys = {"raw_telemetry", "windowed_metrics", "signal_commands", "dead_letter_queue"}
        self.assertTrue(required_keys.issubset(topics.keys()))
        values = [topics[k] for k in required_keys]
        self.assertTrue(all(isinstance(v, str) and v.strip() for v in values))
        self.assertEqual(len(values), len(set(values)), "Kafka topic adları benzersiz olmalı")

    def test_decision_engine_thresholds_and_plans(self):
        de = self.cfg["decision_engine"]
        med = de["thresholds"]["medium"]
        high = de["thresholds"]["high"]
        for metric in ("queue_length", "avg_wait_time", "occupancy"):
            self.assertLess(med[metric], high[metric], f"{metric}: medium eşiği high'dan küçük olmalı")

        for level in ("LOW", "MEDIUM", "HIGH"):
            plan = de["signal_plans"][level]
            self.assertLessEqual(plan["min_green_sec"], plan["green_sec"])
            self.assertLessEqual(plan["green_sec"], plan["max_green_sec"])

    def test_network_metadata_matches_config(self):
        meta = json.loads((ROOT / self.cfg["map"]["metadata_file"]).read_text(encoding="utf-8"))
        intersections = set(self.cfg["simulation"]["intersections"])
        self.assertTrue(intersections.issubset(meta["intersections"].keys()))

    def test_clickhouse_schema_matches_config(self):
        sql = (ROOT / "clickhouse" / "init.sql").read_text(encoding="utf-8")
        db = self.cfg["clickhouse"]["database"]
        for table in self.cfg["clickhouse"]["tables"].values():
            self.assertIn(f"{db}.{table}", sql, f"init.sql içinde tablo eksik: {db}.{table}")
        for col in ("run_id", "sim_time", "intersection_id", "scenario", "control_mode", "seed"):
            self.assertIn(col, sql, f"init.sql içinde zorunlu sütun eksik: {col}")

    def test_docker_compose_has_core_services(self):
        compose = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")
        for service in (
            "kafka:",
            "clickhouse:",
            "schema-init:",
            "grafana:",
            "spark-processor:",
            "decision-engine:",
            "sumo-bridge:",
        ):
            self.assertIn(f"  {service}", compose, f"docker-compose.yml içinde servis eksik: {service}")

    def test_grafana_dashboard_layout_no_overlap(self):
        dash_dir = ROOT / "grafana" / "provisioning" / "dashboards"
        dash_files = list(dash_dir.glob("*.json"))
        self.assertGreater(len(dash_files), 0)

        for path in dash_files:
            data = json.loads(path.read_text(encoding="utf-8"))
            panels = data["panels"]
            ids = [p["id"] for p in panels]
            self.assertEqual(len(ids), len(set(ids)), f"{path.name}: yinelenen panel id var")

            occupied = {}
            for p in panels:
                gp = p["gridPos"]
                x, y, w, h = gp["x"], gp["y"], gp["w"], gp["h"]
                self.assertGreaterEqual(x, 0)
                self.assertGreater(w, 0)
                self.assertGreater(h, 0)
                self.assertLessEqual(x + w, 24, f"{path.name}: panel {p['id']} 24 sütunu aşıyor")
                self.assertEqual(p["datasource"]["uid"], "clickhouse-traffic")
                for row in range(y, y + h):
                    for col in range(x, x + w):
                        coord = (col, row)
                        self.assertNotIn(
                            coord,
                            occupied,
                            f"{path.name}: panel {p['id']} ile panel {occupied.get(coord)} çakışıyor ({coord})",
                        )
                        occupied[coord] = p["id"]

    def test_alt_config_profile_is_isolated(self):
        alt_path = ROOT / "config" / "config_alt.yaml"
        self.assertTrue(alt_path.is_file(), "Alternatif config profili bulunamadı")
        with alt_path.open(encoding="utf-8") as f:
            alt = yaml.safe_load(f)
        self.assertEqual(set(alt.keys()), set(self.cfg.keys()))
        self.assertEqual(set(alt["kafka"]["topics"].keys()), set(self.cfg["kafka"]["topics"].keys()))
        # Manhattan dosyalarını ve checkpoint'ini ezmemeli
        for key in ("osm_file", "net_file", "metadata_file"):
            self.assertNotEqual(alt["map"][key], self.cfg["map"][key])
        self.assertNotEqual(alt["simulation"]["generated_dir"], self.cfg["simulation"]["generated_dir"])
        self.assertNotEqual(alt["spark"]["checkpoint_location"], self.cfg["spark"]["checkpoint_location"])
        self.assertNotEqual(alt["experiment"]["output_dir"], self.cfg["experiment"]["output_dir"])


if __name__ == "__main__":
    unittest.main()
