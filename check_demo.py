"""Son Compose koşusunu denetle ve Grafana için koşuya özel zaman aralığını yazdır."""
import argparse
import csv
import json
import math
import os
import subprocess
import sys
import urllib.request
from pathlib import Path

from run_experiments import extract_summary_from_text, load_experiment_config, query_clickhouse, read_metrics
from verify_results import require


def compose(*args):
    return subprocess.check_output(["docker", "compose", *args], encoding="utf-8", errors="replace").strip()


def reference_diff(summary, archive):
    with archive.open(encoding="utf-8", newline="") as handle:
        keys = ("scenario", "control_mode", "seed", "fixed_green_sec", "adaptive_split",
                "sim_steps", "window_sim_sec")
        matches = [r for r in csv.DictReader(handle)
                   if all(r[k] == str(summary[k]) for k in keys)]
    require(len(matches) == 1, "Arşivde aynı ayarlarda tek bir koşu bulunamadı.")
    expected = matches[0]
    fields = ("departed_vehicles", "arrived_vehicles", "unarrived_vehicles", "teleport_count",
              "stop_count_total", "throughput_total", "avg_travel_time_sec", "avg_speed_weighted_mps",
              "avg_travel_time_incl_unarrived_sec", "plan_updates_count", "split_updates_count")
    errors = [k for k in fields if float(expected[k]) != float(summary[k])]
    if expected["route_sha256"] != summary["route_sha256"]:
        errors.append("route_sha256")
    return errors


def inspect_run(cfg, summary, grafana_url, compare):
    sim = cfg["simulation"]
    target = math.ceil(sim["duration_sec"] / sim["step_length_sec"]) * len(sim["intersections"])
    require(summary["expected_records"] == summary["acked_records"] == target
            and not summary["failed_records"], "Kafka kayıt sayısı beklenen sayıyla uyuşmuyor.")
    metrics, events = read_metrics(cfg, summary)
    ch = cfg["clickhouse"]
    url = os.getenv("CLICKHOUSE_URL", ch["host_url"])
    db, tables = ch["database"], ch["tables"]
    # read_metrics koşu kimliğini doğrular ve son Spark yazımını bekler.
    where = " WHERE run_id = '" + summary["run_id"] + "'"
    def query(table, fields):
        return query_clickhouse(url, f"SELECT {fields} FROM {db}.{tables[table]}" + where)
    timeline = "intersection_id, sim_time, previous_plan, new_plan"
    def transitions(table):
        return sorted(tuple(r[k] for k in timeline.split(", ")) for r in query(table, timeline))
    require(transitions("signal_plan_changes") == transitions("system_latency_logs"),
            "Karar ve uygulama tarihçeleri farklı.")
    rows = query("intersection_metrics", "intersection_id, sim_time, sample_count, throughput, stop_count")
    span = cfg["spark"]["simulation_window_sec"]
    expected = {(k, t) for k in sim["intersections"] for t in range(span, sim["duration_sec"]+1, span)}
    actual = {(r["intersection_id"], float(r["sim_time"])) for r in rows}
    require(actual == expected and len(actual) == len(rows), "Kavşak veya pencere eksik.")
    for name in ("throughput", "stop_count"):
        require(sum(int(r[name]) for r in rows) == summary[name+"_total"], f"Tutarsız sayaç: {name}")
    require(all(math.isfinite(float(e["e2e_latency_ms"])) and float(e["e2e_latency_ms"]) >= 0
                for e in events), "Geçersiz gecikme.")
    times = query("intersection_metrics",
                  "toUnixTimestamp64Milli(min(window_start)) AS t0, toUnixTimestamp64Milli(max(event_time)) AS t1")[0]
    with urllib.request.urlopen(grafana_url + "/api/health", timeout=8) as response:
        require(json.load(response)["database"] == "ok", "Grafana veritabanı hazır değil.")
    print(f"{summary['scenario']} / {summary['control_mode']} / {summary['seed']}")
    print(f"Kafka {target} | Spark {summary['processed_records']} | Pencere {metrics['ch_window_rows']}"
          f" | Uygulama {len(events)}")
    print(f"Seyahat {summary['avg_travel_time_sec']} sn | Varış {summary['arrived_vehicles']}"
          f" | Duruş {summary['stop_count_total']}")
    print(f"{grafana_url}/d/adaptive-traffic-live/traffic?from={int(times['t0'])-1000}&to={int(times['t1'])+2000}")
    if compare:
        differences = reference_diff(summary, Path("report_results/current/run_details.csv"))
        require(not differences, "Arşivle farklı alanlar: " + ", ".join(differences))
        print("Rota ve trafik sonuçları arşivle eşleşti.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--compare", action="store_true", help="Arşivdeki trafik sonuçlarıyla karşılaştır.")
    parser.add_argument("--grafana-url", default="http://127.0.0.1:3000")
    args = parser.parse_args()
    containers = compose("ps", "-a", "-q", "sumo-bridge").splitlines()
    require(len(containers) == 1, "Önce Docker Compose ile bir gösterim başlatın.")
    status = subprocess.check_output(["docker", "inspect", "-f", "{{.State.Status}} {{.State.ExitCode}}",
                                      containers[0]], text=True).strip()
    require(status == "exited 0", f"SUMO henüz başarıyla bitmedi ({status}).")
    summary = extract_summary_from_text(compose("logs", "--no-color", "--no-log-prefix", "sumo-bridge"))
    require(summary is not None, "Koşu özeti bulunamadı.")
    inspect_run(load_experiment_config(), summary, args.grafana_url.rstrip("/"), args.compare)


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, RuntimeError, subprocess.CalledProcessError) as error:
        sys.exit(f"Kontrol tamamlanamadı. {error}")
