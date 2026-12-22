"""Arşivdeki gerçek deneyleri Docker gerektirmeden yeniden özetle."""
import csv
import itertools
import statistics
from pathlib import Path

from run_experiments import event_stats, generate_reports, load_experiment_config

ROOT = Path("report_results")
ARCHIVE = ROOT / "reference"


def read_rows(path):
    with path.open(encoding="utf-8", newline="") as f:
        return list(csv.DictReader(f))


def key(row):
    return row["scenario"], row["control_mode"], int(row["seed"])


def rebuild(output_dir=ARCHIVE):
    cfg = load_experiment_config()
    exp = cfg["experiment"]
    scenarios, modes, seeds = exp["scenarios"], exp["modes"], exp["seeds"]
    runs = read_rows(ROOT / "run_details.csv")
    windows = read_rows(ARCHIVE / "intersection_metrics.csv")
    latencies = read_rows(ARCHIVE / "system_latency_logs.csv")
    decisions = read_rows(ARCHIVE / "signal_plan_changes.csv")
    if sorted(map(key, runs)) != sorted(itertools.product(scenarios, modes, seeds)):
        raise ValueError("Arşiv ve deney matrisi eşleşmiyor.")
    if sum(int(r["ch_window_rows"]) for r in runs) != len(windows):
        raise ValueError("Pencere sayısı tutarsız.")
    if sum(int(r["plan_updates_count"]) for r in runs) != len(latencies) or len(latencies) != len(decisions):
        raise ValueError("Karar ve uygulama kayıt sayıları farklı.")
    by_seed = {}
    by_scenario = {s: [] for s in scenarios}
    for run in runs:
        k = key(run)
        batch = [r for r in windows if key(r) == k]
        applied = [r for r in latencies if key(r) == k]
        changes = [r for r in decisions if key(r) == k]
        if len(batch) != int(run["ch_window_rows"]) or len(applied) != int(run["plan_updates_count"]):
            raise ValueError(f"Tutarsız koşu: {k}")
        if sorted(r["intersection_id"] for r in applied) != sorted(r["intersection_id"] for r in changes):
            raise ValueError(f"Tutarsız kavşak sayısı: {k}")
        if len({(r["intersection_id"], r["window_start"]) for r in batch}) != len(batch):
            raise ValueError(f"Yinelenen pencere: {k}")
        stats = {"ch_window_rows": len(batch)}
        for field, metric in [("queue_length", "avg_queue"), ("avg_wait_time", "avg_wait"),
                              ("avg_speed", "avg_speed"), ("occupancy", "avg_occ")]:
            value = statistics.mean(float(r[field]) for r in batch)
            if abs(value - float(run["ch_" + metric])) > (.000051 if metric == "avg_occ" else .00501):
                raise ValueError(f"Tutarsız metrik: {k} {metric}")
            stats[metric] = value
        by_seed[k] = stats
        by_scenario[k[0]].extend(applied)
    lat, switches = event_stats(scenarios, by_scenario, "PLAN_HIGH")
    for sc in scenarios:
        switches[sc]["high_switches"] = sum(r["new_plan"] == "PLAN_HIGH" and r["scenario"] == sc
                                          for r in decisions)
    generate_reports(runs, by_seed, lat, switches, scenarios, modes, seeds, output_dir, cfg["spark"])


if __name__ == "__main__":
    rebuild()
