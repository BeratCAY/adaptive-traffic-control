"""Doğrulanmış deney verisini ağ bağlantısı gerektirmeyen tek bir HTML dosyasına dönüştür."""
import argparse
import json
import xml.etree.ElementTree as ET
from pathlib import Path

from verify_results import csv_rows, verify

ROOT = Path(__file__).resolve().parent


def map_data(network_file, metadata_file):
    junctions = json.loads(Path(metadata_file).read_text(encoding="utf-8"))["intersections"]
    lanes = {}
    for edge in ET.parse(network_file).iter("edge"):
        lane = edge.find("lane")
        if lane is None:
            continue
        lanes[edge.get("id")] = [tuple(map(float, p.split(",")[:2])) for p in lane.get("shape").split()]
    points = {}
    for k, data in junctions.items():
        tips = [lanes[name][-1] for name in data["incoming_edges"]]
        points[k] = tuple(sum(dim) / len(tips) for dim in zip(*tips))

    xs, ys = zip(*points.values())
    cx, cy = (min(xs) + max(xs)) / 2, (min(ys) + max(ys)) / 2
    scale = min(245 / max(1, max(xs)-min(xs)), 183 / max(1, max(ys)-min(ys)))

    def project(p):
        return [round(180 + (p[0]-cx)*scale, 1), round(138 - (p[1]-cy)*scale, 1)]

    def line(names):
        segments = []
        for name in sorted(names):
            coords = [project(p) for p in lanes[name]]
            xx, yy = zip(*coords)
            if min(xx) > 360 or max(xx) < 0 or min(yy) > 276 or max(yy) < 0:
                continue
            segments.append("M" + "L".join(f"{x},{y}" for x,y in coords))
        return "".join(segments)

    return dict(roads=line(lanes), focus={k: line(d["incoming_edges"]) for k, d in junctions.items()},
                centers={k: project(p) for k, p in points.items()})


def build(folder, output):
    folder, output = Path(folder), Path(output)
    totals = verify(folder)
    cfg = json.loads((folder / "experiment.json").read_text(encoding="utf-8"))
    junctions = cfg.get("intersections", ["K1", "K2", "K3"])
    series = {}
    summaries = {}
    for row in csv_rows(folder / "experiment_summary.csv"):
        key = row["Senaryo"] + "/" + ("fixed" if row["Mod"] == "Fixed-Time" else "adaptive")
        summaries[key] = [float(row[k]) for k in (
            "Ort_Seyahat_Sn", "Ort_Bekleme_Sn", "Ort_Biten_Arac", "Durus_Sayisi",
            "Ort_Kuyruk", "Ort_Hiz_ms", "Throughput", "Ort_Seyahat_Tumu_Sn",
            "Ort_Tamamlanmayan_Arac", "Ort_Teleport")]
    for r in csv_rows(folder / "run_details.csv"):
        series[r["run_id"]] = dict(
            sc=r["scenario"], mode=r["control_mode"], seed=int(r["seed"]),
            span=int(r["window_sim_sec"]), starts=int(r["departed_vehicles"]),
            arrived=int(r["arrived_vehicles"]), remaining=int(r["unarrived_vehicles"]),
            travel=float(r["avg_travel_time_sec"]), elapsed=float(r["avg_travel_time_incl_unarrived_sec"]),
            teleports=int(r["teleport_count"]), stops=int(r["stop_count_total"]),
            passes=int(r["throughput_total"]), splits=int(r["split_updates_count"]),
            switches=[], windows={k: [] for k in junctions})
    for r in sorted(csv_rows(folder / "intersection_metrics.csv"), key=lambda r: float(r["sim_time"])):
        data = [float(r[k]) for k in ("queue_length", "avg_wait_time", "avg_speed", "throughput",
                                      "stop_count", "occupancy")]
        data[-1] = round(data[-1]*100, 4)
        series[r["run_id"]]["windows"][r["intersection_id"]].append(data + [r["active_plan"]])
    for r in csv_rows(folder / "system_latency_logs.csv"):
        series[r["run_id"]]["switches"].append([
            int(float(r["sim_time"])), r["intersection_id"], r["previous_plan"], r["new_plan"],
            round(float(r["e2e_latency_ms"])), r["reason"]
        ])
    payload = dict(cfg=cfg, totals=totals, items=list(series.values()), junctions=junctions, summaries=summaries,
                   network=map_data(ROOT/"sumo_net/manhattan.net.xml", ROOT/"sumo_net/network_metadata.json"))
    template = (ROOT / "report" / "dashboard.template.html").read_text(encoding="utf-8")
    data = json.dumps(payload, separators=(",", ":"), ensure_ascii=False, allow_nan=False).replace("<", "\\u003c")
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(template.replace("__EXPERIMENT__", data), encoding="utf-8", newline="\n")
    print(f"{output} | {len(series)} koşu, {totals['windows']} pencere")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path, nargs="?", default=ROOT/"report_results/current")
    parser.add_argument("--output", type=Path, default=ROOT/"report/Deney-Analizi.html")
    options = parser.parse_args()
    build(options.folder, options.output)
