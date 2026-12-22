"""ClickHouse dışa aktarımlarını ve koşu eşleşmelerini çevrimdışı doğrular."""
import argparse
import csv
import itertools
import json
import math
import re
import statistics
from collections import Counter, defaultdict
from pathlib import Path


def csv_rows(path):
    with path.open(encoding="utf-8", newline="") as f:
        return list(csv.DictReader(f))


def require(condition, message):
    if not condition:
        raise ValueError(message)


def key(row):
    return row["scenario"], row["control_mode"], int(row["seed"])


def split_rows(path, runs):
    groups = defaultdict(list)
    for row in csv_rows(path):
        rid = row["run_id"]
        require(rid in runs and key(row) == key(runs[rid]), f"{path.name} koşu eşleşmiyor: {rid}")
        groups[rid].append(row)
    return groups


def check_summary(folder, records, latencies):
    """Raporu dışa aktarılan koşu ölçümleriyle karşılaştır."""
    metrics = {
        "Ort_Kuyruk": ("ch_avg_queue", 2), "Ort_Bekleme_Sn": ("ch_avg_wait", 2),
        "Ort_Hiz_ms": ("ch_avg_speed", 2), "Ort_Doluluk": ("ch_avg_occ", 4),
        "Ort_Seyahat_Sn": ("avg_travel_time_sec", 2),
        "Ort_Seyahat_Tumu_Sn": ("avg_travel_time_incl_unarrived_sec", 2),
        "Throughput": ("throughput_total", 1), "Durus_Sayisi": ("stop_count_total", 1),
        "Ort_Biten_Arac": ("arrived_vehicles", 1), "Ort_Tamamlanmayan_Arac": ("unarrived_vehicles", 1),
        "Ort_Teleport": ("teleport_count", 1), "Sureklilik_%": ("continuity_pct", 2),
        "Kayit_Sn": ("actual_records_per_sec", 2), "Ort_CH_Pencere_Satiri": ("ch_window_rows", 1),
        "Ort_Hiz_Agirlikli_SUMO": ("avg_speed_weighted_mps", 2),
    }
    groups = defaultdict(list)
    for r in records:
        mode = "Fixed-Time" if r["control_mode"] == "fixed" else "Adaptive"
        groups[r["scenario"], mode].append(r)
    rows = csv_rows(folder / "experiment_summary.csv")
    lookup = {(r["Senaryo"], r["Mod"]): r for r in rows}
    require(len(lookup) == len(rows) and lookup.keys() == groups.keys(), "Özet satırları eksik veya fazla.")
    for group, runs in groups.items():
        row = lookup[group]
        for name, (column, places) in metrics.items():
            data = [float(r[column]) for r in runs]
            avg = statistics.mean(data) if column.startswith("ch_") else sum(data) / len(data)
            require(round(avg, places) == float(row[name]), f"Özet uyuşmuyor: {group}, {name}")
        events = [ev for run in runs for ev in latencies[run["run_id"]]]
        delays = sorted(float(e["e2e_latency_ms"]) for e in events)
        require(int(row["Toplam_Gecis"]) == int(row["E2E_Ornek_Sayisi"]) == len(events)
                and int(row["SPLIT_Guncelleme"]) == sum(int(r["split_updates_count"]) for r in runs),
                f"Uygulama sayıları yanlış: {group}")
        if delays:
            p = (len(delays) - 1) * .95
            v = delays[int(p)]
            p95 = v + (p-int(p))*(delays[math.ceil(p)]-v)
            for label, value in zip(("Ort_E2E_ms", "P95_E2E_ms", "Maks_E2E_ms"),
                                    (statistics.mean(delays), p95, max(delays))):
                require(round(value, 1) == float(row[label]), f"Gecikme yanlış: {group}, {label}")
        if group[1] == "Adaptive":
            fixed = lookup[group[0], "Fixed-Time"]
            for name, label, sign in [
                ("Ort_Kuyruk", "Kuyruk_Iyilesme_%", -1), ("Ort_Bekleme_Sn", "Bekleme_Iyilesme_%", -1),
                ("Ort_Seyahat_Sn", "Seyahat_Iyilesme_%", -1), ("Throughput", "Throughput_Degisim_%", 1),
                ("Ort_Hiz_ms", "Hiz_Degisim_%", 1), ("Durus_Sayisi", "Durus_Iyilesme_%", -1),
                ("Ort_Doluluk", "Doluluk_Iyilesme_%", -1)
            ]:
                base = float(fixed[name])
                pct = sign * (float(row[name]) - base) / max(abs(base), 1e-6) * 100
                require(round(pct, 1) == float(row[label]), f"Yüzde yanlış: {group}, {label}")


def verify(folder):
    folder = Path(folder)
    experiment = json.loads((folder / "experiment.json").read_text(encoding="utf8"))
    require(sorted(experiment["modes"]) == ["adaptive", "fixed"], "İki karşılaştırma modu da gerekli.")
    for name in ("scenarios", "seeds", "intersections"):
        if name == "intersections" and name not in experiment:
            continue
        values = experiment[name]
        require(values and len(set(values)) == len(values), f"Geçersiz deney listesi: {name}")
    require(all(isinstance(n, int) and n >= 0 for n in experiment["seeds"]), "Geçersiz tohum.")
    records = csv_rows(folder / "run_details.csv")
    expected = list(itertools.product(experiment["scenarios"], experiment["modes"], experiment["seeds"]))
    require(Counter(map(key, records)) == Counter(expected), "Koşu listesi eksik veya yinelenmiş.")
    runs = {r["run_id"]: r for r in records}
    require(len(runs) == len(records), "Koşu kimlikleri benzersiz olmalı.")
    raw = split_rows(folder / "run_details_raw.csv", runs)
    require(len(raw) == len(runs) and all(len(v) == 1 for v in raw.values()), "Eksik ya da çift ham koşu.")
    windows = split_rows(folder / "intersection_metrics.csv", runs)
    latencies = split_rows(folder / "system_latency_logs.csv", runs)
    changes = split_rows(folder / "signal_plan_changes.csv", runs)
    routes = {}
    total = 0
    for rid, r in runs.items():
        ident = key(r)
        label = f"{ident} ({rid[:8]})"
        pair = (r["scenario"], r["seed"])
        require(re.fullmatch("[0-9a-f]{64}", r["route_sha256"])
                and routes.setdefault(pair, r["route_sha256"]) == r["route_sha256"],
                f"Rotalar farklı: {label}")
        require(int(r["fixed_green_sec"]) == experiment["fixed_green_sec"], f"Başlangıç farklı: {label}")
        require(int(r["departed_vehicles"]) == int(r["arrived_vehicles"]) + int(r["unarrived_vehicles"]),
                f"Araç toplamı tutarsız: {label}")
        require(re.fullmatch("[0-9a-f]{32}", rid), f"Koşu kimliği hatalı: {label}")
        require(float(r["continuity_pct"]) == 100, f"Süreklilik hatalı: {label}")
        for field in ("avg_travel_time_sec", "avg_travel_time_incl_unarrived_sec", "avg_speed_weighted_mps",
                      "actual_records_per_sec", "spark_records_per_sec", "wall_duration_sec"):
            require(math.isfinite(float(r[field])) and float(r[field]) >= 0, f"{field} geçersiz: {label}")
        data = windows[rid]
        require(len(data) == int(r["ch_window_rows"]) > 0, f"Pencere sayısı farklı: {label}")
        n = sum(int(x["sample_count"]) for x in data)
        require(n == int(r["expected_records"]) == int(r["acked_records"]) == int(r["processed_records"])
                and int(r["failed_records"]) == 0, f"Akışta kayıp: {label}")
        total += n
        ids = set(experiment.get("intersections", ["K1","K2","K3"]))
        span = int(r["window_sim_sec"])
        per = int(data[0]["sample_count"])
        require(span > 0 and per > 0 and n == int(r["sim_steps"]) * len(ids)
                and all(int(x["sample_count"]) == per for x in data), f"Adım sayısı yanlış: {label}")
        wanted = set(itertools.product(ids, range(span, (int(r["sim_steps"]) // per + 1) * span, span)))
        seen = {(x["intersection_id"], float(x["sim_time"])) for x in data}
        require(seen == wanted and len(data) == len(seen), f"Pencere dizisi hatalı: {label}")
        for col, metric in [("queue_length","ch_avg_queue"), ("avg_wait_time","ch_avg_wait"),
                            ("avg_speed","ch_avg_speed"), ("occupancy","ch_avg_occ")]:
            require(all(math.isfinite(float(x[col])) and float(x[col]) >= 0 for x in data),
                    f"Geçersiz pencere ölçümü: {col}, {label}")
            avg = statistics.mean(float(x[col]) for x in data)
            require(math.isclose(avg, float(r[metric]), rel_tol=1e-6, abs_tol=1e-5), f"{metric} farklı: {label}")
        for name in ("throughput", "stop_count"):
            require(sum(int(x[name]) for x in data) == int(r[name + "_total"]), f"{name} farklı: {label}")
        def switch(event):
            return (event["intersection_id"], float(event["sim_time"]), event["previous_plan"], event["new_plan"])
        applied = latencies[rid]
        require(len(applied) == int(r["plan_updates_count"])
                and Counter(map(switch, changes[rid])) == Counter(map(switch, applied)),
                f"Karar/uygulama sayısı veya planlar farklı: {label}")
        require(all(math.isfinite(float(x["e2e_latency_ms"])) and float(x["e2e_latency_ms"])>=0
                    for x in applied), f"Geçersiz gecikme: {label}")
        if r["control_mode"] == "fixed":
            require(not applied and not int(r["split_updates_count"]), f"Sabit plan değişmiş: {label}")
        events = {(e["intersection_id"], float(e["sim_time"])): e for e in applied}
        require(len(events) == len(applied) and events.keys() <= seen, f"Geçersiz değişim zamanı: {label}")
        state = {k: "FIXED_"+r["fixed_green_sec"] for k in ids}
        for window in sorted(data, key=lambda x:float(x["sim_time"])):
            junction = window["intersection_id"]
            require(window["active_plan"] == state[junction], f"Plan izi uyuşmuyor: {label}")
            event = events.get((junction, float(window["sim_time"])))
            if event:
                require(state[junction] == event["previous_plan"], f"Önceki plan farklı: {label}")
                state[junction] = event["new_plan"]
        original = raw[rid][0]
        require(all(original.get(k) == value for k, value in r.items() if not k.startswith("ch_")),
                f"Ham kayıt ve ayrıntılar farklı: {label}")
    check_summary(folder, records, latencies)
    return dict(runs=len(records), matched_routes=len(routes), records=total,
                windows=sum(map(len, windows.values())), applications=sum(map(len, latencies.values())))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path, nargs="?", default=Path("report_results/current"))
    print(json.dumps(verify(parser.parse_args().folder), indent=2))
