import argparse
import csv
import hashlib
import itertools
import json
import math
import os
import re
import statistics
import subprocess
import time
import urllib.error
import urllib.request
from datetime import datetime
from pathlib import Path

import yaml

from experiment_lock import exclusive_experiment


def load_experiment_config(config_path="config/config.yaml"):
    with open(config_path, encoding="utf-8") as f:
        return yaml.safe_load(f)


def run_cmd(cmd, env=None):
    print(f"[CMD] {' '.join(cmd)}", flush=True)
    subprocess.run(cmd, check=True, env=env)


def wait_for_services_ready(timeout_sec=90, settle_sec=2):
    checks = [
        ("traffic-spark-processor", "[OK] Spark Structured Streaming"),
        ("traffic-decision-engine", "[OK] Decision Engine hazir"),
    ]
    deadline = time.monotonic() + timeout_sec
    ready = {name: False for name, _ in checks}

    while time.monotonic() < deadline:
        for container, marker in checks:
            if ready[container]:
                continue
            running = subprocess.check_output(
                ["docker", "inspect", "-f", "{{.State.Running}}", container],
                stderr=subprocess.STDOUT,
                text=True,
                encoding="utf-8",
                errors="replace",
            ).strip().lower()
            logs = subprocess.check_output(
                ["docker", "logs", container],
                stderr=subprocess.STDOUT,
                text=True,
                encoding="utf-8",
                errors="replace",
            )
            if marker in logs and running == "true":
                ready[container] = True
                print(f"[READY] {container} hazir.", flush=True)
            elif running != "true":
                tail = "\n".join(logs.splitlines()[-20:])
                raise RuntimeError(f"{container} baslatilamadan durdu:\n{tail}")

        if all(ready.values()):
            if settle_sec > 0:
                time.sleep(settle_sec)
            return
        time.sleep(1.5)

    missing = [k for k, v in ready.items() if not v]
    raise TimeoutError(f"Servisler {timeout_sec}s icinde hazir olmadi: {missing}")


def extract_summary_from_text(text):
    summary = None
    for line in text.splitlines():
        if "[SUMMARY_JSON] " in line:
            json_part = line.split("[SUMMARY_JSON] ", 1)[1].strip()
            try:
                summary = json.loads(json_part)
            except json.JSONDecodeError:
                pass
    return summary


def run_bridge_and_capture_summary(env):
    start_cmd = ["docker", "compose", "up", "-d", "--no-deps", "--force-recreate", "sumo-bridge"]
    run_cmd(start_cmd, env=env)

    summary = None
    log_proc = subprocess.Popen(
        ["docker", "logs", "-f", "traffic-sumo-bridge"],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        encoding="utf-8",
        errors="replace",
    )
    assert log_proc.stdout is not None
    try:
        for line in log_proc.stdout:
            print(line, end="", flush=True)
            if "[SUMMARY_JSON] " in line:
                json_part = line.split("[SUMMARY_JSON] ", 1)[1].strip()
                try:
                    summary = json.loads(json_part)
                except json.JSONDecodeError:
                    pass
    finally:
        log_proc.wait(timeout=30)

    wait_out = subprocess.check_output(
        ["docker", "wait", "traffic-sumo-bridge"],
        text=True,
        encoding="utf-8",
        errors="replace",
    ).strip()
    exit_code = int(wait_out) if wait_out.isdigit() else 1
    if exit_code != 0:
        raise RuntimeError(f"traffic-sumo-bridge hata koduyla cikti: {exit_code}")

    if summary is None:
        all_logs = subprocess.check_output(
            ["docker", "logs", "traffic-sumo-bridge"],
            stderr=subprocess.STDOUT,
            text=True,
            encoding="utf-8",
            errors="replace",
        )
        summary = extract_summary_from_text(all_logs)

    if summary is None:
        raise RuntimeError("sumo-bridge [SUMMARY_JSON] ciktisi alinamadi.")
    return summary


def query_clickhouse(base_url, sql):
    req = urllib.request.Request(base_url.rstrip("/") + "/?default_format=JSON", data=sql.encode())
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            return json.load(resp)["data"]
    except urllib.error.HTTPError as exc:
        raise RuntimeError(f"ClickHouse HTTP {exc.code}: {exc.read().decode(errors='replace')}") from exc


def pct_improvement_lower_better(fx_val, ad_val):
    return ((fx_val - ad_val) / max(abs(fx_val), 1e-6)) * 100.0


def pct_improvement_higher_better(fx_val, ad_val):
    return ((ad_val - fx_val) / max(abs(fx_val), 1e-6)) * 100.0


def fmt_stats(values, decimals=2):
    vals = [float(v) for v in values if v is not None]
    if not vals:
        return "-"
    mean_v = statistics.mean(vals)
    std_v = statistics.stdev(vals) if len(vals) > 1 else 0.0
    med_v = statistics.median(vals)
    min_v = min(vals)
    max_v = max(vals)
    fmt = f"{{:.{decimals}f}}"
    return (
        f"{fmt.format(mean_v)} ± {fmt.format(std_v)} "
        f"(med {fmt.format(med_v)}, {fmt.format(min_v)}–{fmt.format(max_v)})"
    )


def generate_reports(
    run_results,
    ch_seed_rows,
    lat_rows,
    sw_rows,
    scenarios,
    modes,
    seeds,
    output_dir,
    spark_cfg,
):
    os.makedirs(output_dir, exist_ok=True)
    details_path = os.path.join(output_dir, "run_details.csv")
    csv_path = os.path.join(output_dir, "experiment_summary.csv")
    md_path = os.path.join(output_dir, "experiment_summary.md")

    # Seed bazli ClickHouse metriklerini run_results ile birlestir
    enriched_runs = []
    for rec in run_results:
        row = dict(rec)
        key = (row["scenario"], row["control_mode"], int(row["seed"]))
        ch_s = ch_seed_rows[key]
        row["ch_window_rows"] = int(ch_s["ch_window_rows"])
        for metric in ("avg_queue", "avg_wait", "avg_speed", "avg_occ"):
            row["ch_" + metric] = float(ch_s[metric])
        if not row["ch_window_rows"]:
            raise ValueError(f"Pencere verisi eksik: {key}")
        enriched_runs.append(row)

    detail_fields = [
        "scenario", "control_mode", "seed", "sim_steps",
        "departed_vehicles", "arrived_vehicles", "unarrived_vehicles",
        "avg_travel_time_sec", "avg_travel_time_incl_unarrived_sec",
        "avg_speed_weighted_mps", "throughput_total", "stop_count_total",
        "teleport_count", "plan_updates_count", "split_updates_count",
        "expected_records", "acked_records", "failed_records",
        "continuity_pct", "actual_records_per_sec", "wall_duration_sec",
        "ch_window_rows", "ch_avg_queue", "ch_avg_wait", "ch_avg_speed", "ch_avg_occ",
    ]
    if all("run_id" in row for row in enriched_runs):
        detail_fields += ["run_id", "route_sha256", "adaptive_split", "processed_records", "spark_records_per_sec",
                          "window_sim_sec", "fixed_green_sec"]
    with open(details_path, "w", newline="", encoding="utf-8") as df:
        d_writer = csv.DictWriter(df, fieldnames=detail_fields, extrasaction="ignore")
        d_writer.writeheader()
        for row in enriched_runs:
            d_writer.writerow(row)

    # Seed ortalamalarini birlestir
    grouped = {}
    for sc in scenarios:
        grouped[sc] = {}
        for mode in modes:
            subset = [x for x in enriched_runs if x["scenario"] == sc and x["control_mode"] == mode]
            if sorted(int(x["seed"]) for x in subset) != sorted(seeds):
                raise ValueError(f"Eksik veya yinelenen koşu: {sc} {mode}")
            n = len(subset)
            grouped[sc][mode] = {
                "subset": subset,
                **{m: round(statistics.mean(x["ch_" + m] for x in subset), 4 if m == "avg_occ" else 2)
                   for m in ("avg_queue", "avg_wait", "avg_speed", "avg_occ")},
                "avg_travel_time": round(sum(float(x["avg_travel_time_sec"]) for x in subset) / n, 2),
                "avg_travel_time_all": round(sum(float(x.get("avg_travel_time_incl_unarrived_sec", x["avg_travel_time_sec"])) for x in subset) / n, 2),
                "avg_speed_sumo": round(sum(float(x.get("avg_speed_weighted_mps", x["ch_avg_speed"])) for x in subset) / n, 2),
                "avg_throughput": round(sum(float(x["throughput_total"]) for x in subset) / n, 1),
                "avg_stops": round(sum(float(x["stop_count_total"]) for x in subset) / n, 1),
                "avg_arrived": round(sum(float(x["arrived_vehicles"]) for x in subset) / n, 1),
                "avg_unarrived": round(sum(float(x.get("unarrived_vehicles", 0)) for x in subset) / n, 1),
                "avg_teleport": round(sum(float(x.get("teleport_count", 0)) for x in subset) / n, 1),
                "avg_rps": round(sum(float(x["actual_records_per_sec"]) for x in subset) / n, 2),
                "avg_continuity": round(sum(float(x["continuity_pct"]) for x in subset) / n, 2),
                "avg_ch_rows": round(sum(float(x["ch_window_rows"]) for x in subset) / n, 1),
                "split_updates_total": int(sum(int(x.get("split_updates_count", 0)) for x in subset)),
            }

    seed_label = ", ".join(str(s) for s in seeds)
    span = spark_cfg.get("simulation_window_sec")

    with open(csv_path, "w", newline="", encoding="utf-8") as cf, open(md_path, "w", encoding="utf-8") as mf:
        writer = csv.writer(cf)
        writer.writerow([
            "Senaryo", "Mod", "Ort_Kuyruk", "Ort_Bekleme_Sn", "Ort_Seyahat_Sn",
            "Throughput", "Ort_Hiz_ms", "Durus_Sayisi", "Ort_Doluluk",
            "Kuyruk_Iyilesme_%", "Bekleme_Iyilesme_%", "Seyahat_Iyilesme_%",
            "Throughput_Degisim_%", "Hiz_Degisim_%", "Durus_Iyilesme_%", "Doluluk_Iyilesme_%",
            "Ort_Biten_Arac", "Ort_Tamamlanmayan_Arac", "Ort_Seyahat_Tumu_Sn",
            "Ort_Hiz_Agirlikli_SUMO", "Ort_Teleport",
            "Ort_E2E_ms", "P95_E2E_ms", "Maks_E2E_ms", "E2E_Ornek_Sayisi",
            "Kayit_Sn", "Sureklilik_%", "Ort_CH_Pencere_Satiri",
            "Toplam_Gecis", "PLAN_HIGH_Gecis", "SPLIT_Guncelleme",
        ])

        mf.write(f"# Deneysel Karşılaştırma Sonuçları ({len(seeds)} Seed Ortalaması: {seed_label})\n\n")
        mf.write("Her tohum eşit ağırlıklıdır. Yüzdeler tabloda gösterilen ortalamalar üzerinden hesaplanır.\n\n")
        mf.write("## 1. Trafik Performans Metrikleri (6 Temel Metrik + Doluluk + % Değişim)\n\n")
        mf.write(
            "| Senaryo | Mod | Ort. Kuyruk | Ort. Bekleme (sn) | Ort. Seyahat (sn) | "
            "Throughput | Ort. Hız (m/s) | Duruş Sayısı | Ort. Doluluk | "
            "Kuyruk (%) | Bekleme (%) | Seyahat (%) | Throughput (%) | Hız (%) | Duruş (%) | Doluluk (%) |\n"
        )
        mf.write(
            "| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | "
            ":---: | :---: | :---: | :---: | :---: | :---: | :---: |\n"
        )

        extra_rows_md = []
        sys_rows_md = []
        dist_rows_md = []

        for sc in scenarios:
            fx = grouped.get(sc, {}).get("fixed")
            ad = grouped.get(sc, {}).get("adaptive")
            if not fx or not ad:
                raise ValueError(f"Eşleşmeyen modlar: {sc}")

            q_imp = pct_improvement_lower_better(fx["avg_queue"], ad["avg_queue"])
            w_imp = pct_improvement_lower_better(fx["avg_wait"], ad["avg_wait"])
            t_imp = pct_improvement_lower_better(fx["avg_travel_time"], ad["avg_travel_time"])
            th_imp = pct_improvement_higher_better(fx["avg_throughput"], ad["avg_throughput"])
            sp_imp = pct_improvement_higher_better(fx["avg_speed"], ad["avg_speed"])
            st_imp = pct_improvement_lower_better(fx["avg_stops"], ad["avg_stops"])
            occ_imp = pct_improvement_lower_better(fx["avg_occ"], ad["avg_occ"])

            lat = lat_rows.get(sc, {"avg_e2e_ms": "-", "p95_e2e_ms": "-", "max_e2e_ms": "-", "e2e_samples": 0})
            sw = sw_rows.get(sc, {"total_switches": 0, "high_switches": 0})

            for m_label, m_data in [("Fixed-Time", fx), ("Adaptive", ad)]:
                is_ad = m_label == "Adaptive"
                writer.writerow([
                    sc, m_label, m_data["avg_queue"], m_data["avg_wait"], m_data["avg_travel_time"],
                    m_data["avg_throughput"], m_data["avg_speed"], m_data["avg_stops"], m_data["avg_occ"],
                    f"{q_imp:+.1f}" if is_ad else "-",
                    f"{w_imp:+.1f}" if is_ad else "-",
                    f"{t_imp:+.1f}" if is_ad else "-",
                    f"{th_imp:+.1f}" if is_ad else "-",
                    f"{sp_imp:+.1f}" if is_ad else "-",
                    f"{st_imp:+.1f}" if is_ad else "-",
                    f"{occ_imp:+.1f}" if is_ad else "-",
                    m_data["avg_arrived"], m_data["avg_unarrived"], m_data["avg_travel_time_all"],
                    m_data["avg_speed_sumo"], m_data["avg_teleport"],
                    lat["avg_e2e_ms"] if is_ad else "-",
                    lat["p95_e2e_ms"] if is_ad else "-",
                    lat["max_e2e_ms"] if is_ad else "-",
                    lat["e2e_samples"] if is_ad else 0,
                    m_data["avg_rps"], m_data["avg_continuity"], m_data["avg_ch_rows"],
                    sw["total_switches"] if is_ad else 0,
                    sw["high_switches"] if is_ad else 0,
                    m_data["split_updates_total"] if is_ad else 0,
                ])
                mf.write(
                    f"| {sc} | {m_label} | {m_data['avg_queue']} | {m_data['avg_wait']} | {m_data['avg_travel_time']} | "
                    f"{m_data['avg_throughput']} | {m_data['avg_speed']} | {m_data['avg_stops']} | {m_data['avg_occ']:.4f} | "
                    f"{f'%{q_imp:+.1f}' if is_ad else '-'} | {f'%{w_imp:+.1f}' if is_ad else '-'} | "
                    f"{f'%{t_imp:+.1f}' if is_ad else '-'} | {f'%{th_imp:+.1f}' if is_ad else '-'} | "
                    f"{f'%{sp_imp:+.1f}' if is_ad else '-'} | {f'%{st_imp:+.1f}' if is_ad else '-'} | "
                    f"{f'%{occ_imp:+.1f}' if is_ad else '-'} |\n"
                )
                extra_rows_md.append(
                    f"| {sc} | {m_label} | {m_data['avg_arrived']} | {m_data['avg_unarrived']} | "
                    f"{m_data['avg_travel_time_all']} | {m_data['avg_speed_sumo']} | {m_data['avg_teleport']} |\n"
                )
                sys_rows_md.append(
                    f"| {sc} | {m_label} | {lat['avg_e2e_ms'] if is_ad else '-'} | "
                    f"{lat['p95_e2e_ms'] if is_ad else '-'} | {lat['max_e2e_ms'] if is_ad else '-'} | "
                    f"{lat['e2e_samples'] if is_ad else 0} | {m_data['avg_rps']} | "
                    f"%{m_data['avg_continuity']} | {m_data['avg_ch_rows']} | "
                    f"{sw['total_switches'] if is_ad else 0} | {sw['high_switches'] if is_ad else 0} | "
                    f"{m_data['split_updates_total'] if is_ad else 0} |\n"
                )
                sub = m_data["subset"]
                dist_rows_md.append(
                    f"| {sc} | {m_label} | "
                    f"{fmt_stats([r['avg_travel_time_sec'] for r in sub], 2)} | "
                    f"{fmt_stats([r['ch_avg_queue'] for r in sub], 2)} | "
                    f"{fmt_stats([r['ch_avg_wait'] for r in sub], 2)} | "
                    f"{fmt_stats([r['stop_count_total'] for r in sub], 1)} | "
                    f"{fmt_stats([r.get('unarrived_vehicles', 0) for r in sub], 1)} | "
                    f"{fmt_stats([r.get('teleport_count', 0) for r in sub], 1)} |\n"
                )

        mf.write("\n## 2. Sağkalım Yanlılığı ve Ek Simülasyon Göstergeleri\n\n")
        mf.write(
            "| Senaryo | Mod | Ort. Biten Araç | Ort. Tamamlanmayan Araç | "
            "Ort. Seyahat (Kalanlar Dâhil, sn) | Ağırlıklı Hız (SUMO, m/s) | Ort. Teleport |\n"
        )
        mf.write("| :--- | :--- | :---: | :---: | :---: | :---: | :---: |\n")
        mf.writelines(extra_rows_md)

        mf.write("\n## 3. Sistem Performansı ve İki Katmanlı Sinyal Geçiş Metrikleri\n\n")
        mf.write(
            "| Senaryo | Mod | Ort. E2E (ms) | P95 E2E (ms) | Maks. E2E (ms) | E2E Örnek | "
            "Kayıt/sn | Producer ACK (%) | Ort. CH Pencere Satırı | "
            "`[PLAN]` Geçiş | `PLAN_HIGH` | `[SPLIT]` Güncelleme |\n"
        )
        mf.write("| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |\n")
        mf.writelines(sys_rows_md)

        mf.write("\n## 4. Tohum (Seed) Bazlı Dağılım (Ortalama ± Std, Medyan, Min–Maks)\n\n")
        mf.write(
            "| Senaryo | Mod | Seyahat (sn) | Kuyruk | Bekleme (sn) | Duruş Sayısı | Kalan Araç | Teleport |\n"
        )
        mf.write("| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: |\n")
        mf.writelines(dist_rows_md)

        mf.write("\n## 5. Metodolojik Notlar ve İşaret Kuralı\n\n")
        mf.write("- **Yüzde (%) işaret kuralı:** Kuyruk, Bekleme, Seyahat, Duruş ve Doluluk sütunlarında **pozitif (`+`) değer azalma/iyileşmeyi**, Throughput ve Hız sütunlarında **pozitif (`+`) değer artış/iyileşmeyi** ifade eder.\n")
        mf.write("- **Sağkalım yanlılığı (right-censoring):** `Ort. Seyahat (sn)` yalnızca simülasyonu tamamlayan (`arrived`) araçlar üzerinden hesaplanır. Bölüm 2'deki `Ort. Seyahat (Kalanlar Dâhil, sn)` ise simülasyon sonunda ağda kalan araçların geçen süresini alt sınır olarak içerir.\n")
        mf.write("- **Süreklilik kapsamı:** `Producer ACK (%)` yalnızca `SUMO -> Kafka Producer` iletimini ölçer. `Spark -> ClickHouse` hattı ayrıca `Ort. CH Pencere Satırı` sütunuyla doğrulanır.\n")
        mf.write("- Uçtan uca gecikme, pencerenin son ölçümünden planın TraCI ile uygulanmasına kadar geçen gerçek süredir. Yerel süre güncellemeleri bu ölçüme girmez.\n")
        if span:
            mf.write(f"- Spark her {span} simülasyon saniyesinde tam bir pencere üretir. Her ölçüm yalnızca bir pencerede sayılır.\n")
            mf.write(f"- İki mod aynı {enriched_runs[0]['fixed_green_sec']} saniyelik sabit yeşille başlar. Adaptif modda ilk pencere bitince orta plana geçiş de uygulama sayısına dahildir.\n")
        else:
            mf.write("- Arşivde 10 gerçek saniyelik pencereler 5 saniye kayar. Geçiş ve duruş toplamları SUMO’dan alınır.\n")

        if all(r.get("processed_records") is not None for r in enriched_runs):
            mf.write("\n## 6. Akış doğrulaması\n\n")
            mf.write("| Senaryo | Mod | Kafka ACK | Spark kayıt | İşlenen kayıt/sn |\n|---|---|---:|---:|---:|\n")
            for sc in scenarios:
                for mode in modes:
                    data = grouped[sc][mode]["subset"]
                    rate = statistics.mean(float(r["spark_records_per_sec"]) for r in data)
                    mf.write(f"| {sc} | {mode} | {sum(r['acked_records'] for r in data)} | "
                             f"{sum(r['processed_records'] for r in data)} | {rate:.2f} |\n")
            mf.write("\nSpark hızı, ilk üretimden son pencerenin yazılmasına kadar geçen gerçek süreyi içerir.\n")

    print(f"\n[OK] Rapor tablolari olusturuldu: {md_path}, {csv_path} ve {details_path}", flush=True)


def prepare():
    run_cmd(["docker", "compose", "up", "-d", "kafka", "clickhouse", "schema-init", "grafana"])
    run_cmd(["docker", "compose", "build", "spark-processor", "decision-engine", "sumo-bridge"])


def read_metrics(cfg, summary):
    """Beklenen pencere kapsamı oluşmadan bir koşuyu başarılı sayma."""
    run_id = summary["run_id"]
    if not re.fullmatch("[a-f0-9]{32}", run_id):
        raise ValueError("Geçersiz koşu kimliği")
    url = os.getenv("CLICKHOUSE_URL", cfg["clickhouse"]["host_url"])
    db = cfg["clickhouse"]["database"]
    tables = cfg["clickhouse"]["tables"]
    span = cfg["spark"]["simulation_window_sec"]
    sim = cfg["simulation"]
    expected_windows = sim["duration_sec"] // span * len(sim["intersections"])
    samples_per_window = int(span / sim["step_length_sec"])
    sql = f"""
        SELECT count() AS ch_window_rows, uniqExact(intersection_id) AS junctions,
               uniqExact(tuple(intersection_id,sim_time)) AS distinct_windows,
               countIf(sample_count != {samples_per_window} OR sim_time < {span}
                       OR sim_time > {sim['duration_sec']} OR modulo(toInt64(sim_time), {span}) != 0) AS invalid,
               sum(sample_count) AS samples, avg(queue_length) AS avg_queue,
               avg(avg_wait_time) AS avg_wait, avg(avg_speed) AS avg_speed,
               avg(occupancy) AS avg_occ, toUnixTimestamp64Milli(max(event_time)) AS last_ms
        FROM {db}.{tables['intersection_metrics']} WHERE run_id = '{run_id}'
    """
    target = int(summary["expected_records"])
    deadline = time.monotonic() + cfg["experiment"]["drain_timeout_sec"]
    while True:
        row = query_clickhouse(url, sql)[0]
        samples = int(row["samples"])
        if int(row["invalid"]):
            raise RuntimeError(f"Geçersiz adım sayısı veya pencere sınırı: {run_id}")
        if samples > target or int(row["ch_window_rows"]) != int(row["distinct_windows"]):
            raise RuntimeError(f"Yinelenen Spark penceresi: {run_id}")
        if (samples == target and int(row["junctions"]) == len(sim["intersections"])
                and int(row["ch_window_rows"]) == expected_windows):
            break
        if time.monotonic() >= deadline:
            raise TimeoutError(f"Eksik Spark verisi {run_id}: {samples}/{target} pencere örneği")
        time.sleep(1)
    summary["processed_records"] = samples
    elapsed = (int(row["last_ms"]) - summary["first_emitted_at_ms"]) / 1000
    summary["spark_records_per_sec"] = round(summary["processed_records"] / elapsed, 2)
    events = query_clickhouse(url, f"""
        SELECT e2e_latency_ms, new_plan FROM {db}.{tables['system_latency_logs']}
        WHERE run_id = '{run_id}' ORDER BY event_time
    """)
    if len(events) != summary["plan_updates_count"]:
        raise RuntimeError(f"Uygulanan plan ve gecikme sayısı farklı: {run_id}")
    return row, events


def run_case(cfg, scenario, mode, seed):
    exp = cfg["experiment"]
    base_mode = "adaptive" if mode == "plan_only" else mode
    split = mode == "adaptive" and cfg["decision_engine"]["adaptive_split"]["enabled"]
    env = dict(os.environ, SCENARIO=scenario, CONTROL_MODE=base_mode, RANDOM_SEED=str(seed),
               ADAPTIVE_SPLIT=str(split).lower(),
               FIXED_GREEN_SEC=str(cfg["simulation"]["fixed_green_sec"]),
               STEP_DELAY_SEC=str(exp["step_delay_sec"]))
    run_cmd(["docker", "compose", "up", "-d", "--no-deps", "--force-recreate",
             "spark-processor", "decision-engine"], env=env)
    wait_for_services_ready(exp["ready_timeout_sec"], exp["settle_wait_sec"])
    summary = run_bridge_and_capture_summary(env)
    actual = (summary["scenario"], summary["control_mode"], summary["seed"], summary["adaptive_split"])
    if actual != (scenario, base_mode, seed, split):
        raise RuntimeError(f"Koşu ayarları eşleşmedi: {actual}")
    sim = cfg["simulation"]
    if summary["fixed_green_sec"] != sim["fixed_green_sec"]:
        raise RuntimeError("Başlangıç yeşil süreleri farklı.")
    expected = math.ceil(sim["duration_sec"] / sim["step_length_sec"]) * len(sim["intersections"])
    if summary["failed_records"] or summary["expected_records"] != expected or summary["acked_records"] != expected:
        raise RuntimeError(f"Telemetri eksik: {summary}")
    metrics, events = read_metrics(cfg, summary)
    summary["control_mode"] = mode
    return summary, metrics, events


def event_stats(scenarios, by_scenario, high_plan):
    latencies, switches = {}, {}
    for sc in scenarios:
        events = by_scenario[sc]
        delays = sorted(float(e["e2e_latency_ms"]) for e in events)
        switches[sc] = {"total_switches": len(events),
                        "high_switches": sum(e.get("new_plan") == high_plan for e in events)}
        if delays:
            pos = .95 * (len(delays) - 1)
            lo = math.floor(pos)
            p95 = delays[lo] + (pos - lo) * (delays[math.ceil(pos)] - delays[lo])
            latencies[sc] = {"avg_e2e_ms": round(statistics.mean(delays), 1),
                             "p95_e2e_ms": round(p95, 1), "max_e2e_ms": round(max(delays), 1),
                             "e2e_samples": len(delays)}
    return latencies, switches


def fingerprint(cfg):
    # Özeti aynı görünen fakat farklı kod veya haritayla üretilen sonuçları karıştırma.
    h = hashlib.sha256(json.dumps(cfg, sort_keys=True).encode())
    inputs = [Path(cfg["map"][name]) for name in ("net_file", "metadata_file")]
    inputs += [Path("sumo_net/generate_scenarios.py"), Path("clickhouse/init.sql"), Path("docker-compose.yml")]
    inputs += list(Path("services").glob("*/*.py")) + list(Path("services").glob("*/requirements.txt"))
    for path in sorted(inputs):
        h.update(path.as_posix().encode())
        h.update(path.read_bytes().replace(b"\r\n", b"\n"))
    return h.hexdigest()


def export_observations(cfg, runs, out):
    ids = [r["run_id"] for r in runs]
    if not ids or any(not re.fullmatch("[a-f0-9]{32}", rid) for rid in ids):
        raise ValueError("Koşu kimliği eksik veya geçersiz.")
    ch = cfg["clickhouse"]
    url = os.getenv("CLICKHOUSE_URL", ch["host_url"])
    selected = ", ".join(f"'{rid}'" for rid in ids)
    for name, table in ch["tables"].items():
        sql = f"SELECT * FROM {ch['database']}.{table} WHERE run_id IN ({selected}) ORDER BY event_time, intersection_id"
        rows = query_clickhouse(url, sql)
        if rows:
            with (out / f"{name}.csv").open("w", encoding="utf-8", newline="") as f:
                writer = csv.DictWriter(f, fieldnames=list(rows[0]))
                writer.writeheader()
                writer.writerows(rows)


def main():
    cfg = load_experiment_config()
    exp = cfg["experiment"]
    parser = argparse.ArgumentParser(description="Sabit ve adaptif kontrolü aynı rotalarda karşılaştır.")
    parser.add_argument("--scenario", choices=cfg["scenarios"])
    parser.add_argument("--seed", type=int, nargs="+", help="Bir veya daha fazla tohum")
    parser.add_argument("--fixed-green", type=int, help="Her iki modun başlangıç yeşil süresi (sn)")
    parser.add_argument("--resume", type=Path, help="Aynı seçeneklerle yarım kalan çıktı klasöründen sürdür")
    parser.add_argument("--dry-run", action="store_true", help="Yalnızca deney listesini göster.")
    args = parser.parse_args()
    if args.fixed_green is not None:
        if args.fixed_green <= 0:
            parser.error("Yeşil süresi pozitif olmalı.")
        cfg["simulation"]["fixed_green_sec"] = args.fixed_green
    scenarios = [args.scenario] if args.scenario else exp["scenarios"]
    seeds = args.seed or exp["seeds"]
    modes = exp["modes"]
    if sorted(modes) != ["adaptive", "fixed"] or len(set(seeds)) != len(seeds) or any(s < 0 for s in seeds):
        parser.error("Her tohum için bir sabit ve bir adaptif koşu seçin.")
    cases = list(itertools.product(scenarios, modes, seeds))
    if args.dry_run:
        for case in cases:
            print(*case)
        return

    with exclusive_experiment():
        run_matrix(parser, args, cfg, cases, scenarios, modes, seeds)


def run_matrix(parser, args, cfg, cases, scenarios, modes, seeds):
    exp = cfg["experiment"]
    out = args.resume or Path(exp["output_dir"]) / datetime.now().strftime("%Y%m%d-%H%M%S-%f")
    manifest = dict(fingerprint=fingerprint(cfg), scenarios=scenarios, modes=modes, seeds=seeds,
                    intersections=cfg['simulation']['intersections'],
                    fixed_green_sec=cfg["simulation"]["fixed_green_sec"])
    manifest_path = out / "experiment.json"
    if args.resume:
        if json.loads(manifest_path.read_text(encoding="utf-8")) != manifest:
            parser.error("Ayarlar, kod, ağ veya seçilen koşular değişmiş. Yeni bir deney başlatın.")
    else:
        out.mkdir(parents=True)
        manifest_path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")

    print(f"[OUTPUT] {out}", flush=True)
    prepare()
    runs, metrics, routes = [], {}, {}
    events = {s: [] for s in scenarios}
    for sc, mode, seed in cases:
        checkpoint = out / f"{sc}_{mode}_{seed}.json"
        if args.resume and checkpoint.exists():
            summary = json.loads(checkpoint.read_text(encoding="utf-8"))
            if (summary["scenario"], summary["control_mode"], summary["seed"]) != (sc, mode, seed):
                raise RuntimeError(f"Yanlış koşu: {checkpoint}")
            row, applied = read_metrics(cfg, summary)
            print(f"[RESUME] {checkpoint}", flush=True)
        else:
            summary, row, applied = run_case(cfg, sc, mode, seed)
            temp = checkpoint.with_suffix(".tmp")
            temp.write_text(json.dumps(summary, indent=2), encoding="utf-8")
            temp.replace(checkpoint)
            time.sleep(exp["cooldown_wait_sec"])
        if routes.setdefault((sc, seed), summary["route_sha256"]) != summary["route_sha256"]:
            raise RuntimeError(f"Rotalar farklı: {sc}/{seed}")
        runs.append(summary)
        metrics[sc, mode, seed] = row
        events[sc].extend(applied)
        with (out / "run_details_raw.csv").open("w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=list(summary))
            writer.writeheader()
            writer.writerows(runs)
    lat, sw = event_stats(scenarios, events, cfg["decision_engine"]["signal_plans"]["HIGH"]["plan_id"])
    export_observations(cfg, runs, out)
    generate_reports(runs, metrics, lat, sw, scenarios, modes, seeds, out, cfg["spark"])
    from verify_results import verify
    print("[VERIFIED]", json.dumps(verify(out)), flush=True)


if __name__ == "__main__":
    main()
