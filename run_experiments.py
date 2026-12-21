import csv
import json
import os
import subprocess
import time
import urllib.request

SCENARIOS = ["S1", "S2", "S3"]
MODES = ["fixed", "adaptive"]
SEEDS = [42, 101, 2026]


def run_cmd(cmd, env=None):
    print(f"[CMD] {' '.join(cmd)}", flush=True)
    subprocess.run(cmd, check=True, env=env)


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


def exec_clickhouse(sql):
    url = "http://localhost:8123/"
    req = urllib.request.Request(url, data=sql.encode("utf-8"))
    with urllib.request.urlopen(req, timeout=30) as resp:
        return resp.read().decode("utf-8")


def query_clickhouse(sql):
    url = "http://localhost:8123/?default_format=JSON"
    req = urllib.request.Request(url, data=sql.encode("utf-8"))
    with urllib.request.urlopen(req, timeout=30) as resp:
        payload = json.loads(resp.read().decode("utf-8"))
    return payload.get("data", [])


def wait_for_clickhouse(retries=30):
    for attempt in range(1, retries + 1):
        try:
            exec_clickhouse("SELECT 1")
            return
        except Exception:
            if attempt == retries:
                raise
            time.sleep(2)


def pct_improvement_lower_better(fx_val, ad_val):
    return ((fx_val - ad_val) / max(fx_val, 0.01)) * 100.0


def pct_improvement_higher_better(fx_val, ad_val):
    return ((ad_val - fx_val) / max(fx_val, 0.01)) * 100.0


def main():
    os.makedirs("report_results", exist_ok=True)
    details_path = "report_results/run_details.csv"
    csv_path = "report_results/experiment_summary.csv"
    md_path = "report_results/experiment_summary.md"

    # 1. Altyapiyi baslat ve 3 uygulama imajini guncel kodlarla yeniden derle
    run_cmd(["docker", "compose", "up", "-d", "--build", "kafka", "clickhouse", "grafana"])
    run_cmd(["docker", "compose", "build", "spark-processor", "decision-engine", "sumo-bridge"])
    wait_for_clickhouse()

    # 2. Onceki test verilerinin ortalamaya karismamasi icin tablolari temizle
    print("[INIT] ClickHouse deney tablolari temizleniyor...", flush=True)
    for tbl in ["intersection_metrics", "signal_plan_changes", "system_latency_logs"]:
        exec_clickhouse(f"TRUNCATE TABLE traffic_db.{tbl}")

    # 3. Her kosunun ham SUMO ciktisini aninda CSV'ye yaz
    run_results = []
    detail_fields = [
        "scenario", "control_mode", "seed", "sim_steps", "arrived_vehicles",
        "avg_travel_time_sec", "throughput_total", "stop_count_total",
        "expected_records", "acked_records", "failed_records",
        "continuity_pct", "actual_records_per_sec", "wall_duration_sec",
    ]
    with open(details_path, "w", newline="", encoding="utf-8") as df:
        d_writer = csv.DictWriter(df, fieldnames=detail_fields)
        d_writer.writeheader()

        for scenario in SCENARIOS:
            for mode in MODES:
                for seed in SEEDS:
                    print(f"\n=== DENEY BASLIYOR: Senaryo={scenario} | Mod={mode} | Seed={seed} ===", flush=True)
                    env = os.environ.copy()
                    env["SCENARIO"] = scenario
                    env["CONTROL_MODE"] = mode
                    env["RANDOM_SEED"] = str(seed)

                    run_cmd(
                        ["docker", "compose", "up", "-d", "--no-deps", "--force-recreate", "spark-processor", "decision-engine"],
                        env=env,
                    )
                    time.sleep(15)

                    summary = run_bridge_and_capture_summary(env=env)
                    run_results.append(summary)
                    d_writer.writerow(summary)
                    df.flush()
                    time.sleep(4)

    # 4. Spark pencere metriklerini (kuyruk, bekleme, hiz, doluluk) ClickHouse'dan cek
    ch_sql = """
    SELECT
        scenario,
        control_mode,
        round(avg(queue_length), 2) AS avg_queue,
        round(avg(avg_wait_time), 2) AS avg_wait,
        round(avg(avg_speed), 2) AS avg_speed,
        round(avg(occupancy), 4) AS avg_occ
    FROM traffic_db.intersection_metrics
    GROUP BY scenario, control_mode
    ORDER BY scenario, control_mode
    """
    ch_rows = {}
    for r in query_clickhouse(ch_sql):
        ch_rows.setdefault(r["scenario"], {})[r["control_mode"]] = r

    lat_sql = """
    SELECT
        scenario,
        round(avg(e2e_latency_ms), 1) AS avg_e2e_ms,
        round(max(e2e_latency_ms), 1) AS max_e2e_ms
    FROM traffic_db.system_latency_logs
    WHERE control_mode = 'adaptive'
    GROUP BY scenario
    """
    lat_rows = {r["scenario"]: r for r in query_clickhouse(lat_sql)}

    sw_sql = """
    SELECT
        scenario,
        count() AS total_switches,
        countIf(new_plan = 'PLAN_HIGH') AS high_switches,
        countIf(new_plan = 'PLAN_MEDIUM') AS med_switches,
        countIf(new_plan = 'PLAN_LOW') AS low_switches
    FROM traffic_db.signal_plan_changes
    GROUP BY scenario
    """
    sw_rows = {r["scenario"]: r for r in query_clickhouse(sw_sql)}

    # 5. Seed ortalamalarini birlestir
    grouped = {}
    for sc in SCENARIOS:
        grouped[sc] = {}
        for mode in MODES:
            subset = [x for x in run_results if x["scenario"] == sc and x["control_mode"] == mode]
            if not subset or mode not in ch_rows.get(sc, {}):
                continue
            ch_m = ch_rows[sc][mode]
            n = len(subset)
            grouped[sc][mode] = {
                "avg_queue": ch_m["avg_queue"],
                "avg_wait": ch_m["avg_wait"],
                "avg_speed": ch_m["avg_speed"],
                "avg_occ": ch_m["avg_occ"],
                "avg_travel_time": round(sum(x["avg_travel_time_sec"] for x in subset) / n, 2),
                "avg_throughput": round(sum(x["throughput_total"] for x in subset) / n, 1),
                "avg_stops": round(sum(x["stop_count_total"] for x in subset) / n, 1),
                "avg_arrived": round(sum(x["arrived_vehicles"] for x in subset) / n, 1),
                "avg_rps": round(sum(x["actual_records_per_sec"] for x in subset) / n, 2),
                "avg_continuity": round(sum(x["continuity_pct"] for x in subset) / n, 2),
            }

    # 6. CSV ve Markdown ozet tablolarini olustur
    with open(csv_path, "w", newline="", encoding="utf-8") as cf, open(md_path, "w", encoding="utf-8") as mf:
        writer = csv.writer(cf)
        writer.writerow([
            "Senaryo", "Mod", "Ort_Kuyruk", "Ort_Bekleme_Sn", "Ort_Seyahat_Sn",
            "Throughput", "Ort_Hiz_ms", "Durus_Sayisi", "Ort_Doluluk",
            "Kuyruk_Iyilesme_%", "Bekleme_Iyilesme_%", "Seyahat_Iyilesme_%",
            "Throughput_Degisim_%", "Hiz_Degisim_%", "Durus_Iyilesme_%",
            "Ort_E2E_ms", "Maks_E2E_ms", "Kayit_Sn", "Sureklilik_%",
            "Toplam_Gecis_3Seed", "PLAN_HIGH_Gecis_3Seed",
        ])

        mf.write("# Deneysel Karsilastirma Sonuclari (3 Seed Ortalamasi: 42, 101, 2026)\n\n")
        mf.write("## 1. Trafik Performans Metrikleri (6 Temel Metrik + % Degisim)\n\n")
        mf.write(
            "| Senaryo | Mod | Ort. Kuyruk | Ort. Bekleme (sn) | Ort. Seyahat (sn) | "
            "Throughput | Ort. Hiz (m/s) | Durus Sayisi | Kuyruk (%) | Bekleme (%) | "
            "Seyahat (%) | Throughput (%) | Hiz (%) | Durus (%) |\n"
        )
        mf.write("| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |\n")

        sys_rows_md = []
        for sc in SCENARIOS:
            fx = grouped.get(sc, {}).get("fixed")
            ad = grouped.get(sc, {}).get("adaptive")
            if not fx or not ad:
                continue

            q_imp = pct_improvement_lower_better(fx["avg_queue"], ad["avg_queue"])
            w_imp = pct_improvement_lower_better(fx["avg_wait"], ad["avg_wait"])
            t_imp = pct_improvement_lower_better(fx["avg_travel_time"], ad["avg_travel_time"])
            th_imp = pct_improvement_higher_better(fx["avg_throughput"], ad["avg_throughput"])
            sp_imp = pct_improvement_higher_better(fx["avg_speed"], ad["avg_speed"])
            st_imp = pct_improvement_lower_better(fx["avg_stops"], ad["avg_stops"])

            lat = lat_rows.get(sc, {"avg_e2e_ms": 0.0, "max_e2e_ms": 0.0})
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
                    lat["avg_e2e_ms"] if is_ad else 0,
                    lat["max_e2e_ms"] if is_ad else 0,
                    m_data["avg_rps"],
                    m_data["avg_continuity"],
                    sw["total_switches"] if is_ad else 0,
                    sw["high_switches"] if is_ad else 0,
                ])
                mf.write(
                    f"| {sc} | {m_label} | {m_data['avg_queue']} | {m_data['avg_wait']} | {m_data['avg_travel_time']} | "
                    f"{m_data['avg_throughput']} | {m_data['avg_speed']} | {m_data['avg_stops']} | "
                    f"{f'%{q_imp:+.1f}' if is_ad else '-'} | {f'%{w_imp:+.1f}' if is_ad else '-'} | "
                    f"{f'%{t_imp:+.1f}' if is_ad else '-'} | {f'%{th_imp:+.1f}' if is_ad else '-'} | "
                    f"{f'%{sp_imp:+.1f}' if is_ad else '-'} | {f'%{st_imp:+.1f}' if is_ad else '-'} |\n"
                )
                sys_rows_md.append(
                    f"| {sc} | {m_label} | {lat['avg_e2e_ms'] if is_ad else '-'} | "
                    f"{lat['max_e2e_ms'] if is_ad else '-'} | {m_data['avg_rps']} | "
                    f"%{m_data['avg_continuity']} | {sw['total_switches'] if is_ad else 0} | "
                    f"{sw['high_switches'] if is_ad else 0} |\n"
                )

        mf.write("\n## 2. Sistem Performans ve Sinyal Gecis Metrikleri (3 Sistem Metrigi)\n\n")
        mf.write("| Senaryo | Mod | Ort. E2E (ms) | Maks. E2E (ms) | Kayit/sn | Sureklilik (%) | Toplam Gecis (3 Seed) | PLAN_HIGH Gecis (3 Seed) |\n")
        mf.write("| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: |\n")
        mf.writelines(sys_rows_md)

    print(f"\n[OK] Rapor tablolari olusturuldu: {md_path}, {csv_path} ve {details_path}", flush=True)


if __name__ == "__main__":
    main()
