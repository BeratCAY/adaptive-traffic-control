import csv
import json
import os
import statistics
import subprocess
import time
import urllib.request

try:
    import yaml
except ImportError:
    yaml = None

DEFAULT_CONFIG = {
    "clickhouse": {
        "host_url": "http://localhost:8123",
        "database": "traffic_db",
        "tables": {
            "intersection_metrics": "intersection_metrics",
            "signal_plan_changes": "signal_plan_changes",
            "system_latency_logs": "system_latency_logs",
        },
    },
    "spark": {
        "window_duration": "10 seconds",
        "slide_duration": "5 seconds",
        "watermark_delay": "2 seconds",
        "trigger_interval": "3 seconds",
    },
    "experiment": {
        "scenarios": ["S1", "S2", "S3"],
        "modes": ["fixed", "adaptive"],
        "seeds": [42, 101, 2026],
        "output_dir": "report_results",
        "ready_timeout_sec": 90,
        "settle_wait_sec": 2,
        "cooldown_wait_sec": 4,
    },
}


def load_experiment_config(config_path):
    if yaml is not None and os.path.exists(config_path):
        with open(config_path, "r", encoding="utf-8") as f:
            loaded = yaml.safe_load(f) or {}
        return loaded
    if yaml is None:
        print("[WARN] PyYAML bulunamadi; varsayilan deney ayarlari kullaniliyor.", flush=True)
    else:
        print(f"[WARN] Yapilandirma dosyasi bulunamadi ({config_path}); varsayilanlar kullaniliyor.", flush=True)
    return DEFAULT_CONFIG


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
            if marker in logs:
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


def exec_clickhouse(base_url, sql):
    url = base_url.rstrip("/") + "/"
    req = urllib.request.Request(url, data=sql.encode("utf-8"))
    with urllib.request.urlopen(req, timeout=30) as resp:
        return resp.read().decode("utf-8")


def query_clickhouse(base_url, sql):
    url = base_url.rstrip("/") + "/?default_format=JSON"
    req = urllib.request.Request(url, data=sql.encode("utf-8"))
    with urllib.request.urlopen(req, timeout=30) as resp:
        payload = json.loads(resp.read().decode("utf-8"))
    return payload.get("data", [])


def wait_for_clickhouse(base_url, retries=30):
    for attempt in range(1, retries + 1):
        try:
            exec_clickhouse(base_url, "SELECT 1")
            return
        except Exception:
            if attempt == retries:
                raise
            time.sleep(2)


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
    ch_rows,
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
        ch_s = ch_seed_rows.get(key, {})
        row["ch_window_rows"] = int(ch_s.get("ch_window_rows", 0))
        row["ch_avg_queue"] = ch_s.get("avg_queue", 0.0)
        row["ch_avg_wait"] = ch_s.get("avg_wait", 0.0)
        row["ch_avg_speed"] = ch_s.get("avg_speed", 0.0)
        row["ch_avg_occ"] = ch_s.get("avg_occ", 0.0)
        if row["ch_window_rows"] == 0:
            print(
                f"[WARN] ClickHouse intersection_metrics bos gorunuyor: {key}",
                flush=True,
            )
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
            if not subset or mode not in ch_rows.get(sc, {}):
                continue
            ch_m = ch_rows[sc][mode]
            n = len(subset)
            grouped[sc][mode] = {
                "subset": subset,
                "avg_queue": float(ch_m["avg_queue"]),
                "avg_wait": float(ch_m["avg_wait"]),
                "avg_speed": float(ch_m["avg_speed"]),
                "avg_occ": float(ch_m["avg_occ"]),
                "avg_travel_time": round(sum(float(x["avg_travel_time_sec"]) for x in subset) / n, 2),
                "avg_travel_time_all": round(sum(float(x.get("avg_travel_time_incl_unarrived_sec", x["avg_travel_time_sec"])) for x in subset) / n, 2),
                "avg_speed_sumo": round(sum(float(x.get("avg_speed_weighted_mps", ch_m["avg_speed"])) for x in subset) / n, 2),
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
    w_dur = spark_cfg.get("window_duration", "10 seconds")
    s_dur = spark_cfg.get("slide_duration", "5 seconds")
    wm_dur = spark_cfg.get("watermark_delay", "2 seconds")
    tr_dur = spark_cfg.get("trigger_interval", "3 seconds")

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
            "Toplam_Gecis_3Seed", "PLAN_HIGH_Gecis_3Seed", "SPLIT_Guncelleme_3Seed",
        ])

        mf.write(f"# Deneysel Karşılaştırma Sonuçları ({len(seeds)} Seed Ortalaması: {seed_label})\n\n")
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
                continue

            q_imp = pct_improvement_lower_better(fx["avg_queue"], ad["avg_queue"])
            w_imp = pct_improvement_lower_better(fx["avg_wait"], ad["avg_wait"])
            t_imp = pct_improvement_lower_better(fx["avg_travel_time"], ad["avg_travel_time"])
            th_imp = pct_improvement_higher_better(fx["avg_throughput"], ad["avg_throughput"])
            sp_imp = pct_improvement_higher_better(fx["avg_speed"], ad["avg_speed"])
            st_imp = pct_improvement_lower_better(fx["avg_stops"], ad["avg_stops"])
            occ_imp = pct_improvement_lower_better(fx["avg_occ"], ad["avg_occ"])

            lat = lat_rows.get(sc, {"avg_e2e_ms": 0.0, "p95_e2e_ms": 0.0, "max_e2e_ms": 0.0, "e2e_samples": 0})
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
                    lat["avg_e2e_ms"] if is_ad else 0,
                    lat["p95_e2e_ms"] if is_ad else 0,
                    lat["max_e2e_ms"] if is_ad else 0,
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
        mf.write("- **Sağkalım yanlılığı (right-censoring):** `Ort. Seyahat (sn)` yalnızca simülasyonu tamamlayan (`arrived`) araçlar üzerinden hesaplanır; Bölüm 2'deki `Ort. Seyahat (Kalanlar Dâhil, sn)` ise simülasyon sonunda ağda kalan araçların geçen süresini alt sınır olarak içerir.\n")
        mf.write("- **Süreklilik kapsamı:** `Producer ACK (%)` yalnızca `SUMO -> Kafka Producer` iletimini ölçer; `Spark -> ClickHouse` hattı ayrıca `Ort. CH Pencere Satırı` sütunuyla doğrulanır.\n")
        mf.write(f"- **Uçtan uca (E2E) gecikme tabanı:** Yalnızca merkezi `[PLAN]` geçiş anlarında ölçülür ve Spark `append` modundaki `watermark ({wm_dur}) + trigger ({tr_dur})` pencere kapanış tabanını içerir.\n")
        mf.write("- **İki katmanlı kontrol mimarisi:** Merkezi `decision-engine` katmanı `[PLAN]` (`LOW/MEDIUM/HIGH`) seçimini Kafka/Spark üzerinden yapar; yerel `sumo-bridge` aktüatör katmanı ise aktif planın toplam yeşil bütçesi içinde periyodik `[SPLIT]` dengelemesi uygular.\n")
        mf.write(f"- **Örtüşen pencere uyarısı:** Spark `{w_dur}` pencere / `{s_dur}` kaydırma kullandığı için her saniyelik kayıt iki pencerede yer alır; Grafana panellerinde `SUM` yerine `AVG` kullanılmalıdır.\n")

    print(f"\n[OK] Rapor tablolari olusturuldu: {md_path}, {csv_path} ve {details_path}", flush=True)


def main():
    config_path = os.getenv("CONFIG_PATH", os.path.join("config", "config.yaml"))
    cfg = load_experiment_config(config_path)

    ch_cfg = cfg.get("clickhouse", {})
    ch_url = os.getenv("CLICKHOUSE_URL", ch_cfg.get("host_url", "http://localhost:8123"))
    ch_db = os.getenv("CLICKHOUSE_DB", ch_cfg.get("database", "traffic_db"))
    ch_tables = ch_cfg.get("tables", {})
    metrics_tbl = ch_tables.get("intersection_metrics", "intersection_metrics")
    changes_tbl = ch_tables.get("signal_plan_changes", "signal_plan_changes")
    latency_tbl = ch_tables.get("system_latency_logs", "system_latency_logs")

    exp_cfg = cfg.get("experiment", {})
    scenarios = exp_cfg.get("scenarios", ["S1", "S2", "S3"])
    modes = exp_cfg.get("modes", ["fixed", "adaptive"])
    seeds = exp_cfg.get("seeds", [42, 101, 2026])
    output_dir = exp_cfg.get("output_dir", "report_results")
    ready_timeout_sec = int(exp_cfg.get("ready_timeout_sec", 90))
    settle_wait_sec = float(exp_cfg.get("settle_wait_sec", 2))
    cooldown_wait_sec = float(exp_cfg.get("cooldown_wait_sec", 4))
    spark_cfg = cfg.get("spark", {})

    os.makedirs(output_dir, exist_ok=True)
    raw_details_path = os.path.join(output_dir, "run_details_raw.csv")

    # 1. Altyapiyi baslat ve 3 uygulama imajini guncel kodlarla yeniden derle
    run_cmd(["docker", "compose", "up", "-d", "kafka", "clickhouse", "grafana"])
    run_cmd(["docker", "compose", "build", "spark-processor", "decision-engine", "sumo-bridge"])
    wait_for_clickhouse(ch_url)

    # 2. Onceki test verilerinin ortalamaya karismamasi icin tablolari temizle
    print("[INIT] ClickHouse deney tablolari temizleniyor...", flush=True)
    for tbl in [metrics_tbl, changes_tbl, latency_tbl]:
        exec_clickhouse(ch_url, f"TRUNCATE TABLE {ch_db}.{tbl}")

    # 3. Her kosunun ham SUMO ciktisini aninda diske yaz
    run_results = []
    raw_fields = [
        "scenario", "control_mode", "seed", "sim_steps",
        "departed_vehicles", "arrived_vehicles", "unarrived_vehicles",
        "avg_travel_time_sec", "avg_travel_time_incl_unarrived_sec",
        "avg_speed_weighted_mps", "throughput_total", "stop_count_total",
        "teleport_count", "plan_updates_count", "split_updates_count",
        "expected_records", "acked_records", "failed_records",
        "continuity_pct", "actual_records_per_sec", "wall_duration_sec",
    ]
    with open(raw_details_path, "w", newline="", encoding="utf-8") as df:
        d_writer = csv.DictWriter(df, fieldnames=raw_fields, extrasaction="ignore")
        d_writer.writeheader()

        for scenario in scenarios:
            for mode in modes:
                for seed in seeds:
                    print(f"\n=== DENEY BASLIYOR: Senaryo={scenario} | Mod={mode} | Seed={seed} ===", flush=True)
                    env = os.environ.copy()
                    env["SCENARIO"] = scenario
                    env["CONTROL_MODE"] = mode
                    env["RANDOM_SEED"] = str(seed)

                    run_cmd(
                        ["docker", "compose", "up", "-d", "--no-deps", "--force-recreate", "spark-processor", "decision-engine"],
                        env=env,
                    )
                    wait_for_services_ready(timeout_sec=ready_timeout_sec, settle_sec=settle_wait_sec)

                    summary = run_bridge_and_capture_summary(env=env)
                    run_results.append(summary)
                    d_writer.writerow(summary)
                    df.flush()
                    if cooldown_wait_sec > 0:
                        time.sleep(cooldown_wait_sec)

    # 4. Spark pencere metriklerini (senaryo/mod ve seed bazli) ClickHouse'dan cek
    ch_sql = f"""
    SELECT
        scenario,
        control_mode,
        round(avg(queue_length), 2) AS avg_queue,
        round(avg(avg_wait_time), 2) AS avg_wait,
        round(avg(avg_speed), 2) AS avg_speed,
        round(avg(occupancy), 4) AS avg_occ
    FROM {ch_db}.{metrics_tbl}
    GROUP BY scenario, control_mode
    ORDER BY scenario, control_mode
    """
    ch_rows = {}
    for r in query_clickhouse(ch_url, ch_sql):
        ch_rows.setdefault(r["scenario"], {})[r["control_mode"]] = r

    ch_seed_sql = f"""
    SELECT
        scenario,
        control_mode,
        seed,
        count() AS ch_window_rows,
        round(avg(queue_length), 2) AS avg_queue,
        round(avg(avg_wait_time), 2) AS avg_wait,
        round(avg(avg_speed), 2) AS avg_speed,
        round(avg(occupancy), 4) AS avg_occ
    FROM {ch_db}.{metrics_tbl}
    GROUP BY scenario, control_mode, seed
    ORDER BY scenario, control_mode, seed
    """
    ch_seed_rows = {}
    for r in query_clickhouse(ch_url, ch_seed_sql):
        ch_seed_rows[(r["scenario"], r["control_mode"], int(r["seed"]))] = r

    lat_sql = f"""
    SELECT
        scenario,
        count() AS e2e_samples,
        round(avg(e2e_latency_ms), 1) AS avg_e2e_ms,
        round(quantile(0.95)(e2e_latency_ms), 1) AS p95_e2e_ms,
        round(max(e2e_latency_ms), 1) AS max_e2e_ms
    FROM {ch_db}.{latency_tbl}
    WHERE control_mode = 'adaptive'
    GROUP BY scenario
    """
    lat_rows = {r["scenario"]: r for r in query_clickhouse(ch_url, lat_sql)}

    sw_sql = f"""
    SELECT
        scenario,
        count() AS total_switches,
        countIf(new_plan = 'PLAN_HIGH') AS high_switches,
        countIf(new_plan = 'PLAN_MEDIUM') AS med_switches,
        countIf(new_plan = 'PLAN_LOW') AS low_switches
    FROM {ch_db}.{changes_tbl}
    WHERE control_mode = 'adaptive'
    GROUP BY scenario
    """
    sw_rows = {r["scenario"]: r for r in query_clickhouse(ch_url, sw_sql)}

    generate_reports(
        run_results=run_results,
        ch_rows=ch_rows,
        ch_seed_rows=ch_seed_rows,
        lat_rows=lat_rows,
        sw_rows=sw_rows,
        scenarios=scenarios,
        modes=modes,
        seeds=seeds,
        output_dir=output_dir,
        spark_cfg=spark_cfg,
    )


if __name__ == "__main__":
    main()
