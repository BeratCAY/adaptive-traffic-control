import csv
import os
import subprocess
import time
import urllib.request
import json

SCENARIOS = ["S1", "S2", "S3"]
MODES = ["fixed", "adaptive"]
SEEDS = [42, 101, 2026]


def run_cmd(cmd, env=None):
    print(f"[CMD] {' '.join(cmd)}")
    subprocess.run(cmd, check=True, env=env)


def query_clickhouse(sql):
    url = "http://localhost:8123/?default_format=JSON"
    req = urllib.request.Request(url, data=sql.encode("utf-8"))
    with urllib.request.urlopen(req, timeout=30) as resp:
        payload = json.loads(resp.read().decode("utf-8"))
    return payload.get("data", [])


def main():
    os.makedirs("report_results", exist_ok=True)

    # 1. Altyapi servislerini (Kafka, ClickHouse, Grafana) ayaga kaldir
    run_cmd(["docker", "compose", "up", "-d", "--build", "kafka", "clickhouse", "grafana"])
    time.sleep(10)

    # 2. 18 deney kombinasyonunu sirayla kostur
    for scenario in SCENARIOS:
        for mode in MODES:
            for seed in SEEDS:
                print(f"\n=== DENEY BASLIYOR: Senaryo={scenario} | Mod={mode} | Seed={seed} ===")
                env = os.environ.copy()
                env["SCENARIO"] = scenario
                env["CONTROL_MODE"] = mode
                env["RANDOM_SEED"] = str(seed)

                # Spark ve Decision Engine servislerini guncel mod ile baslat
                run_cmd(["docker", "compose", "up", "-d", "--force-recreate", "spark-processor", "decision-engine"], env=env)
                time.sleep(8)

                # SUMO simülasyonunu tamamlana kadar calistir (--exit-code-from sumo-bridge)
                run_cmd(["docker", "compose", "up", "--force-recreate", "--exit-code-from", "sumo-bridge", "sumo-bridge"], env=env)
                time.sleep(3)

    # 3. ClickHouse uzerinden 3 seed ortalamalarini ve yuzdesel iyilesmeyi hesapla
    sql = """
    SELECT
        scenario,
        control_mode,
        round(avg(queue_length), 2) AS avg_queue,
        round(avg(avg_wait_time), 2) AS avg_wait,
        round(avg(avg_speed), 2) AS avg_speed,
        round(sum(throughput) / count(DISTINCT seed), 1) AS avg_throughput,
        round(sum(stop_count) / count(DISTINCT seed), 1) AS avg_stops
    FROM traffic_db.intersection_metrics
    GROUP BY scenario, control_mode
    ORDER BY scenario, control_mode
    """
    rows = query_clickhouse(sql)

    latency_sql = """
    SELECT
        scenario,
        round(avg(e2e_latency_ms), 2) AS avg_e2e_ms,
        round(avg(records_per_sec), 1) AS avg_rps
    FROM traffic_db.system_latency_logs
    WHERE control_mode = 'adaptive'
    GROUP BY scenario
    ORDER BY scenario
    """
    latency_rows = {r["scenario"]: r for r in query_clickhouse(latency_sql)}

    grouped = {}
    for r in rows:
        grouped.setdefault(r["scenario"], {})[r["control_mode"]] = r

    csv_path = "report_results/experiment_summary.csv"
    md_path = "report_results/experiment_summary.md"

    with open(csv_path, "w", newline="", encoding="utf-8") as cf, open(md_path, "w", encoding="utf-8") as mf:
        writer = csv.writer(cf)
        writer.writerow([
            "Senaryo", "Mod", "Ort_Kuyruk", "Ort_Bekleme_Sn", "Ort_Hiz_ms",
            "Ort_Throughput", "Ort_Durus", "Bekleme_Iyilesme_%", "Kuyruk_Iyilesme_%",
            "Ort_E2E_Gecikme_ms", "Kayit_Saniye"
        ])

        mf.write("# Deneysel Karsilastirma Sonuclari (3 Seed Ortalamasi)\n\n")
        mf.write("| Senaryo | Kontrol Modu | Ort. Kuyruk | Ort. Bekleme (sn) | Ort. Hiz (m/s) | Throughput | Durus Sayisi | Bekleme Iyilesme (%) | Kuyruk Iyilesme (%) | E2E Gecikme (ms) |\n")
        mf.write("| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |\n")

        for sc in SCENARIOS:
            fx = grouped.get(sc, {}).get("fixed", {})
            ad = grouped.get(sc, {}).get("adaptive", {})
            lat = latency_rows.get(sc, {"avg_e2e_ms": 0.0, "avg_rps": 0.0})

            if fx and ad:
                wait_imp = ((fx["avg_wait"] - ad["avg_wait"]) / max(fx["avg_wait"], 0.01)) * 100.0
                queue_imp = ((fx["avg_queue"] - ad["avg_queue"]) / max(fx["avg_queue"], 0.01)) * 100.0

                for m_name, m_data in [("Fixed-Time", fx), ("Adaptive", ad)]:
                    w_str = f"%{wait_imp:+.1f}" if m_name == "Adaptive" else "-"
                    q_str = f"%{queue_imp:+.1f}" if m_name == "Adaptive" else "-"
                    e2e_str = f"{lat['avg_e2e_ms']}" if m_name == "Adaptive" else "-"

                    writer.writerow([
                        sc, m_name, m_data["avg_queue"], m_data["avg_wait"], m_data["avg_speed"],
                        m_data["avg_throughput"], m_data["avg_stops"], w_str, q_str,
                        lat["avg_e2e_ms"] if m_name == "Adaptive" else 0,
                        lat["avg_rps"] if m_name == "Adaptive" else 0,
                    ])
                    mf.write(
                        f"| {sc} | {m_name} | {m_data['avg_queue']} | {m_data['avg_wait']} | "
                        f"{m_data['avg_speed']} | {m_data['avg_throughput']} | {m_data['avg_stops']} | "
                        f"{w_str} | {q_str} | {e2e_str} |\n"
                    )

    print(f"\n[OK] Rapor tablolari olusturuldu: {md_path} ve {csv_path}")


if __name__ == "__main__":
    main()