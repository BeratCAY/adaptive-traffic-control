import csv
import json
import os
import sys
import time
import urllib.request
from datetime import datetime, timezone

import numpy as np
from kafka import KafkaConsumer, KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

if "SUMO_HOME" not in os.environ:
    sys.exit("SUMO_HOME ortam değişkeni bulunamadı!")

sys.path.append(os.path.join(os.environ["SUMO_HOME"], "tools"))
import traci

with open("config.json", "r", encoding="utf-8") as f:
    CFG = json.load(f)

BROKER = CFG["kafka"]["bootstrap_servers_host"]
RAW_TOPIC = CFG["kafka"]["raw_topic"]
METRICS_TOPIC = CFG["kafka"]["metrics_topic"]
CH_URL = CFG["clickhouse"]["host_url"]
CH_CHANGES_URL = f"{CH_URL}/?query=INSERT%20INTO%20traffic_db.signal_changes%20FORMAT%20JSONEachRow"

TC = CFG["threshold_control"]
MAX_STEPS = CFG["experiment"]["max_steps"]
SEEDS = CFG["experiment"]["seeds"]
SCENARIOS = CFG["experiment"]["scenarios"]


def ensure_topics():
    admin = KafkaAdminClient(bootstrap_servers=BROKER)
    for name in (RAW_TOPIC, METRICS_TOPIC):
        try:
            admin.create_topics([NewTopic(name=name, num_partitions=1, replication_factor=1)])
        except TopicAlreadyExistsError:
            pass
    admin.close()


def log_signal_change(sim_step, scenario, algorithm, tls_id, old_p, new_p, plan_label):
    row = {
        "event_time": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3],
        "sim_step": sim_step,
        "scenario": scenario,
        "algorithm": algorithm,
        "tls_id": tls_id,
        "old_phase": old_p,
        "new_phase": new_p,
        "plan_label": plan_label,
    }
    data = (json.dumps(row) + "\n").encode("utf-8")
    req = urllib.request.Request(CH_CHANGES_URL, data=data, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=2) as resp:
            resp.read()
    except Exception:
        pass


def analyze_tls_phases(tls_ids):
    tls_info = {}
    for tls in tls_ids:
        logic = traci.trafficlight.getAllProgramLogics(tls)[0]
        links = traci.trafficlight.getControlledLinks(tls)
        green_phases = {}
        for idx, phase in enumerate(logic.phases):
            state = phase.state
            if ("G" in state or "g" in state) and ("y" not in state and "Y" not in state):
                lanes = set()
                for sig_idx, char in enumerate(state):
                    if char in ("G", "g") and sig_idx < len(links):
                        for conn in links[sig_idx]:
                            lanes.add(conn[0])
                if lanes:
                    green_phases[idx] = sorted(list(lanes))
        tls_info[tls] = {
            "num_phases": len(logic.phases),
            "green_phases": green_phases,
        }
    return tls_info


def select_plan_label(avg_q, avg_spd):
    if avg_q >= TC["high_queue_min"] or avg_spd < TC["speed_threshold_ms"] * 0.6:
        return "Plan_C (Yuksek)"
    elif avg_q >= TC["low_queue_max"] or avg_spd < TC["speed_threshold_ms"]:
        return "Plan_B (Orta)"
    return "Plan_A (Dusuk)"


def run_single_experiment(scenario_name, cfg_file, algorithm, seed):
    producer = KafkaProducer(
        bootstrap_servers=BROKER,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )
    consumer = KafkaConsumer(
        METRICS_TOPIC,
        bootstrap_servers=BROKER,
        auto_offset_reset="latest",
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        consumer_timeout_ms=2,
    )

    traci.start(["sumo", "-c", cfg_file, "--seed", str(seed), "--no-warnings", "true"])
    tls_ids = list(traci.trafficlight.getIDList())
    lanes_set = set()
    for t in tls_ids:
        lanes_set.update(traci.trafficlight.getControlledLanes(t))
    all_lanes = sorted(list(lanes_set))
    tls_info = analyze_tls_phases(tls_ids)

    last_switch = {t: -TC["min_control_gap_sec"] for t in tls_ids}
    consec_exceed = {t: 0 for t in tls_ids}
    pending_target = {t: None for t in tls_ids}
    yellow_timer = {t: 0 for t in tls_ids}
    spark_window = {t: None for t in tls_ids}

    queue_hist, wait_hist, speed_hist = [], [], []
    e2e_latencies = []
    total_stops = 0
    arrived_vehicles = 0
    depart_times = {}
    travel_times = []
    sent_records = 0
    received_spark_records = 0

    wall_start = time.perf_counter()

    for step in range(MAX_STEPS):
        if traci.simulation.getMinExpectedNumber() <= 0:
            break
        traci.simulationStep()

        for vid in traci.simulation.getDepartedIDList():
            depart_times[vid] = step
        for vid in traci.simulation.getArrivedIDList():
            arrived_vehicles += 1
            if vid in depart_times:
                travel_times.append(step - depart_times.pop(vid))

        now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"
        now_epoch_ms = time.time() * 1000.0

        # 1. Sensör verilerini Kafka'ya yayınla
        for tls in tls_ids:
            lanes = list(set(traci.trafficlight.getControlledLanes(tls)))
            q_len = sum(traci.lane.getLastStepHaltingNumber(l) for l in lanes)
            w_time = sum(traci.lane.getWaitingTime(l) for l in lanes)
            spd = sum(traci.lane.getLastStepMeanSpeed(l) for l in lanes) / max(len(lanes), 1)
            occ = sum(traci.lane.getLastStepOccupancy(l) for l in lanes) / max(len(lanes), 1)

            msg = {
                "event_time": now_iso,
                "sim_step": step,
                "scenario": scenario_name,
                "algorithm": algorithm,
                "tls_id": tls,
                "queue_length": float(q_len),
                "wait_time": float(w_time),
                "mean_speed": float(spd),
                "occupancy": float(occ),
                "sent_epoch_ms": now_epoch_ms,
            }
            producer.send(RAW_TOPIC, value=msg)
            sent_records += 1

        # Ağ geneli trafik metrikleri
        net_q = sum(traci.lane.getLastStepHaltingNumber(l) for l in all_lanes)
        net_w = sum(traci.lane.getWaitingTime(l) for l in all_lanes)
        net_s = sum(traci.lane.getLastStepMeanSpeed(l) for l in all_lanes) / max(len(all_lanes), 1)
        queue_hist.append(net_q)
        wait_hist.append(net_w)
        speed_hist.append(net_s)
        total_stops += int(net_q)

        # 2. Spark pencereli analiz çıktısını oku
        records = consumer.poll(timeout_ms=2)
        for _, msgs in records.items():
            for rec in msgs:
                val = rec.value
                t_id = val.get("tls_id")
                if t_id in spark_window:
                    spark_window[t_id] = val
                    received_spark_records += int(val.get("record_count", 1))

        # 3. Karar Servisi (Yalnızca Threshold-Based için aktif)
        if algorithm == "Threshold-Based":
            for tls in tls_ids:
                g_phases = tls_info[tls]["green_phases"]
                if len(g_phases) < 2:
                    continue

                if pending_target[tls] is not None:
                    yellow_timer[tls] -= 1
                    if yellow_timer[tls] <= 0:
                        old_p = traci.trafficlight.getPhase(tls)
                        traci.trafficlight.setPhase(tls, pending_target[tls])
                        w_data = spark_window[tls]
                        plan_lbl = select_plan_label(w_data["avg_queue"], w_data["avg_speed"]) if w_data else "Plan_B (Orta)"
                        if w_data and w_data.get("oldest_sent_ms"):
                            e2e_latencies.append((time.time() * 1000.0) - float(w_data["oldest_sent_ms"]))
                        log_signal_change(step, scenario_name, algorithm, tls, old_p, pending_target[tls], plan_lbl)
                        pending_target[tls] = None
                        last_switch[tls] = step
                    continue

                w_data = spark_window[tls]
                if not w_data:
                    continue

                curr_phase = traci.trafficlight.getPhase(tls)
                if curr_phase not in g_phases:
                    continue

                avg_q = float(w_data.get("avg_queue", 0.0))
                avg_spd = float(w_data.get("avg_speed", 10.0))
                avg_occ = float(w_data.get("avg_occupancy", 0.0))

                # Hız ve yoğunluk eşiği + Hysteresis
                q_thresh = TC["queue_threshold"] if consec_exceed[tls] == 0 else (TC["queue_threshold"] - TC["hysteresis"])
                high_load = (avg_q >= q_thresh) or (avg_spd <= TC["speed_threshold_ms"]) or (avg_occ >= TC["occupancy_threshold"])

                phase_queues = {
                    p: sum(traci.lane.getLastStepHaltingNumber(l) for l in p_lanes)
                    for p, p_lanes in g_phases.items()
                }
                best_phase = max(phase_queues, key=phase_queues.get)

                if high_load and best_phase != curr_phase:
                    consec_exceed[tls] += 1
                else:
                    consec_exceed[tls] = 0

                if consec_exceed[tls] >= TC["consecutive_windows"] and (step - last_switch[tls]) >= TC["min_control_gap_sec"]:
                    consec_exceed[tls] = 0
                    plan_lbl = select_plan_label(avg_q, avg_spd)
                    yellow_idx = (curr_phase + 1) % tls_info[tls]["num_phases"]
                    if yellow_idx not in g_phases:
                        traci.trafficlight.setPhase(tls, yellow_idx)
                        pending_target[tls] = best_phase
                        yellow_timer[tls] = TC["yellow_duration_sec"]
                    else:
                        traci.trafficlight.setPhase(tls, best_phase)
                        if w_data.get("oldest_sent_ms"):
                            e2e_latencies.append((time.time() * 1000.0) - float(w_data["oldest_sent_ms"]))
                        log_signal_change(step, scenario_name, algorithm, tls, curr_phase, best_phase, plan_lbl)
                        last_switch[tls] = step

        time.sleep(0.008)

    producer.flush()
    time.sleep(1.5)
    for _, msgs in consumer.poll(timeout_ms=500).items():
        for rec in msgs:
            received_spark_records += int(rec.value.get("record_count", 1))

    wall_elapsed = max(time.perf_counter() - wall_start, 0.1)
    producer.close()
    consumer.close()
    traci.close()

    continuity = min(100.0, round((received_spark_records / max(sent_records, 1)) * 100.0, 2))
    return {
        "Senaryo": scenario_name,
        "Algoritma": algorithm,
        "Seed": seed,
        "Ort_Bekleme_sn": round(float(np.mean(wait_hist)), 2),
        "Ort_Kuyruk": round(float(np.mean(queue_hist)), 2),
        "Ort_Seyahat_sn": round(float(np.mean(travel_times)) if travel_times else 0.0, 2),
        "Throughput_Arac": arrived_vehicles,
        "Ort_Hiz_ms": round(float(np.mean(speed_hist)), 2),
        "Toplam_Durus": total_stops,
        "Uctan_Uca_Gecikme_ms": round(float(np.mean(e2e_latencies)) if e2e_latencies else 0.0, 2),
        "Islenen_Kayit_Sn": round(sent_records / wall_elapsed, 2),
        "Akis_Surekliligi_Yuzde": continuity,
    }


def main():
    ensure_topics()
    detail_rows = []
    total_runs = len(SCENARIOS) * len(SEEDS) * 2
    run_idx = 0

    for sc in SCENARIOS:
        for algo in ("Fixed-Time", "Threshold-Based"):
            for seed in SEEDS:
                run_idx += 1
                print(f"[{run_idx}/{total_runs}] Çalışıyor: {sc['name']} | {algo} | Seed={seed}")
                res = run_single_experiment(sc["name"], sc["cfg"], algo, seed)
                detail_rows.append(res)
                print(
                    f"   -> Bekleme: {res['Ort_Bekleme_sn']} sn | Kuyruk: {res['Ort_Kuyruk']} | "
                    f"Seyahat: {res['Ort_Seyahat_sn']} sn | Gecikme: {res['Uctan_Uca_Gecikme_ms']} ms"
                )

    with open("sonuclar_detay.csv", "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(detail_rows[0].keys()))
        writer.writeheader()
        writer.writerows(detail_rows)

    # 3 Seed Ortalaması ve Yüzde İyileşme Tablosu
    summary_rows = []
    metrics = [
        "Ort_Bekleme_sn",
        "Ort_Kuyruk",
        "Ort_Seyahat_sn",
        "Throughput_Arac",
        "Ort_Hiz_ms",
        "Toplam_Durus",
        "Uctan_Uca_Gecikme_ms",
        "Islenen_Kayit_Sn",
        "Akis_Surekliligi_Yuzde",
    ]

    for sc in SCENARIOS:
        sc_name = sc["name"]
        avg_by_algo = {}
        for algo in ("Fixed-Time", "Threshold-Based"):
            sub = [r for r in detail_rows if r["Senaryo"] == sc_name and r["Algoritma"] == algo]
            row = {"Senaryo": sc_name, "Algoritma": f"{algo} (3-Seed Ort.)"}
            for m in metrics:
                row[m] = round(float(np.mean([x[m] for x in sub])), 2)
            summary_rows.append(row)
            avg_by_algo[algo] = row

        # Yüzde Değişim ((Adaptive - Fixed) / Fixed * 100)
        pct_row = {"Senaryo": sc_name, "Algoritma": "Yuzde_Degisim (%)"}
        for m in metrics:
            f_val = avg_by_algo["Fixed-Time"][m]
            a_val = avg_by_algo["Threshold-Based"][m]
            if f_val != 0:
                pct_row[m] = f"{round(((a_val - f_val) / abs(f_val)) * 100.0, 2)}%"
            else:
                pct_row[m] = "-"
        summary_rows.append(pct_row)

    with open("sonuclar_ozet.csv", "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(summary_rows[0].keys()))
        writer.writeheader()
        writer.writerows(summary_rows)

    print("\nTüm 18 deney tamamlandı! 'sonuclar_detay.csv' ve 'sonuclar_ozet.csv' oluşturuldu.")


if __name__ == "__main__":
    main()
