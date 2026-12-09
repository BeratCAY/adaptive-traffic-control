import csv
import os
import sys
import time

if "SUMO_HOME" not in os.environ:
    sys.exit("SUMO_HOME ortam değişkeni bulunamadı!")

sys.path.append(os.path.join(os.environ["SUMO_HOME"], "tools"))
import traci

SCENARIOS = {
    "S1_Normal": os.path.join("sumo_env", "run_s1.sumocfg"),
    "S2_Yogun": os.path.join("sumo_env", "run_s2.sumocfg"),
    "S3_Bozulma": os.path.join("sumo_env", "run_s3.sumocfg"),
}

WINDOW_SIZE = 5          # 5 saniyelik analiz penceresi
MIN_CONTROL_GAP = 15     # Sinyal değişimi sonrası minimum bekleme (sn)
CONSECUTIVE_REQ = 2      # Ardışık eşik aşımı pencere sayısı
QUEUE_THRESHOLD = 4.0    # Eşik kuyruk farkı (araç sayısı)
HYSTERESIS = 1.5         # Kararsız salınımı önleyen histerezis payı
YELLOW_DURATION = 3      # Sarı ışık geçiş süresi (sn)


def analyze_tls_phases(tls_ids):
    """Her kavşağın yeşil fazlarını ve kontrol ettiği şeritleri çıkarır."""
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


def run_experiment(scenario_name, cfg_path, mode):
    sumo_cmd = [
        "sumo",
        "-c", cfg_path,
        "--seed", "42",
        "--no-step-log", "true",
        "--waiting-time-memory", "1000",
    ]
    traci.start(sumo_cmd)

    tls_ids = list(traci.trafficlight.getIDList())
    tls_info = analyze_tls_phases(tls_ids)
    all_lanes = sorted(list(set(
        lane for tls in tls_ids for lane in traci.trafficlight.getControlledLanes(tls)
    )))

    # Adaptif kontrol durum değişkenleri
    last_switch = {tls: -MIN_CONTROL_GAP for tls in tls_ids}
    consec_exceed = {tls: 0 for tls in tls_ids}
    pending_target = {tls: None for tls in tls_ids}
    yellow_timer = {tls: 0 for tls in tls_ids}
    window_queues = {tls: {p: [] for p in tls_info[tls]["green_phases"]} for tls in tls_ids}

    # Performans metrikleri
    depart_times = {}
    travel_times = []
    throughput = 0
    total_queue_steps = 0
    total_wait_steps = 0.0
    total_co2_mg = 0.0
    speed_samples = []
    latencies_ms = []
    prev_stopped = set()
    total_stops = 0
    step_count = 0

    while traci.simulation.getMinExpectedNumber() > 0 and step_count < 3600:
        t0 = time.perf_counter()
        traci.simulationStep()

        # Araç giriş-çıkış ve seyahat süresi takibi
        for vid in traci.simulation.getDepartedIDList():
            depart_times[vid] = step_count
        for vid in traci.simulation.getArrivedIDList():
            if vid in depart_times:
                travel_times.append(step_count - depart_times.pop(vid))
                throughput += 1

        # Şerit bazlı anlık metrikler
        step_q = sum(traci.lane.getLastStepHaltingNumber(l) for l in all_lanes)
        step_w = sum(traci.lane.getWaitingTime(l) for l in all_lanes)
        step_co2 = sum(traci.lane.getCO2Emission(l) for l in all_lanes)

        total_queue_steps += step_q
        total_wait_steps += step_w
        total_co2_mg += step_co2

        vehs = traci.vehicle.getIDList()
        if vehs:
            curr_stopped = set()
            s_sum = 0.0
            for v in vehs:
                spd = traci.vehicle.getSpeed(v)
                s_sum += spd
                if spd < 0.1:
                    curr_stopped.add(v)
                    if v not in prev_stopped:
                        total_stops += 1
            prev_stopped = curr_stopped
            speed_samples.append(s_sum / len(vehs))

        # Eşik Tabanlı Adaptif Kontrol (Threshold-Based)
        if mode == "Threshold-Based":
            for tls in tls_ids:
                g_phases = tls_info[tls]["green_phases"]
                if len(g_phases) < 2:
                    continue

                # Sarı faz geçişi devam ediyorsa tamamla
                if pending_target[tls] is not None:
                    yellow_timer[tls] -= 1
                    if yellow_timer[tls] <= 0:
                        traci.trafficlight.setPhase(tls, pending_target[tls])
                        pending_target[tls] = None
                        last_switch[tls] = step_count
                    continue

                # Mevcut pencere için faz bazlı kuyruk verisi biriktir
                for p_idx, p_lanes in g_phases.items():
                    q_val = sum(traci.lane.getLastStepHaltingNumber(l) for l in p_lanes)
                    window_queues[tls][p_idx].append(q_val)

                # 5 saniyelik pencere dolduğunda karar değerlendirmesi yap
                if step_count > 0 and step_count % WINDOW_SIZE == 0:
                    avg_q = {
                        p: (sum(vals) / len(vals) if vals else 0.0)
                        for p, vals in window_queues[tls].items()
                    }
                    for p in window_queues[tls]:
                        window_queues[tls][p].clear()

                    curr_phase = traci.trafficlight.getPhase(tls)
                    if curr_phase not in avg_q:
                        continue

                    best_phase = max(avg_q, key=avg_q.get)
                    diff = avg_q[best_phase] - avg_q[curr_phase]

                    # Histerezis + ardışık pencere kontrolü
                    effective_thresh = QUEUE_THRESHOLD if consec_exceed[tls] == 0 else (QUEUE_THRESHOLD - HYSTERESIS)
                    if best_phase != curr_phase and diff >= effective_thresh:
                        consec_exceed[tls] += 1
                    else:
                        consec_exceed[tls] = 0

                    # Minimum kontrol aralığı ve ardışık aşım sağlandıysa faz değiştir
                    if consec_exceed[tls] >= CONSECUTIVE_REQ and (step_count - last_switch[tls]) >= MIN_CONTROL_GAP:
                        consec_exceed[tls] = 0
                        yellow_idx = (curr_phase + 1) % tls_info[tls]["num_phases"]
                        if yellow_idx not in g_phases:
                            traci.trafficlight.setPhase(tls, yellow_idx)
                            pending_target[tls] = best_phase
                            yellow_timer[tls] = YELLOW_DURATION
                        else:
                            traci.trafficlight.setPhase(tls, best_phase)
                            last_switch[tls] = step_count

        t1 = time.perf_counter()
        latencies_ms.append((t1 - t0) * 1000.0)
        step_count += 1

    traci.close()

    return {
        "Senaryo": scenario_name,
        "Algoritma": mode,
        "Ort_Bekleme_sn": round(total_wait_steps / max(step_count, 1), 2),
        "Ort_Kuyruk": round(total_queue_steps / max(step_count, 1), 2),
        "Ort_Seyahat_sn": round(sum(travel_times) / max(len(travel_times), 1), 2),
        "Throughput_Arac": throughput,
        "Ort_Hiz_ms": round(sum(speed_samples) / max(len(speed_samples), 1), 2),
        "Toplam_Durus": total_stops,
        "CO2_kg": round(total_co2_mg / 1_000_000.0, 2),
        "Gecikme_ms": round(sum(latencies_ms) / max(len(latencies_ms), 1), 3),
    }


if __name__ == "__main__":
    results = []
    for s_name, cfg in SCENARIOS.items():
        for algo in ["Fixed-Time", "Threshold-Based"]:
            print(f"Çalıştırılıyor: {s_name} | {algo} ...")
            res = run_experiment(s_name, cfg, algo)
            results.append(res)

    csv_file = "sonuclar_faz1.csv"
    with open(csv_file, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=results[0].keys())
        writer.writeheader()
        writer.writerows(results)

    print("\n--- FAZ 1 DENEY SONUÇLARI ---")
    header = f"{'Senaryo':<12} {'Algoritma':<16} {'Bekleme':<9} {'Kuyruk':<8} {'Seyahat':<9} {'Geçen':<7} {'Hız':<7} {'Duruş':<7} {'CO2(kg)':<8}"
    print(header)
    print("-" * len(header))
    for r in results:
        print(
            f"{r['Senaryo']:<12} {r['Algoritma']:<16} {r['Ort_Bekleme_sn']:<9} "
            f"{r['Ort_Kuyruk']:<8} {r['Ort_Seyahat_sn']:<9} {r['Throughput_Arac']:<7} "
            f"{r['Ort_Hiz_ms']:<7} {r['Toplam_Durus']:<7} {r['CO2_kg']:<8}"
        )
    print(f"\nDetaylı sonuçlar '{csv_file}' dosyasına kaydedildi.")