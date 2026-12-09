import json
import os
import sys
import time
import urllib.request
from datetime import datetime, timezone

from kafka import KafkaConsumer, KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

if "SUMO_HOME" not in os.environ:
    sys.exit("SUMO_HOME ortam değişkeni bulunamadı!")

sys.path.append(os.path.join(os.environ["SUMO_HOME"], "tools"))
import traci

KAFKA_BROKER = "localhost:9092"
CH_CHANGES_URL = "http://localhost:8123/?query=INSERT%20INTO%20traffic_db.signal_changes%20FORMAT%20JSONEachRow"

MIN_CONTROL_GAP = 15
CONSECUTIVE_REQ = 2
QUEUE_THRESHOLD = 4.0
HYSTERESIS = 1.5
YELLOW_DURATION = 3


def ensure_topics():
    admin = KafkaAdminClient(bootstrap_servers=KAFKA_BROKER)
    topics = [
        NewTopic(name="traffic-raw", num_partitions=1, replication_factor=1),
        NewTopic(name="traffic-metrics", num_partitions=1, replication_factor=1),
    ]
    for t in topics:
        try:
            admin.create_topics([t])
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


def run_streaming_simulation(scenario_name="S1_Normal", cfg_file="sumo_env/run_s1.sumocfg", max_steps=1800):
    ensure_topics()
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )
    consumer = KafkaConsumer(
        "traffic-metrics",
        bootstrap_servers=KAFKA_BROKER,
        auto_offset_reset="latest",
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        consumer_timeout_ms=5,
    )

    traci.start(["sumo", "-c", cfg_file, "--seed", "42", "--no-warnings", "true"])
    tls_ids = list(traci.trafficlight.getIDList())
    tls_info = analyze_tls_phases(tls_ids)

    last_switch = {tls: -MIN_CONTROL_GAP for tls in tls_ids}
    consec_exceed = {tls: 0 for tls in tls_ids}
    pending_target = {tls: None for tls in tls_ids}
    yellow_timer = {tls: 0 for tls in tls_ids}
    current_plan = {tls: "Plan_A (Normal)" for tls in tls_ids}
    spark_latest_q = {tls: 0.0 for tls in tls_ids}

    print(f"Canlı akış başladı: {scenario_name} | Kavşaklar: {tls_ids}")

    for step in range(max_steps):
        if traci.simulation.getMinExpectedNumber() <= 0:
            break
        traci.simulationStep()
        now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"

        # 1. Kavşak verilerini toplayıp Kafka'ya (traffic-raw) gönder
        for tls in tls_ids:
            lanes = list(set(traci.trafficlight.getControlledLanes(tls)))
            q_len = sum(traci.lane.getLastStepHaltingNumber(l) for l in lanes)
            w_time = sum(traci.lane.getWaitingTime(l) for l in lanes)
            spd = sum(traci.lane.getLastStepMeanSpeed(l) for l in lanes) / max(len(lanes), 1)
            occ = sum(traci.lane.getLastStepOccupancy(l) for l in lanes) / max(len(lanes), 1)

            if q_len < 3:
                current_plan[tls] = "Plan_A (Dusuk)"
            elif q_len < 8:
                current_plan[tls] = "Plan_B (Orta)"
            else:
                current_plan[tls] = "Plan_C (Yuksek)"

            msg = {
                "event_time": now_iso,
                "sim_step": step,
                "scenario": scenario_name,
                "algorithm": "Threshold-Streaming",
                "tls_id": tls,
                "queue_length": float(q_len),
                "wait_time": float(w_time),
                "mean_speed": float(spd),
                "occupancy": float(occ),
                "selected_plan": current_plan[tls],
                "sent_epoch_ms": time.time() * 1000.0,
            }
            producer.send("traffic-raw", value=msg)

        # 2. Spark'tan dönen pencere metriklerini oku
        records = consumer.poll(timeout_ms=5)
        for _, msgs in records.items():
            for record in msgs:
                data = record.value
                t_id = data.get("tls_id")
                if t_id in spark_latest_q:
                    spark_latest_q[t_id] = float(data.get("avg_queue", 0.0))

        # 3. Kapalı çevrim eşik kontrolünü uygula
        for tls in tls_ids:
            g_phases = tls_info[tls]["green_phases"]
            if len(g_phases) < 2:
                continue

            if pending_target[tls] is not None:
                yellow_timer[tls] -= 1
                if yellow_timer[tls] <= 0:
                    old_p = traci.trafficlight.getPhase(tls)
                    traci.trafficlight.setPhase(tls, pending_target[tls])
                    log_signal_change(step, scenario_name, "Threshold-Streaming", tls, old_p, pending_target[tls], current_plan[tls])
                    pending_target[tls] = None
                    last_switch[tls] = step
                continue

            curr_phase = traci.trafficlight.getPhase(tls)
            if curr_phase not in g_phases:
                continue

            phase_queues = {
                p: sum(traci.lane.getLastStepHaltingNumber(l) for l in p_lanes)
                for p, p_lanes in g_phases.items()
            }
            best_phase = max(phase_queues, key=phase_queues.get)
            diff = phase_queues[best_phase] - phase_queues[curr_phase]

            # Spark'tan gelen pencere yoğunluğu veya anlık kuyruk farkı eşiğini kontrol et
            effective_thresh = QUEUE_THRESHOLD if consec_exceed[tls] == 0 else (QUEUE_THRESHOLD - HYSTERESIS)
            if best_phase != curr_phase and (diff >= effective_thresh or spark_latest_q[tls] >= QUEUE_THRESHOLD):
                consec_exceed[tls] += 1
            else:
                consec_exceed[tls] = 0

            if consec_exceed[tls] >= CONSECUTIVE_REQ and (step - last_switch[tls]) >= MIN_CONTROL_GAP:
                consec_exceed[tls] = 0
                yellow_idx = (curr_phase + 1) % tls_info[tls]["num_phases"]
                if yellow_idx not in g_phases:
                    traci.trafficlight.setPhase(tls, yellow_idx)
                    pending_target[tls] = best_phase
                    yellow_timer[tls] = YELLOW_DURATION
                else:
                    traci.trafficlight.setPhase(tls, best_phase)
                    log_signal_change(step, scenario_name, "Threshold-Streaming", tls, curr_phase, best_phase, current_plan[tls])
                    last_switch[tls] = step

        # Gerçek zamanlı grafiklerin akışını gözlemlemek için küçük gecikme
        time.sleep(0.05)

    producer.flush()
    producer.close()
    consumer.close()
    traci.close()
    print("Simülasyon ve veri akışı tamamlandı.")


if __name__ == "__main__":
    run_streaming_simulation()
