import json
import os
import urllib.request
from datetime import datetime, timezone

from kafka import KafkaConsumer, KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

CONFIG_PATH = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "config.json"))
with open(CONFIG_PATH, "r", encoding="utf-8") as f:
    CFG = json.load(f)

KAFKA_BROKER = CFG["kafka"]["bootstrap_servers_host"]
RAW_TOPIC = CFG["kafka"]["raw_topic"]
METRICS_TOPIC = CFG["kafka"]["metrics_topic"]
CONTROL_TOPIC = CFG["kafka"]["control_topic"]

CH_BASE = CFG["clickhouse"]["host_url"]
CH_DB = CFG["clickhouse"]["database"]
CH_CHANGES_TABLE = CFG["clickhouse"]["changes_table"]
CH_CHANGES_URL = f"{CH_BASE}/?query=INSERT%20INTO%20{CH_DB}.{CH_CHANGES_TABLE}%20FORMAT%20JSONEachRow"

TC = CFG["threshold_control"]
LOW_Q_MAX = float(TC["low_queue_max"])
HIGH_Q_MIN = float(TC["high_queue_min"])
QUEUE_THRESH = float(TC["queue_threshold"])
SPEED_THRESH = float(TC["speed_threshold_ms"])
OCC_THRESH = float(TC["occupancy_threshold"])
HYSTERESIS = float(TC["hysteresis"])
CONSEC_REQ = int(TC["consecutive_windows"])
MIN_GAP = int(TC["min_control_gap_sec"])
PLANS = TC["signal_plans"]


def ensure_topics():
    admin = KafkaAdminClient(bootstrap_servers=KAFKA_BROKER)
    for name in (RAW_TOPIC, METRICS_TOPIC, CONTROL_TOPIC):
        try:
            admin.create_topics([NewTopic(name=name, num_partitions=1, replication_factor=1)])
        except TopicAlreadyExistsError:
            pass
    admin.close()


def select_signal_plan(avg_queue):
    if avg_queue < LOW_Q_MAX:
        return PLANS["Plan_A"]["label"], int(PLANS["Plan_A"]["green_duration_sec"])
    if avg_queue < HIGH_Q_MIN:
        return PLANS["Plan_B"]["label"], int(PLANS["Plan_B"]["green_duration_sec"])
    return PLANS["Plan_C"]["label"], int(PLANS["Plan_C"]["green_duration_sec"])


def log_signal_change(sim_step, scenario, algorithm, tls_id, old_p, new_p, plan_label):
    row = {
        "event_time": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3],
        "sim_step": int(sim_step),
        "scenario": scenario,
        "algorithm": algorithm,
        "tls_id": tls_id,
        "old_phase": int(old_p),
        "new_phase": int(new_p),
        "plan_label": plan_label,
    }
    data = (json.dumps(row) + "\n").encode("utf-8")
    req = urllib.request.Request(CH_CHANGES_URL, data=data, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=2) as resp:
            resp.read()
    except Exception:
        pass


def run_decision_service():
    ensure_topics()
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )
    consumer = KafkaConsumer(
        METRICS_TOPIC,
        RAW_TOPIC,
        bootstrap_servers=KAFKA_BROKER,
        auto_offset_reset="latest",
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
    )

    latest_phase = {}
    consec_exceed = {}
    last_switch_step = {}
    active_plan = {}

    print(f"[Karar Servisi] Baslatildi. Dinlenen topic'ler: {METRICS_TOPIC}, {RAW_TOPIC}")
    print(f"[Karar Servisi] Plan Sureleri -> A:{PLANS['Plan_A']['green_duration_sec']}s | B:{PLANS['Plan_B']['green_duration_sec']}s | C:{PLANS['Plan_C']['green_duration_sec']}s")

    for msg in consumer:
        data = msg.value
        tls = data.get("tls_id")
        if not tls:
            continue

        if msg.topic == RAW_TOPIC:
            step = int(data.get("sim_step", 0))
            if tls in last_switch_step and step < last_switch_step[tls]:
                last_switch_step[tls] = -MIN_GAP
                consec_exceed[tls] = 0
            latest_phase[tls] = {
                "sim_step": step,
                "curr_phase": int(data.get("curr_phase", 0)),
                "best_phase": int(data.get("best_phase", 0)),
                "queue_diff": float(data.get("queue_diff", 0.0)),
            }
            continue

        # Spark pencere metrigi geldiginde esik kontrolu uygula
        avg_q = float(data.get("avg_queue", 0.0))
        avg_spd = float(data.get("avg_speed", 0.0))
        avg_occ = float(data.get("avg_occupancy", 0.0))
        scenario = data.get("scenario", "S3_Bozulma")
        algorithm = data.get("algorithm", "Threshold-Streaming")

        plan_label, green_sec = select_signal_plan(avg_q)
        p_info = latest_phase.get(tls, {"sim_step": 0, "curr_phase": 0, "best_phase": 0, "queue_diff": 0.0})
        sim_step = p_info["sim_step"]
        curr_p = p_info["curr_phase"]
        best_p = p_info["best_phase"]
        q_diff = p_info["queue_diff"]

        consec_exceed.setdefault(tls, 0)
        last_switch_step.setdefault(tls, -MIN_GAP)

        eff_q_thresh = QUEUE_THRESH if consec_exceed[tls] == 0 else max(0.5, QUEUE_THRESH - HYSTERESIS)
        threshold_breached = (
            avg_q >= eff_q_thresh
            or avg_spd <= SPEED_THRESH
            or avg_occ >= OCC_THRESH
            or q_diff >= eff_q_thresh
        )

        if threshold_breached:
            consec_exceed[tls] += 1
        else:
            consec_exceed[tls] = 0

        plan_changed = active_plan.get(tls) != plan_label
        phase_changed = best_p != curr_p

        if consec_exceed[tls] >= CONSEC_REQ and (sim_step - last_switch_step[tls]) >= MIN_GAP and (phase_changed or plan_changed):
            consec_exceed[tls] = 0
            last_switch_step[tls] = sim_step
            active_plan[tls] = plan_label

            cmd = {
                "tls_id": tls,
                "target_phase": best_p,
                "green_duration_sec": green_sec,
                "plan_label": plan_label,
                "sim_step": sim_step,
            }
            producer.send(CONTROL_TOPIC, value=cmd)
            producer.flush()

            log_signal_change(sim_step, scenario, algorithm, tls, curr_p, best_p, plan_label)
            print(
                f"[KARAR] Adim={sim_step} | Kavsak={tls} | Kuyruk={avg_q:.1f} | "
                f"Faz:{curr_p}->{best_p} | Plan={plan_label} ({green_sec} sn)"
            )


if __name__ == "__main__":
    run_decision_service()
