import json
import os
import sys
import time
from datetime import datetime, timezone

from kafka import KafkaConsumer, KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

if "SUMO_HOME" not in os.environ:
    sys.exit("SUMO_HOME ortam degiskeni bulunamadi!")

sys.path.append(os.path.join(os.environ["SUMO_HOME"], "tools"))
import traci

CONFIG_PATH = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "config.json"))
with open(CONFIG_PATH, "r", encoding="utf-8") as f:
    CFG = json.load(f)

KAFKA_BROKER = CFG["kafka"]["bootstrap_servers_host"]
RAW_TOPIC = CFG["kafka"]["raw_topic"]
CONTROL_TOPIC = CFG["kafka"]["control_topic"]

TC = CFG["threshold_control"]
LOW_Q_MAX = float(TC["low_queue_max"])
HIGH_Q_MIN = float(TC["high_queue_min"])
YELLOW_DURATION = int(TC["yellow_duration_sec"])
PLANS = TC["signal_plans"]

DEMO = CFG["live_demo"]
USE_GUI = bool(DEMO["use_gui"])
SCENARIO_NAME = DEMO["default_scenario_name"]
CFG_FILE = DEMO["default_scenario_cfg"]
STEP_DELAY_MS = int(DEMO["step_delay_ms"])
MAX_STEPS = int(CFG["experiment"]["max_steps"])


def ensure_topics():
    admin = KafkaAdminClient(bootstrap_servers=KAFKA_BROKER)
    for name in (RAW_TOPIC, CONTROL_TOPIC):
        try:
            admin.create_topics([NewTopic(name=name, num_partitions=1, replication_factor=1)])
        except TopicAlreadyExistsError:
            pass
    admin.close()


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


def get_initial_plan_label(q_len):
    if q_len < LOW_Q_MAX:
        return PLANS["Plan_A"]["label"]
    if q_len < HIGH_Q_MIN:
        return PLANS["Plan_B"]["label"]
    return PLANS["Plan_C"]["label"]


def run_producer():
    ensure_topics()
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )
    consumer = KafkaConsumer(
        CONTROL_TOPIC,
        bootstrap_servers=KAFKA_BROKER,
        auto_offset_reset="latest",
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        consumer_timeout_ms=1,
    )

    sumo_bin = "sumo-gui" if USE_GUI else "sumo"
    sumo_cmd = [sumo_bin, "-c", CFG_FILE, "--seed", "42", "--no-warnings", "true"]
    if USE_GUI:
        sumo_cmd.extend([
            "--gui-settings-file", "sumo_env/gui-settings.cfg",
            "--start",
            "--delay", str(STEP_DELAY_MS),
        ])

    traci.start(sumo_cmd)
    tls_ids = list(traci.trafficlight.getIDList())
    tls_info = analyze_tls_phases(tls_ids)

    if USE_GUI and tls_ids:
        coords = []
        for tls in tls_ids:
            try:
                coords.append(traci.junction.getPosition(tls))
            except Exception:
                c_lanes = traci.trafficlight.getControlledLanes(tls)
                if c_lanes:
                    coords.append(traci.lane.getShape(c_lanes[0])[-1])
        if coords:
            cx = sum(p[0] for p in coords) / len(coords)
            cy = sum(p[1] for p in coords) / len(coords)
            traci.gui.setOffset("View #0", cx, cy)
            traci.gui.setZoom("View #0", 320)


    pending_cmd = {tls: None for tls in tls_ids}
    yellow_timer = {tls: 0 for tls in tls_ids}

    print(f"[Kafka Producer] SUMO baslatildi ({sumo_bin}) | Senaryo: {SCENARIO_NAME} | Kavsaklar: {tls_ids}")

    for step in range(MAX_STEPS):
        if traci.simulation.getMinExpectedNumber() <= 0:
            break
        traci.simulationStep()
        now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"

        # 1. Kavsak telemetrisini oku ve traffic-raw topic'ine gonder
        for tls in tls_ids:
            lanes = list(set(traci.trafficlight.getControlledLanes(tls)))
            q_len = sum(traci.lane.getLastStepHaltingNumber(l) for l in lanes)
            w_time = sum(traci.lane.getWaitingTime(l) for l in lanes)
            spd = sum(traci.lane.getLastStepMeanSpeed(l) for l in lanes) / max(len(lanes), 1)
            occ = sum(traci.lane.getLastStepOccupancy(l) for l in lanes) / max(len(lanes), 1)

            g_phases = tls_info[tls]["green_phases"]
            curr_phase = traci.trafficlight.getPhase(tls)
            best_phase = curr_phase
            q_diff = 0.0

            if len(g_phases) >= 2:
                phase_queues = {
                    p: sum(traci.lane.getLastStepHaltingNumber(l) for l in p_lanes)
                    for p, p_lanes in g_phases.items()
                }
                best_phase = max(phase_queues, key=phase_queues.get)
                curr_q = phase_queues.get(curr_phase, 0.0)
                q_diff = float(phase_queues[best_phase] - curr_q)

            msg = {
                "event_time": now_iso,
                "sim_step": step,
                "scenario": SCENARIO_NAME,
                "algorithm": "Threshold-Streaming",
                "tls_id": tls,
                "queue_length": float(q_len),
                "wait_time": float(w_time),
                "mean_speed": float(spd),
                "occupancy": float(occ),
                "curr_phase": int(curr_phase),
                "best_phase": int(best_phase),
                "queue_diff": float(q_diff),
                "selected_plan": get_initial_plan_label(q_len),
                "sent_epoch_ms": time.time() * 1000.0,
            }
            producer.send(RAW_TOPIC, value=msg)

        # 2. Karar Servisi'nden gelen komutlari (traffic-control) oku
        records = consumer.poll(timeout_ms=1)
        for _, msgs in records.items():
            for record in msgs:
                cmd = record.value
                t_id = cmd.get("tls_id")
                if t_id in pending_cmd:
                    pending_cmd[t_id] = cmd

        # 3. Komutlari sari isik gecisi ve Plan A/B/C yesil suresiyle uygula
        for tls in tls_ids:
            g_phases = tls_info[tls]["green_phases"]
            if not g_phases:
                continue

            if yellow_timer[tls] > 0:
                yellow_timer[tls] -= 1
                if yellow_timer[tls] == 0 and pending_cmd[tls] is not None:
                    cmd = pending_cmd[tls]
                    traci.trafficlight.setPhase(tls, int(cmd["target_phase"]))
                    traci.trafficlight.setPhaseDuration(tls, float(cmd["green_duration_sec"]))
                    pending_cmd[tls] = None
                continue

            cmd = pending_cmd[tls]
            if cmd is not None:
                curr_p = traci.trafficlight.getPhase(tls)
                target_p = int(cmd["target_phase"])
                green_sec = float(cmd["green_duration_sec"])

                if target_p == curr_p:
                    traci.trafficlight.setPhaseDuration(tls, green_sec)
                    pending_cmd[tls] = None
                elif curr_p in g_phases:
                    yellow_idx = (curr_p + 1) % tls_info[tls]["num_phases"]
                    if yellow_idx not in g_phases:
                        traci.trafficlight.setPhase(tls, yellow_idx)
                        yellow_timer[tls] = YELLOW_DURATION
                    else:
                        traci.trafficlight.setPhase(tls, target_p)
                        traci.trafficlight.setPhaseDuration(tls, green_sec)
                        pending_cmd[tls] = None
                else:
                    pending_cmd[tls] = None

        if not USE_GUI:
            time.sleep(0.05)

    producer.flush()
    producer.close()
    consumer.close()
    traci.close()
    print("[Kafka Producer] Simulasyon tamamlandi.")


if __name__ == "__main__":
    run_producer()
