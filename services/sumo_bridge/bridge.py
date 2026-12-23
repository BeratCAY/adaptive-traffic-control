import hashlib
import json
import math
from pathlib import Path
from uuid import uuid4
import os
import threading
import time
from collections import deque
from datetime import datetime, timezone

import clickhouse_connect
import traci
import yaml
from kafka import KafkaConsumer, KafkaProducer, TopicPartition


def load_yaml(path):
    with open(path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)


def load_json(path):
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


def connect_kafka_producer(bootstrap_servers, retries=15):
    for attempt in range(1, retries + 1):
        try:
            producer = KafkaProducer(
                bootstrap_servers=bootstrap_servers,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                acks="all",
                linger_ms=5,
            )
            print(f"[OK] Kafka Producer baglandi: {bootstrap_servers}", flush=True)
            return producer
        except Exception as exc:
            print(f"[WAIT] Kafka Producer bekleniyor ({attempt}/{retries}): {exc}", flush=True)
            time.sleep(2)
    raise RuntimeError("Kafka Producer baglantisi kurulamadi.")


def connect_clickhouse(host, port, database, retries=15):
    for attempt in range(1, retries + 1):
        try:
            client = clickhouse_connect.get_client(host=host, port=port, database=database)
            client.command("SELECT 1")
            print(f"[OK] ClickHouse baglandi: {host}:{port}/{database}", flush=True)
            return client
        except Exception as exc:
            print(f"[WAIT] ClickHouse bekleniyor ({attempt}/{retries}): {exc}", flush=True)
            time.sleep(2)
    raise RuntimeError("ClickHouse baglantisi kurulamadi.")


def build_intersection_phase_meta(intersections, rolling_window_sec=120):
    meta_by_k = {}
    all_lanes = set()

    for k_id, info in intersections.items():
        tls_id = info["tls_id"]
        logics = traci.trafficlight.getAllProgramLogics(tls_id)
        if not logics:
            continue

        logic = logics[0]
        green_indices = [
            idx for idx, phase in enumerate(logic.phases)
            if ("G" in phase.state or "g" in phase.state) and "y" not in phase.state.lower()
        ]
        yellow_indices = [
            idx for idx, phase in enumerate(logic.phases)
            if "y" in phase.state.lower()
        ]

        controlled_links = traci.trafficlight.getControlledLinks(tls_id)
        phase_lanes = {}
        lane_phase_count = {}

        for idx in green_indices:
            state = logic.phases[idx].state
            lanes = set()
            for link_idx, ch in enumerate(state):
                if ch in ("G", "g") and link_idx < len(controlled_links):
                    for conn in controlled_links[link_idx]:
                        if conn and conn[0]:
                            lanes.add(conn[0])
            phase_lanes[idx] = lanes
            all_lanes.update(lanes)
            for lane_id in lanes:
                lane_phase_count[lane_id] = lane_phase_count.get(lane_id, 0) + 1

        meta_by_k[k_id] = {
            "green_indices": green_indices,
            "yellow_indices": yellow_indices,
            "phase_lanes": phase_lanes,
            "lane_phase_count": lane_phase_count,
        }

    lane_history = {lane_id: deque(maxlen=rolling_window_sec) for lane_id in all_lanes}
    return meta_by_k, lane_history


def update_lane_history(lane_history):
    for lane_id, hist in lane_history.items():
        halting = traci.lane.getLastStepHaltingNumber(lane_id)
        veh_count = traci.lane.getLastStepVehicleNumber(lane_id)
        wait_sec = traci.lane.getWaitingTime(lane_id)
        avg_lane_wait = (wait_sec / veh_count) if veh_count > 0 else 0.0
        pressure = halting * 2.0 + veh_count * 1.0 + min(avg_lane_wait / 10.0, 5.0)
        hist.append(pressure)


def compute_phase_loads(phase_meta, lane_history, min_samples_for_split=30):
    green_indices = phase_meta["green_indices"]
    phase_lanes = phase_meta["phase_lanes"]
    lane_phase_count = phase_meta["lane_phase_count"]

    phase_loads = {}
    for idx in green_indices:
        lanes = phase_lanes[idx]
        if not lanes:
            phase_loads[idx] = 0.5
            continue
        if any(len(lane_history[l]) < min_samples_for_split for l in lanes):
            return None

        lane_scores = []
        for lane_id in lanes:
            hist = lane_history[lane_id]
            avg_pressure = sum(hist) / len(hist)
            share = 1.0 / max(lane_phase_count.get(lane_id, 1), 1)
            lane_scores.append(avg_pressure * share)

        # Webster kritik serit ilkesi: kayan pencerenin en yuklu seridi
        phase_loads[idx] = max(0.5, max(lane_scores))

    return phase_loads


def allocate_green_durations(
    green_indices,
    plan_cfg,
    phase_loads=None,
    adaptive_split=True,
    prev_alloc=None,
    blend_alpha=0.5,
):
    n = len(green_indices)
    if n == 0:
        return {}

    total_green = int(plan_cfg["green_sec"]) * n

    if not adaptive_split or not phase_loads:
        base_dur = total_green // n
        rem = total_green - base_dur * n
        alloc = {idx: float(base_dur) for idx in green_indices}
        for idx in green_indices[:rem]:
            alloc[idx] += 1.0
        return alloc

    min_green = float(plan_cfg.get("min_green_sec", 12.0))
    max_green = float(plan_cfg.get("max_green_sec", float(total_green)))
    if min_green * n > total_green:
        min_green = total_green / n
    if max_green * n < total_green:
        max_green = total_green / n

    load_sum = sum(phase_loads[idx] for idx in green_indices)
    if load_sum <= 0:
        weights = {idx: 1.0 / n for idx in green_indices}
    else:
        weights = {idx: phase_loads[idx] / load_sum for idx in green_indices}

    # Iteratif water-filling: [min_green, max_green] sinirlari icinde toplam butceyi korur
    alloc_f = {idx: min_green for idx in green_indices}
    rem = max(0.0, float(total_green) - min_green * n)
    active = list(green_indices)
    while rem > 1e-6 and active:
        w_sum = sum(max(weights[i], 1e-6) for i in active)
        next_active = []
        used = 0.0
        capped_any = False
        for i in active:
            share = rem * (max(weights[i], 1e-6) / w_sum)
            cap_left = max_green - alloc_f[i]
            if share >= cap_left - 1e-6:
                alloc_f[i] = max_green
                used += cap_left
                capped_any = True
            else:
                next_active.append(i)
        if not capped_any:
            for i in active:
                alloc_f[i] += rem * (max(weights[i], 1e-6) / w_sum)
            rem = 0.0
            break
        rem -= used
        active = next_active

    # Ayni plan icinde yumusak sonumleme
    if (
        prev_alloc is not None
        and set(prev_alloc.keys()) == set(green_indices)
        and abs(sum(prev_alloc.values()) - float(total_green)) <= 0.5
        and all(min_green - 0.5 <= prev_alloc[i] <= max_green + 0.5 for i in green_indices)
    ):
        for i in green_indices:
            alloc_f[i] = (1.0 - blend_alpha) * prev_alloc[i] + blend_alpha * alloc_f[i]

    min_i = int(round(min_green))
    max_i = int(round(max_green))
    alloc = {
        idx: max(min_i, min(max_i, int(round(alloc_f[idx]))))
        for idx in green_indices
    }
    diff = total_green - sum(alloc.values())
    if diff != 0:
        order = sorted(green_indices, key=lambda i: phase_loads[i], reverse=(diff > 0))
        step = 1 if diff > 0 else -1
        remaining = abs(diff)
        guard = 0
        while remaining > 0 and guard < 100:
            changed = False
            for idx in order:
                if remaining == 0:
                    break
                if step < 0 and alloc[idx] <= min_i:
                    continue
                if step > 0 and alloc[idx] >= max_i:
                    continue
                alloc[idx] += step
                remaining -= 1
                changed = True
            if not changed:
                break
            guard += 1

    return {idx: float(v) for idx, v in alloc.items()}


def apply_signal_plan_to_tls(
    tls_id,
    plan_cfg,
    phase_meta=None,
    lane_history=None,
    adaptive_split=False,
    force_update=True,
    min_samples_for_split=30,
    blend_alpha=0.5,
    min_diff_sec=2.0,
):
    logics = traci.trafficlight.getAllProgramLogics(tls_id)
    if not logics:
        return False, {}

    logic = logics[0]
    if phase_meta is not None:
        green_indices = phase_meta["green_indices"]
        yellow_indices = phase_meta["yellow_indices"]
    else:
        green_indices = [
            idx for idx, phase in enumerate(logic.phases)
            if ("G" in phase.state or "g" in phase.state) and "y" not in phase.state.lower()
        ]
        yellow_indices = [
            idx for idx, phase in enumerate(logic.phases)
            if "y" in phase.state.lower()
        ]

    if not green_indices:
        return False, {}

    phase_loads = None
    if adaptive_split and phase_meta is not None and lane_history is not None:
        phase_loads = compute_phase_loads(
            phase_meta,
            lane_history,
            min_samples_for_split=min_samples_for_split,
        )

    current_durs = {idx: float(logic.phases[idx].duration) for idx in green_indices}
    prev_alloc = None if force_update else current_durs
    green_alloc = allocate_green_durations(
        green_indices,
        plan_cfg,
        phase_loads=phase_loads,
        adaptive_split=adaptive_split,
        prev_alloc=prev_alloc,
        blend_alpha=blend_alpha,
    )
    yellow_dur = float(plan_cfg["yellow_sec"])

    max_diff = 0.0
    for idx in green_indices:
        max_diff = max(max_diff, abs(current_durs[idx] - green_alloc[idx]))
    for idx in yellow_indices:
        max_diff = max(max_diff, abs(logic.phases[idx].duration - yellow_dur))

    if not force_update and max_diff < min_diff_sec:
        return False, {}

    sim_now = traci.simulation.getTime()
    cur_phase = traci.trafficlight.getPhase(tls_id) if sim_now > 0 else 0
    rem_dur = max(1.0, traci.trafficlight.getNextSwitch(tls_id) - sim_now) if sim_now > 0 else 0.0

    for idx in yellow_indices:
        logic.phases[idx].duration = yellow_dur
        logic.phases[idx].minDur = yellow_dur
        logic.phases[idx].maxDur = yellow_dur
    for idx in green_indices:
        dur = green_alloc[idx]
        logic.phases[idx].duration = dur
        logic.phases[idx].minDur = dur
        logic.phases[idx].maxDur = dur

    traci.trafficlight.setProgramLogic(tls_id, logic)
    if sim_now > 0 and 0 <= cur_phase < len(logic.phases):
        traci.trafficlight.setPhase(tls_id, cur_phase)
        # Aktif fazin kalan suresini aniden kesmeden tamamla; yeni sure sonraki cevrimde uygulanir
        traci.trafficlight.setPhaseDuration(tls_id, max(1.0, rem_dur))
    else:
        traci.trafficlight.setProgram(tls_id, logic.programID)

    split_summary = {f"P{idx}": int(round(green_alloc[idx])) for idx in green_indices}
    return True, split_summary


DENSITY_ORDER = {"LOW": 0, "MEDIUM": 1, "HIGH": 2}


def should_apply_corridor_offset(level, min_level="MEDIUM"):
    """Yoğunluk seviyesi koridor koordinasyonu eşiğini karşılıyorsa True döner."""
    return DENSITY_ORDER.get(str(level).upper(), 0) >= DENSITY_ORDER.get(str(min_level).upper(), 1)


def compute_corridor_offset_adjustment(
    sim_time,
    cycle_sec,
    cur_pos_sec,
    offset_sec,
    rem_dur_sec,
    max_adjust_sec=5.0,
    min_remaining_sec=1.0,
):
    """Kavşağı hedef yeşil dalga faz kaymasına yaklaştırmak için güvenli süre düzeltmesi hesaplar.

    Dönen değer: (yeni_kalan_sure, uygulanan_duzeltme)
    """
    cycle = float(cycle_sec)
    if cycle <= 0:
        return float(rem_dur_sec), 0.0
    target_pos = (float(sim_time) - float(offset_sec)) % cycle
    raw_delta = (target_pos - float(cur_pos_sec)) % cycle
    if raw_delta > cycle / 2.0:
        raw_delta -= cycle
    if abs(raw_delta) < 0.5:
        return float(rem_dur_sec), 0.0
    cap = max(0.0, float(max_adjust_sec))
    delta = max(-cap, min(cap, raw_delta))
    new_rem = max(float(min_remaining_sec), float(rem_dur_sec) + delta)
    actual_adj = new_rem - float(rem_dur_sec)
    return new_rem, actual_adj


def apply_corridor_offset_to_tls(tls_id, offset_sec, sim_now, max_adjust_sec=5.0):
    """Sadece aktif yeşil fazın kalan süresini yumuşakça kaydırır; sarı fazlara dokunmaz."""
    logics = traci.trafficlight.getAllProgramLogics(tls_id)
    if not logics or sim_now <= 0:
        return 0.0
    logic = logics[0]
    if not logic.phases:
        return 0.0
    cur_phase = traci.trafficlight.getPhase(tls_id)
    if not (0 <= cur_phase < len(logic.phases)):
        return 0.0
    phase = logic.phases[cur_phase]
    if "y" in phase.state.lower() or ("G" not in phase.state and "g" not in phase.state):
        return 0.0
    cycle_sec = sum(float(p.duration) for p in logic.phases)
    rem_dur = max(1.0, traci.trafficlight.getNextSwitch(tls_id) - sim_now)
    elapsed_in_phase = max(0.0, float(phase.duration) - rem_dur)
    cur_pos = sum(float(logic.phases[i].duration) for i in range(cur_phase)) + elapsed_in_phase
    new_rem, adj = compute_corridor_offset_adjustment(
        sim_now, cycle_sec, cur_pos, offset_sec, rem_dur, max_adjust_sec=max_adjust_sec
    )
    if abs(adj) >= 0.5:
        traci.trafficlight.setPhaseDuration(tls_id, new_rem)
        return adj
    return 0.0


def open_feedback_consumer(bootstrap_servers, topic, group_id):
    consumer = KafkaConsumer(
        bootstrap_servers=bootstrap_servers,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        enable_auto_commit=False,
        group_id=group_id,
    )
    partitions = [TopicPartition(topic, i) for i in sorted(consumer.partitions_for_topic(topic) or [])]
    if not partitions:
        raise RuntimeError(f"Komut kanalı hazır değil: {topic}")
    consumer.assign(partitions)
    consumer.seek_to_end(*partitions)
    for partition in partitions:
        consumer.position(partition)
    return consumer


def wait_for_feedback(consumer, run, sim_time, intersections, timeout_sec, max_age_ms):
    """Bir sonraki SUMO adımından önce bu pencereye ait tüm yanıtları bekle."""
    deadline = time.monotonic() + timeout_sec
    expected = set(intersections)
    replies = {}
    while len(replies) < len(expected):
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            missing = sorted(expected - replies.keys())
            raise TimeoutError(f"Karar zaman aşımı t={sim_time} eksik={missing}")
        for messages in consumer.poll(timeout_ms=max(1, min(500, int(remaining * 1000)))).values():
            for msg in messages:
                cmd = msg.value
                key = cmd.get("intersection_id")
                if key not in expected or any(cmd.get(k) != v for k, v in run.items()):
                    continue
                if cmd.get("sim_time") != sim_time:
                    continue
                if not 0 <= time.time() * 1000 - cmd["source_emitted_at_ms"] <= max_age_ms:
                    raise TimeoutError(f"Süresi geçmiş karar: {key} t={sim_time}")
                if cmd.get("action") not in ("SWITCH", "HOLD"):
                    raise ValueError("Bilinmeyen komut")
                if key in replies and replies[key] != cmd:
                    raise ValueError(f"Çelişen karar: {key} t={sim_time}")
                replies[key] = cmd
    return replies


def fixed_plan(seconds, yellow):
    return dict(plan_id=f"FIXED_{seconds}", green_sec=seconds, yellow_sec=yellow,
                min_green_sec=seconds, max_green_sec=seconds)


def main():
    config_path = os.getenv("CONFIG_PATH", "/app/config/config.yaml")
    cfg = load_yaml(config_path)
    metadata = load_json(cfg["map"]["metadata_file"])

    sim_cfg = cfg["simulation"]
    kafka_cfg = cfg["kafka"]
    ch_tables = cfg.get("clickhouse", {}).get("tables", {})
    de_cfg = cfg["decision_engine"]
    split_cfg = de_cfg.get("adaptive_split", {})

    run_id = uuid4().hex
    max_age_ms = 1000 * float(de_cfg["max_message_age_sec"])
    control_mode = os.getenv("CONTROL_MODE", "adaptive").lower()
    scenario = os.getenv("SCENARIO", "S1").upper()
    seed = int(os.getenv("RANDOM_SEED", "42"))
    kafka_broker = os.getenv("KAFKA_BROKER", kafka_cfg["bootstrap_servers"])
    ch_host = os.getenv("CLICKHOUSE_HOST", "clickhouse")
    ch_port = int(os.getenv("CLICKHOUSE_PORT", "8123"))
    ch_db = os.getenv("CLICKHOUSE_DB", cfg.get("clickhouse", {}).get("database", "traffic_db"))
    latency_table = ch_tables.get("system_latency_logs", "system_latency_logs")

    raw_topic = kafka_cfg["topics"]["raw_telemetry"]
    cmd_topic = kafka_cfg["topics"]["signal_commands"]
    actuator_group_id = kafka_cfg.get("group_ids", {}).get(
        "sumo_bridge_actuator", "sumo-bridge-actuator-group"
    )

    duration_sec = int(sim_cfg["duration_sec"])
    step_delay = float(os.getenv("STEP_DELAY_SEC") or sim_cfg["realtime_step_delay_sec"])
    span = int(cfg["spark"]["simulation_window_sec"])
    dt = float(sim_cfg["step_length_sec"])
    if span <= 0 or dt <= 0 or span % dt or duration_sec % span or step_delay < 0:
        raise ValueError("Geçersiz pencere, simülasyon süresi veya adım ayarı.")
    window_steps = int(span / dt)
    timeout_sec = float(sim_cfg["feedback_timeout_sec"])
    waiting_time_memory = int(sim_cfg.get("waiting_time_memory_sec", 1000))
    stopped_speed_thr = float(sim_cfg.get("stopped_speed_threshold_mps", 0.1))
    generated_dir = sim_cfg.get("generated_dir", "/app/sumo_net/generated")
    baseline = fixed_plan(int(os.getenv("FIXED_GREEN_SEC") or sim_cfg["fixed_green_sec"]),
                          int(sim_cfg["fixed_yellow_sec"]))
    if baseline["green_sec"] <= 0:
        raise ValueError("Sabit yeşil süresi pozitif olmalı.")

    plans_cfg = de_cfg["signal_plans"]
    adaptive_split_enabled = bool(split_cfg.get("enabled", True))
    split_override = os.getenv("ADAPTIVE_SPLIT", "").strip().lower()
    if control_mode not in ("fixed", "adaptive") or split_override not in ("", "true", "false"):
        raise ValueError("CONTROL_MODE veya ADAPTIVE_SPLIT geçersiz.")
    if split_override:
        adaptive_split_enabled = split_override == "true"
    adaptive_split_enabled = adaptive_split_enabled and control_mode == "adaptive"
    rolling_window_sec = math.ceil(split_cfg["rolling_window_sec"] / sim_cfg["step_length_sec"])
    min_samples_for_split = int(split_cfg.get("min_samples_for_split", 30))
    split_blend_alpha = float(split_cfg.get("blend_alpha", 0.5))
    split_min_diff_sec = float(split_cfg.get("min_diff_sec", 2.0))

    offset_cfg = de_cfg.get("corridor_offset", {})
    corridor_offset_enabled = bool(offset_cfg.get("enabled", False))
    offset_override = os.getenv("CORRIDOR_OFFSET", "").strip().lower()
    if offset_override not in ("", "true", "false"):
        raise ValueError("CORRIDOR_OFFSET geçersiz (true/false olmalı).")
    if offset_override:
        corridor_offset_enabled = offset_override == "true"
    corridor_offset_enabled = corridor_offset_enabled and control_mode == "adaptive"
    offset_min_level = offset_cfg.get("min_level", "MEDIUM")
    offset_max_adjust = float(offset_cfg.get("max_adjust_sec", 5.0))
    offsets_sec = {k: float(v) for k, v in offset_cfg.get("offsets_sec", {}).items()}

    producer = connect_kafka_producer(kafka_broker)
    ch_client = connect_clickhouse(ch_host, ch_port, ch_db)
    feedback = open_feedback_consumer(kafka_broker, cmd_topic, actuator_group_id)
    run = dict(run_id=run_id, scenario=scenario, control_mode=control_mode, seed=seed)

    sumocfg_path = f"{generated_dir}/{scenario}_seed{seed}.sumocfg"
    route_path = Path(generated_dir) / f"{scenario}_seed{seed}.rou.xml"
    route_sha256 = hashlib.sha256(route_path.read_bytes()).hexdigest()
    sumo_cmd = [
        "sumo",
        "-c", sumocfg_path,
        "--seed", str(seed),
        "--no-step-log", "true",
        "--waiting-time-memory", str(waiting_time_memory),
    ]
    traci.start(sumo_cmd)
    print(
        f"[OK] SUMO simulasyonu basladi: {sumocfg_path} | Mod: {control_mode} | "
        f"AdaptiveSplit: {adaptive_split_enabled} | CorridorOffset: {corridor_offset_enabled}",
        flush=True,
    )

    intersections = {k: metadata["intersections"][k] for k in sim_cfg["intersections"]}
    phase_meta_by_k, lane_history = build_intersection_phase_meta(
        intersections,
        rolling_window_sec=rolling_window_sec,
    )
    active_plans = {}
    prev_incoming_vehicles = {k: set() for k in intersections}
    prev_stopped_vehicles = {k: set() for k in intersections}

    for k_id, info in intersections.items():
        applied, _ = apply_signal_plan_to_tls(
            info["tls_id"],
            baseline,
            phase_meta=phase_meta_by_k.get(k_id),
            lane_history=lane_history,
            adaptive_split=False,
            force_update=True,
            min_samples_for_split=min_samples_for_split,
            blend_alpha=split_blend_alpha,
            min_diff_sec=split_min_diff_sec,
        )
        if not applied:
            raise RuntimeError(f"{k_id} başlangıç planı uygulanamadı.")
        active_plans[k_id] = baseline["plan_id"]

    # Gerçek olay zamanı ayrıca saklanır. Spark için ilk simülasyon adımını
    # pencere başına hizala. Böylece makine hızı ve başlatma anı kararı etkilemez.
    anchor = int(time.time() // span) * span
    delivery_lock = threading.Lock()
    acked_records = 0
    failed_records = 0

    def on_send_success(_metadata):
        nonlocal acked_records
        with delivery_lock:
            acked_records += 1

    def on_send_error(_exc):
        nonlocal failed_records
        with delivery_lock:
            failed_records += 1

    step = 0
    wall_duration_sec = None
    first_emitted_at_ms = None
    last_sim_time = 0.0
    expected_records = 0
    departed_vehicles_total = 0
    arrived_vehicles_total = 0
    teleport_count_total = 0
    plan_updates_count = 0
    split_updates_count = 0
    depart_times = {}
    completed_travel_times = []
    throughput_total = 0
    stop_count_total = 0
    veh_speed_weighted_sum = 0.0
    veh_speed_weighted_cnt = 0
    run_start_wall = time.monotonic()

    try:
        while last_sim_time < duration_sec:
            traci.simulationStep()
            sim_time = traci.simulation.getTime()
            last_sim_time = sim_time
            now_utc = datetime.now(timezone.utc)
            emitted_at_ms = now_utc.timestamp() * 1000.0
            if first_emitted_at_ms is None:
                first_emitted_at_ms = emitted_at_ms

            teleport_count_total += int(traci.simulation.getStartingTeleportNumber())

            if control_mode == "adaptive" and adaptive_split_enabled:
                update_lane_history(lane_history)

            departed_ids = traci.simulation.getDepartedIDList()
            departed_vehicles_total += len(departed_ids)
            for vid in departed_ids:
                depart_times[vid] = sim_time

            for k_id, info in intersections.items():
                in_edges = info["incoming_edges"]
                current_vehs = set()
                current_stopped = set()
                queue_len = 0
                wait_times = []
                veh_speeds = []
                occupancies = []

                for edge_id in in_edges:
                    queue_len += traci.edge.getLastStepHaltingNumber(edge_id)
                    occupancies.append(traci.edge.getLastStepOccupancy(edge_id))

                    for vid in traci.edge.getLastStepVehicleIDs(edge_id):
                        current_vehs.add(vid)
                        wait_times.append(traci.vehicle.getWaitingTime(vid))
                        v_speed = traci.vehicle.getSpeed(vid)
                        veh_speeds.append(v_speed)
                        if v_speed < stopped_speed_thr:
                            current_stopped.add(vid)

                cleared_count = len(prev_incoming_vehicles[k_id] - current_vehs)
                new_stops = len(current_stopped - prev_stopped_vehicles[k_id])
                throughput_total += cleared_count
                stop_count_total += new_stops

                prev_incoming_vehicles[k_id] = current_vehs
                prev_stopped_vehicles[k_id] = current_stopped

                avg_wait = sum(wait_times) / len(wait_times) if wait_times else 0.0
                if veh_speeds:
                    s_sum = sum(veh_speeds)
                    s_cnt = len(veh_speeds)
                    avg_speed = s_sum / s_cnt
                    veh_speed_weighted_sum += s_sum
                    veh_speed_weighted_cnt += s_cnt
                else:
                    # Bos kenarlarda serbest akis hizi eklemek yerine null gonderilir
                    avg_speed = None
                avg_occ = sum(occupancies) / len(occupancies) if occupancies else 0.0

                payload = {
                    "run_id": run_id,
                    "event_time": now_utc.isoformat(),
                    "sim_event_time": datetime.fromtimestamp(anchor + step * dt, timezone.utc).isoformat(),
                    "emitted_at_ms": emitted_at_ms,
                    "sim_time": sim_time,
                    "scenario": scenario,
                    "control_mode": control_mode,
                    "seed": seed,
                    "intersection_id": k_id,
                    "tls_id": info["tls_id"],
                    "active_plan": active_plans[k_id],
                    "queue_length": float(queue_len),
                    "avg_wait_time": float(avg_wait),
                    "avg_speed": float(avg_speed) if avg_speed is not None else None,
                    "occupancy": float(avg_occ),
                    "throughput": int(cleared_count),
                    "stop_count": int(new_stops),
                }
                expected_records += 1
                fut = producer.send(raw_topic, value=payload)
                fut.add_callback(on_send_success)
                fut.add_errback(on_send_error)

            arrived_ids = traci.simulation.getArrivedIDList()
            arrived_vehicles_total += len(arrived_ids)
            for vid in arrived_ids:
                dep_t = depart_times.pop(vid, None)
                if dep_t is not None:
                    completed_travel_times.append(sim_time - dep_t)

            step += 1
            if step % window_steps == 0:
                producer.flush(timeout=15)
                replies = wait_for_feedback(feedback, run, sim_time, intersections, timeout_sec, max_age_ms)
                for k_id, info in intersections.items():
                    cmd = replies[k_id]
                    switch = cmd["action"] == "SWITCH"
                    previous = active_plans[k_id]
                    if control_mode == "fixed" or sim_time >= duration_sec:
                        if switch or cmd["plan_id"] != previous:
                            raise ValueError("Sabit mod veya koşu sonu için geçersiz plan değişimi.")
                        continue

                    plan = plans_cfg[cmd["density_level"]]
                    if cmd["plan_id"] != plan["plan_id"] or switch != (previous != cmd["plan_id"]):
                        raise ValueError(f"Plan tutarsızlığı: {k_id}")
                    if not switch and not adaptive_split_enabled and not corridor_offset_enabled:
                        continue
                    applied, split_info = False, {}
                    if switch or adaptive_split_enabled:
                        applied, split_info = apply_signal_plan_to_tls(
                            info["tls_id"], plan, phase_meta_by_k[k_id], lane_history,
                            adaptive_split=adaptive_split_enabled, force_update=switch,
                            min_samples_for_split=min_samples_for_split, blend_alpha=split_blend_alpha,
                            min_diff_sec=split_min_diff_sec,
                        )
                    if switch:
                        if not applied:
                            raise RuntimeError(f"TraCI planı uygulayamadı: {k_id}")
                        plan_updates_count += 1
                        active_plans[k_id] = plan["plan_id"]
                        applied_at = datetime.now(timezone.utc)
                        latency = applied_at.timestamp() * 1000 - cmd["source_emitted_at_ms"]
                        rate = acked_records / max(time.monotonic() - run_start_wall, 0.001)
                        ch_client.insert(
                            latency_table,
                            [[run_id, sim_time, previous, plan["plan_id"], cmd["reason"], applied_at,
                              scenario, control_mode, seed, k_id, latency, round(rate, 2)]],
                            column_names=["run_id", "sim_time", "previous_plan", "new_plan", "reason",
                                          "event_time", "scenario", "control_mode", "seed",
                                          "intersection_id", "e2e_latency_ms", "records_per_sec"],
                        )
                    elif applied:
                        split_updates_count += 1
                    if corridor_offset_enabled and should_apply_corridor_offset(cmd["density_level"], offset_min_level):
                        adj = apply_corridor_offset_to_tls(
                            info["tls_id"],
                            offsets_sec.get(k_id, 0.0),
                            sim_time,
                            max_adjust_sec=offset_max_adjust,
                        )
                        if abs(adj) >= 0.5:
                            print(f"[OFFSET] t={sim_time:g}s | {k_id}: adj={adj:+.1f}s (target={offsets_sec.get(k_id, 0.0):g}s)", flush=True)
                    if applied:
                        tag = "PLAN" if switch else "SPLIT"
                        print(f"[{tag}] t={sim_time:g}s | {k_id}: {plan['plan_id']} | Split={split_info}", flush=True)

            if step % 300 == 0:
                print(
                    f"[RUN] SimTime={int(sim_time)}/{duration_sec}s | Mod={control_mode} | AktifPlanlar={active_plans}",
                    flush=True,
                )

            if step_delay > 0:
                time.sleep(step_delay)

        producer.flush(timeout=15)
        wall_duration_sec = max(time.monotonic() - run_start_wall, 0.001)

    finally:
        feedback.close()
        try:
            producer.flush(timeout=15)
            producer.close()
        except Exception as exc:
            print(f"[WARN] Kafka Producer kapatilirken hata: {exc}", flush=True)
        try:
            traci.close()
        except Exception as exc:
            print(f"[WARN] TraCI kapatilirken hata: {exc}", flush=True)

        wall_duration_sec = wall_duration_sec or max(time.monotonic() - run_start_wall, 0.001)
        avg_travel_time = (
            sum(completed_travel_times) / len(completed_travel_times)
            if completed_travel_times
            else 0.0
        )
        unarrived_vehicles = len(depart_times)
        all_elapsed = list(completed_travel_times) + [
            max(0.0, last_sim_time - dep_t) for dep_t in depart_times.values()
        ]
        avg_travel_time_incl_unarrived = (
            sum(all_elapsed) / len(all_elapsed)
            if all_elapsed
            else 0.0
        )
        avg_speed_weighted_mps = (
            veh_speed_weighted_sum / veh_speed_weighted_cnt
            if veh_speed_weighted_cnt > 0
            else 0.0
        )
        with delivery_lock:
            final_acked = acked_records
            final_failed = failed_records

        continuity_pct = (final_acked / max(expected_records, 1)) * 100.0
        actual_rps = final_acked / wall_duration_sec

        summary = {
            "run_id": run_id,
            "first_emitted_at_ms": first_emitted_at_ms,
            "route_sha256": route_sha256,
            "fixed_green_sec": baseline["green_sec"],
            "window_sim_sec": span,
            "adaptive_split": adaptive_split_enabled,
            "scenario": scenario,
            "control_mode": control_mode,
            "seed": seed,
            "sim_steps": step,
            "departed_vehicles": departed_vehicles_total,
            "arrived_vehicles": arrived_vehicles_total,
            "unarrived_vehicles": unarrived_vehicles,
            "avg_travel_time_sec": round(avg_travel_time, 2),
            "avg_travel_time_incl_unarrived_sec": round(avg_travel_time_incl_unarrived, 2),
            "avg_speed_weighted_mps": round(avg_speed_weighted_mps, 2),
            "throughput_total": throughput_total,
            "stop_count_total": stop_count_total,
            "teleport_count": teleport_count_total,
            "plan_updates_count": plan_updates_count,
            "split_updates_count": split_updates_count,
            "expected_records": expected_records,
            "acked_records": final_acked,
            "failed_records": final_failed,
            "continuity_pct": round(continuity_pct, 2),
            "actual_records_per_sec": round(actual_rps, 2),
            "wall_duration_sec": round(wall_duration_sec, 2),
        }
        print(
            f"[DONE] Simulasyon tamamlandi | Senaryo={scenario} | Mod={control_mode} | Seed={seed} | "
            f"Biten={arrived_vehicles_total} | Kalan={unarrived_vehicles} | Teleport={teleport_count_total} | "
            f"Ort. Seyahat={avg_travel_time:.2f} sn (Tumu={avg_travel_time_incl_unarrived:.2f} sn) | "
            f"Agirlikli Hiz={avg_speed_weighted_mps:.2f} m/s | PLAN={plan_updates_count} | SPLIT={split_updates_count} | "
            f"Producer ACK=%{continuity_pct:.2f} | Hiz={actual_rps:.2f} kayit/sn",
            flush=True,
        )
        print(f"[SUMMARY_JSON] {json.dumps(summary)}", flush=True)


if __name__ == "__main__":
    main()
