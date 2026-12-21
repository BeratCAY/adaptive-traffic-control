import json
import os
import queue
import threading
import time
from collections import deque
from datetime import datetime, timezone

import clickhouse_connect
import traci
import yaml
from kafka import KafkaConsumer, KafkaProducer


def load_yaml(path):
    with open(path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)


def load_json(path):
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


def load_split_cfg(cfg):
    de_cfg = cfg["decision_engine"]
    ps = de_cfg.get("phase_split", {})
    pw = ps.get("pressure_weights", {})
    return {
        "rolling_window_sec": int(ps.get("rolling_window_sec", 120)),
        "min_samples_for_split": int(ps.get("min_samples_for_split", 30)),
        "split_blend_alpha": float(ps.get("split_blend_alpha", 0.5)),
        "rebalance_interval_sec": float(
            ps.get("rebalance_interval_sec", de_cfg.get("min_control_interval_sec", 30.0))
        ),
        "min_split_delta_sec": float(ps.get("min_split_delta_sec", 2.0)),
        "min_phase_load": float(ps.get("min_phase_load", 0.5)),
        "halting_weight": float(pw.get("halting", 2.0)),
        "vehicle_count_weight": float(pw.get("vehicle_count", 1.0)),
        "wait_divisor": float(pw.get("wait_divisor", 10.0)),
        "wait_cap": float(pw.get("wait_cap", 5.0)),
    }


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


def update_lane_history(lane_history, split_cfg=None):
    cfg_w = split_cfg or {}
    halting_w = float(cfg_w.get("halting_weight", 2.0))
    veh_w = float(cfg_w.get("vehicle_count_weight", 1.0))
    wait_div = max(float(cfg_w.get("wait_divisor", 10.0)), 1e-6)
    wait_cap = float(cfg_w.get("wait_cap", 5.0))

    for lane_id, hist in lane_history.items():
        halting = traci.lane.getLastStepHaltingNumber(lane_id)
        veh_count = traci.lane.getLastStepVehicleNumber(lane_id)
        wait_sec = traci.lane.getWaitingTime(lane_id)
        avg_lane_wait = (wait_sec / veh_count) if veh_count > 0 else 0.0
        pressure = halting * halting_w + veh_count * veh_w + min(avg_lane_wait / wait_div, wait_cap)
        hist.append(pressure)


def compute_phase_loads(phase_meta, lane_history, min_samples=30, min_phase_load=0.5):
    green_indices = phase_meta["green_indices"]
    phase_lanes = phase_meta["phase_lanes"]
    lane_phase_count = phase_meta["lane_phase_count"]

    phase_loads = {}
    for idx in green_indices:
        lanes = phase_lanes[idx]
        if not lanes:
            phase_loads[idx] = min_phase_load
            continue
        if any(len(lane_history[l]) < min_samples for l in lanes):
            return None

        lane_scores = []
        for lane_id in lanes:
            hist = lane_history[lane_id]
            avg_pressure = sum(hist) / len(hist)
            share = 1.0 / max(lane_phase_count.get(lane_id, 1), 1)
            lane_scores.append(avg_pressure * share)

        # Webster kritik serit ilkesi: kayan pencere ortalamasinin en yuklu seridi
        phase_loads[idx] = max(min_phase_load, max(lane_scores))

    return phase_loads


def allocate_green_durations(
    green_indices,
    plan_cfg,
    phase_loads=None,
    adaptive_split=True,
    prev_alloc=None,
    split_blend_alpha=0.5,
):
    n = len(green_indices)
    if n == 0:
        return {}

    total_green = int(round(float(plan_cfg["main_green_sec"]) + max(n - 1, 0) * float(plan_cfg["side_green_sec"])))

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
            alloc_f[i] = (1.0 - split_blend_alpha) * prev_alloc[i] + split_blend_alpha * alloc_f[i]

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
    split_cfg=None,
):
    logics = traci.trafficlight.getAllProgramLogics(tls_id)
    if not logics:
        return False, {}

    s_cfg = split_cfg or {}
    min_samples = int(s_cfg.get("min_samples_for_split", 30))
    min_phase_load = float(s_cfg.get("min_phase_load", 0.5))
    split_blend_alpha = float(s_cfg.get("split_blend_alpha", 0.5))
    min_split_delta = float(s_cfg.get("min_split_delta_sec", 2.0))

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
            min_samples=min_samples,
            min_phase_load=min_phase_load,
        )

    current_durs = {idx: float(logic.phases[idx].duration) for idx in green_indices}
    prev_alloc = None if force_update else current_durs
    green_alloc = allocate_green_durations(
        green_indices,
        plan_cfg,
        phase_loads=phase_loads,
        adaptive_split=adaptive_split,
        prev_alloc=prev_alloc,
        split_blend_alpha=split_blend_alpha,
    )
    yellow_dur = float(plan_cfg["yellow_sec"])

    max_diff = 0.0
    for idx in green_indices:
        max_diff = max(max_diff, abs(current_durs[idx] - green_alloc[idx]))
    for idx in yellow_indices:
        max_diff = max(max_diff, abs(logic.phases[idx].duration - yellow_dur))

    if not force_update and max_diff < min_split_delta:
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


def start_command_listener(bootstrap_servers, topic, cmd_queue, stop_event, group_id, ready_event):
    consumer = None
    try:
        consumer = KafkaConsumer(
            topic,
            bootstrap_servers=bootstrap_servers,
            value_deserializer=lambda m: json.loads(m.decode("utf-8")),
            auto_offset_reset="latest",
            enable_auto_commit=False,
            group_id=group_id,
            consumer_timeout_ms=500,
        )
        for _ in range(10):
            if stop_event.is_set():
                break
            consumer.poll(timeout_ms=300)
            if consumer.assignment():
                consumer.seek_to_end()
                break
        ready_event.set()
        print(f"[OK] Sinyal komut dinleyicisi aktif: {topic} | group_id={group_id}", flush=True)
        while not stop_event.is_set():
            for msg in consumer:
                if stop_event.is_set():
                    break
                cmd_queue.put(msg.value)
    except Exception as exc:
        print(f"[ERR] Sinyal komut dinleyicisi hatasi: {exc}", flush=True)
    finally:
        ready_event.set()
        if consumer is not None:
            consumer.close()


def main():
    cfg = load_yaml("/app/config/config.yaml")
    metadata = load_json(cfg["map"]["metadata_file"])

    control_mode = os.getenv("CONTROL_MODE", "adaptive").lower()
    scenario = os.getenv("SCENARIO", "S1").upper()
    seed = int(os.getenv("RANDOM_SEED", "42"))
    kafka_broker = os.getenv("KAFKA_BROKER", cfg["kafka"]["bootstrap_servers"])
    ch_host = os.getenv("CLICKHOUSE_HOST", "clickhouse")
    ch_port = int(os.getenv("CLICKHOUSE_PORT", "8123"))
    ch_db = os.getenv("CLICKHOUSE_DB", "traffic_db")

    raw_topic = cfg["kafka"]["topics"]["raw_telemetry"]
    cmd_topic = cfg["kafka"]["topics"]["signal_commands"]
    duration_sec = int(cfg["simulation"]["duration_sec"])
    step_delay = float(cfg["simulation"].get("realtime_step_delay_sec", 0.05))
    baseline_level = cfg["simulation"].get("baseline_plan", "MEDIUM").upper()
    plans_cfg = cfg["decision_engine"]["signal_plans"]
    split_cfg = load_split_cfg(cfg)
    rebalance_interval = split_cfg["rebalance_interval_sec"]

    producer = connect_kafka_producer(kafka_broker)
    ch_client = connect_clickhouse(ch_host, ch_port, ch_db)

    sumocfg_path = f"/app/sumo_net/generated/{scenario}_seed{seed}.sumocfg"
    sumo_cmd = [
        "sumo",
        "-c", sumocfg_path,
        "--seed", str(seed),
        "--no-step-log", "true",
        "--waiting-time-memory", "1000",
    ]
    traci.start(sumo_cmd)
    print(f"[OK] SUMO simulasyonu basladi: {sumocfg_path} | Mod: {control_mode}", flush=True)

    intersections = metadata["intersections"]
    phase_meta_by_k, lane_history = build_intersection_phase_meta(
        intersections,
        rolling_window_sec=split_cfg["rolling_window_sec"],
    )
    active_plan_levels = {}
    active_plans = {}
    last_rebalance_sim = {}
    prev_incoming_vehicles = {k: set() for k in intersections}
    prev_stopped_vehicles = {k: set() for k in intersections}

    for k_id, info in intersections.items():
        apply_signal_plan_to_tls(
            info["tls_id"],
            plans_cfg[baseline_level],
            phase_meta=phase_meta_by_k.get(k_id),
            lane_history=lane_history,
            adaptive_split=False,
            force_update=True,
            split_cfg=split_cfg,
        )
        active_plan_levels[k_id] = baseline_level
        active_plans[k_id] = plans_cfg[baseline_level]["plan_id"]
        last_rebalance_sim[k_id] = 0.0

    cmd_queue = queue.Queue()
    stop_event = threading.Event()
    listener_ready = threading.Event()
    if control_mode == "adaptive":
        listener_group_id = f"sumo-bridge-{scenario}-{control_mode}-{seed}-{int(time.time() * 1000)}"
        listener_thread = threading.Thread(
            target=start_command_listener,
            args=(kafka_broker, cmd_topic, cmd_queue, stop_event, listener_group_id, listener_ready),
            daemon=True,
        )
        listener_thread.start()
        listener_ready.wait(timeout=5.0)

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
    expected_records = 0
    arrived_vehicles_total = 0
    depart_times = {}
    completed_travel_times = []
    throughput_total = 0
    stop_count_total = 0
    run_start_wall = time.monotonic()
    run_start_epoch_ms = time.time() * 1000.0

    try:
        while step < duration_sec and traci.simulation.getMinExpectedNumber() > 0:
            traci.simulationStep()
            sim_time = traci.simulation.getTime()
            now_utc = datetime.now(timezone.utc)
            emitted_at_ms = time.time() * 1000.0

            if control_mode == "adaptive":
                update_lane_history(lane_history, split_cfg=split_cfg)

            for vid in traci.simulation.getDepartedIDList():
                depart_times[vid] = sim_time

            if control_mode == "adaptive":
                while not cmd_queue.empty():
                    cmd = cmd_queue.get_nowait()
                    cmd_scenario = str(cmd.get("scenario", "")).upper()
                    cmd_mode = str(cmd.get("control_mode", "")).lower()
                    cmd_seed_raw = cmd.get("seed")
                    try:
                        cmd_seed = int(cmd_seed_raw) if cmd_seed_raw is not None else None
                    except (TypeError, ValueError):
                        cmd_seed = None
                    try:
                        source_emitted_ms = float(cmd.get("source_emitted_at_ms", 0.0))
                    except (TypeError, ValueError):
                        source_emitted_ms = 0.0

                    if (
                        cmd_scenario != scenario
                        or cmd_mode != control_mode
                        or cmd_seed != seed
                        or source_emitted_ms < run_start_epoch_ms
                    ):
                        print(
                            f"[SKIP-STALE] t={int(sim_time)}s | cmd=({cmd_scenario},{cmd_mode},s{cmd_seed}) "
                            f"beklenen=({scenario},{control_mode},s{seed}) | "
                            f"src_delta={(run_start_epoch_ms - source_emitted_ms) / 1000.0:.1f}s",
                            flush=True,
                        )
                        continue

                    target_k = cmd.get("intersection_id")
                    density_level = cmd.get("density_level", "MEDIUM").upper()

                    if target_k in intersections and density_level in plans_cfg:
                        tls_id = intersections[target_k]["tls_id"]
                        plan_obj = plans_cfg[density_level]
                        applied, split_info = apply_signal_plan_to_tls(
                            tls_id,
                            plan_obj,
                            phase_meta=phase_meta_by_k.get(target_k),
                            lane_history=lane_history,
                            adaptive_split=True,
                            force_update=True,
                            split_cfg=split_cfg,
                        )
                        if applied:
                            active_plan_levels[target_k] = density_level
                            active_plans[target_k] = plan_obj["plan_id"]
                            last_rebalance_sim[target_k] = sim_time
                            e2e_latency_ms = max(0.0, (time.time() * 1000.0) - source_emitted_ms)
                            elapsed_now = max(time.monotonic() - run_start_wall, 0.001)
                            with delivery_lock:
                                current_rps = acked_records / elapsed_now

                            ch_client.insert(
                                "system_latency_logs",
                                [[
                                    now_utc,
                                    scenario,
                                    control_mode,
                                    seed,
                                    target_k,
                                    float(e2e_latency_ms),
                                    float(round(current_rps, 2)),
                                ]],
                                column_names=[
                                    "event_time",
                                    "scenario",
                                    "control_mode",
                                    "seed",
                                    "intersection_id",
                                    "e2e_latency_ms",
                                    "records_per_sec",
                                ],
                            )
                            print(
                                f"[PLAN] t={int(sim_time)}s | {target_k}: {plan_obj['plan_id']} | Split={split_info}",
                                flush=True,
                            )

                for k_id, info in intersections.items():
                    if sim_time - last_rebalance_sim[k_id] >= rebalance_interval:
                        plan_obj = plans_cfg[active_plan_levels[k_id]]
                        applied, split_info = apply_signal_plan_to_tls(
                            info["tls_id"],
                            plan_obj,
                            phase_meta=phase_meta_by_k.get(k_id),
                            lane_history=lane_history,
                            adaptive_split=True,
                            force_update=False,
                            split_cfg=split_cfg,
                        )
                        last_rebalance_sim[k_id] = sim_time
                        if applied:
                            print(
                                f"[SPLIT] t={int(sim_time)}s | {k_id}: {plan_obj['plan_id']} | Split={split_info}",
                                flush=True,
                            )

            for k_id, info in intersections.items():
                in_edges = info["incoming_edges"]
                current_vehs = set()
                current_stopped = set()
                queue_len = 0
                wait_times = []
                speeds = []
                occupancies = []

                for edge_id in in_edges:
                    queue_len += traci.edge.getLastStepHaltingNumber(edge_id)
                    occupancies.append(traci.edge.getLastStepOccupancy(edge_id))
                    speeds.append(traci.edge.getLastStepMeanSpeed(edge_id))

                    for vid in traci.edge.getLastStepVehicleIDs(edge_id):
                        current_vehs.add(vid)
                        wait_times.append(traci.vehicle.getWaitingTime(vid))
                        if traci.vehicle.getSpeed(vid) < 0.1:
                            current_stopped.add(vid)

                cleared_count = len(prev_incoming_vehicles[k_id] - current_vehs)
                new_stops = len(current_stopped - prev_stopped_vehicles[k_id])
                throughput_total += cleared_count
                stop_count_total += new_stops

                prev_incoming_vehicles[k_id] = current_vehs
                prev_stopped_vehicles[k_id] = current_stopped

                avg_wait = sum(wait_times) / len(wait_times) if wait_times else 0.0
                avg_speed = sum(speeds) / len(speeds) if speeds else 0.0
                avg_occ = sum(occupancies) / len(occupancies) if occupancies else 0.0

                payload = {
                    "event_time": now_utc.isoformat(),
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
                    "avg_speed": float(avg_speed),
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
            if step % 300 == 0:
                print(
                    f"[RUN] SimTime={int(sim_time)}/{duration_sec}s | Mod={control_mode} | AktifPlanlar={active_plans}",
                    flush=True,
                )

            if step_delay > 0:
                time.sleep(step_delay)

    finally:
        stop_event.set()
        producer.flush(timeout=15)
        producer.close()
        traci.close()

        wall_duration_sec = max(time.monotonic() - run_start_wall, 0.001)
        avg_travel_time = (
            sum(completed_travel_times) / len(completed_travel_times)
            if completed_travel_times
            else 0.0
        )
        with delivery_lock:
            final_acked = acked_records
            final_failed = failed_records

        continuity_pct = (final_acked / max(expected_records, 1)) * 100.0
        actual_rps = final_acked / wall_duration_sec

        summary = {
            "scenario": scenario,
            "control_mode": control_mode,
            "seed": seed,
            "sim_steps": step,
            "arrived_vehicles": arrived_vehicles_total,
            "avg_travel_time_sec": round(avg_travel_time, 2),
            "throughput_total": throughput_total,
            "stop_count_total": stop_count_total,
            "expected_records": expected_records,
            "acked_records": final_acked,
            "failed_records": final_failed,
            "continuity_pct": round(continuity_pct, 2),
            "actual_records_per_sec": round(actual_rps, 2),
            "wall_duration_sec": round(wall_duration_sec, 2),
        }
        print(
            f"[DONE] Simulasyon tamamlandi | Senaryo={scenario} | Mod={control_mode} | Seed={seed} | "
            f"Tamamlanan Arac={arrived_vehicles_total} | Ort. Seyahat Suresi={avg_travel_time:.2f} sn | "
            f"Sureklilik=%{continuity_pct:.2f} | Hiz={actual_rps:.2f} kayit/sn",
            flush=True,
        )
        print(f"[SUMMARY_JSON] {json.dumps(summary)}", flush=True)


if __name__ == "__main__":
    main()
