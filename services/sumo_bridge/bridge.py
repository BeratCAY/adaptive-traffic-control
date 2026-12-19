import json
import os
import queue
import threading
import time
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


def connect_kafka_producer(bootstrap_servers, retries=15):
    for attempt in range(1, retries + 1):
        try:
            producer = KafkaProducer(
                bootstrap_servers=bootstrap_servers,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                acks="all",
                linger_ms=5,
            )
            print(f"[OK] Kafka Producer baglandi: {bootstrap_servers}")
            return producer
        except Exception as exc:
            print(f"[WAIT] Kafka Producer bekleniyor ({attempt}/{retries}): {exc}")
            time.sleep(2)
    raise RuntimeError("Kafka Producer baglantisi kurulamadi.")


def connect_clickhouse(host, port, database, retries=15):
    for attempt in range(1, retries + 1):
        try:
            client = clickhouse_connect.get_client(host=host, port=port, database=database)
            client.command("SELECT 1")
            print(f"[OK] ClickHouse baglandi: {host}:{port}/{database}")
            return client
        except Exception as exc:
            print(f"[WAIT] ClickHouse bekleniyor ({attempt}/{retries}): {exc}")
            time.sleep(2)
    raise RuntimeError("ClickHouse baglantisi kurulamadi.")


def apply_signal_plan_to_tls(tls_id, plan_cfg):
    """
    SUMO trafik isigi faz surelerini secilen plana (LOW, MEDIUM, HIGH) gore gunceller.
    En yuksek yesil isik oranina sahip ana faz main_green_sec, diger yesil fazlar side_green_sec alir.
    """
    logics = traci.trafficlight.getAllProgramLogics(tls_id)
    if not logics:
        return False

    logic = logics[0]
    green_indices = [
        idx for idx, phase in enumerate(logic.phases)
        if ("G" in phase.state or "g" in phase.state) and "y" not in phase.state.lower()
    ]
    yellow_indices = [
        idx for idx, phase in enumerate(logic.phases)
        if "y" in phase.state.lower()
    ]

    main_green_idx = None
    if green_indices:
        main_green_idx = max(
            green_indices,
            key=lambda i: logic.phases[i].state.count("G") + logic.phases[i].state.count("g"),
        )

    for idx, phase in enumerate(logic.phases):
        if idx in yellow_indices:
            phase.duration = float(plan_cfg["yellow_sec"])
            phase.minDur = float(plan_cfg["yellow_sec"])
            phase.maxDur = float(plan_cfg["yellow_sec"])
        elif idx == main_green_idx:
            phase.duration = float(plan_cfg["main_green_sec"])
            phase.minDur = float(plan_cfg["main_green_sec"])
            phase.maxDur = float(plan_cfg["main_green_sec"])
        elif idx in green_indices:
            phase.duration = float(plan_cfg["side_green_sec"])
            phase.minDur = float(plan_cfg["side_green_sec"])
            phase.maxDur = float(plan_cfg["side_green_sec"])

    traci.trafficlight.setProgramLogic(tls_id, logic)
    traci.trafficlight.setProgram(tls_id, logic.programID)
    return True


def start_command_listener(bootstrap_servers, topic, cmd_queue, stop_event):
    """Karar servisinden gelen sinyal degisiklik komutlarini arka planda dinler."""
    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=bootstrap_servers,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        auto_offset_reset="latest",
        enable_auto_commit=True,
        group_id="sumo-bridge-actuator-group",
        consumer_timeout_ms=500,
    )
    print(f"[OK] Sinyal komut dinleyicisi aktif: {topic}")
    while not stop_event.is_set():
        for msg in consumer:
            if stop_event.is_set():
                break
            cmd_queue.put(msg.value)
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
    print(f"[OK] SUMO simulasyonu basladi: {sumocfg_path} | Mod: {control_mode}")

    intersections = metadata["intersections"]
    active_plans = {}
    prev_incoming_vehicles = {k: set() for k in intersections}
    prev_stopped_vehicles = {k: set() for k in intersections}

    # Baslangicta tum kavsaklari baseline planina (MEDIUM) ayarla
    for k_id, info in intersections.items():
        apply_signal_plan_to_tls(info["tls_id"], plans_cfg[baseline_level])
        active_plans[k_id] = plans_cfg[baseline_level]["plan_id"]

    cmd_queue = queue.Queue()
    stop_event = threading.Event()
    if control_mode == "adaptive":
        listener_thread = threading.Thread(
            target=start_command_listener,
            args=(kafka_broker, cmd_topic, cmd_queue, stop_event),
            daemon=True,
        )
        listener_thread.start()

    step = 0
    total_travel_time_acc = 0.0
    arrived_vehicles_total = 0

    try:
        while step < duration_sec and traci.simulation.getMinExpectedNumber() > 0:
            traci.simulationStep()
            sim_time = traci.simulation.getTime()
            now_utc = datetime.now(timezone.utc)
            emitted_at_ms = time.time() * 1000.0

            # 1. Adaptif modda bekleyen sinyal guncelleme komutlarini TraCI ile uygula
            if control_mode == "adaptive":
                while not cmd_queue.empty():
                    cmd = cmd_queue.get_nowait()
                    target_k = cmd.get("intersection_id")
                    density_level = cmd.get("density_level", "MEDIUM").upper()
                    source_emitted_ms = float(cmd.get("source_emitted_at_ms", emitted_at_ms))

                    if target_k in intersections and density_level in plans_cfg:
                        tls_id = intersections[target_k]["tls_id"]
                        plan_obj = plans_cfg[density_level]
                        if apply_signal_plan_to_tls(tls_id, plan_obj):
                            active_plans[target_k] = plan_obj["plan_id"]
                            e2e_latency_ms = max(0.0, (time.time() * 1000.0) - source_emitted_ms)

                            ch_client.insert(
                                "system_latency_logs",
                                [[
                                    now_utc,
                                    scenario,
                                    control_mode,
                                    seed,
                                    target_k,
                                    float(e2e_latency_ms),
                                    float(len(intersections) / max(step_delay, 0.001)),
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

            # 2. Her kavsak icin anlik trafik metriklerini topla ve Kafka'ya bas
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

                    veh_ids = traci.edge.getLastStepVehicleIDs(edge_id)
                    for vid in veh_ids:
                        current_vehs.add(vid)
                        wait_times.append(traci.vehicle.getWaitingTime(vid))
                        if traci.vehicle.getSpeed(vid) < 0.1:
                            current_stopped.add(vid)

                # Onceki adimda giris kenarinda olup simdi kavsagi gecen arac sayisi (throughput)
                cleared_count = len(prev_incoming_vehicles[k_id] - current_vehs)
                # Yeni duraklayan arac sayisi (stop_count)
                new_stops = len(current_stopped - prev_stopped_vehicles[k_id])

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
                producer.send(raw_topic, value=payload)

            arrived_vehicles_total += traci.simulation.getArrivedNumber()
            total_travel_time_acc += traci.vehicle.getIDCount() * cfg["simulation"]["step_length_sec"]

            step += 1
            if step % 300 == 0:
                print(f"[RUN] SimTime={int(sim_time)}/{duration_sec}s | Mod={control_mode} | AktifPlanlar={active_plans}")

            if step_delay > 0:
                time.sleep(step_delay)

    finally:
        stop_event.set()
        producer.flush()
        producer.close()
        traci.close()
        avg_travel_time = total_travel_time_acc / max(arrived_vehicles_total, 1)
        print(
            f"[DONE] Simulasyon tamamlandi | Senaryo={scenario} | Mod={control_mode} | Seed={seed} | "
            f"Tamamlanan Arac={arrived_vehicles_total} | Ort. Seyahat Suresi={avg_travel_time:.2f} sn"
        )


if __name__ == "__main__":
    main()