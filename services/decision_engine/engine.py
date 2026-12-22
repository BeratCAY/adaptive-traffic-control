import json
import os
import time
from datetime import datetime, timezone

import clickhouse_connect
import yaml
from kafka import KafkaConsumer, KafkaProducer


def load_yaml(path):
    with open(path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)


def connect_kafka_producer(bootstrap_servers, retries=20):
    for attempt in range(1, retries + 1):
        try:
            producer = KafkaProducer(
                bootstrap_servers=bootstrap_servers,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                acks="all",
            )
            print(f"[OK] Decision Engine Kafka Producer baglandi: {bootstrap_servers}", flush=True)
            return producer
        except Exception as exc:
            print(f"[WAIT] Kafka Producer bekleniyor ({attempt}/{retries}): {exc}", flush=True)
            time.sleep(2)
    raise RuntimeError("Decision Engine Kafka Producer baglanamadi.")


def connect_kafka_consumer(bootstrap_servers, topic, group_id, retries=20):
    for attempt in range(1, retries + 1):
        try:
            run_group_id = f"{group_id}-{int(time.time() * 1000)}"
            consumer = KafkaConsumer(
                topic,
                bootstrap_servers=bootstrap_servers,
                value_deserializer=lambda m: json.loads(m.decode("utf-8")),
                auto_offset_reset="latest",
                enable_auto_commit=False,
                group_id=run_group_id,
            )
            print(f"[OK] Decision Engine Kafka Consumer baglandi: {topic} (group={run_group_id})", flush=True)
            return consumer
        except Exception as exc:
            print(f"[WAIT] Kafka Consumer bekleniyor ({attempt}/{retries}): {exc}", flush=True)
            time.sleep(2)
    raise RuntimeError("Decision Engine Kafka Consumer baglanamadi.")


def connect_clickhouse(host, port, database, retries=20):
    for attempt in range(1, retries + 1):
        try:
            client = clickhouse_connect.get_client(host=host, port=port, database=database)
            client.command("SELECT 1")
            print(f"[OK] Decision Engine ClickHouse baglandi: {host}:{port}/{database}", flush=True)
            return client
        except Exception as exc:
            print(f"[WAIT] ClickHouse bekleniyor ({attempt}/{retries}): {exc}", flush=True)
            time.sleep(2)
    raise RuntimeError("Decision Engine ClickHouse baglanamadi.")


def evaluate_density_with_hysteresis(metrics, current_level, thresholds, hysteresis_ratio):
    q = metrics["queue_length"]
    w = metrics["avg_wait_time"]
    o = metrics["occupancy"]

    high_cfg = thresholds["high"]
    med_cfg = thresholds["medium"]

    high_factor = (1.0 - hysteresis_ratio) if current_level == "HIGH" else 1.0
    if (
        q >= high_cfg["queue_length"] * high_factor
        or w >= high_cfg["avg_wait_time"] * high_factor
        or o >= high_cfg["occupancy"] * high_factor
    ):
        return (
            "HIGH",
            f"HIGH esigi asildi (Q={q:.1f}, W={w:.1f}s, Occ={o:.2f}, factor={high_factor:.2f})",
        )

    med_factor = (1.0 - hysteresis_ratio) if current_level in ("MEDIUM", "HIGH") else 1.0
    if (
        q >= med_cfg["queue_length"] * med_factor
        or w >= med_cfg["avg_wait_time"] * med_factor
        or o >= med_cfg["occupancy"] * med_factor
    ):
        return (
            "MEDIUM",
            f"MEDIUM esigi asildi (Q={q:.1f}, W={w:.1f}s, Occ={o:.2f}, factor={med_factor:.2f})",
        )

    return (
        "LOW",
        f"Dusuk yogunluk (Q={q:.1f}, W={w:.1f}s, Occ={o:.2f})",
    )


def main():
    config_path = os.getenv("CONFIG_PATH", "/app/config/config.yaml")
    cfg = load_yaml(config_path)

    kafka_cfg = cfg["kafka"]
    ch_tables = cfg.get("clickhouse", {}).get("tables", {})
    de_cfg = cfg["decision_engine"]

    control_mode = os.getenv("CONTROL_MODE", "adaptive").lower()
    env_scenario = os.getenv("SCENARIO", "").strip().upper()
    env_seed_raw = os.getenv("RANDOM_SEED", "").strip()
    env_seed = int(env_seed_raw) if env_seed_raw else None

    kafka_broker = os.getenv("KAFKA_BROKER", kafka_cfg["bootstrap_servers"])
    ch_host = os.getenv("CLICKHOUSE_HOST", "clickhouse")
    ch_port = int(os.getenv("CLICKHOUSE_PORT", "8123"))
    ch_db = os.getenv("CLICKHOUSE_DB", cfg.get("clickhouse", {}).get("database", "traffic_db"))
    changes_table = ch_tables.get("signal_plan_changes", "signal_plan_changes")

    windowed_topic = kafka_cfg["topics"]["windowed_metrics"]
    cmd_topic = kafka_cfg["topics"]["signal_commands"]
    consumer_group_id = kafka_cfg.get("group_ids", {}).get(
        "decision_engine", "decision-engine-group"
    )

    consecutive_req = int(de_cfg["consecutive_windows_required"])
    min_interval_sec = float(de_cfg["min_control_interval_sec"])
    hysteresis_ratio = float(de_cfg["hysteresis_ratio"])
    run_reset_time_drop_sec = float(de_cfg.get("run_reset_time_drop_sec", 120.0))
    thresholds = de_cfg["thresholds"]
    signal_plans = de_cfg["signal_plans"]
    baseline_level = cfg["simulation"].get("baseline_plan", "MEDIUM").upper()

    producer = connect_kafka_producer(kafka_broker)
    consumer = connect_kafka_consumer(kafka_broker, windowed_topic, consumer_group_id)
    ch_client = connect_clickhouse(ch_host, ch_port, ch_db)

    state = {}

    print(
        f"[OK] Decision Engine hazir | Mod: {control_mode} | SenaryoFiltre: {env_scenario or 'ALL'} "
        f"| SeedFiltre: {env_seed if env_seed is not None else 'ALL'} | Hysteresis: %{int(hysteresis_ratio * 100)}",
        flush=True,
    )

    for message in consumer:
        msg = message.value
        k_id = msg.get("intersection_id")
        if not k_id or control_mode != "adaptive":
            continue

        msg_mode = str(msg.get("control_mode", control_mode)).lower()
        msg_scenario = str(msg.get("scenario", "S1")).upper()
        msg_seed = int(msg.get("seed", 42))

        if msg_mode != control_mode:
            continue
        if env_scenario and msg_scenario != env_scenario:
            continue
        if env_seed is not None and msg_seed != env_seed:
            continue

        raw_emitted = msg.get("source_emitted_at_ms")
        source_emitted_ms = float(raw_emitted) if raw_emitted is not None else (time.time() * 1000.0)
        msg_age_ms = (time.time() * 1000.0) - source_emitted_ms
        if msg_age_ms > 60000.0:
            continue

        run_key = (msg_scenario, msg_mode, msg_seed)
        sim_time = float(msg.get("sim_time", 0.0))
        window_end = str(msg.get("window_end", ""))

        if k_id not in state:
            state[k_id] = {
                "run_key": run_key,
                "current_level": baseline_level,
                "candidate_level": None,
                "consecutive_count": 0,
                "last_window_end": "",
                "max_sim_time": -1.0,
                "last_change_sim_time": -min_interval_sec,
            }

        st = state[k_id]

        if run_key != st["run_key"] or sim_time < st["max_sim_time"] - run_reset_time_drop_sec:
            st["run_key"] = run_key
            st["current_level"] = baseline_level
            st["candidate_level"] = None
            st["consecutive_count"] = 0
            st["last_window_end"] = ""
            st["max_sim_time"] = -1.0
            st["last_change_sim_time"] = -min_interval_sec

        if window_end and st["last_window_end"] and window_end <= st["last_window_end"]:
            continue

        st["last_window_end"] = window_end
        if sim_time > st["max_sim_time"]:
            st["max_sim_time"] = sim_time

        evaluated_level, reason = evaluate_density_with_hysteresis(
            msg,
            st["current_level"],
            thresholds,
            hysteresis_ratio,
        )

        if evaluated_level == st["candidate_level"]:
            st["consecutive_count"] += 1
        else:
            st["candidate_level"] = evaluated_level
            st["consecutive_count"] = 1

        elapsed_since_change = sim_time - st["last_change_sim_time"]

        if (
            st["candidate_level"] != st["current_level"]
            and st["consecutive_count"] >= consecutive_req
            and elapsed_since_change >= min_interval_sec
        ):
            prev_level = st["current_level"]
            new_level = st["candidate_level"]
            prev_plan_id = signal_plans[prev_level]["plan_id"]
            new_plan_id = signal_plans[new_level]["plan_id"]

            st["current_level"] = new_level
            st["candidate_level"] = None
            st["last_change_sim_time"] = sim_time
            st["consecutive_count"] = 0

            now_utc = datetime.now(timezone.utc)

            command_payload = {
                "event_time": now_utc.isoformat(),
                "sim_time": sim_time,
                "scenario": msg_scenario,
                "control_mode": control_mode,
                "seed": msg_seed,
                "intersection_id": k_id,
                "density_level": new_level,
                "plan_id": new_plan_id,
                "source_emitted_at_ms": source_emitted_ms,
                "reason": reason,
            }
            producer.send(cmd_topic, value=command_payload)
            producer.flush()

            ch_client.insert(
                changes_table,
                [[
                    now_utc,
                    sim_time,
                    msg_scenario,
                    control_mode,
                    msg_seed,
                    k_id,
                    new_level,
                    prev_plan_id,
                    new_plan_id,
                    reason,
                ]],
                column_names=[
                    "event_time",
                    "sim_time",
                    "scenario",
                    "control_mode",
                    "seed",
                    "intersection_id",
                    "density_level",
                    "previous_plan",
                    "new_plan",
                    "reason",
                ],
            )

            print(
                f"[SWITCH] t={int(sim_time)}s | {msg_scenario}/s{msg_seed} | {k_id}: "
                f"{prev_plan_id} -> {new_plan_id} | {reason}",
                flush=True,
            )


if __name__ == "__main__":
    main()
