from pathlib import Path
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


class WindowController:
    """Bir kavşağın ardışık ve eksiksiz simülasyon pencerelerini değerlendirir."""

    def __init__(self, cfg):
        self.settings = cfg["decision_engine"]
        self.step = int(cfg["spark"]["simulation_window_sec"])
        self.last = cfg["simulation"]["duration_sec"]
        self.level = cfg["simulation"]["initial_density"]
        self.last_step = 0
        self.last_change = -float(self.settings["min_control_interval_sec"])
        self.candidate = None
        self.confirmed = 0

    def decide(self, msg):
        t = float(msg["sim_time"])
        if t <= self.last_step:
            return None
        if t != self.last_step + self.step:
            self.confirmed = 0
        self.last_step = t
        old = msg["active_plan"]
        if msg["control_mode"] == "fixed" or t >= self.last:
            return "HOLD", self.level, old, "Sabit kontrol veya koşu sonu"

        level, reason = evaluate_density_with_hysteresis(
            msg, self.level, self.settings["thresholds"], self.settings["hysteresis_ratio"]
        )
        self.confirmed = self.confirmed + 1 if level == self.candidate else 1
        self.candidate = level
        if (level != self.level
                and self.confirmed >= self.settings["consecutive_windows_required"]
                and t - self.last_change >= self.settings["min_control_interval_sec"]):
            self.level = level
            self.confirmed = 0
        plan = self.settings["signal_plans"][self.level]["plan_id"]
        if old == plan:
            return "HOLD", self.level, plan, reason
        if t == self.step and level != self.level:
            reason = "Ortak başlangıç penceresi bitti. Aday yoğunluk henüz doğrulanmadı."
        self.last_change = t
        return "SWITCH", self.level, plan, reason


def main():
    ready = Path("/tmp/stream-ready")
    ready.unlink(missing_ok=True)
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

    max_age_ms = float(de_cfg["max_message_age_sec"]) * 1000
    intersections = set(cfg["simulation"]["intersections"])
    producer = connect_kafka_producer(kafka_broker)
    consumer = connect_kafka_consumer(kafka_broker, windowed_topic, consumer_group_id)
    ch_client = connect_clickhouse(ch_host, ch_port, ch_db)

    state = {}
    # "latest" konumunu ilk ölçümden önce belirle.
    while not consumer.assignment():
        consumer.poll(timeout_ms=500)
    for partition in consumer.assignment():
        consumer.position(partition)
    ready.touch()

    print(f"[OK] Decision Engine hazir | Mod: {control_mode}", flush=True)
    for message in consumer:
        msg = message.value
        k_id = msg.get("intersection_id")
        run_id = msg.get("run_id")
        if not run_id or k_id not in intersections or msg.get("control_mode") != control_mode:
            continue
        if env_scenario and msg["scenario"] != env_scenario:
            continue
        if env_seed is not None and int(msg["seed"]) != env_seed:
            continue
        source_ms = float(msg["source_emitted_at_ms"])
        if not 0 <= time.time() * 1000 - source_ms <= max_age_ms:
            continue

        key = (run_id, msg["scenario"], control_mode, msg["seed"], k_id)
        if key not in state:
            state = {k: v for k, v in state.items() if time.monotonic() - v[0] <= max_age_ms / 1000}
            controller = WindowController(cfg)
        else:
            controller = state[key][1]
        state[key] = (time.monotonic(), controller)
        result = controller.decide(msg)
        if result is None:
            continue

        action, level, plan, reason = result
        now = datetime.now(timezone.utc)
        payload = {k: msg[k] for k in ("run_id", "sim_time", "scenario", "control_mode", "seed",
                                         "intersection_id", "source_emitted_at_ms")}
        payload.update(action=action, event_time=now.isoformat(), density_level=level,
                       plan_id=plan, reason=reason)
        # HOLD yanıtı da gereklidir. Köprü her pencerenin tamamlandığını doğrular.
        producer.send(cmd_topic, value=payload).get(timeout=15)
        if action == "SWITCH":
            previous = msg["active_plan"]
            ch_client.insert(
                changes_table,
                [[run_id, now, msg["sim_time"], msg["scenario"], control_mode, msg["seed"],
                  k_id, level, previous, plan, reason]],
                column_names=["run_id", "event_time", "sim_time", "scenario", "control_mode",
                              "seed", "intersection_id", "density_level", "previous_plan",
                              "new_plan", "reason"],
            )
            print(f"[SWITCH] t={msg['sim_time']}s | {k_id}: {previous} -> {plan} | {reason}", flush=True)


if __name__ == "__main__":
    main()
