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
            print(f"[OK] Decision Engine Kafka Producer baglandi: {bootstrap_servers}")
            return producer
        except Exception as exc:
            print(f"[WAIT] Kafka Producer bekleniyor ({attempt}/{retries}): {exc}")
            time.sleep(2)
    raise RuntimeError("Decision Engine Kafka Producer baglanamadi.")


def connect_kafka_consumer(bootstrap_servers, topic, retries=20):
    for attempt in range(1, retries + 1):
        try:
            consumer = KafkaConsumer(
                topic,
                bootstrap_servers=bootstrap_servers,
                value_deserializer=lambda m: json.loads(m.decode("utf-8")),
                auto_offset_reset="latest",
                enable_auto_commit=True,
                group_id="decision-engine-group",
            )
            print(f"[OK] Decision Engine Kafka Consumer baglandi: {topic}")
            return consumer
        except Exception as exc:
            print(f"[WAIT] Kafka Consumer bekleniyor ({attempt}/{retries}): {exc}")
            time.sleep(2)
    raise RuntimeError("Decision Engine Kafka Consumer baglanamadi.")


def connect_clickhouse(host, port, database, retries=20):
    for attempt in range(1, retries + 1):
        try:
            client = clickhouse_connect.get_client(host=host, port=port, database=database)
            client.command("SELECT 1")
            print(f"[OK] Decision Engine ClickHouse baglandi: {host}:{port}/{database}")
            return client
        except Exception as exc:
            print(f"[WAIT] ClickHouse bekleniyor ({attempt}/{retries}): {exc}")
            time.sleep(2)
    raise RuntimeError("Decision Engine ClickHouse baglanamadi.")


def evaluate_density_with_hysteresis(metrics, current_level, thresholds, hysteresis_ratio):
    """
    Mevcut yogunluk seviyesine gore asimetrik esik (hysteresis) uygular.
    Yukari cikista tam esik (1.0), asagi iniste (1.0 - hysteresis_ratio) kullanilir.
    """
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
    cfg = load_yaml("/app/config/config.yaml")

    control_mode = os.getenv("CONTROL_MODE", "adaptive").lower()
    kafka_broker = os.getenv("KAFKA_BROKER", cfg["kafka"]["bootstrap_servers"])
    ch_host = os.getenv("CLICKHOUSE_HOST", "clickhouse")
    ch_port = int(os.getenv("CLICKHOUSE_PORT", "8123"))
    ch_db = os.getenv("CLICKHOUSE_DB", "traffic_db")

    windowed_topic = cfg["kafka"]["topics"]["windowed_metrics"]
    cmd_topic = cfg["kafka"]["topics"]["signal_commands"]

    de_cfg = cfg["decision_engine"]
    consecutive_req = int(de_cfg["consecutive_windows_required"])
    min_interval_sec = float(de_cfg["min_control_interval_sec"])
    hysteresis_ratio = float(de_cfg["hysteresis_ratio"])
    thresholds = de_cfg["thresholds"]
    signal_plans = de_cfg["signal_plans"]
    baseline_level = cfg["simulation"].get("baseline_plan", "MEDIUM").upper()

    producer = connect_kafka_producer(kafka_broker)
    consumer = connect_kafka_consumer(kafka_broker, windowed_topic)
    ch_client = connect_clickhouse(ch_host, ch_port, ch_db)

    # Her kavsak icin durum izleme tablosu
    state = {}

    print(f"[OK] Decision Engine hazir | Mod: {control_mode} | Hysteresis: %{int(hysteresis_ratio * 100)}")

    for message in consumer:
        msg = message.value
        k_id = msg.get("intersection_id")
        if not k_id:
            continue

        # Fixed-time modunda karar komutu uretilmez
        if control_mode != "adaptive":
            continue

        sim_time = float(msg.get("sim_time", 0.0))
        window_key = (msg.get("window_start"), msg.get("window_end"))

        if k_id not in state:
            state[k_id] = {
                "current_level": baseline_level,
                "candidate_level": None,
                "consecutive_count": 0,
                "last_window_key": None,
                "last_change_sim_time": -min_interval_sec,
            }

        st = state[k_id]

        # Yeni simulasyon kosusunda zaman sifirlandiysa durumu sifirla
        if sim_time < st["last_change_sim_time"]:
            st["current_level"] = baseline_level
            st["candidate_level"] = None
            st["consecutive_count"] = 0
            st["last_window_key"] = None
            st["last_change_sim_time"] = -min_interval_sec

        evaluated_level, reason = evaluate_density_with_hysteresis(
            msg,
            st["current_level"],
            thresholds,
            hysteresis_ratio,
        )

        # Ayni pencerenin ara guncellemesi ise ardisik sayaci sisirme
        if window_key != st["last_window_key"]:
            st["last_window_key"] = window_key
            if evaluated_level == st["candidate_level"]:
                st["consecutive_count"] += 1
            else:
                st["candidate_level"] = evaluated_level
                st["consecutive_count"] = 1
        else:
            # Ayni pencere icinde aday degistiyse guncelle
            if evaluated_level != st["candidate_level"]:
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
            st["last_change_sim_time"] = sim_time
            st["consecutive_count"] = 0

            now_utc = datetime.now(timezone.utc)

            command_payload = {
                "event_time": now_utc.isoformat(),
                "sim_time": sim_time,
                "intersection_id": k_id,
                "density_level": new_level,
                "plan_id": new_plan_id,
                "source_emitted_at_ms": float(msg.get("source_emitted_at_ms", time.time() * 1000.0)),
                "reason": reason,
            }
            producer.send(cmd_topic, value=command_payload)
            producer.flush()

            ch_client.insert(
                "signal_plan_changes",
                [[
                    now_utc,
                    sim_time,
                    msg.get("scenario", "S1"),
                    control_mode,
                    int(msg.get("seed", 42)),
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
                f"[SWITCH] t={int(sim_time)}s | {k_id}: {prev_plan_id} -> {new_plan_id} | {reason}"
            )


if __name__ == "__main__":
    main()