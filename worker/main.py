import os
import json
import time
from datetime import datetime

from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable
from sqlalchemy import create_engine, text


# ===== ENV =====
DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://app:app@db:5432/appdb")
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "redpanda:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "orders")
KAFKA_GROUP_ID = os.getenv("KAFKA_GROUP_ID", "order-worker-final")


# ===== DB =====
engine = create_engine(DATABASE_URL, pool_pre_ping=True)


def wait_for_db(timeout_sec: int = 60) -> None:
    deadline = time.time() + timeout_sec
    while True:
        try:
            with engine.connect() as conn:
                conn.execute(text("SELECT 1"))
            print("Connected to DB ✅", flush=True)
            return
        except Exception:
            if time.time() > deadline:
                raise RuntimeError("DB not ready")
            print("DB not ready yet. Retrying in 2s...", flush=True)
            time.sleep(2)


def ensure_tables() -> None:
    with engine.begin() as conn:
        conn.execute(
            text(
                """
                CREATE TABLE IF NOT EXISTS order_events (
                    id SERIAL PRIMARY KEY,
                    order_id INTEGER NOT NULL,
                    event_type TEXT NOT NULL,
                    payload JSONB NOT NULL,
                    created_at TIMESTAMP NOT NULL
                );
                """
            )
        )


# ===== KAFKA =====
def connect_consumer() -> KafkaConsumer:
    while True:
        try:
            print(f"Connecting to Kafka at {KAFKA_BOOTSTRAP} ...", flush=True)
            consumer = KafkaConsumer(
                KAFKA_TOPIC,
                bootstrap_servers=KAFKA_BOOTSTRAP,
                value_deserializer=lambda v: json.loads(v.decode("utf-8")),
                auto_offset_reset="earliest",
                enable_auto_commit=True,
                group_id=KAFKA_GROUP_ID,
            )
            print("Connected to Kafka ✅", flush=True)
            return consumer
        except NoBrokersAvailable:
            print("Kafka not ready yet. Retrying in 2s...", flush=True)
            time.sleep(2)


# ===== WORKER =====
def consume() -> None:
    consumer = connect_consumer()

    for msg in consumer:
        payload = msg.value
        print(f"RECEIVED: {payload}", flush=True)

        event_type = payload.get("event_type", "unknown")
        order_id = int(payload.get("order_id", 0))
        created_at = datetime.utcnow()

        try:
            with engine.begin() as conn:
                conn.execute(
                    text(
                        """
                        INSERT INTO order_events (order_id, event_type, payload, created_at)
                        VALUES (:oid, :etype, :payload, :created_at)
                        """
                    ),
                    {
                        "oid": order_id,
                        "etype": event_type,
                        "payload": json.dumps(payload),
                        "created_at": created_at,
                    },
                )

            print(
                f"Saved event for order_id={order_id}, type={event_type}",
                flush=True,
            )

        except Exception as e:
            print(f"ERROR saving event: {e}", flush=True)


# ===== MAIN =====
if __name__ == "__main__":
    wait_for_db()
    ensure_tables()
    consume()
