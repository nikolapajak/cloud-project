import os
import json
import time
from datetime import datetime

from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable

from sqlalchemy import create_engine, text

DB_HOST = os.getenv("DB_HOST", "db")
DB_PORT = int(os.getenv("DB_PORT", "5432"))
DB_NAME = os.getenv("DB_NAME", "appdb")
DB_USER = os.getenv("DB_USER", "app")
DB_PASSWORD = os.getenv("DB_PASSWORD", "app")

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "redpanda:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "tasks")
KAFKA_GROUP_ID = os.getenv("KAFKA_GROUP_ID", "task-worker-v1")

DATABASE_URL = f"postgresql+psycopg2://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}"
engine = create_engine(DATABASE_URL, pool_pre_ping=True)

def wait_for_db():
    while True:
        try:
            with engine.connect() as conn:
                conn.execute(text("SELECT 1;"))
            print("Connected to DB ✅", flush=True)
            return
        except Exception:
            print("DB not ready yet. Retrying in 2s...", flush=True)
            time.sleep(2)

def ensure_tables():
    with engine.begin() as conn:
        conn.execute(text("""
            CREATE TABLE IF NOT EXISTS task_events (
                id SERIAL PRIMARY KEY,
                task_id INT NOT NULL,
                event_type TEXT NOT NULL,
                payload JSONB NOT NULL,
                created_at TIMESTAMP NOT NULL
            );
        """))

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
                request_timeout_ms=30000,
                api_version_auto_timeout_ms=30000,
            )
            print("Connected to Kafka ✅", flush=True)
            return consumer
        except NoBrokersAvailable:
            print("Kafka not ready yet (NoBrokersAvailable). Retrying in 2s...", flush=True)
            time.sleep(2)

def consume():
    consumer = connect_consumer()
    for msg in consumer:
        payload = msg.value
        event_type = payload.get("event_type", "unknown")
        task_id = int(payload.get("task_id", 0))
        created_at = datetime.utcnow()

        print(f"RECEIVED: {payload}", flush=True)

        try:
            with engine.begin() as conn:
                conn.execute(
                    text("""
                        INSERT INTO task_events (task_id, event_type, payload, created_at)
                        VALUES (:tid, :etype, CAST(:payload AS jsonb), :created_at)
                    """),
                    {
                        "tid": task_id,
                        "etype": event_type,
                        "payload": json.dumps(payload),
                        "created_at": created_at,
                    },
                )
            print(f"Saved event for task_id={task_id}, type={event_type}", flush=True)
        except Exception as e:
            print(f"ERROR saving event: {e}", flush=True)

if __name__ == "__main__":
    wait_for_db()
    ensure_tables()
    consume()
