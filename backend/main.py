import os
import json
import time
from datetime import datetime
from typing import Any, Dict, List

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

import psycopg2
from psycopg2.extras import RealDictCursor

from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

DB_HOST = os.getenv("DB_HOST", "db")
DB_PORT = int(os.getenv("DB_PORT", "5432"))
DB_NAME = os.getenv("DB_NAME", "appdb")
DB_USER = os.getenv("DB_USER", "app")
DB_PASSWORD = os.getenv("DB_PASSWORD", "app")

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "redpanda:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "tasks")

app = FastAPI(title="To-Do Backend API")

class TaskCreate(BaseModel):
    title: str

def db_conn():
    return psycopg2.connect(
        host=DB_HOST,
        port=DB_PORT,
        dbname=DB_NAME,
        user=DB_USER,
        password=DB_PASSWORD,
        cursor_factory=RealDictCursor,
    )

def wait_for_db(timeout_s: int = 60) -> None:
    start = time.time()
    while True:
        try:
            with db_conn() as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT 1;")
            print("Connected to DB ✅", flush=True)
            return
        except Exception as e:
            if time.time() - start > timeout_s:
                raise RuntimeError(f"DB not ready after {timeout_s}s: {e}")
            print("DB not ready yet. Retrying in 2s...", flush=True)
            time.sleep(2)

def ensure_tables():
    with db_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS tasks (
                    id SERIAL PRIMARY KEY,
                    title TEXT NOT NULL,
                    created_at TIMESTAMP NOT NULL DEFAULT NOW()
                );
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS task_events (
                    id SERIAL PRIMARY KEY,
                    task_id INT NOT NULL,
                    event_type TEXT NOT NULL,
                    payload JSONB NOT NULL,
                    created_at TIMESTAMP NOT NULL DEFAULT NOW()
                );
            """)
        conn.commit()

def get_producer():
    try:
        return KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            acks="all",
            retries=5,
        )
    except NoBrokersAvailable:
        return None

@app.on_event("startup")
def startup():
    wait_for_db()
    ensure_tables()

@app.get("/health")
def health():
    producer = get_producer()
    return {"status": "ok", "kafka": producer is not None}

@app.post("/tasks")
def create_task(body: TaskCreate):
    title = body.title.strip()
    if not title:
        raise HTTPException(status_code=400, detail="title cannot be empty")

    created_at = datetime.utcnow().isoformat()

    with db_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO tasks (title, created_at) VALUES (%s, %s) RETURNING id;",
                (title, datetime.utcnow()),
            )
            row = cur.fetchone()
            task_id = int(row["id"])
        conn.commit()

    event = {
        "event_type": "task_created",
        "task_id": task_id,
        "title": title,
        "created_at": created_at,
    }

    producer = get_producer()
    published = False
    if producer is not None:
        producer.send(KAFKA_TOPIC, event)
        producer.flush(timeout=10)
        published = True

    return {
        "id": task_id,
        "title": title,
        "created_at": created_at,
        "event_published": published,
    }

@app.get("/tasks/events")
def list_events(limit: int = 20) -> List[Dict[str, Any]]:
    limit = max(1, min(limit, 200))
    with db_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT id, task_id, event_type, payload, created_at "
                "FROM task_events ORDER BY id DESC LIMIT %s;",
                (limit,),
            )
            rows = cur.fetchall()
    for r in rows:
        r["created_at"] = r["created_at"].isoformat()
    return rows
