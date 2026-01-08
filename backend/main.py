import os
import json
from datetime import datetime

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from sqlalchemy import create_engine, text
from sqlalchemy.exc import OperationalError

from kafka import KafkaProducer

app = FastAPI()

DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://app:app@db:5432/appdb")
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "orders")

engine = create_engine(DATABASE_URL, pool_pre_ping=True)

producer = None

def init_db():
  with engine.begin() as conn:
    conn.execute(text("""
      CREATE TABLE IF NOT EXISTS orders (
        id SERIAL PRIMARY KEY,
        customer_name TEXT NOT NULL,
        created_at TIMESTAMP NOT NULL
      );
    """))
    conn.execute(text("""
      CREATE TABLE IF NOT EXISTS order_events (
        id SERIAL PRIMARY KEY,
        order_id INT NOT NULL,
        event_type TEXT NOT NULL,
        payload JSONB NOT NULL,
        created_at TIMESTAMP NOT NULL
      );
    """))

@app.on_event("startup")
def on_startup():
  global producer

  # czekamy na DB
  for _ in range(20):
    try:
      init_db()
      break
    except OperationalError:
      import time
      time.sleep(1)
  else:
    raise RuntimeError("Database not ready after retries")

  # próbujemy podłączyć Kafkę (może startować chwilę dłużej)
  for _ in range(30):
    try:
      producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
      )
      return
    except Exception:
      import time
      time.sleep(1)

  # jeśli Kafka nie wstanie, backend nadal działa (ale bez eventów)
  producer = None

@app.get("/health")
def health():
  return {"status": "ok", "kafka": producer is not None}

class OrderCreate(BaseModel):
  customer_name: str

@app.post("/orders")
def create_order(order: OrderCreate):
  name = order.customer_name.strip()
  if not name:
    raise HTTPException(status_code=400, detail="customer_name is required")

  created_at = datetime.utcnow()
  with engine.begin() as conn:
    res = conn.execute(
      text("INSERT INTO orders (customer_name, created_at) VALUES (:name, :created_at) RETURNING id;"),
      {"name": name, "created_at": created_at},
    )
    order_id = res.scalar_one()

  event = {
    "event_type": "order_created",
    "order_id": order_id,
    "customer_name": name,
    "created_at": created_at.isoformat(),
  }

  if producer:
    try:
      producer.send(KAFKA_TOPIC, event)
      producer.flush(2)
    except Exception:
      # nie wywalamy requesta, tylko sygnalizujemy brak kafki w odpowiedzi
      return {"id": order_id, "customer_name": name, "created_at": created_at.isoformat(), "event_published": False}

  return {"id": order_id, "customer_name": name, "created_at": created_at.isoformat(), "event_published": producer is not None}

@app.get("/orders")
def list_orders():
  with engine.begin() as conn:
    rows = conn.execute(text("SELECT id, customer_name, created_at FROM orders ORDER BY id DESC;")).all()

  return [{"id": r.id, "customer_name": r.customer_name, "created_at": r.created_at.isoformat()} for r in rows]

@app.get("/events")
def list_events():
  with engine.begin() as conn:
    rows = conn.execute(text("SELECT id, order_id, event_type, payload, created_at FROM order_events ORDER BY id DESC;")).all()

  return [
    {"id": r.id, "order_id": r.order_id, "event_type": r.event_type, "payload": r.payload, "created_at": r.created_at.isoformat()}
    for r in rows
  ]
