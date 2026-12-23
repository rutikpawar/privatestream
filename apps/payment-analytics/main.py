"""Payment analytics: reads payments from Kafka and shows live numbers."""
import json
import os
import threading
import time
from collections import deque
from contextlib import asynccontextmanager
from datetime import datetime

from confluent_kafka import Consumer
from fastapi import FastAPI, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "payments")
GROUP_ID = os.getenv("KAFKA_GROUP_ID", "analytics")

# Numbers Prometheus will collect
PROCESSED = Counter("payments_processed_total", "Payments processed", ["status"])
AMOUNT = Histogram("payment_amount_inr", "Payment amount in INR",
                   buckets=[100, 500, 1000, 2000, 3000, 4000, 5000])
DELAY = Histogram("payment_end_to_end_delay_seconds",
                  "Seconds from payment creation to processing",
                  buckets=[0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30])

# Payments from the last 60 seconds, for /stats
recent = deque()
lock = threading.Lock()
state = {"running": True, "last_poll": 0.0}
consumer_thread = None


def remember(now, status, amount):
    with lock:
        recent.append((now, status, amount))
        while recent and recent[0][0] < now - 60:
            recent.popleft()


def process(payment):
    now = time.time()
    created = datetime.fromisoformat(payment["createdAt"]).timestamp()
    PROCESSED.labels(status=payment["status"]).inc()
    AMOUNT.observe(payment["amount"])
    DELAY.observe(max(0.0, now - created))
    remember(now, payment["status"], payment["amount"])


def consume_loop():
    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": GROUP_ID,
        "auto.offset.reset": "earliest",   # a brand-new group starts from the oldest payment
        "enable.auto.commit": True,
        "enable.auto.offset.store": False, # we mark a payment "done" only AFTER processing it
    })
    consumer.subscribe([TOPIC])
    print(f"Reading '{TOPIC}' from {BOOTSTRAP} as group '{GROUP_ID}'")
    try:
        while state["running"]:
            msg = consumer.poll(1.0)
            state["last_poll"] = time.time()
            if msg is None:
                continue
            if msg.error():
                print(f"Kafka error: {msg.error()}")
                continue
            try:
                process(json.loads(msg.value()))
            except (ValueError, KeyError, TypeError) as err:
                # A bad message must not stop everything. Later this goes to a dead letter topic.
                print(f"Skipping bad message at offset {msg.offset()}: {err}")
            consumer.store_offsets(message=msg)
    finally:
        consumer.close()


@asynccontextmanager
async def lifespan(app):
    global consumer_thread
    consumer_thread = threading.Thread(target=consume_loop, daemon=True)
    consumer_thread.start()
    yield
    state["running"] = False
    consumer_thread.join(timeout=5)


app = FastAPI(title="Payment analytics", lifespan=lifespan)


@app.get("/healthz")
def healthz():
    alive = consumer_thread is not None and consumer_thread.is_alive()
    fresh = time.time() - state["last_poll"] < 10
    if alive and fresh:
        return {"status": "ok"}
    return Response('{"status": "unhealthy"}', status_code=503, media_type="application/json")


@app.get("/metrics")
def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/stats")
def stats():
    now = time.time()
    with lock:
        last_minute = [r for r in recent if r[0] >= now - 60]
    total = len(last_minute)
    failed = sum(1 for r in last_minute if r[1] == "FAILED")
    return {
        "window": "last 60 seconds",
        "payments": total,
        "failed": failed,
        "failure_rate_percent": round(100 * failed / total, 2) if total else 0,
        "average_amount_inr": round(sum(r[2] for r in last_minute) / total, 2) if total else 0,
    }
