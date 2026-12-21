"""Payment producer: creates fake payments and sends them to Kafka."""
import json
import os
import random
import signal
import time
import uuid
from datetime import datetime, timezone

from confluent_kafka import Producer

# Settings come from environment variables, so the same code runs
# on your Mac, in Kubernetes and on AWS without changes.
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "payments")
EVENTS_PER_SECOND = float(os.getenv("EVENTS_PER_SECOND", "5"))

producer = Producer({
    "bootstrap.servers": BOOTSTRAP,
    "client.id": "payment-producer",
    "acks": "all",                # Kafka confirms only after all in-sync copies are saved
    "enable.idempotence": True,   # a retry never creates a duplicate
})

stats = {"sent": 0, "failed": 0}
running = True


def stop(*_):
    """Stop cleanly on Ctrl+C or when Kubernetes stops the pod."""
    global running
    running = False


signal.signal(signal.SIGINT, stop)
signal.signal(signal.SIGTERM, stop)


def on_delivery(err, msg):
    """Kafka calls this once it has saved (or failed to save) a payment."""
    if err is not None:
        stats["failed"] += 1
        print(f"FAILED to deliver: {err}")
    else:
        stats["sent"] += 1


def make_payment(sequence):
    return {
        "paymentId": str(uuid.uuid4()),
        "sequence": sequence,  # numbered, so the chaos test can find missing events
        "amount": round(random.uniform(10, 5000), 2),
        "currency": "INR",
        "status": random.choices(["SUCCESS", "FAILED"], weights=[95, 5])[0],
        "createdAt": datetime.now(timezone.utc).isoformat(),
    }


def main():
    print(f"Sending payments to {BOOTSTRAP}, topic '{TOPIC}', {EVENTS_PER_SECOND}/second")
    sequence = 0
    last_report = time.time()

    while running:
        sequence += 1
        payment = make_payment(sequence)
        producer.produce(
            TOPIC,
            key=payment["paymentId"],
            value=json.dumps(payment),
            on_delivery=on_delivery,
        )
        producer.poll(0)  # lets Kafka run the on_delivery callbacks

        if time.time() - last_report >= 5:
            print(f"delivered={stats['sent']} failed={stats['failed']}")
            last_report = time.time()

        time.sleep(1 / EVENTS_PER_SECOND)

    print("Stopping: sending any payments still waiting...")
    producer.flush(10)
    print(f"Final: delivered={stats['sent']} failed={stats['failed']}")


if __name__ == "__main__":
    main()
