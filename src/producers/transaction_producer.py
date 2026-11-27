import json
import os
import random
import time
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from uuid import uuid4

from confluent_kafka import Producer

from src.config import settings

MERCHANTS = [
    ("mrc_1001", "grocery"),
    ("mrc_1002", "restaurant"),
    ("mrc_1003", "travel"),
    ("mrc_1004", "electronics"),
    ("mrc_1005", "fuel"),
]

COUNTRIES = ["NO", "SE", "DK", "DE", "GB", "US"]
CHANNELS = ["web", "mobile_app", "pos", "api"]


def build_transaction() -> dict:
    merchant_id, merchant_category = random.choice(MERCHANTS)

    # Normally, transactions are small and local.
    amount = Decimal(str(round(random.uniform(5, 250), 2)))
    country = "NO"
    account_number = random.randint(100, 149)
    device_id = f"dev_{account_number}_{random.randint(1, 2)}"

    # Inject realistic fraud-like patterns.
    scenario = random.random()

    if scenario < 0.08:
        amount = Decimal(str(round(random.uniform(900, 2500), 2)))

    if 0.08 <= scenario < 0.14:
        country = random.choice(COUNTRIES)

    if 0.14 <= scenario < 0.20:
        device_id = f"dev_{random.randint(2000, 2999)}"

    now = datetime.now(timezone.utc)

    return {
        "event_id": str(uuid4()),
        "event_type": "card_transaction",
        "event_version": "1.0",
        "occurred_at": now.isoformat(),
        "ingested_at": now.isoformat(),
        "transaction_id": f"txn_{random.randint(100000, 999999)}",
        "account_id": f"acc_{account_number}",
        "merchant_id": merchant_id,
        "merchant_category": merchant_category,
        "amount": str(amount),
        "currency": "EUR",
        "country": country,
        "device_id": device_id,
        "ip_address": f"82.14.{random.randint(1, 254)}.{random.randint(1, 254)}",
        "channel": random.choice(CHANNELS),
        "status": random.choices(
            ["approved", "declined", "pending"],
            weights=[88, 8, 4],
            k=1,
        )[0],
    }


def delivery_callback(error, message):
    if error is not None:
        print(f"Delivery failed: {error}")
    else:
        print(
            f"Produced to {message.topic()} "
            f"[partition {message.partition()}] "
            f"offset {message.offset()}"
        )


def main() -> None:
    producer = Producer(
        {
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "enable.idempotence": True,
            "acks": "all",
            "linger.ms": 5,
        }
    )

    print(f"Producing transactions to {settings.kafka_raw_topic}...")
    print("Press Ctrl+C to stop.")

    try:
        while True:
            transaction = build_transaction()
            producer.produce(
                topic=settings.kafka_raw_topic,
                key=transaction["account_id"],
                value=json.dumps(transaction).encode("utf-8"),
                callback=delivery_callback,
            )
            producer.poll(0)
            time.sleep(random.uniform(0.1, 0.5))
    except KeyboardInterrupt:
        print("\nStopping producer.")
    finally:
        producer.flush()


if __name__ == "__main__":
    main()