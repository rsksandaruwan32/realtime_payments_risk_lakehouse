import json
import time
from datetime import datetime, timezone

from confluent_kafka import Consumer, Producer

from src.config import settings
from src.models.events import TransactionEvent
from src.streaming.lakehouse_writer import (
    append_alerts_to_delta,
    append_alerts_to_duckdb,
    append_transactions_to_delta,
    append_transactions_to_duckdb,
    initialise_warehouse,
)
from src.streaming.risk_rules import RealTimeRiskEngine

MAX_RETRIES = 8
RETRY_DELAY_SECONDS = 0.5


def create_consumer() -> Consumer:
    return Consumer(
        {
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "group.id": "realtime-risk-engine",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )


def create_producer() -> Producer:
    return Producer(
        {
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "enable.idempotence": True,
            "acks": "all",
        }
    )


def send_to_dlq(producer, raw_payload, error) -> None:
    event_id = "unknown"
    if isinstance(raw_payload, dict):
        event_id = raw_payload.get("event_id", "unknown")

    failure = {
        "error": f"{type(error).__name__}: {error}",
        "failed_at": datetime.now(timezone.utc).isoformat(),
        "payload": raw_payload,
    }
    producer.produce(
        topic=settings.kafka_dlq_topic,
        key=event_id,
        value=json.dumps(failure, default=str).encode("utf-8"),
    )
    producer.poll(0)


def with_retry(function, *args):
    last_error = None
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            return function(*args)
        except Exception as error:
            last_error = error
            time.sleep(RETRY_DELAY_SECONDS * attempt)
    raise last_error


def process_message(message, engine, producer) -> bool:
    raw_payload = None
    try:
        raw_payload = json.loads(message.value().decode("utf-8"))
        event = TransactionEvent(**raw_payload)

        record = event.model_dump(mode="json")
        record["event_date"] = record["occurred_at"][:10]

        alerts = engine.evaluate(event)

        with_retry(append_transactions_to_duckdb, [record])
        with_retry(append_alerts_to_duckdb, alerts)

        try:
            append_transactions_to_delta([record])
            append_alerts_to_delta(alerts)
        except Exception as delta_error:
            print(f"DELTA WARNING: {type(delta_error).__name__}: {delta_error}")

        for alert in alerts:
            producer.produce(
                topic=settings.kafka_alert_topic,
                key=alert["account_id"],
                value=json.dumps(alert, default=str).encode("utf-8"),
            )
        producer.poll(0)
        return True

    except Exception as error:
        print(f"FAILED: {type(error).__name__}: {error}")
        send_to_dlq(producer, raw_payload, error)
        return False


def main() -> None:
    initialise_warehouse()

    consumer = create_consumer()
    producer = create_producer()
    engine = RealTimeRiskEngine()

    consumer.subscribe([settings.kafka_raw_topic])

    processed = 0
    failed = 0

    print("Real-time risk engine started.")
    print(f"Consuming from: {settings.kafka_raw_topic}")
    print("Press Ctrl+C to stop.")

    try:
        while True:
            message = consumer.poll(timeout=1.0)

            if message is None:
                continue

            if message.error():
                print(f"Consumer error: {message.error()}")
                continue

            if process_message(message, engine, producer):
                processed += 1
                if processed % 25 == 0:
                    print(
                        f"Processed={processed}, failed={failed}, "
                        f"active_accounts={len(engine.accounts)}"
                    )
            else:
                failed += 1

            consumer.commit(message=message, asynchronous=False)

    except KeyboardInterrupt:
        print("\nStopping consumer.")
    finally:
        consumer.close()
        producer.flush()


if __name__ == "__main__":
    main()