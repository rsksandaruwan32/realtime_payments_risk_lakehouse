from datetime import datetime, timedelta, timezone
from decimal import Decimal
from uuid import uuid4

from src.models.events import TransactionEvent
from src.streaming.risk_rules import RealTimeRiskEngine


def make_event(
    account_id: str = "acc_100",
    amount: str = "100.00",
    country: str = "NO",
    device_id: str = "dev_1001",
    minutes_ago: int = 0,
) -> TransactionEvent:
    occurred_at = datetime.now(timezone.utc) - timedelta(minutes=minutes_ago)

    return TransactionEvent(
        event_id=uuid4(),
        event_type="card_transaction",
        event_version="1.0",
        occurred_at=occurred_at,
        ingested_at=occurred_at,
        transaction_id=f"txn_{uuid4().hex[:10]}",
        account_id=account_id,
        merchant_id="mrc_1001",
        merchant_category="grocery",
        amount=Decimal(amount),
        currency="EUR",
        country=country,
        device_id=device_id,
        ip_address="82.14.1.1",
        channel="mobile_app",
        status="approved",
    )


def test_high_velocity_spend_alert():
    engine = RealTimeRiskEngine(amount_limit=500.0)

    engine.evaluate(make_event(amount="300.00"))
    alerts = engine.evaluate(make_event(amount="300.00"))

    rules = [alert["rule"] for alert in alerts]

    assert "high_velocity_spend" in rules


def test_impossible_travel_alert():
    engine = RealTimeRiskEngine(country_limit=3)

    engine.evaluate(make_event(country="NO"))
    engine.evaluate(make_event(country="SE"))
    alerts = engine.evaluate(make_event(country="DE"))

    rules = [alert["rule"] for alert in alerts]

    assert "impossible_travel" in rules


def test_device_velocity_alert():
    engine = RealTimeRiskEngine(device_limit=3)

    engine.evaluate(make_event(device_id="dev_1"))
    engine.evaluate(make_event(device_id="dev_2"))
    alerts = engine.evaluate(make_event(device_id="dev_3"))

    rules = [alert["rule"] for alert in alerts]

    assert "device_velocity" in rules


def test_old_events_leave_window():
    engine = RealTimeRiskEngine(window_minutes=5, amount_limit=500.0)

    engine.evaluate(make_event(amount="400.00", minutes_ago=10))
    alerts = engine.evaluate(make_event(amount="400.00"))

    rules = [alert["rule"] for alert in alerts]

    assert "high_velocity_spend" not in rules

def test_cooldown_suppresses_repeat_alerts():
    engine = RealTimeRiskEngine(amount_limit=500.0, cooldown_seconds=60)

    engine.evaluate(make_event(amount="300.00"))
    first = engine.evaluate(make_event(amount="300.00"))
    second = engine.evaluate(make_event(amount="300.00"))

    assert any(alert["rule"] == "high_velocity_spend" for alert in first)
    assert not any(alert["rule"] == "high_velocity_spend" for alert in second)