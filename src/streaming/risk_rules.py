from collections import defaultdict, deque
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Deque

from src.config import settings
from src.models.events import TransactionEvent


@dataclass
class AccountState:
    recent_transactions: Deque[TransactionEvent] = field(default_factory=deque)
    total_amount: float = 0.0
    countries: set[str] = field(default_factory=set)
    devices: set[str] = field(default_factory=set)


class RealTimeRiskEngine:
    def __init__(
        self,
        window_minutes: int = settings.risk_window_minutes,
        amount_limit: float = settings.high_velocity_amount_limit,
        country_limit: int = settings.impossible_travel_country_limit,
        device_limit: int = settings.device_velocity_limit,
    ):
        self.window_minutes = window_minutes
        self.amount_limit = amount_limit
        self.country_limit = country_limit
        self.device_limit = device_limit
        self.accounts: dict[str, AccountState] = defaultdict(AccountState)

    def evaluate(self, event: TransactionEvent) -> list[dict]:
        state = self.accounts[event.account_id]
        cutoff = event.occurred_at - timedelta(minutes=self.window_minutes)

        while (
            state.recent_transactions
            and state.recent_transactions[0].occurred_at < cutoff
        ):
            expired = state.recent_transactions.popleft()
            state.total_amount -= float(expired.amount)
            state.countries.discard(expired.country)
            state.devices.discard(expired.device_id)

        state.recent_transactions.append(event)
        state.total_amount += float(event.amount)
        state.countries.add(event.country)
        state.devices.add(event.device_id)

        alerts: list[dict] = []

        if state.total_amount > self.amount_limit:
            alerts.append(
                {
                    "alert_id": f"{event.event_id}_high_velocity_spend",
                    "account_id": event.account_id,
                    "transaction_id": event.transaction_id,
                    "rule": "high_velocity_spend",
                    "severity": "high",
                    "detected_at": event.occurred_at.isoformat(),
                    "alert_details": {
                        "amount_in_window": state.total_amount,
                        "window_minutes": self.window_minutes,
                    },
                }
            )

        if len(state.countries) >= self.country_limit:
            alerts.append(
                {
                    "alert_id": f"{event.event_id}_impossible_travel",
                    "account_id": event.account_id,
                    "transaction_id": event.transaction_id,
                    "rule": "impossible_travel",
                    "severity": "critical",
                    "detected_at": event.occurred_at.isoformat(),
                    "alert_details": {
                        "countries": sorted(state.countries),
                        "window_minutes": self.window_minutes,
                    },
                }
            )

        if len(state.devices) >= self.device_limit:
            alerts.append(
                {
                    "alert_id": f"{event.event_id}_device_velocity",
                    "account_id": event.account_id,
                    "transaction_id": event.transaction_id,
                    "rule": "device_velocity",
                    "severity": "high",
                    "detected_at": event.occurred_at.isoformat(),
                    "alert_details": {
                        "distinct_devices": len(state.devices),
                        "window_minutes": self.window_minutes,
                    },
                }
            )

        return alerts