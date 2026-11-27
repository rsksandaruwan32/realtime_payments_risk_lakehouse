from collections import Counter, defaultdict, deque
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Deque

from src.config import settings
from src.models.events import TransactionEvent


@dataclass
class AccountState:
    recent_transactions: Deque[TransactionEvent] = field(default_factory=deque)
    total_amount: float = 0.0
    country_counts: Counter = field(default_factory=Counter)
    device_counts: Counter = field(default_factory=Counter)


class RealTimeRiskEngine:
    def __init__(
        self,
        window_minutes: int = settings.risk_window_minutes,
        amount_limit: float = settings.high_velocity_amount_limit,
        country_limit: int = settings.impossible_travel_country_limit,
        device_limit: int = settings.device_velocity_limit,
        cooldown_seconds: int = 60,
    ):
        self.window_minutes = window_minutes
        self.amount_limit = amount_limit
        self.country_limit = country_limit
        self.device_limit = device_limit
        self.cooldown_seconds = cooldown_seconds
        self.accounts: dict[str, AccountState] = defaultdict(AccountState)
        self.last_alert_at: dict[tuple[str, str], datetime] = {}

    @staticmethod
    def _remove(counter: Counter, key: str) -> None:
        counter[key] -= 1
        if counter[key] <= 0:
            del counter[key]

    def _cooldown_passed(self, account_id: str, rule: str, now: datetime) -> bool:
        key = (account_id, rule)
        last = self.last_alert_at.get(key)

        if last is None or (now - last).total_seconds() >= self.cooldown_seconds:
            self.last_alert_at[key] = now
            return True

        return False

    def evaluate(self, event: TransactionEvent) -> list[dict]:
        state = self.accounts[event.account_id]
        cutoff = event.occurred_at - timedelta(minutes=self.window_minutes)

        while (
            state.recent_transactions
            and state.recent_transactions[0].occurred_at < cutoff
        ):
            expired = state.recent_transactions.popleft()
            state.total_amount -= float(expired.amount)
            self._remove(state.country_counts, expired.country)
            self._remove(state.device_counts, expired.device_id)

        state.recent_transactions.append(event)
        state.total_amount += float(event.amount)
        state.country_counts[event.country] += 1
        state.device_counts[event.device_id] += 1

        alerts: list[dict] = []

        if state.total_amount > self.amount_limit and self._cooldown_passed(
            event.account_id, "high_velocity_spend", event.occurred_at
        ):
            alerts.append(
                {
                    "alert_id": f"{event.event_id}_high_velocity_spend",
                    "account_id": event.account_id,
                    "transaction_id": event.transaction_id,
                    "rule": "high_velocity_spend",
                    "severity": "high",
                    "detected_at": event.occurred_at.isoformat(),
                    "alert_details": {
                        "amount_in_window": round(state.total_amount, 2),
                        "window_minutes": self.window_minutes,
                    },
                }
            )

        if len(state.country_counts) >= self.country_limit and self._cooldown_passed(
            event.account_id, "impossible_travel", event.occurred_at
        ):
            alerts.append(
                {
                    "alert_id": f"{event.event_id}_impossible_travel",
                    "account_id": event.account_id,
                    "transaction_id": event.transaction_id,
                    "rule": "impossible_travel",
                    "severity": "critical",
                    "detected_at": event.occurred_at.isoformat(),
                    "alert_details": {
                        "countries": sorted(state.country_counts),
                        "window_minutes": self.window_minutes,
                    },
                }
            )

        if len(state.device_counts) >= self.device_limit and self._cooldown_passed(
            event.account_id, "device_velocity", event.occurred_at
        ):
            alerts.append(
                {
                    "alert_id": f"{event.event_id}_device_velocity",
                    "account_id": event.account_id,
                    "transaction_id": event.transaction_id,
                    "rule": "device_velocity",
                    "severity": "high",
                    "detected_at": event.occurred_at.isoformat(),
                    "alert_details": {
                        "distinct_devices": len(state.device_counts),
                        "window_minutes": self.window_minutes,
                    },
                }
            )

        return alerts