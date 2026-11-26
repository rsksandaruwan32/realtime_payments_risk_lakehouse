from datetime import datetime
from decimal import Decimal
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, Field, field_validator


class TransactionEvent(BaseModel):
    event_id: UUID
    event_type: Literal["card_transaction"]
    event_version: str = "1.0"
    occurred_at: datetime
    ingested_at: datetime
    transaction_id: str
    account_id: str
    merchant_id: str
    merchant_category: str
    amount: Decimal = Field(gt=0)
    currency: str = Field(min_length=3, max_length=3)
    country: str
    device_id: str
    ip_address: str
    channel: Literal["web", "mobile_app", "pos", "api"]
    status: Literal["approved", "declined", "pending"]

    @field_validator("currency")
    @classmethod
    def normalise_currency(cls, value: str) -> str:
        return value.upper()
        