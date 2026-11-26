import os
from pathlib import Path

from dotenv import load_dotenv

BASE_DIR = Path(__file__).resolve().parent.parent
load_dotenv(BASE_DIR / ".env")


class Settings:
    kafka_bootstrap_servers: str = os.getenv(
        "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"
    )
    kafka_raw_topic: str = os.getenv("KAFKA_RAW_TOPIC", "transactions.raw")
    kafka_alert_topic: str = os.getenv("KAFKA_ALERT_TOPIC", "risk.alerts")
    kafka_dlq_topic: str = os.getenv(
        "KAFKA_DLQ_TOPIC", "data_quality.failures"
    )

    delta_bronze_path: Path = Path(
        os.getenv("DELTA_BRONZE_PATH", "./data/bronze/transactions")
    )
    duckdb_path: Path = Path(
        os.getenv("DUCKDB_PATH", "./data/warehouse/payments.duckdb")
    )

    risk_window_minutes: int = 5
    high_velocity_amount_limit: float = 1000.0
    impossible_travel_country_limit: int = 3
    device_velocity_limit: int = 4


settings = Settings()