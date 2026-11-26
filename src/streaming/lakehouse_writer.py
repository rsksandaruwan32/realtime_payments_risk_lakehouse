import json
from datetime import datetime

import duckdb
import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

from src.config import settings

TRANSACTION_COLUMNS = [
    "event_id",
    "event_type",
    "event_version",
    "occurred_at",
    "ingested_at",
    "transaction_id",
    "account_id",
    "merchant_id",
    "merchant_category",
    "amount",
    "currency",
    "country",
    "device_id",
    "ip_address",
    "channel",
    "status",
    "event_date",
]

ALERT_COLUMNS = [
    "alert_id",
    "account_id",
    "transaction_id",
    "rule",
    "severity",
    "detected_at",
    "alert_details",
]


def ensure_parent_folders() -> None:
    settings.delta_bronze_path.parent.mkdir(parents=True, exist_ok=True)
    settings.duckdb_path.parent.mkdir(parents=True, exist_ok=True)


def get_duckdb_connection(read_only: bool = False) -> duckdb.DuckDBPyConnection:
    ensure_parent_folders()
    return duckdb.connect(str(settings.duckdb_path), read_only=read_only)


def initialise_warehouse() -> None:
    connection = get_duckdb_connection()
    try:
        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS bronze_transactions (
                event_id VARCHAR PRIMARY KEY,
                event_type VARCHAR,
                event_version VARCHAR,
                occurred_at TIMESTAMP,
                ingested_at TIMESTAMP,
                transaction_id VARCHAR,
                account_id VARCHAR,
                merchant_id VARCHAR,
                merchant_category VARCHAR,
                amount DECIMAL(18, 2),
                currency VARCHAR,
                country VARCHAR,
                device_id VARCHAR,
                ip_address VARCHAR,
                channel VARCHAR,
                status VARCHAR,
                event_date DATE
            )
            """
        )

        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS bronze_risk_alerts (
                alert_id VARCHAR PRIMARY KEY,
                account_id VARCHAR,
                transaction_id VARCHAR,
                rule VARCHAR,
                severity VARCHAR,
                detected_at TIMESTAMP,
                alert_details JSON
            )
            """
        )
    finally:
        connection.close()


def append_transactions_to_delta(records: list[dict]) -> None:
    if not records:
        return

    table = pa.Table.from_pylist(records)

    write_deltalake(
        str(settings.delta_bronze_path),
        table,
        mode="append",
        partition_by=["event_date"],
    )


def append_transactions_to_duckdb(records: list[dict]) -> None:
    if not records:
        return

    rows = [
        (
            record["event_id"],
            record["event_type"],
            record["event_version"],
            datetime.fromisoformat(record["occurred_at"]),
            datetime.fromisoformat(record["ingested_at"]),
            record["transaction_id"],
            record["account_id"],
            record["merchant_id"],
            record["merchant_category"],
            float(record["amount"]),
            record["currency"],
            record["country"],
            record["device_id"],
            record["ip_address"],
            record["channel"],
            record["status"],
            datetime.fromisoformat(record["occurred_at"]).date(),
        )
        for record in records
    ]

    connection = get_duckdb_connection()
    try:
        connection.executemany(
            """
            INSERT INTO bronze_transactions VALUES (
                ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
            )
            ON CONFLICT (event_id) DO NOTHING
            """,
            rows,
        )
    finally:
        connection.close()


def append_alerts_to_duckdb(alerts: list[dict]) -> None:
    if not alerts:
        return

    rows = [
        (
            alert["alert_id"],
            alert["account_id"],
            alert["transaction_id"],
            alert["rule"],
            alert["severity"],
            datetime.fromisoformat(alert["detected_at"]),
            json.dumps(alert["alert_details"]),
        )
        for alert in alerts
    ]

    connection = get_duckdb_connection()
    try:
        connection.executemany(
            """
            INSERT INTO bronze_risk_alerts VALUES (
                ?, ?, ?, ?, ?, ?, ?
            )
            ON CONFLICT (alert_id) DO NOTHING
            """,
            rows,
        )
    finally:
        connection.close()


def append_alerts_to_delta(alerts: list[dict]) -> None:
    if not alerts:
        return

    alert_path = settings.delta_bronze_path.parent / "risk_alerts"
    alert_path.parent.mkdir(parents=True, exist_ok=True)

    records = []
    for alert in alerts:
        record = dict(alert)
        record["alert_details"] = json.dumps(alert["alert_details"])
        record["event_date"] = alert["detected_at"][:10]
        records.append(record)

    table = pa.Table.from_pylist(records)

    write_deltalake(
        str(alert_path),
        table,
        mode="append",
        partition_by=["event_date"],
    )


def read_delta_transactions(limit: int = 1000) -> list[dict]:
    if not settings.delta_bronze_path.exists():
        return []

    delta_table = DeltaTable(str(settings.delta_bronze_path))
    table = delta_table.to_pyarrow_dataset().to_table()

    start = max(0, table.num_rows - limit)
    return table.slice(start, limit).to_pylist()


def read_alerts_from_duckdb(limit: int = 200) -> list[dict]:
    if not settings.duckdb_path.exists():
        return []

    connection = get_duckdb_connection(read_only=True)
    try:
        rows = connection.execute(
            """
            SELECT
                alert_id,
                account_id,
                transaction_id,
                rule,
                severity,
                detected_at,
                alert_details
            FROM bronze_risk_alerts
            ORDER BY detected_at DESC
            LIMIT ?
            """,
            [limit],
        ).fetchall()
    finally:
        connection.close()

    return [
        {
            "alert_id": row[0],
            "account_id": row[1],
            "transaction_id": row[2],
            "rule": row[3],
            "severity": row[4],
            "detected_at": row[5].isoformat(),
            "alert_details": row[6],
        }
        for row in rows
    ]