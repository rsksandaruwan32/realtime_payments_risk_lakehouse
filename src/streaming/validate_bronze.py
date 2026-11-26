from deltalake import DeltaTable

from src.config import settings


def validate_bronze() -> None:
    if not settings.delta_bronze_path.exists():
        raise FileNotFoundError(
            f"Bronze Delta table does not exist: {settings.delta_bronze_path}"
        )

    delta_table = DeltaTable(str(settings.delta_bronze_path))

    if delta_table.num_records == 0:
        raise ValueError("Bronze Delta table contains no records.")

    print(
        f"Bronze validation passed. "
        f"Records={delta_table.num_records}, "
        f"version={delta_table.version()}"
    )


if __name__ == "__main__":
    validate_bronze()