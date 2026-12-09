from datetime import datetime, timezone
import polars as pl

from src.config.quality_rules import QUALITY_RULES
from src.validators.quality import (
    check_schema,
    check_volume,
    check_nulls,
    check_duplicates,
    check_business_key,
    check_temporal_completeness
)


def run_quality_checks(
    df: pl.DataFrame,
    dataset_name: str,
    expected_rows: int | None = None
) -> dict:
    """
    dataset_name:historical_rte, realtime_rte, historical_weather, recent_weather, communes
    """

    rules = QUALITY_RULES[dataset_name]

    report = {
        "dataset_name": dataset_name,
        "checked_at": datetime.now(timezone.utc),
        "status": "PASSED",
        "can_load": True,
        "errors": [],
        "warnings": [],
        "checks": {}
    }

    checks = report["checks"]

    # 1. Schema validation
    checks["schema"] = check_schema(df, rules["schema"])

    # 2. Volume validation
    checks["volume"] = check_volume(df, expected_rows)

    # Blocking conditions
    if not checks["schema"]["is_valid"].all():
        report["errors"].append("Invalid schema")

    if checks["volume"]["is_empty"]:
        report["warnings"].append("Empty dataset")

    if report["errors"] or checks["volume"]["is_empty"]:

        report["can_load"] = False
        report["status"] = ("FAILED" if report["errors"] else "EMPTY")

        return report

    # 3. Missing values
    checks["nulls"] = check_nulls(df)

    # 4. Duplicate records
    business_columns = [
        col for col in df.columns
        if col not in ["source_provider", "source_dataset", "extract_at"]
    ]

    checks["duplicates"] = check_duplicates(df, subset=business_columns)

    # 5. Business key validation
    checks["business_key"] = check_business_key(df, rules["business_key"])

    # 6. Temporal completeness
    if rules["temporal"] is not None:
        checks["temporal"] = check_temporal_completeness(df, **rules["temporal"])

    # Non-blocking conditions
    if checks["volume"]["volume_matches"] is False:
        report["warnings"].append("Unexpected row count")

    if not checks["duplicates"].is_empty():
        report["warnings"].append("Duplicate records detected")

    if not checks["business_key"]["is_valid"]:
        report["warnings"].append("Invalid business key")

    if ("temporal" in checks and not checks["temporal"].is_empty()):
        report["warnings"].append("Temporal anomalies detected")

    if report["warnings"]:
        report["status"] = "WARNING"

    return report