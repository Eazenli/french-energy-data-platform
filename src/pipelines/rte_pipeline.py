
from src.config.sources import rte_sources
from src.config.settings import (
    RTE_ARCHIVE_DIR, 
    RTE_REALTIME_DIR,
    REGION_CODES,
    RTE_HISTORICAL_LOOKBACK_DAYS,
    RTE_REALTIME_LOOKBACK_HOURS
)

from src.extractors.rte import fetch_rte, fetch_rte_coverage
from src.pipelines.validation import run_quality_checks
from src.loaders.local import save_local, read_local
from src.utils.state import get_dataset_state, update_dataset_state
from src.utils.date_utils import (
    get_project_start,
    parse_watermark,
    calculate_dates_from_watermark,
    calculate_dates_from_lookback
)

from datetime import datetime, timezone, timedelta
import polars as pl

def get_rte_source_coverage(dataset_name: str) -> tuple[datetime, datetime]:
    """
    Determine the common temporal coverage of all target RTE regions.

    Uses the latest regional minimum timestamp as the start
    and the earliest regional maximum timestamp as the end.

    Only records with non-null consumption are considered.
    """

    config = rte_sources[dataset_name]

    df_coverage = fetch_rte_coverage(config=config, available_only=True)

    df_coverage = df_coverage.filter(
        pl.col("code_insee_region").is_in(REGION_CODES)
    )

    available_regions = set(df_coverage["code_insee_region"].to_list())

    missing_regions = set(REGION_CODES) - available_regions

    if missing_regions:
        raise ValueError(f"Missing regions: {sorted(missing_regions)}")

    source_start = df_coverage["min_date"].max()
    source_end = df_coverage["max_date"].min()

    if source_start is None or source_end is None:
        raise ValueError("No available RTE coverage")

    if source_start > source_end:
        raise ValueError("No common temporal coverage")

    return source_start, source_end


def plan_rte_extraction(dataset_name: str) -> tuple[datetime, datetime]:
    """
    Determine the time period for the next incremental RTE ingestion.

    Combines three sources of information:
        - Project start date and configured lookback duration.
        - Previously stored ingestion watermark.
        - Current temporal coverage of the RTE source.

    Historical data uses a watermark-based window.
    Realtime data uses a rolling window that can be extended
    to recover data after a pipeline interruption.
    """

    # 1. Read ingestion state
    dataset_state = get_dataset_state(dataset_name)
    previous_watermark = parse_watermark(dataset_state)

    # 2. Retrieve source coverage
    source_start, source_end = (get_rte_source_coverage(dataset_name))

    # 3. Define extraction interval
    measurement_interval = timedelta(minutes=30 if dataset_name == "historical_rte" else 15)

    # RTE uses an exclusive end boundary
    extraction_end = source_end + measurement_interval

    # 4. Detect unavailable recovery periods
    if (previous_watermark is not None and previous_watermark + measurement_interval < source_start):
        raise RuntimeError(
            "Source coverage no longer contains the last processed period"
        )

    # 5. Historical ingestion
    if dataset_name == "historical_rte":

        extraction_start, extraction_end = calculate_dates_from_watermark(
            watermark=previous_watermark,
            lookback=timedelta(days=RTE_HISTORICAL_LOOKBACK_DAYS),
            end_at=extraction_end
        )

        if previous_watermark is None and source_start > extraction_start:
            raise RuntimeError(
                "Historical coverage does not reach project start"
            )

    # 6. Realtime ingestion
    elif dataset_name == "realtime_rte":

        extraction_start, extraction_end = calculate_dates_from_lookback(
            lookback=timedelta(hours=RTE_REALTIME_LOOKBACK_HOURS),
            end_at=extraction_end
        )

        if previous_watermark is None:
            extraction_start = max(get_project_start(), source_start)

        else:
            extraction_start = min(extraction_start, previous_watermark)

    else:
        raise ValueError(f"Unknown dataset: {dataset_name}")

    extraction_start = max(
        extraction_start,
        source_start,
        get_project_start()
    )

    if extraction_start >= extraction_end:
        raise ValueError("Invalid incremental window")

    return extraction_start, extraction_end

def get_rte_watermark(df: pl.DataFrame) -> datetime:
    """
    Calculate a candidate watermark from the extracted RTE data.

    Finds the latest timestamp with non-null consumption
    for each target region and returns the earliest of
    these regional maximum timestamps.

    Raises an error if any target region is missing.
    """

    df_available = df.filter(
        pl.col("consommation").is_not_null()
        & pl.col("date_heure").is_not_null()
        & pl.col("code_insee_region").is_in(REGION_CODES)
    )

    df_coverage = (
        df_available
        .group_by("code_insee_region")
        .agg(
            pl.col("date_heure").max().alias("max_date")
        )
    )

    available_regions = set(
        df_coverage["code_insee_region"].to_list()
    )

    if available_regions != set(REGION_CODES):
        raise ValueError(
            "Cannot update watermark: incomplete regional coverage"
        )

    return df_coverage["max_date"].min()

#==========================================================================

RTE_OUTPUT_DIRS = {
    "historical_rte": RTE_ARCHIVE_DIR,
    "realtime_rte": RTE_REALTIME_DIR
}

def run_rte_pipeline(
    dataset_name: str,
    start_date: str,
    end_date: str | None = None,
    expected_rows: int | None = None
) -> dict:

    """
    Execute the RTE ingestion pipeline for a specified time period.

    Extracts the data, runs quality checks, saves valid batches
    to local Parquet storage and returns an execution report.

    This function does not calculate extraction windows
    or update the ingestion state.
    """

    started_at = datetime.now(timezone.utc)

    # 1. Configuration
    config = rte_sources[dataset_name]
    output_dir = RTE_OUTPUT_DIRS[dataset_name]

    # 2. Extraction
    df = fetch_rte(
        config=config,
        start_date=start_date,
        end_date=end_date
    )

    # 3. Validation
    quality_report = run_quality_checks(
        df,
        dataset_name=dataset_name,
        expected_rows=expected_rows
    )

    # 4. Local storage
    file_path = None

    if quality_report["can_load"]:
        file_path = save_local(
            df,
            output_dir=output_dir,
            dataset_name=dataset_name
        )

    # 5. Execution report
    finished_at = datetime.now(timezone.utc)

    return {
        "dataset_name": dataset_name,
        "started_at": started_at,
        "finished_at": finished_at,
        "duration_seconds": (finished_at - started_at).total_seconds(),
        "status": quality_report["status"],
        "extracted_rows": df.height,
        "loaded_rows": df.height if file_path is not None else 0,
        "file_path": file_path,
        "quality_report": quality_report
    }

def run_rte_incremental(dataset_name: str) -> dict:
    """
    Orchestrate the complete incremental RTE ingestion process.

    Workflow:
        1. Read the previous ingestion state.
        2. Calculate the next extraction window.
        3. Execute the standard RTE pipeline.
        4. Verify that data has been successfully stored.
        5. Check the temporal coverage of the stored data.
        6. Calculate the new watermark.
        7. Update the ingestion state if all required checks pass.
    """

    # 1. Calculate extraction window
    extraction_start, extraction_end = plan_rte_extraction(dataset_name)

    # 2. Execute existing pipeline
    report = run_rte_pipeline(
        dataset_name=dataset_name,
        start_date=extraction_start.isoformat(),
        end_date=extraction_end.isoformat()
    )

    report["extraction_start"] = extraction_start
    report["extraction_end"] = extraction_end
    report["state_updated"] = False
    report["watermark"] = None

    # 3. Verify successful loading
    if report["file_path"] is None:
        return report

    # 4. Read persisted data
    df_loaded = read_local(report["file_path"])

    # 5. Check temporal anomalies before advancing state
    temporal_report = report["quality_report"]["checks"]["temporal"]

    if not temporal_report.is_empty():
        report["state_warning"] = (
            "Temporal anomalies detected; watermark not advanced"
        )
        return report

    # 6. Calculate watermark
    new_watermark = get_rte_watermark(df_loaded)

    measurement_interval = timedelta(
        minutes=30 if dataset_name == "historical_rte" else 15
    )

    if new_watermark < extraction_end - measurement_interval:
        report["state_warning"] = (
            "Incomplete end coverage; watermark not advanced"
        )
        return report

    # 7. Check beginning coverage for each region
    df_start = (
        df_loaded
        .filter(pl.col("consommation").is_not_null())
        .group_by("code_insee_region")
        .agg(pl.col("date_heure").min().alias("min_date"))
    )

    if df_start.filter(
        pl.col("min_date") >= extraction_start + measurement_interval
    ).height > 0:
        report["state_warning"] = (
            "Incomplete beginning coverage; watermark not advanced"
        )
        return report

    # 8. Persist ingestion state
    update_dataset_state(
        dataset_name=dataset_name,
        watermark=new_watermark
    )

    report["state_updated"] = True
    report["watermark"] = parse_watermark(
        get_dataset_state(dataset_name)
    )

    return report
