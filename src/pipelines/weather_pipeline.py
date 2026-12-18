from datetime import datetime, timezone, timedelta
from time import sleep
import logging
import polars as pl

from src.config.sources import weather_sources
from src.config.settings import (
    WEATHER_ARCHIVE_DIR, 
    WEATHER_RECENT_DIR,
    WEATHER_ARCHIVE_LOOKBACK_DAYS,
    WEATHER_ARCHIVE_BATCH_DAYS,
    WEATHER_RECENT_LOOKBACK_DAYS,
    WEATHER_BATCH_DELAY_SECONDS
)

from src.utils.state import get_dataset_state, update_dataset_state

from src.utils.date_utils import (
    get_project_start,
    parse_watermark,
    calculate_dates_from_watermark,
    split_batch_date_range
)

from src.extractors.open_meteo import fetch_weather_batch
from src.pipelines.validation import run_quality_checks
from src.loaders.local import read_local, save_local

logger = logging.getLogger(__name__)

WEATHER_OUTPUT_DIRS = {
    "historical_weather": WEATHER_ARCHIVE_DIR,
    "recent_weather": WEATHER_RECENT_DIR
}

def get_weather_source_end(dataset_name:str, df_locations:pl.DataFrame) -> datetime:
    """
    Determine the latest available weather timestamp shared by all requested locations.
    Extracs a recent sample and excludes records with missing temperature measurements.
    Returns the earlist of the latest available timestamp across all locations.
    """
    config = weather_sources[dataset_name]

        # 1. Define a recent period to check source availability
    today = datetime.now(timezone.utc).date()

    probe_start = today - timedelta(days=14)
    probe_end = today

    # 2. Retrieve recent weather data
    df_weather = fetch_weather_batch(
        config=config,
        city_batch=df_locations,
        start_date=probe_start.isoformat(),
        end_date=probe_end.isoformat()
    )

    # 3. Keep available measurements
    df_available = df_weather.filter(
        pl.col("temperature_2m").is_not_null()
        & pl.col("time").is_not_null()
    )

    # 4. Find the latest available timestamp per city
    df_coverage = (
        df_available
        .group_by("code_insee_city")
        .agg(
            pl.col("time").max().alias("max_date")
        )
    )

    # 5. Verify geographical coverage
    if df_coverage.height != df_locations.height:
        raise ValueError("Incomplete weather location coverage")

    # 6. Determine common source availability
    source_end = df_coverage["max_date"].min()

    return source_end

def plan_weather_extraction(
    dataset_name: str,
    df_locations: pl.DataFrame
) -> tuple[datetime, datetime]:
    """
    Determine the extraction period for historicalor recent weather ingestion.

    Uses the previous ingestion watermark, the configured
    lookback duration and the latest available source timestamp.

    Returns an inclusive start and an exclusive end datetime.
    Only complete UTC calendar days are requested.
    """

    if dataset_name == "recent_weather":
        extraction_end = datetime.now(timezone.utc).replace(
            hour=0,
            minute=0,
            second=0,
            microsecond=0
        )

        extraction_start = extraction_end - timedelta(days=WEATHER_RECENT_LOOKBACK_DAYS)

        extraction_start = max(extraction_start, get_project_start())

        if extraction_start >= extraction_end:
            raise ValueError("Invalid recent weather extraction period")

        return extraction_start, extraction_end

    # 1. Read previous ingestion state
    dataset_state = get_dataset_state(dataset_name)
    previous_watermark = parse_watermark(dataset_state)

    # 2. Retrieve source availability
    source_end = get_weather_source_end(
        dataset_name=dataset_name,
        df_locations=df_locations
    )

    # 3. Define exclusive extraction end
    measurement_interval = timedelta(hours=1)

    extraction_end = (
        source_end + measurement_interval
    ).replace(hour=0, minute=0, second=0, microsecond=0)

    # 4. Calculate extraction dates
    extraction_start, extraction_end = (
        calculate_dates_from_watermark(
            watermark=previous_watermark,
            lookback=timedelta(days=WEATHER_ARCHIVE_LOOKBACK_DAYS),
            end_at=extraction_end
        )
    )

    # 5. Align extraction start with a calendar day
    extraction_start = extraction_start.replace(hour=0, minute=0, second=0, microsecond=0)

    extraction_start = max(extraction_start, get_project_start())

    # 6. Validate extraction period
    if extraction_start >= extraction_end:
        raise ValueError("Invalid weather extraction period")

    return extraction_start, extraction_end


def get_weather_watermark(df: pl.DataFrame, df_locations: pl.DataFrame) -> datetime:
    """
    Calculate a candidate watermark from the extracted weather data.

    Finds the latest timestamp with non-null temperature for each target location and returns the earliest
    of these maximum timestamps.

    Raises an error if any target location is missing.
    """

    # 1. Identify expected weather locations
    expected_city_codes = set(df_locations["code_insee_commune"].to_list())

    # 2. Keep available measurements
    df_available = df.filter(
        pl.col("temperature_2m").is_not_null()
        & pl.col("time").is_not_null()
        & pl.col("code_insee_city").is_in(list(expected_city_codes))
    )

    # 3. Find the latest available timestamp per city
    df_coverage = (
        df_available
        .group_by("code_insee_city")
        .agg(
            pl.col("time").max().alias("max_date")
        )
    )

    # 4. Validate geographical coverage
    available_city_codes = set(df_coverage["code_insee_city"].to_list())

    missing_city_codes = (expected_city_codes - available_city_codes)

    if missing_city_codes:
        raise ValueError(
            f"Incomplete weather coverage: "
            f"{sorted(missing_city_codes)}"
        )

    # 5. Calculate candidate watermark
    candidate_watermark = df_coverage["max_date"].min()

    return candidate_watermark


def run_weather_pipeline(
    dataset_name: str,
    df_locations: pl.DataFrame,
    start_date: str | None = None,
    end_date: str | None = None,
    expected_rows: int | None = None
) -> dict:

    started_at = datetime.now(timezone.utc)

    # 1. Configuration
    config = weather_sources[dataset_name]
    output_dir = WEATHER_OUTPUT_DIRS[dataset_name]

    # 2. Extraction
    df = fetch_weather_batch(
        config=config,
        city_batch=df_locations,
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



def run_weather_batch(
    dataset_name: str,
    df_locations: pl.DataFrame,
    extraction_start: datetime,
    extraction_end: datetime
) -> dict:
    """
    Execute weather ingestion for a single temporal batch.

    Converts exclusive datetime boundaries into inclusive
    API dates, executes the standard weather pipeline,
    validates the persisted data and updates the ingestion state.
    """

    # 1. Convert extraction boundaries into API dates
    start_date = extraction_start.date().isoformat()

    end_date = (extraction_end - timedelta(days=1)).date().isoformat()

    # 2. Calculate expected number of records
    expected_hours = int(
        (extraction_end - extraction_start).total_seconds() / 3600
    )

    expected_rows = expected_hours * df_locations.height

    # 3. Execute existing weather pipeline
    report = run_weather_pipeline(
        dataset_name=dataset_name,
        df_locations=df_locations,
        start_date=start_date,
        end_date=end_date,
        expected_rows=expected_rows
    )

    report["extraction_start"] = extraction_start
    report["extraction_end"] = extraction_end
    report["state_updated"] = False
    report["watermark"] = None

    # 4. Verify successful loading
    if report["file_path"] is None:
        return report

    # 5. Read persisted data
    df_loaded = read_local(report["file_path"])

    # 6. Check expected volume
    if df_loaded.height != expected_rows:
        report["state_warning"] = ("Incomplete batch volume; watermark not advanced")
        return report

    # 7. Check temporal completeness
    temporal_report = report["quality_report"]["checks"]["temporal"]

    if not temporal_report.is_empty():
        report["state_warning"] = (
            "Temporal anomalies detected; watermark not advanced"
        )
        return report

    # 8. Calculate candidate watermark
    new_watermark = get_weather_watermark(
        df=df_loaded,
        df_locations=df_locations
    )

    # 9. Check end coverage
    measurement_interval = timedelta(hours=1)

    if new_watermark != extraction_end - measurement_interval:
        report["state_warning"] = ("Incomplete end coverage; watermark not advanced")
        return report

    # 10. Check beginning coverage and completeness per city
    df_coverage = (
        df_loaded
        .group_by("code_insee_city")
        .agg(
            pl.col("time").min().alias("min_date"),
            pl.col("time").max().alias("max_date"),
            pl.col("time").n_unique().alias("unique_hours"),
            pl.len().alias("total_records")
        )
    )

    incomplete_cities = df_coverage.filter(
        (pl.col("min_date") != extraction_start)
        | (pl.col("max_date") != new_watermark)
        | (pl.col("unique_hours") != expected_hours)
        | (pl.col("total_records") != expected_hours)
    )

    if not incomplete_cities.is_empty():
        report["state_warning"] = (
            "Incomplete city coverage; watermark not advanced"
        )
        return report

    # 11. Persist ingestion state
    update_dataset_state(
        dataset_name=dataset_name,
        watermark=new_watermark
    )

    report["state_updated"] = True

    report["watermark"] = parse_watermark(get_dataset_state(dataset_name))

    return report


def run_weather_incremental(
    dataset_name: str,
    df_locations: pl.DataFrame,
    max_batches: int | None = None
) -> dict:
    """
    Orchestrate the complete incremental weather ingestion.

    Determines the extraction period, splits it into temporal
    batches and processes each batch sequentially.

    Stops processing if a batch fails to update the ingestion state.
    Returns a global execution report.

    Optionally limits the number of batches processed per execution.
    """

    started_at = datetime.now(timezone.utc)

    # 1. Determine extraction period
    extraction_start, extraction_end = plan_weather_extraction(
        dataset_name=dataset_name,
        df_locations=df_locations
    )

    logger.info(
        "%s | Extraction period: %s -> %s",
        dataset_name,
        extraction_start,
        extraction_end
    )

    # 2. Split extraction period into temporal batches
    extraction_batches = list(
        split_batch_date_range(
            extraction_start,
            extraction_end,
            timedelta(days=WEATHER_ARCHIVE_BATCH_DAYS)
        )
    )

    logger.info(
        "%s | Planned batches: %s",
        dataset_name,
        len(extraction_batches)
    )

    # 3. Initialize execution report
    batch_reports = []
    completed_batches = 0
    status = "PASSED"

    # 4. Process batches sequentially
    for batch_index, (batch_start, batch_end) in enumerate(
        extraction_batches[:max_batches]
    ):
        # Wait between batches to reduce API request frequency
        if batch_index > 0:
            sleep(WEATHER_BATCH_DELAY_SECONDS)

        logger.info(
            "%s | Processing batch %s/%s | %s -> %s",
            dataset_name,
            batch_index + 1,
            len(extraction_batches),
            batch_start,
            batch_end
        )

        batch_report = run_weather_batch(
            dataset_name=dataset_name,
            df_locations=df_locations,
            extraction_start=batch_start,
            extraction_end=batch_end
        )

        batch_reports.append(batch_report)

        logger.info(
            "%s | Batch status: %s | Extracted rows: %s | Loaded rows: %s",
            dataset_name,
            batch_report["status"],
            batch_report["extracted_rows"],
            batch_report["loaded_rows"]
        )

        if not batch_report["state_updated"]:

            logger.error(
                "%s | Batch failed | Reason: %s",
                dataset_name,
                batch_report.get(
                    "state_warning",
                    "Batch validation or loading failed"
                )
            )

            status = "FAILED"
            break

        completed_batches += 1

        logger.info(
            "%s | Batch completed | Watermark: %s",
            dataset_name,
            batch_report["watermark"]
        )

        if batch_report["status"] == "WARNING":
            status = "WARNING"

            logger.warning(
                "%s | Batch %s completed with warnings",
                dataset_name,
                batch_index + 1
            )

    # 5. Identify partial execution
    if (
        status != "FAILED"
        and completed_batches < len(extraction_batches)
    ):
        status = "PARTIAL"

    # 6. Read final ingestion state
    final_watermark = parse_watermark(
        get_dataset_state(dataset_name)
    )

    finished_at = datetime.now(timezone.utc)

    # 7. Return global execution report
    return {
        "dataset_name": dataset_name,
        "started_at": started_at,
        "finished_at": finished_at,
        "duration_seconds": (finished_at - started_at).total_seconds(),
        "status": status,
        "extraction_start": extraction_start,
        "extraction_end": extraction_end,
        "total_batches": len(extraction_batches),
        "completed_batches": completed_batches,
        "extracted_rows": sum(report["extracted_rows"] for report in batch_reports),
        "loaded_rows": sum(report["loaded_rows"] for report in batch_reports),
        "watermark": final_watermark,
        "batch_reports": batch_reports
    }