from datetime import datetime, timezone

import polars as pl

from src.config.sources import weather_sources
from src.config.settings import WEATHER_ARCHIVE_DIR, WEATHER_RECENT_DIR

from src.extractors.open_meteo import fetch_weather_batch
from src.pipelines.validation import run_quality_checks
from src.loaders.local import save_local


WEATHER_OUTPUT_DIRS = {
    "historical_weather": WEATHER_ARCHIVE_DIR,
    "recent_weather": WEATHER_RECENT_DIR
}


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