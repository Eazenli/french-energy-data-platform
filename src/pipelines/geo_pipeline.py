from datetime import datetime, timezone

from src.config.sources import geo_sources
from src.config.settings import GEO_DIR, WEATHER_LOCATIONS_FILE

from src.extractors.geo import fetch_communes, select_weather_locations

from src.pipelines.validation import run_quality_checks
from src.loaders.local import save_local


def run_geo_pipeline() -> dict:

    started_at = datetime.now(timezone.utc)

    dataset_name = "communes"

    # 1. Configuration
    config = geo_sources[dataset_name]

    # 2. Extraction
    df_communes = fetch_communes(config)

    # 3. Validation
    quality_report = run_quality_checks(
        df_communes,
        dataset_name=dataset_name
    )

    # 4. Local storage
    file_path = None
    locations_file = None
    selected_rows = 0

    if quality_report["can_load"]:

        file_path = save_local(
            df_communes,
            output_dir=GEO_DIR,
            dataset_name=dataset_name
        )

        # 5. Weather location selection
        df_locations = select_weather_locations(df_communes)

        selected_rows = df_locations.height

        if df_locations.is_empty():
            raise ValueError("No weather locations selected")

        # 6. Save reference dataset
        WEATHER_LOCATIONS_FILE.parent.mkdir(
            parents=True,
            exist_ok=True
        )

        df_locations.write_csv(WEATHER_LOCATIONS_FILE)

        locations_file = WEATHER_LOCATIONS_FILE

    # 7. Execution report
    finished_at = datetime.now(timezone.utc)

    return {
        "dataset_name": dataset_name,
        "started_at": started_at,
        "finished_at": finished_at,
        "duration_seconds": (finished_at - started_at).total_seconds(),
        "status": quality_report["status"],
        "extracted_rows": df_communes.height,
        "loaded_rows": (
            df_communes.height
            if file_path is not None else 0
        ),
        "selected_rows": selected_rows,
        "file_path": file_path,
        "locations_file": locations_file,
        "quality_report": quality_report
    }