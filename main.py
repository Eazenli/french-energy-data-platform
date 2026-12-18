import argparse
import polars as pl
import logging
from pathlib import Path 

from src.utils.logging_utils import configure_logging
from src.config.settings import WEATHER_LOCATIONS_FILE
from src.pipelines.rte_pipeline import run_rte_incremental
from src.pipelines.weather_pipeline import run_weather_incremental

logger = logging.getLogger(__name__)

RTE_DATASETS = [
    "historical_rte",
    "realtime_rte"
]

WEATHER_DATASETS = [
    "historical_weather",
    "recent_weather"
]

ALL_DATASETS = RTE_DATASETS + WEATHER_DATASETS

def main():
    """
    Execute the selected incremental ingestion pipeline.
    e.g.: python main.py --dataset "xxxx"
    """

    parser = argparse.ArgumentParser(description="French Energy Data Platform")

    parser.add_argument(
        "--dataset",
        required=True,
        choices=ALL_DATASETS + ["all"]
    )

    args = parser.parse_args()

    configure_logging(log_dir=Path(__file__).resolve().parent / "logs")

    # 1. Determine which datasets to process 
    selected_dataset = (ALL_DATASETS if args.dataset == "all" else [args.dataset])
    # 2. Load weather locations if required 
    df_locations = None

    if any(dataset in WEATHER_DATASETS for dataset in selected_dataset):
        df_locations = pl.read_csv(
            WEATHER_LOCATIONS_FILE,
            schema_overrides={
                "code_insee_commune": pl.String,
                "code_insee_region": pl.String
            }
        )
    # 3. Execture selected dataset:
    for dataset_name in selected_dataset:

        logger.info("Starting pipeline: %s", dataset_name)

        if dataset_name in RTE_DATASETS:
            report = run_rte_incremental(dataset_name=dataset_name)

        elif dataset_name in WEATHER_DATASETS:
            report = run_weather_incremental(
                dataset_name=dataset_name,
                df_locations=df_locations
            )
        # 4. Display execution report 
        for key, value in report.items():
            if key != "batch_reports":
                logger.info("%s: %s", key, value)

        # 5. Stop execution if ingestion fails
        if report["status"] == "FAILED":
            logger.error("Pipeline failed: %s", dataset_name)
            raise SystemExit(1)
        elif report["status"] == "WARNING":
            logger.warning("Pipeline completed with warnings: %s", dataset_name)

        else:
            logger.info(
                "Pipeline finished with status %s: %s",
                report["status"],
                dataset_name
            )



if __name__ == "__main__":
    try:
        main()
        

    except Exception:
        logger.exception("Unexpected error during ingestion")
        raise SystemExit(1)