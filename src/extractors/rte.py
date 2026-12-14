import requests
import polars as pl

from datetime import datetime, timezone
from io import BytesIO 

from src.config.settings import REQUEST_TIMEOUT, EXPORT_TIMEOUT

def fetch_rte_schema(config:dict) -> dict:
    response = requests.get(
        config["metadata_url"],
        timeout=REQUEST_TIMEOUT
    )

    response.raise_for_status()
    metadata = response.json()
    fields = metadata["fields"]


    df_schema = pl.from_dicts(
        [
            {
                "field_name": field["name"],
                "field_type": field.get("type"),
                "label": field.get("label"),
                "description": field.get("description")
            }
            for field in fields
        ],
        infer_schema_length=None
    )

    return df_schema



def fetch_rte(config:dict, start_date: str, end_date: str | None = None) -> pl.DataFrame:
    """
    config is in config.sources
    """
    if end_date is None:
        end_date = datetime.now(timezone.utc).isoformat()

    params = {
        **config["params"],
        "where": (
            f"date_heure >= '{start_date}' AND date_heure < '{end_date}'"
        )
    }

    response = requests.get(
        url=config["export_url"],
        params=params,
        timeout=EXPORT_TIMEOUT
    )
    if not response.ok:
        print(response.text)

    response.raise_for_status()

    df = pl.read_csv(
        BytesIO(response.content),
        separator=";",
        try_parse_dates=True,
        infer_schema_length=10000,
        null_values=["-"],
        schema_overrides={
            "code_insee_region": pl.String,
            "date": pl.Date,
            "heure": pl.Time
        }
    )

    extracted_at = datetime.now(timezone.utc)

    return df.with_columns(
        pl.lit("RTE").alias("source_provider"),
        pl.lit(config["dataset_id"]).alias("source_dataset"),
        pl.lit(extracted_at).alias("extract_at"),
        pl.col("date").dt.combine(pl.col("heure")).alias("local_datetime")
    )


def fetch_rte_coverage(config: dict, require_consumption: bool = False) -> pl.DataFrame:
    """
    in Real-time RTE Dataset, there are future date where values are NULL
    """

    params = {
        "select": (
            "min(date_heure) as min_date, "
            "max(date_heure) as max_date, "
            "count(*) as total_records"
        ),
        "group_by": "code_insee_region",
        "timezone": "UTC",
        "limit": 100
    }

    if require_consumption:
        params["where"] = "consommation is not null"

    response = requests.get(
        config["records_url"],
        params=params,
        timeout=REQUEST_TIMEOUT
    )

    response.raise_for_status()

    df_coverage = pl.DataFrame(response.json()["results"])

    df_coverage = df_coverage.with_columns(
        pl.col("min_date", "max_date")
        .str.to_datetime(time_zone="UTC")
    ).sort("code_insee_region")

    return df_coverage