import requests
import polars as pl
from datetime import datetime, timezone

from src.config.settings import REGION_CODES, NB_CITIES_PER_REGION, REQUEST_TIMEOUT
from src.utils.http_client import get_with_retry


def fetch_communes(config: dict) -> pl.DataFrame:

    response =get_with_retry(
        config["base_url"],
        params=config["params"],
        timeout=REQUEST_TIMEOUT
    )

    extracted_at = datetime.now(timezone.utc)

    df = pl.DataFrame(
        response.json(),
        infer_schema_length=None,
        strict=False
    )

    df = (df
        .with_columns(
            pl.col("centre").struct.field("coordinates").list.get(0).alias("longitude"),
            pl.col("centre").struct.field("coordinates").list.get(1).alias("latitude")
        )
        .select(
            pl.col("code").alias("code_insee_commune"),
            pl.col("nom").alias("city_name"),
            pl.col("codeRegion").alias("code_insee_region"),
            pl.col("codeDepartement").alias("code_insee_department"),
            "population",
            "latitude",
            "longitude"
        )
        .with_columns(
            pl.lit("GeoAPI").alias("source_provider"),
            pl.lit("communes").alias("source_dataset"),
            pl.lit(extracted_at).alias("extract_at")
        )
    )
    return df 

def select_weather_locations(
        df: pl.DataFrame, 
        region_codes: list[str] = REGION_CODES, 
        nb_cities: int = NB_CITIES_PER_REGION
    ) -> pl.DataFrame:
    """
    Select the first city in department level, 
    then select the 5 first cities (defaut) with the largest population per region
    """
    df = (
        df.filter(
            pl.col("code_insee_region").is_in(region_codes)
            & pl.col("latitude").is_not_null()
            & pl.col("longitude").is_not_null()
            & pl.col("population").is_not_null()
            & pl.col("code_insee_department").is_not_null()
        )
        .sort(
            ["population", "code_insee_commune"], descending=[True, False]
        )
        .group_by("code_insee_department").head(1)
        .sort(
            ["population", "code_insee_commune"],
            descending=[True, False]
        )
        .group_by("code_insee_region")
        .head(nb_cities)
        .sort(
            ["code_insee_region", "population"],
            descending=[False, True]
        )
    )
    return df 