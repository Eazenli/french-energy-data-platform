from datetime import datetime, timezone

import requests
import polars as pl

from src.config.settings import EXPORT_TIMEOUT
from src.utils.http_client import get_with_retry


def fetch_weather_batch(
    config: dict, 
    city_batch: pl.DataFrame, 
    start_date: str | None = None, 
    end_date: str | None = None
) -> pl.DataFrame:

    weather_columns = config["params"]["hourly"]

    params = {
        **config["params"],
        "latitude": ",".join(
            str(v) for v in city_batch["latitude"]
        ),
        "longitude": ",".join(
            str(v) for v in city_batch["longitude"]
        ),
        "hourly": ",".join(weather_columns)
    }

    if start_date is not None:
        if end_date is None:
            end_date = datetime.now(timezone.utc).date().isoformat()

        params.update({
            "start_date": start_date,
            "end_date": end_date
        })

        params.pop("past_days", None)
        params.pop("forecast_days", None)

    response = get_with_retry(
        config["base_url"],
        params=params,
        timeout=EXPORT_TIMEOUT
    )

    data = response.json()

    if isinstance(data, dict):
        data = [data]

    if len(data) != city_batch.height:
        raise ValueError(
            f"Expected {city_batch.height} cities, "
            f"received {len(data)}"
        )

    results = []
    extracted_at = datetime.now(timezone.utc)

    for city, weather in zip(city_batch.iter_rows(named=True), data):
        df_hourly = pl.DataFrame(weather["hourly"])

        df_hourly = df_hourly.with_columns(
            pl.col("time").str.to_datetime(time_zone="UTC"),
            pl.lit(city["code_insee_commune"]).alias("code_insee_city"),
            pl.lit(city["code_insee_region"]).alias("code_insee_region"),
            pl.lit("OpenMeteo").alias("source_provider"),
            pl.lit(config["dataset_id"]).alias("source_dataset"),
            pl.lit(extracted_at).alias("extract_at")
        )

        results.append(df_hourly)

    return pl.concat(results, how="vertical_relaxed")