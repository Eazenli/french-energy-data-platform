import polars as pl


# ABOUT EXTRACTION INFO
METADATA_SCHEMA = {
    "source_provider": pl.String,
    "source_dataset": pl.String,
    "extract_at": pl.Datetime("us", "UTC")
}


# RTE
RTE_COMMON_SCHEMA = {
    "code_insee_region": pl.String,
    "libelle_region": pl.String,
    "nature": pl.String,
    "date": pl.Date,
    "heure": pl.Time,
    "date_heure": pl.Datetime("us", "UTC"),
    "consommation": pl.Int64,
    "local_datetime": pl.Datetime("us"),
    **METADATA_SCHEMA
}

RTE_HISTORICAL_SCHEMA = {
    **RTE_COMMON_SCHEMA,
    "eolien_terrestre": pl.Int64,
    "eolien_offshore": pl.Int64
}

RTE_REALTIME_SCHEMA = {
    **RTE_COMMON_SCHEMA
}


# Open-Meteo
WEATHER_SCHEMA = {
    "code_insee_city": pl.String,
    "code_insee_region": pl.String,
    "time": pl.Datetime("us", "UTC"),
    **METADATA_SCHEMA
}


# Geo
GEO_SCHEMA = {
    "code_insee_commune": pl.String,
    "city_name": pl.String,
    "code_insee_region": pl.String,
    "code_insee_department": pl.String,
    "population": pl.Int64,
    "latitude": pl.Float64,
    "longitude": pl.Float64,
    **METADATA_SCHEMA
}

# BUSINESS KEYS 
BUSINESS_KEYS = {
    "historical_rte": ["code_insee_region", "date", "heure"],
    "realtime_rte": ["code_insee_region", "date", "heure"],
    "historical_weather": ["code_insee_city", "time"],
    "recent_weather": ["code_insee_city", "time"],
    "communes": ["code_insee_commune"]
}

