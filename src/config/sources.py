
# RTE
RTE_BASE_URL = "https://odre.opendatasoft.com/api/explore/v2.1/catalog/datasets"

DATASET_ID_ARCHIVE = "eco2mix-regional-cons-def"
DATASET_ID_REALTIME = "eco2mix-regional-tr"

RTE_EXPORT_PARAMS = {
    "limit": -1,
    "timezone": "UTC",
    "delimiter": ";",
    "use_labels": "false",
    "with_bom": "false"
}

rte_sources = {
    "historical_rte": {
        "dataset_id": DATASET_ID_ARCHIVE,
        "metadata_url": f"{RTE_BASE_URL}/{DATASET_ID_ARCHIVE}", 
        "records_url": f"{RTE_BASE_URL}/{DATASET_ID_ARCHIVE}/records",
        "export_url": f"{RTE_BASE_URL}/{DATASET_ID_ARCHIVE}/exports/csv",
        "params": RTE_EXPORT_PARAMS.copy()
    },
    "realtime_rte": {
        "dataset_id": DATASET_ID_REALTIME,
        "metadata_url": f"{RTE_BASE_URL}/{DATASET_ID_ARCHIVE}",
        "records_url": f"{RTE_BASE_URL}/{DATASET_ID_REALTIME}/records",
        "export_url": f"{RTE_BASE_URL}/{DATASET_ID_REALTIME}/exports/csv",
        "params": RTE_EXPORT_PARAMS.copy()
    }
}



# OPEN-METEO
WEATHER_COLUMNS = [
    "temperature_2m",
    "apparent_temperature",
    "relative_humidity_2m",
    "precipitation",
    "snowfall",
    "wind_speed_10m",
    "wind_speed_100m",
    "wind_direction_100m",
    "cloud_cover",
    "shortwave_radiation",
    "sunshine_duration"
]

weather_sources = {
    "historical_weather": {
        "base_url": "https://archive-api.open-meteo.com/v1/archive",
        "dataset_id": "historical_weather",
        "params": {
            "hourly": WEATHER_COLUMNS.copy(),
            "timezone": "GMT",
            "models": "era5"
        }
    },
    "recent_weather": {
        "base_url": "https://api.open-meteo.com/v1/forecast",
        "dataset_id": "recent_weather",
        "params": {
            "hourly": WEATHER_COLUMNS.copy(),
            "past_days": 7,
            "forecast_days": 1,
            "timezone": "GMT"
        }
    }
}


# GEOGRAPHICAL REFERENCE
geo_sources = {
    "communes": {
        "base_url": "https://geo.api.gouv.fr/communes",
        "params": {
            "fields": "nom,code,codeRegion,codeDepartement,centre,population",
            "format": "json",
            "geometry": "centre"
        }
    }
}