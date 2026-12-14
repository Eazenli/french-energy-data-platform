from src.config.schemas import (
    RTE_HISTORICAL_SCHEMA,
    RTE_REALTIME_SCHEMA,
    WEATHER_SCHEMA,
    GEO_SCHEMA,
    BUSINESS_KEYS
)

QUALITY_RULES = {
    "historical_rte": {
        "schema": RTE_HISTORICAL_SCHEMA,
        "business_key": BUSINESS_KEYS["historical_rte"],
        "temporal": {
            "group_by": ["code_insee_region"],
            "timestamp_column": "local_datetime",
            "expected_interval_minutes": 30
        }
    },

    "realtime_rte": {
        "schema": RTE_REALTIME_SCHEMA,
        "business_key": BUSINESS_KEYS["realtime_rte"],
        "temporal": {
            "group_by": ["code_insee_region"],
            "timestamp_column": "local_datetime",
            "expected_interval_minutes": 15
        }
    },

    "historical_weather": {
        "schema": WEATHER_SCHEMA,
        "business_key": BUSINESS_KEYS["historical_weather"],
        "temporal": {
            "group_by": ["code_insee_city"],
            "timestamp_column": "time",
            "expected_interval_minutes": 60
        }
    },

    "recent_weather": {
        "schema": WEATHER_SCHEMA,
        "business_key": BUSINESS_KEYS["recent_weather"],
        "temporal": {
            "group_by": ["code_insee_city"],
            "timestamp_column": "time",
            "expected_interval_minutes": 60
        }
    },

    "communes": {
        "schema": GEO_SCHEMA,
        "business_key": BUSINESS_KEYS["communes"],
        "temporal": None
    }
}