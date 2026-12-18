from datetime import date
from pathlib import Path


# PROJECT PATHS

PROJECT_ROOT = Path(__file__).resolve().parents[2]

RAW_DIR = PROJECT_ROOT / "data" / "raw"

RTE_ARCHIVE_DIR = RAW_DIR / "rte" / "historical"
RTE_REALTIME_DIR = RAW_DIR / "rte" / "realtime"

WEATHER_ARCHIVE_DIR = RAW_DIR / "open_meteo" / "archive"
WEATHER_RECENT_DIR = RAW_DIR / "open_meteo" / "recent"

GEO_DIR = RAW_DIR / "geo"

WEATHER_LOCATIONS_FILE = GEO_DIR / "weather_locations.csv"


# PROJECT SCOPE

PROJECT_START_DATE = date(2025, 1, 1)

REGION_CODES = ["11", "24", "27", "28","32", "44", "52", "53","75", "76", "84", "93"]

NB_CITIES_PER_REGION = 5



# EXTRACTION SETTINGS

REQUEST_TIMEOUT = 60
EXPORT_TIMEOUT = 120


# INCREMENTAL INGESTION

RTE_HISTORICAL_LOOKBACK_DAYS = 30
RTE_REALTIME_LOOKBACK_HOURS = 48
RTE_BATCH_SIZE_DAYS = 30

WEATHER_ARCHIVE_LOOKBACK_DAYS = 14
WEATHER_ARCHIVE_BATCH_DAYS = 30
WEATHER_RECENT_LOOKBACK_DAYS = 7

# --- pause between batch to avoid HTTP 429 (Too many requests)
WEATHER_BATCH_DELAY_SECONDS = 30
# STATE 
STATE_DIR = PROJECT_ROOT / "data" / "state"

INGESTION_STATE_FILE = STATE_DIR / "ingestion_state.json"