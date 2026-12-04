# Data Source Discovery

## 1. RTE — Electricity Data

### 1.1 Data Sources

RTE provides regional electricity consumption and production data through two datasets.

| Dataset | Granularity | Data status |
|---|---|---|
| Historical | 30 minutes | Consolidated and final |
| Real-time | 15 minutes | Temporary |

**Source URLs:**

- Historical: https://odre.opendatasoft.com/explore/dataset/eco2mix-regional-cons-def/
- Real-time: https://odre.opendatasoft.com/explore/dataset/eco2mix-regional-tr/

### 1.2 Data Scope

- Geographical coverage: 12 French regions.
- Project start date: _2_025-01-01_.
- Historical coverage at discovery time: _January 2025_ to _August 2026_.
- Real-time coverage at discovery time: _August 2026_ onwards.
- Time reference: UTC.
- Initial storage format: CSV.

The project covers all 12 regions available in the RTE datasets.

### 1.3 Daylight Saving Time (DST) Analysis

The 2025 historical dataset contains 48 records per day per region, including days affected by daylight saving time transitions.

| DST transition | Date | Expected daily slots | Actual records | Observed anomaly |
|---|---|---:|---:|---|
| Spring | 2025-03-30 | 46 | 48 | Duplicate UTC timestamps |
| Autumn | 2025-10-26 | 50 | 48 | Missing UTC timestamps |

During the spring transition, 24 duplicate business key groups were detected across the 12 regions.

During the autumn transition, a 90-minute interval was observed instead of the expected 30-minute interval.

These observations suggest that the historical dataset follows a standardized daily structure of 48 time slots.

**Technical decisions:**

- Preserve all original records and energy measurements.
- Retain the original UTC timestamp for traceability.
- Use `code_insee_region`, `date`, and `heure` as the candidate historical business key, subject to uniqueness validation.
- Create a timezone-naive standardized timestamp by combining `date` and `heure`.
- Validate temporal alignment before joining electricity and weather data.

No records will be removed solely because of duplicate UTC timestamps.

The exact temporal convention used by RTE remains to be confirmed.

### 1.4 Schema Comparison — Historical vs. Real-time

| Metric | Result |
|---|---:|
| Historical columns | 32 |
| Real-time columns | 30 |
| Common columns | 29 |
| Data type mismatches | 0 |

**Historical-specific columns:**

- `eolien_terrestre`
- `eolien_offshore`
- `column_30`

**Real-time-specific columns:**

- `column_68`

Both datasets have identical data types across all 29 common columns.

**Technical decisions:**

- Preserve the original schemas in the RAW layer.
- Investigate the unnamed columns `column_30` and `column_68`.
- Exclude unnamed columns from the target schema if they contain no useful information.
- Retain onshore and offshore wind energy columns.
- Use NULL for wind energy attributes unavailable in the real-time dataset.

The proposed target schema contains 31 business columns, subject to validation of the unnamed columns.

### 1.5 Real-time Data Availability

The real-time dataset contains future time slots where energy measurements are not yet available.

These records may contain NULL values and are expected to be updated when new measurements are published.

**Technical decisions:**

- Distinguish the latest timestamp from the latest available measurement.
- Do not use the maximum timestamp alone as an ingestion watermark.
- Re-extract recent records to capture delayed measurements and corrections.
- Preserve missing values instead of replacing them with zero.

### 1.6 Data Lifecycle and Granularity Management

**Observations:**

- Historical data has a 30-minute granularity.
- Real-time data has a 15-minute granularity.
- Real-time measurements may change over time.
- Consolidated and final data gradually replace real-time data.

**Data source priority:**

| Data status | Priority |
|---|---:|
| Définitive (Final) | 3 |
| Consolidée (Consolidated) | 2 |
| Temps réel (Real-time) | 1 |

**Technical decisions:**

- Keep the original granularity of each dataset.
- Do not aggregate data during ingestion.
- Retrieve real-time data every hour.
- Refresh historical data daily to capture updates.
- Give priority to final data over consolidated and real-time data.
- Replace temporary data by period when consolidated data becomes available.
- Preserve source records in the RAW layer.

The future granularity of consolidated and final data must be verified.

### 1.7 Ingestion Strategy

| Dataset | Initial load | Refresh frequency | Extraction window |
|---|---|---|---|
| Historical | From January 2025 | Daily | New and revised periods |
| Real-time | All available records | Hourly | Last 48 hours |

A rolling extraction window allows the pipeline to capture new records, delayed measurements and corrections.

A backfill mechanism will be required if the pipeline is stopped for an extended period.

## 2. Geographical Reference Data

### 2.1 Data Source

The French Administrative Division API provides geographical and demographic information about French municipalities.

**API endpoint:**

https://geo.api.gouv.fr/communes

**Selected attributes:**

| Column | Description |
|---|---|
| `code_insee_region` | INSEE region code |
| `code_insee_department` | INSEE department code |
| `code_insee_city` | INSEE municipality code |
| `city_name` | Municipality name |
| `population` | Municipality population |
| `latitude` | Latitude of the municipality centre |
| `longitude` | Longitude of the municipality centre |

### 2.2 Weather Location Selection Strategy

A two-stage population-based geographical sampling strategy is applied:

1. Select the most populated municipality in each department.
2. Select up to five municipalities from distinct departments within each region.

**Selection results:**

- 12 French regions.
- Up to 5 municipalities per region.
- 59 municipalities in total.

This approach reduces the concentration of weather locations within large urban areas.

The selected locations provide an approximation of regional weather conditions, particularly for electricity consumption analysis.

_However, they may be less representative of weather conditions in renewable energy production areas._

### 2.3 Reference Data Management

- Use **INSEE Region codes** to link weather locations with RTE regions.
- Store the geographical reference dataset locally.
- Reuse the selected locations for all weather extractions.
- Refresh geographical reference data when necessary.

## 3. Open-Meteo — Weather Data

### 3.1 Data Sources

Two Open-Meteo APIs are used to provide historical and recent weather data.

| Dataset | API | Granularity |
|---|---|---|
| Archive Weather | Historical Weather API | 60 minutes |
| Recent Weather | Forecast API | 60 minutes |

**API endpoints:**

- Archive: https://archive-api.open-meteo.com/v1/archive
- Recent: https://api.open-meteo.com/v1/forecast

### 3.2 Data Scope

- Geographical coverage: 59 municipalities across 12 regions.
- Historical start date: _2025-01-01_.
- Temporal granularity: 60 minutes.
- Timezone: GMT (UTC+0).
- Initial storage format: CSV.

Weather data is collected at municipality level before being aggregated at regional level during transformation.

### 3.3 Selected Weather Variables

| Variable | Unit | Analytical purpose |
|---|---|---|
| `temperature_2m` | °C | Electricity demand |
| `apparent_temperature` | °C | Thermal comfort |
| `relative_humidity_2m` | % | Weather conditions |
| `precipitation` | mm | Hydrological conditions |
| `snowfall` | cm | Winter conditions |
| `wind_speed_10m` | km/h | Wind conditions |
| `wind_speed_100m` | km/h | Wind energy analysis |
| `wind_direction_100m` | ° | Wind energy analysis |
| `cloud_cover` | % | Solar energy analysis |
| `shortwave_radiation` | W/m² | Solar energy analysis |
| `sunshine_duration` | Seconds | Solar energy analysis |

Variable availability and measurement heights must be checked across both APIs.

### 3.4 Historical Weather Data Availability

Historical weather data may be published with a delay, depending on the selected weather model.

For example, ERA5 generally has a publication delay of approximately 5 days.

The API may return timestamps with NULL measurements even when the requested date range extends to the current day.

**Technical decisions:**

- Calculate the extraction end date dynamically in UTC.
- Do not hardcode the latest available date.
- Determine data availability from actual measurements.
- Retain partially available records.
- Exclude fully empty records from analytical datasets.
- Track the weather model and source for traceability.

### 3.5 Recent Weather Data

The Forecast API is used to cover the period where historical weather data is not yet available.

**Extraction parameters:**

| Parameter | Value |
|---|---|
| `past_days` | 7 |
| `forecast_days` | 1 |
| `timezone` | GMT |

The API may also return future weather forecasts.

Future timestamps must be excluded from historical energy and weather analysis.

Recent weather data comes from weather models and may be updated over time.

### 3.6 Data Source Priority

| Data source | Priority |
|---|---:|
| Archive Weather | 2 |
| Recent Weather | 1 |

Archive weather data is preferred when the corresponding measurements become available.

Both sources must remain separate in the RAW layer.

Overlapping records will be handled during transformation, taking measurement availability into account.

### 3.7 Extraction Strategy

A reusable Python function, `fetch_weather_batch()`, is used for both archive and recent weather extraction.

**Main features:**

- Configuration-driven API requests.
- Multiple locations per request.
- Batch extraction.
- Dynamic date ranges.
- HTTP error handling.
- Extraction timestamp tracking.
- Municipality and region identification.

No temporal or geographical aggregation is performed during extraction.

The candidate weather business key within each source is:

- `code_insee_city`
- `time`

### 3.8 Ingestion Strategy

| Dataset | Initial load | Refresh frequency | Extraction window |
|---|---|---|---|
| Archive Weather | From January 2025 | Daily | Last 14 days |
| Recent Weather | Last 7 days and current day | Hourly | Rolling 7-day lookback |

The extraction windows may be adjusted based on publication delays and data revisions.

A backfill mechanism will be required to recover missing periods.

## 4. Data Integration Strategy

### 4.1 Temporal Granularity

The source datasets have different temporal granularities.

| Dataset | RAW granularity | Target analytical granularity |
|---|---|---|
| RTE Historical | 30 minutes | 60 minutes |
| RTE Real-time | 15 minutes | 60 minutes |
| Open-Meteo Archive | 60 minutes | 60 minutes |
| Open-Meteo Recent | 60 minutes | 60 minutes |

**Technical decisions:**

- Preserve the native granularity of each source.
- Perform temporal harmonization during dbt transformations.
- Use hourly granularity for the combined energy and weather analytical model.
- Retain detailed energy data for higher-frequency analysis.
- Validate timestamp alignment before joining datasets.
- Apply aggregation rules according to the meaning and unit of each measurement.

Electricity power measurements expressed in MW should not be directly summed across time intervals.

### 4.2 Geographical Granularity

RTE provides electricity data at regional level, while Open-Meteo provides weather data at municipality level.

**Technical decisions:**

- Preserve municipality-level weather data in RAW.
- Aggregate weather measurements at regional level during transformation.
- Use INSEE region codes as the geographical join key.
- Define appropriate aggregation and weighting rules for weather variables.

The regional aggregation method will be defined during data modelling.

### 4.3 Ingestion Schedule

| Source | Proposed frequency | Loading strategy |
|---|---|---|
| RTE Historical | Daily | Incremental refresh |
| RTE Real-time | Hourly | Rolling window |
| Open-Meteo Archive | Daily | Incremental refresh |
| Open-Meteo Recent | Hourly | Rolling window |
| Geographical Reference | On demand | Full refresh |

These frequencies are initial technical decisions and may be adjusted during pipeline development.

## 5. Initial Data Extraction

The initial datasets have been exported locally.

| File | Status |
|---|---|
| `rte_regional_historical_2025.csv` | Completed |
| `rte_regional_historical_2026.csv` | Completed |
| `rte_regional_realtime_2026.csv` | Completed |
| `open_meteo_archive_2025.csv` | Completed |
| `open_meteo_archive_2026.csv` | Completed |
| `open_meteo_recent_forecast.csv` | Completed |

The geographical reference dataset contains the 59 selected weather locations.

The exported files represent snapshots of the source data at extraction time.

Future updates will be handled by automated ingestion pipelines instead of manual CSV exports.

## 6. Data Quality Strategy

Initial data profiling was performed during the discovery phase.

The main quality checks include:

- Schema validation.
- Volume validation.
- Missing value analysis.
- Business key uniqueness.
- Duplicate detection.
- Temporal completeness.
- Temporal consistency.
- Source coverage and continuity.

Detailed and reusable quality checks will be implemented during Python pipeline development and dbt transformation.

## 7. Discovery Conclusion

The Data Discovery phase is complete.

The main data sources, schemas, geographical coverage, temporal granularities and source-specific constraints have been identified.

Initial data extraction has been completed.

The next phase is Python Pipeline Development, with a focus on:

- Modular configuration.
- Reusable extraction functions.
- Incremental ingestion.
- Automated data quality checks.
- Logging and error handling.
- Backfill and recovery.
- Idempotent data loading.