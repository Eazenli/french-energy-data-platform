### DTS Analysis
The historical dataset contains 48 records per day per region; Spring DST transition produces duplicate UTC timestamps; Autumn DST transition produces missing UTC timestamps.Therefore, no records will be removed solely on the basis of duplicated UTC timestamps.

- Retain the original UTC timestamp for traceability.
- Use _code_insee_region_, _date_, and _heure_ as the candidate business key, subject to uniqueness validation.
- Create a timezone-naive standardized timestamp by combining date and heure.
- Validate temporal alignment before joining the RTE dataset with external weather data.

### Schema Comparison — Historical vs. Real-time

- Historical dataset: 32 columns.
- Real-time dataset: 30 columns.
- Common columns: 29.
- Data type mismatches: 0.
- Historical-specific energy columns: `eolien_terrestre` and `eolien_offshore`.
- Unnamed columns requiring investigation: `column_30` and `column_68`.

Both datasets share a largely consistent schema, with identical data types across all common columns.

The proposed target schema contains 31 business columns, subject to validation of the unnamed columns. Missing wind energy attributes in the real-time dataset will be represented as NULL values.


### Data Lifecycle and Granularity Management

#### Observations

- Historical data has a 30-minute granularity.
- Real-time data has a 15-minute granularity.
- Real-time data is temporary and may change over time.
- Consolidated and final data gradually replace real-time data.

#### Technical Decisions

- Keep the original granularity of each dataset.
- Do not aggregate real-time data during ingestion.
- Retrieve real-time data every hour.
- Refresh historical data daily to capture updates.
- Give priority to final data over consolidated and real-time data.
- Replace older records when more reliable data becomes available.
- Preserve all original data in the RAW layer.

#### Data Source Priority

| Data status | Priority |
|---|---:|
| Définitive (Final) | 3 |
| Consolidée (Consolidated) | 2 |
| Temps réel (Real-time) | 1 |

#### Conclusion

The pipeline must support data updates over time. Temporal granularity will be managed in the analytical layer based on business needs.

The future granularity of consolidated and final data must be verified.