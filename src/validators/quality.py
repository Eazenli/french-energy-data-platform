import polars as pl


def check_schema(df: pl.DataFrame, expected_schema: dict) -> pl.DataFrame:

    actual_schema = df.schema

    results = []

    for column, expected_type in expected_schema.items():

        actual_type = actual_schema.get(column)

        results.append({
            "column_name": column,
            "expected_type": str(expected_type),
            "actual_type": str(actual_type),
            "column_exists": column in actual_schema,
            "is_valid": actual_type == expected_type
        })

    return pl.DataFrame(results)

def check_volume(df: pl.DataFrame,expected_rows: int | None = None) -> dict:

    actual_rows = df.height

    return {
        "actual_rows": actual_rows,
        "expected_rows": expected_rows,
        "difference": (
            actual_rows - expected_rows
            if expected_rows is not None
            else None
        ),
        "is_empty": df.is_empty(),
        "volume_matches": (
            actual_rows == expected_rows
            if expected_rows is not None
            else None
        )
    }

def check_nulls(df: pl.DataFrame) -> pl.DataFrame:

    return (df
        .null_count()
        .unpivot(
            variable_name="column_name",
            value_name="null_count"
        )
        .with_columns(
            (
                pl.col("null_count") / df.height * 100
                if df.height > 0
                else pl.lit(None, dtype=pl.Float64)
            )
            .round(2)
            .alias("null_percentage")
        )
        .sort("null_percentage", descending=True)
    )

def check_duplicates(df: pl.DataFrame, subset: list[str] | None = None) -> pl.DataFrame:
    """
    3 levels of duplication check:
    When subset == None, check duplication complet;
    when subset == key, check duplication with same key;
    when subset == business_columns, check duplication in bussiness values
    """
    columns = df.columns if subset is None else subset

    return df.filter(
        df.select(columns).is_duplicated()
    )

def check_business_key(df: pl.DataFrame, business_key: list[str]) -> dict:

    if not business_key:
        raise ValueError("Business key cannot be empty")

    null_key_rows = df.filter(
        pl.any_horizontal(
            pl.col(business_key).is_null()
        )
    ).height

    duplicate_groups = (
        df
        .group_by(business_key)
        .len()
        .filter(pl.col("len") > 1)
    )

    return {
        "business_key": business_key,
        "total_rows": df.height,
        "null_key_rows": null_key_rows,
        "duplicate_groups": duplicate_groups.height,
        "duplicate_rows": duplicate_groups["len"].sum(),
        "is_valid": (
            df.height > 0
            and null_key_rows == 0
            and duplicate_groups.is_empty()
        )
    }

def check_temporal_completeness(
    df: pl.DataFrame,
    group_by: list[str],
    timestamp_column: str,
    expected_interval_minutes: int
) -> pl.DataFrame:

    return (
        df
        .sort(group_by + [timestamp_column])
        .with_columns(
            pl.col(timestamp_column)
            .diff()
            .over(group_by)
            .alias("actual_interval")
        )
        .with_columns(
            pl.duration(
                minutes=expected_interval_minutes
            ).alias("expected_interval")
        )
        .filter(
            pl.col("actual_interval").is_not_null()
            & (
                pl.col("actual_interval")
                != pl.col("expected_interval")
            )
        )
        .select(
            *group_by,
            timestamp_column,
            "actual_interval",
            "expected_interval"
        )
    )