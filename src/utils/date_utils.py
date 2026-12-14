from datetime import datetime, timedelta, timezone

from src.config.settings import PROJECT_START_DATE

def get_project_start() -> datetime:
    """
    Return the project start date as a UTC datetime.

    Defines the earliest timestamp that the pipeline
    is allowed to extract. defaut: 2025-01-01
    """

    return datetime.combine(
        PROJECT_START_DATE,
        datetime.min.time(),
        tzinfo=timezone.utc
    )

def parse_watermark(dataset_state:dict) -> datetime | None:
    """
    Convert the stored watermark string into a UTC datetime for the further calculations.

    Returns None if the dataset has never been initialized.
    """
    watermark = dataset_state.get("watermark")
    if watermark is None:
        return None
    parsed = datetime.fromisoformat(watermark)

    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError("Watermark must be timezone-aware")

    return parsed.astimezone(timezone.utc)

def calculate_dates_from_watermark(
    watermark: datetime | None,
    lookback: timedelta,
    end_at: datetime
) -> tuple[datetime, datetime]:
    """
    Calculate an extraction window based on the stored watermark.

    For the first ingestion, start from the project start date.

    For subsequent ingestions, move backward from the watermark
    by the lookback duration to capture revised or late-arriving data.

    Parameters:
        watermark: Last recorded ingestion progress.
        lookback: Duration of previously processed data to re-extract.
        end_at: Upper boundary of the extraction window.
    """
    project_start = get_project_start()

    if watermark is None:
        start_at = project_start

    else:
        start_at = max(project_start, watermark - lookback)

    if start_at > end_at:
        raise ValueError("Invalid extraction window")

    return start_at, end_at


def calculate_dates_from_lookback(
    lookback: timedelta,
    end_at: datetime | None = None
) -> tuple[datetime, datetime]:
    """
    Calculate a rolling extraction window of a given duration.

    The window is calculated backward from the provided end
    timestamp, or from the current UTC time if none is provided.

    Unlike a watermark-based window, this function does not
    depend on the previous ingestion state.

    Parameters:
        lookback: Duration of the rolling window.
        end_at: Upper boundary of the extraction window.
    """

    if end_at is None:
        end_at = datetime.now(timezone.utc)

    start_at = max(get_project_start(), end_at - lookback)

    return start_at, end_at

def split_batch_date_range(
    start_at: datetime,
    end_at: datetime,
    batch_size: timedelta
) -> list[tuple[datetime, datetime]]:
    """
    Split a date range into consecutive extraction windows.

    Each window has an inclusive start and an exclusive end.
    The final window may be shorter than the batch size.
    """
    if batch_size <= timedelta(0):
        raise ValueError("Batch size must be positive")

    if start_at >= end_at:
        raise ValueError("Start date must be before end date")

    batches = []
    batch_start = start_at

    while batch_start < end_at:

        batch_end = min(batch_start + batch_size, end_at)

        batches.append((batch_start, batch_end))

        batch_start = batch_end

    return batches