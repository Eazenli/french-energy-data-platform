import json

from datetime import datetime, timezone
from pathlib import Path

from src.config.settings import INGESTION_STATE_FILE

def load_state(file_path:Path = INGESTION_STATE_FILE) -> dict:
    """
    Load the ingestion state from a JSON file.

    Returns an empty dictionary if no state file exists.
    Used to retrieve the progress of previous ingestion runs.
    """
    if not file_path.exists():
        return {}
    with file_path.open("r", encoding="utf-8") as file:
        return json.load(file)

def save_state(state: dict, file_path: Path = INGESTION_STATE_FILE) -> None:
    """
    Persist the ingestion state to a JSON file.

    Writes to a temporary file before replacing the original
    file to reduce the risk of state corruption.
    """

    file_path.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    temp_path = file_path.with_suffix(".tmp")

    with temp_path.open("w", encoding="utf-8") as file:
        json.dump(
            state,
            file,
            indent=4,
            ensure_ascii=False
        )

    temp_path.replace(file_path)

def get_dataset_state(dataset_name: str, file_path: Path = INGESTION_STATE_FILE) -> dict:
    """
    Retrieve the ingestion state of a specific dataset.

    Returns the stored watermark and last successful ingestion
    timestamp, or an empty dictionary if no state exists.
    """

    state = load_state(file_path)

    return state.get(dataset_name, {})

def update_dataset_state(
    dataset_name: str,
    watermark: datetime,
    file_path: Path = INGESTION_STATE_FILE
) -> None:
    """
    Update the ingestion state after a successful ingestion.

    Stores the latest processed watermark and the current
    execution timestamp.

    Prevents the watermark from moving backward when older
    data is reprocessed during a backfill or a lookback.
    """

    if watermark.tzinfo is None or watermark.utcoffset() is None:
        raise ValueError("Watermark must be timezone-aware")

    watermark = watermark.astimezone(timezone.utc)

    state = load_state(file_path)

    dataset_state = state.get(dataset_name, {})

    previous_watermark = dataset_state.get("watermark")

    if previous_watermark is not None:

        watermark = max(
            watermark,
            datetime.fromisoformat(previous_watermark)
        )

    dataset_state.update(
        {
        "watermark": watermark.isoformat(),
        "last_success_at": datetime.now(timezone.utc).isoformat()
        }
    )

    state[dataset_name] = dataset_state

    save_state(state, file_path)