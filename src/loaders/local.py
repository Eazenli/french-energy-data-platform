import polars as pl 
from datetime import datetime, timezone
from pathlib import Path

def save_local(df:pl.DataFrame, dataset_name:str, output_dir: Path)-> Path:
    now = datetime.now(timezone.utc)

    extract_date = now.strftime("%Y-%m-%d")
    timestamp = now.strftime("%Y%m%dT%H%M%S%fZ")

    partition_dir = output_dir / f"extract_date={extract_date}"
    partition_dir.mkdir(parents=True, exist_ok=True)

    file_path = partition_dir / f"{dataset_name}_{timestamp}.parquet"

    df.write_parquet(file_path, compression="zstd")

    return file_path

def read_local(file_path: Path) -> pl.DataFrame:

    if not file_path.is_file():
        raise FileNotFoundError(f"File not found: {file_path}")

    return pl.read_parquet(file_path)