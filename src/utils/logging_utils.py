import logging
from pathlib import Path

def configure_logging(log_dir:Path) -> None:
    """
    Configure application-wide logging.
    Writes exectution logs to both the terminal and a persistent log file.
    """

    log_dir.mkdir(parents=True, exist_ok=True)
    log_file = log_dir / "ingestion.log"

    # Configuration
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
        handlers=[
            logging.StreamHandler(),
            logging.FileHandler(log_file, encoding="utf-8")
        ]
    )

