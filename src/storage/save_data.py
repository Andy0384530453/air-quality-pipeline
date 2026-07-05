import pandas as pd

from src.config import CSV_FILENAME, LOGS_DIR, PARQUET_FILENAME, PROCESSED_DIR
from src.utils.logger import setup_logger

logger = setup_logger(__name__, LOGS_DIR / "pipeline.log")


def save_csv(df: pd.DataFrame, filepath: str | None = None) -> str:
    if filepath is None:
        PROCESSED_DIR.mkdir(parents=True, exist_ok=True)
        filepath = str(PROCESSED_DIR / CSV_FILENAME)

    df.to_csv(filepath, index=False, encoding="utf-8")
    logger.info("CSV saved to %s (%d rows)", filepath, len(df))
    return filepath


def save_parquet(df: pd.DataFrame, filepath: str | None = None) -> str:
    if filepath is None:
        PROCESSED_DIR.mkdir(parents=True, exist_ok=True)
        filepath = str(PROCESSED_DIR / PARQUET_FILENAME)

    df.to_parquet(filepath, index=False)
    logger.info("Parquet saved to %s (%d rows)", filepath, len(df))
    return filepath


def save_data(df: pd.DataFrame) -> dict[str, str]:
    csv_path = save_csv(df)
    parquet_path = save_parquet(df)
    return {"csv": csv_path, "parquet": parquet_path}
