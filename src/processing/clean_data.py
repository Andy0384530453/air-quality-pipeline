from datetime import datetime
from typing import Any

import pandas as pd

from src.config import CLEAN_COLUMNS, DTYPE_MAPPING, LOGS_DIR
from src.utils.logger import setup_logger

logger = setup_logger(__name__, LOGS_DIR / "pipeline.log")


def validate_raw_data(data: dict[str, Any]) -> None:
    if not isinstance(data, dict):
        raise TypeError("Raw data must be a dictionary")

    results = data.get("results", [])
    if not isinstance(results, list):
        raise TypeError("Key 'results' must be a list")

    if len(results) == 0:
        logger.warning("No results found in raw data")


def flatten_results(results: list[dict]) -> list[dict]:
    records: list[dict] = []
    for entry in results:
        coordinates = entry.get("coordinates", {}) or {}
        location = entry.get("location", "")
        city = entry.get("city", "")
        country = entry.get("country", "")

        for measurement in entry.get("measurements", []):
            records.append({
                "location": location,
                "city": city,
                "country": country,
                "latitude": coordinates.get("latitude"),
                "longitude": coordinates.get("longitude"),
                "parameter": measurement.get("parameter"),
                "value": measurement.get("value"),
                "unit": measurement.get("unit"),
                "last_updated": measurement.get("lastUpdated"),
            })
    return records


def remove_invalid_rows(df: pd.DataFrame) -> pd.DataFrame:
    before = len(df)
    df = df.dropna(subset=["value", "parameter", "last_updated"])
    df = df[df["value"] >= 0]
    after = len(df)
    removed = before - after
    if removed:
        logger.warning("Removed %d invalid rows", removed)
    return df


def normalize_columns(df: pd.DataFrame) -> pd.DataFrame:
    df.columns = [col.strip().lower().replace(" ", "_") for col in df.columns]
    return df


def convert_datetimes(df: pd.DataFrame) -> pd.DataFrame:
    df["last_updated"] = pd.to_datetime(df["last_updated"], errors="coerce")
    df = df.dropna(subset=["last_updated"])
    return df


def enforce_dtypes(df: pd.DataFrame) -> pd.DataFrame:
    for col, dtype in DTYPE_MAPPING.items():
        if col in df.columns:
            try:
                df[col] = df[col].astype(dtype)
            except (ValueError, TypeError) as exc:
                logger.warning("Could not cast column '%s' to %s: %s", col, dtype, exc)
    return df


def clean_data(data: dict[str, Any]) -> pd.DataFrame:
    logger.info("Starting data cleaning")

    validate_raw_data(data)

    results = data.get("results", [])
    records = flatten_results(results)

    if not records:
        logger.warning("No records to process after flattening")
        return pd.DataFrame(columns=CLEAN_COLUMNS)

    df = pd.DataFrame(records)

    df = normalize_columns(df)
    df = remove_invalid_rows(df)
    df = convert_datetimes(df)
    df = enforce_dtypes(df)

    df = df[CLEAN_COLUMNS]
    df = df.reset_index(drop=True)

    logger.info("Cleaning complete — %d clean records", len(df))
    return df
