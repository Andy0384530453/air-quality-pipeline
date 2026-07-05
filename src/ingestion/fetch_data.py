import json
import time
from datetime import datetime
from typing import Any

import requests

from src.config import (
    LOGS_DIR,
    MAX_RETRIES,
    OPENAQ_BASE_URL,
    OPENAQ_ENDPOINT,
    OPENAQ_PARAMS,
    RAW_DIR,
    RAW_FILENAME_TEMPLATE,
    REQUEST_TIMEOUT,
    RETRY_DELAY,
)
from src.utils.logger import setup_logger

logger = setup_logger(__name__, LOGS_DIR / "pipeline.log")


def fetch_raw_data() -> dict[str, Any]:
    url = f"{OPENAQ_BASE_URL}{OPENAQ_ENDPOINT}"
    logger.info("Fetching data from %s", url)

    last_exception: Exception | None = None

    for attempt in range(1, MAX_RETRIES + 1):
        try:
            response = requests.get(
                url,
                params=OPENAQ_PARAMS,
                timeout=REQUEST_TIMEOUT,
                headers={"Accept": "application/json"},
            )
            response.raise_for_status()
            data: dict[str, Any] = response.json()
            logger.info("Successfully fetched %d records", len(data.get("results", [])))
            return data

        except requests.RequestException as exc:
            last_exception = exc
            logger.warning(
                "Attempt %d/%d failed: %s", attempt, MAX_RETRIES, exc
            )
            if attempt < MAX_RETRIES:
                time.sleep(RETRY_DELAY)

    raise RuntimeError(
        f"Failed to fetch data after {MAX_RETRIES} attempts"
    ) from last_exception


def save_raw_data(data: dict[str, Any]) -> str:
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    filename = RAW_FILENAME_TEMPLATE.format(timestamp=timestamp)
    filepath = RAW_DIR / filename

    with open(filepath, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2, ensure_ascii=False)

    logger.info("Raw data saved to %s", filepath)
    return str(filepath)
