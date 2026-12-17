
import json
import logging
import os
import random
import time

from pathlib import Path

import requests

BASE_URL = os.getenv(
    "API_BASE_URL",
    "http://localhost:8000/v1/readings"
)

PROJECT_ROOT = Path(__file__).resolve().parent.parent

BRONZE_DIR = PROJECT_ROOT / "bronze"

MAX_RETRIES = 5
TIMEOUT = 10
BASE_DELAY = 1
MAX_JITTER = 0.5

logger = logging.getLogger(__name__)


def request_with_retry(session, params):
    """
    API sorğusunu retry mexanizmi ilə göndərir.
    """

    for attempt in range(1, MAX_RETRIES + 1):

        try:
            response = session.get(
                BASE_URL,
                params=params,
                timeout=TIMEOUT
            )

            if response.status_code in (429, 503):

                if attempt == MAX_RETRIES:
                    response.raise_for_status()

                retry_after = response.headers.get(
                    "Retry-After"
                )

                backoff = BASE_DELAY * (2 ** (attempt - 1))

                if response.status_code == 429 and retry_after:
                    wait_time = float(retry_after)
                else:
                    wait_time = backoff

                wait_time += random.uniform(0, MAX_JITTER)

                logger.warning(
                    "HTTP %s | attempt=%s | wait=%.2f sec",
                    response.status_code,
                    attempt,
                    wait_time
                )

                time.sleep(wait_time)
                continue

            response.raise_for_status()

            return response.json()

        except requests.RequestException as exc:

            if attempt == MAX_RETRIES:
                logger.error(
                    "Request failed permanently: %s",
                    exc
                )
                raise

            wait_time = (
                    BASE_DELAY * (2 ** (attempt - 1))
                    + random.uniform(0, MAX_JITTER)
            )

            logger.warning(
                "Request error | attempt=%s | wait=%.2f sec | %s",
                attempt,
                wait_time,
                exc
            )

            time.sleep(wait_time)

    raise RuntimeError("Maximum retries exceeded")


def iter_pages(session, day, per_page=20):
    """
    Bütün API səhifələrini generator vasitəsilə oxuyur.
    """

    page = 1

    while True:

        params = {
            "date": day,
            "page": page,
            "per_page": per_page
        }

        payload = request_with_retry(session, params)

        items = payload.get("items", [])

        logger.info(
            "Extracted page=%s | records=%s",
            page,
            len(items)
        )

        yield page, payload

        if len(items) < per_page:
            break

        page += 1


def extract_day(day):
    """
    Bir günün bütün xam məlumatlarını Bronze qatına yazır.
    """

    output_dir = BRONZE_DIR / day
    output_dir.mkdir(parents=True, exist_ok=True)

    total_records = 0
    total_pages = 0

    with requests.Session() as session:

        for page, payload in iter_pages(session, day):

            file_path = output_dir / f"page_{page}.json"

            with open(
                    file_path,
                    "w",
                    encoding="utf-8"
            ) as file:

                json.dump(
                    payload,
                    file,
                    ensure_ascii=False,
                    indent=2
                )

            total_records += len(payload["items"])
            total_pages += 1

            logger.info(
                "Bronze saved: %s",
                file_path
            )

    logger.info(
        "Extraction completed | date=%s | pages=%s | records=%s",
        day,
        total_pages,
        total_records
    )

    return {
        "date": day,
        "pages": total_pages,
        "records": total_records
    }


if __name__ == "__main__":

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
        handlers=[
            logging.FileHandler(
                PROJECT_ROOT / "logs" / "pipeline.log",
                encoding="utf-8"
            ),
            logging.StreamHandler()
        ]
    )

    result = extract_day("2026-11-03")

    print("\nEXTRACTION RESULT")
    print(result)
