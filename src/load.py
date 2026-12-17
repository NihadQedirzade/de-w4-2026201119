
import logging
import sqlite3
from pathlib import Path

import pandas as pd


BASE_DIR = Path(__file__).resolve().parent.parent
GOLD_DIR = BASE_DIR / "gold"
DB_PATH = GOLD_DIR / "metrics.db"
LOG_FILE = BASE_DIR / "logs" / "pipeline.log"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[
        logging.FileHandler(LOG_FILE, encoding="utf-8"),
        logging.StreamHandler(),
    ],
)

logger = logging.getLogger(__name__)


def load_day(day: str) -> None:
    """
    Gold Parquet məlumatlarını SQLite-a yükləyir.
    Eyni sensor və gün üçün dublikat yaratmır.
    """

    parquet_path = GOLD_DIR / day / "daily_sensor_metrics.parquet"

    if not parquet_path.exists():
        raise FileNotFoundError(
            f"Gold Parquet faylı tapılmadı: {parquet_path}"
        )

    df = pd.read_parquet(parquet_path)

    GOLD_DIR.mkdir(parents=True, exist_ok=True)

    with sqlite3.connect(DB_PATH) as connection:

        connection.execute("""
                           CREATE TABLE IF NOT EXISTS daily_sensor_metrics (
                                                                               sensor TEXT NOT NULL,
                                                                               day TEXT NOT NULL,
                                                                               city TEXT NOT NULL,
                                                                               avg_temp_c REAL NOT NULL,
                                                                               max_pm25 REAL NOT NULL,
                                                                               hours_pm25_over_35 INTEGER NOT NULL,
                                                                               PRIMARY KEY (sensor, day)
                               )
                           """)

        before_count = connection.execute(
            "SELECT COUNT(*) FROM daily_sensor_metrics"
        ).fetchone()[0]

        connection.executemany("""
                               INSERT INTO daily_sensor_metrics (
                                   sensor,
                                   day,
                                   city,
                                   avg_temp_c,
                                   max_pm25,
                                   hours_pm25_over_35
                               )
                               VALUES (?, ?, ?, ?, ?, ?)

                                   ON CONFLICT(sensor, day)
            DO UPDATE SET
                                   city = excluded.city,
                                                      avg_temp_c = excluded.avg_temp_c,
                                                      max_pm25 = excluded.max_pm25,
                                                      hours_pm25_over_35 = excluded.hours_pm25_over_35
                               """, [
                                   (
                                       row.sensor,
                                       row.day,
                                       row.city,
                                       float(row.avg_temp_c),
                                       float(row.max_pm25),
                                       int(row.hours_pm25_over_35),
                                   )
                                   for row in df.itertuples(index=False)
                               ])

        after_count = connection.execute(
            "SELECT COUNT(*) FROM daily_sensor_metrics"
        ).fetchone()[0]

    logger.info(
        "Load completed | date=%s | records=%d | before=%d | after=%d",
        day,
        len(df),
        before_count,
        after_count,
    )


if __name__ == "__main__":
    load_day("2026-11-03")

