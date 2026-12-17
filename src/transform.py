
import json
import logging
from pathlib import Path

import pandas as pd


BASE_DIR = Path(__file__).resolve().parent.parent
BRONZE_DIR = BASE_DIR / "bronze"
SILVER_DIR = BASE_DIR / "silver"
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


def transform_day(day: str) -> Path:
    """
    Bronze JSON səhifələrini oxuyur,
    məlumat tiplərini düzəldir və Silver Parquet yaradır.
    """
    bronze_day_dir = BRONZE_DIR / day

    if not bronze_day_dir.exists():
        raise FileNotFoundError(f"Bronze qovluğu tapılmadı: {bronze_day_dir}")

    json_files = sorted(bronze_day_dir.glob("page_*.json"))

    if not json_files:
        raise FileNotFoundError(f"JSON faylları tapılmadı: {bronze_day_dir}")

    records = []

    for file_path in json_files:
        with file_path.open("r", encoding="utf-8") as file:
            payload = json.load(file)

        records.extend(payload["items"])

    df = pd.DataFrame(records)

    required_columns = ["sensor", "city", "ts", "temp_c", "pm25"]

    missing_columns = [
        column for column in required_columns
        if column not in df.columns
    ]

    if missing_columns:
        raise ValueError(f"Çatışmayan sütunlar: {missing_columns}")

    df = df[required_columns].copy()

    # Mətn sütunları
    df["sensor"] = df["sensor"].astype("string")
    df["city"] = df["city"].astype("string")

    # Tarix sütunu
    df["ts"] = pd.to_datetime(df["ts"], errors="raise")

    # Rəqəmsal sütunlar
    df["temp_c"] = pd.to_numeric(df["temp_c"], errors="raise").astype("float64")
    df["pm25"] = pd.to_numeric(df["pm25"], errors="raise").astype("float64")

    if df.isnull().any().any():
        raise ValueError("Transform zamanı boş (NULL) dəyərlər aşkarlandı.")

    # Silver Parquet faylı
    silver_day_dir = SILVER_DIR / day
    silver_day_dir.mkdir(parents=True, exist_ok=True)

    output_path = silver_day_dir / "readings.parquet"
    df.to_parquet(output_path, index=False, engine="pyarrow")

    logger.info(
        "Transform completed | date=%s | records=%d | output=%s",
        day,
        len(df),
        output_path,
    )

    return output_path



def create_gold(day: str) -> Path:
    """
    Silver Parquet məlumatlarından sensor/gün üzrə
    Gold analitik göstəricilərini hesablayır.
    """
    silver_path = SILVER_DIR / day / "readings.parquet"

    if not silver_path.exists():
        raise FileNotFoundError(f"Silver faylı tapılmadı: {silver_path}")

    df = pd.read_parquet(silver_path)

    gold_df = (
        df.groupby(["sensor", "city"], as_index=False)
        .agg(
            avg_temp_c=("temp_c", "mean"),
            max_pm25=("pm25", "max"),
            hours_pm25_over_35=("pm25", lambda values: (values > 35).sum()),
        )
    )

    gold_df.insert(1, "day", day)

    gold_day_dir = BASE_DIR / "gold" / day
    gold_day_dir.mkdir(parents=True, exist_ok=True)

    output_path = gold_day_dir / "daily_sensor_metrics.parquet"
    gold_df.to_parquet(output_path, index=False, engine="pyarrow")

    logger.info(
        "Gold completed | date=%s | sensors=%d | output=%s",
        day,
        len(gold_df),
        output_path,
    )

    return output_path

if __name__ == "__main__":
    transform_day("2026-11-03")
    create_gold("2026-11-03")