import sys

if "/opt/airflow" not in sys.path:
    sys.path.insert(0, "/opt/airflow")

from datetime import timedelta
import pendulum
from airflow.sdk import dag, task, get_current_context
from src.extract import extract_day
from src.transform import transform_day, create_gold
from src.load import load_day

@dag(
    dag_id="week4_2026201119",
    description="Data Engineering Week 4 ETL Pipeline",
    schedule="@daily",
    start_date=pendulum.datetime(2026, 11, 1, tz="UTC"),
    end_date=pendulum.datetime(2026, 11, 7, tz="UTC"),
    catchup=True,
    max_active_runs=1,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=1),
    },
    tags=["data-engineering", "week4", "etl"],
)
def week4_pipeline():

    @task
    def extract_task():
        day = get_current_context()["ds"]
        result = extract_day(day)
        print(f"Extract completed: {result}")

    @task
    def transform_task():
        day = get_current_context()["ds"]

        silver_path = transform_day(day)
        gold_path = create_gold(day)

        print(f"Silver created: {silver_path}")
        print(f"Gold created: {gold_path}")

    @task
    def load_task():
        day = get_current_context()["ds"]
        load_day(day)

        print(f"Load completed for {day}")

    extract = extract_task()
    transform = transform_task()
    load = load_task()

    extract >> transform >> load


week4_pipeline()
