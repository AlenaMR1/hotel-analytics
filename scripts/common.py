import os
import shutil
from pyspark.sql import SparkSession

DATA_DIR = os.environ.get("HOTEL_DATA_DIR", "/opt/airflow/data")
OUTPUT_DIR = os.environ.get("HOTEL_OUTPUT_DIR", "/opt/airflow/output")
PREPARED_PATH = os.path.join(OUTPUT_DIR, "prepared_bookings")


def get_spark(app_name: str = "hotel_analytics") -> SparkSession:
    return (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


def write_csv(df, name: str):
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    tmp = os.path.join(OUTPUT_DIR, f"_tmp_{name}")
    df.coalesce(1).write.mode("overwrite").option("header", True).csv(tmp)
    for f in os.listdir(tmp):
        if f.startswith("part-"):
            os.replace(os.path.join(tmp, f), os.path.join(OUTPUT_DIR, f"{name}.csv"))
    shutil.rmtree(tmp, ignore_errors=True)
