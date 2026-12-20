from pyspark.sql import functions as F
from common import PREPARED_PATH, get_spark, write_csv


def run():
    spark = get_spark("query2")
    df = spark.read.parquet(PREPARED_PATH).filter(F.col("year") == 2025)

    q2 = (
        df.groupBy("month")
          .agg(
              F.count("*").alias("total_bookings"),
              F.sum("is_canceled").alias("canceled"),
          )
          .withColumn("cancel_rate", F.round(F.col("canceled") / F.col("total_bookings") * 100, 2))
          .orderBy(F.desc("cancel_rate"))
          .limit(3)
    )
    write_csv(q2, "q2_top3_cancel_months_2025")
    spark.stop()


if __name__ == "__main__":
    run()
