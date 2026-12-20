from pyspark.sql import functions as F, Window
from common import PREPARED_PATH, get_spark, write_csv


def run():
    spark = get_spark("query1")
    df = spark.read.parquet(PREPARED_PATH).filter(F.col("is_not_canceled") == 1)

    q11 = (
        df.groupBy("year", "month")
          .agg(F.avg("total_nights").alias("avg_nights"))
          .orderBy("year", "month")
    )
    write_csv(q11, "q1_1_avg_nights_by_year_month")

    w = Window.partitionBy("year").orderBy("month").rowsBetween(-2, 0)
    q12 = q11.withColumn("moving_avg_3m", F.avg("avg_nights").over(w)).orderBy("year", "month")
    write_csv(q12, "q1_2_moving_avg_3m")

    overall = (
        df.groupBy("month").agg(F.avg("total_nights").alias("avg_nights"))
          .orderBy("avg_nights")
    )
    min_month = overall.limit(1)
    max_month = overall.orderBy(F.desc("avg_nights")).limit(1)
    write_csv(min_month.union(max_month), "q1_3_min_max_months")

    q14 = (
        df.groupBy("room_type")
          .agg(F.avg("total_nights").alias("avg_nights"))
          .orderBy(F.desc("avg_nights"))
    )
    write_csv(q14, "q1_4_avg_nights_by_room_type")
    spark.stop()


if __name__ == "__main__":
    run()
