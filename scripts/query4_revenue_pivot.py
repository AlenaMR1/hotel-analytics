from pyspark.sql import functions as F
from common import PREPARED_PATH, get_spark, write_csv


def run():
    spark = get_spark("query4")
    df = spark.read.parquet(PREPARED_PATH).filter(F.col("is_not_canceled") == 1)

    q41 = (
        df.groupBy("year", "month")
          .agg(F.round(F.avg("total_revenue"), 2).alias("avg_revenue"))
          .orderBy("year", "month")
    )
    write_csv(q41, "q4_1_avg_revenue_by_year_month")

    q42 = (
        df.groupBy("year")
          .pivot("month", list(range(1, 13)))
          .agg(F.round(F.avg("total_revenue"), 2))
          .orderBy("year")
    )
    yearly_avg = df.groupBy("year").agg(F.round(F.avg("total_revenue"), 2).alias("year_avg"))
    q42 = q42.join(yearly_avg, on="year", how="left")
    write_csv(q42, "q4_2_revenue_pivot")
    spark.stop()


if __name__ == "__main__":
    run()
