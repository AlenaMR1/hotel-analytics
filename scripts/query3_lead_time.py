from pyspark.sql import functions as F
from common import PREPARED_PATH, get_spark, write_csv


def run():
    spark = get_spark("query3")
    df = spark.read.parquet(PREPARED_PATH).filter(F.col("is_not_canceled") == 1)

    q31 = (
        df.groupBy("year", "month")
          .agg(F.avg("lead_time").alias("avg_lead_time"))
          .orderBy("year", "month")
    )
    write_csv(q31, "q3_1_lead_time_by_year_month")

    q32 = (
        df.groupBy("market_segment")
          .agg(
              F.avg("lead_time").alias("avg_lead_time"),
              F.min("lead_time").alias("min_lead_time"),
              F.max("lead_time").alias("max_lead_time"),
              F.expr("percentile_approx(lead_time, 0.5)").alias("median_lead_time"),
          )
          .orderBy(F.desc("avg_lead_time"))
    )
    write_csv(q32, "q3_2_lead_time_by_segment")
    spark.stop()


if __name__ == "__main__":
    run()
