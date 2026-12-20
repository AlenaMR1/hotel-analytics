from pyspark.sql import functions as F
from common import PREPARED_PATH, get_spark, write_csv


def run():
    spark = get_spark("query5")
    df = spark.read.parquet(PREPARED_PATH)
    repeated = df.filter(F.col("repeated_guest") == 1)

    q51 = repeated.agg(
        F.count("*").alias("total_bookings"),
        F.round(F.sum("total_revenue"), 2).alias("total_revenue"),
    )
    write_csv(q51, "q5_1_repeated_totals")

    total_rev = df.agg(F.sum("total_revenue")).collect()[0][0] or 0
    top5 = repeated.orderBy(F.desc("total_revenue")).limit(5)
    top5_with_share = top5.withColumn(
        "share_in_total_revenue",
        F.round(F.col("total_revenue") / F.lit(total_rev) * 100, 4),
    )
    write_csv(top5_with_share, "q5_2_top5_repeated_bookings")

    stats = repeated.agg(
        F.avg("total_revenue").alias("avg_revenue"),
        F.expr("percentile_approx(total_revenue, 0.5)").alias("median_revenue"),
    ).collect()[0]
    comparison = top5_with_share.agg(
        F.avg("total_revenue").alias("top5_avg"),
    ).withColumn("overall_avg", F.lit(stats["avg_revenue"])) \
     .withColumn("overall_median", F.lit(stats["median_revenue"]))
    write_csv(comparison, "q5_3_top5_vs_stats")
    spark.stop()


if __name__ == "__main__":
    run()
