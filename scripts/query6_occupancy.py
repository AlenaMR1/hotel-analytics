from pyspark.sql import functions as F
from common import PREPARED_PATH, get_spark, write_csv


HOTEL_CAPACITY = 300


def run():
    spark = get_spark("query6")
    df = spark.read.parquet(PREPARED_PATH).filter(F.col("is_not_canceled") == 1)

    bounds = df.agg(F.min("checkin_date").alias("min_date"), F.max("checkout_date").alias("max_date")).collect()[0]
    write_csv(spark.createDataFrame([bounds]), "q6_1_date_bounds")

    calendar = spark.sql("""
        SELECT explode(sequence(to_date('2022-01-01'), to_date('2026-12-12'), interval 1 day)) AS dt
    """)

    guests_per_stay = df.select(
        F.col("checkin_date"),
        F.col("checkout_date"),
        F.col("total_guests"),
    )
    exploded = guests_per_stay.select(
        F.explode(F.sequence(F.col("checkin_date"), F.date_sub(F.col("checkout_date"), 1))).alias("dt"),
        F.col("total_guests"),
    )
    daily = exploded.groupBy("dt").agg(F.sum("total_guests").alias("guests"))

    full = (
        calendar.join(daily, on="dt", how="left")
                .fillna({"guests": 0})
                .withColumn("load_pct", F.round(F.col("guests") / F.lit(HOTEL_CAPACITY) * 100, 2))
                .orderBy("dt")
    )
    write_csv(full, "q6_3_4_daily_occupancy")

    agg = full.agg(
        F.avg("guests").alias("avg_guests"),
        F.avg("load_pct").alias("avg_load_pct"),
        F.max("guests").alias("max_guests"),
        F.min("guests").alias("min_guests"),
        F.sum(F.when(F.col("guests") == 0, 1).otherwise(0)).alias("empty_days"),
    )
    write_csv(agg, "q6_5_aggregates")

    top5_max = full.orderBy(F.desc("guests")).limit(5)
    non_empty = full.filter(F.col("guests") > 0)
    top5_min = non_empty.orderBy("guests").limit(5)
    write_csv(top5_max.union(top5_min), "q6_6_top5_max_min")
    spark.stop()


if __name__ == "__main__":
    run()
