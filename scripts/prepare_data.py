import os
from pyspark.sql import functions as F
from common import DATA_DIR, PREPARED_PATH, get_spark, write_csv


def run():
    spark = get_spark("prepare_data")

    bookings = spark.read.csv(os.path.join(DATA_DIR, "bookings.csv"), header=True, inferSchema=True)
    clients = spark.read.csv(os.path.join(DATA_DIR, "clients.csv"), header=True, inferSchema=True)
    meal_plans = spark.read.csv(os.path.join(DATA_DIR, "meal_plans.csv"), header=True, inferSchema=True)
    room_types = spark.read.csv(os.path.join(DATA_DIR, "room_types.csv"), header=True, inferSchema=True)

    df = (
        bookings
        .join(clients, on="client_ID", how="left")
        .join(meal_plans, on="meal_plan_id", how="left")
        .join(room_types, on="room_type_id", how="left")
    )

    df = (
        df
        .withColumn("total_nights", F.col("weekend_nights") + F.col("week_nights"))
        .withColumn("booking_date", F.make_date(F.col("year"), F.col("month"), F.col("date")))
        .withColumn("checkin_date", F.date_add(F.col("booking_date"), F.col("lead_time")))
        .withColumn("checkout_date", F.date_add(F.col("checkin_date"), F.col("total_nights")))
        .withColumn("total_guests", F.col("n_adults") + F.col("n_children"))
        .withColumn(
            "meal_cost_per_night",
            F.col("n_adults") * F.col("price_per_adult") + F.col("n_children") * F.col("price_per_child"),
        )
        .withColumn(
            "total_revenue",
            F.col("avg_room_price") * F.col("total_nights")
            + F.col("meal_cost_per_night") * F.col("total_nights")
            + F.col("car_parking_space") * F.col("total_nights"),
        )
        .withColumn("is_canceled", F.when(F.col("status") == "Canceled", 1).otherwise(0))
        .withColumn("is_not_canceled", F.when(F.col("status") == "Not_Canceled", 1).otherwise(0))
        .withColumn("year_month", F.date_format(F.col("booking_date"), "yyyy-MM"))
    )

    df.write.mode("overwrite").parquet(PREPARED_PATH)
    write_csv(df, "prepared_bookings")
    spark.stop()


if __name__ == "__main__":
    run()
