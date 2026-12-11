import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


TRIP_SCHEMA = """
    VendorID string, tpep_pickup_datetime string, tpep_dropoff_datetime string,
    passenger_count string, trip_distance string, RatecodeID string,
    store_and_fwd_flag string, PULocationID string, DOLocationID string,
    payment_type string, fare_amount string, extra string, mta_tax string,
    tip_amount string, tolls_amount string, improvement_surcharge string,
    total_amount string, congestion_surcharge string, airport_fee string
"""

NUMBER_PATTERN = r"(?U)^\s*[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?\s*$"


def parse_amount(name):
    text = F.col(name)
    trimmed = f"regexp_replace({name}, r'(?U)^\\s+|\\s+$', '')"
    return F.when(text.rlike(NUMBER_PATTERN), F.coalesce(
        F.expr(f"try_cast({name} AS DECIMAL(28, 18))"),
        F.expr(f"try_cast({trimmed} AS DECIMAL(28, 18))"),
    ))


def main():
    parser = argparse.ArgumentParser(description="Summarize NYC taxi trips by pickup hour.")
    parser.add_argument("input_folder")
    parser.add_argument("output_folder")
    args = parser.parse_args()

    # Check the full field count even when the job only uses a few columns.
    spark = (
        SparkSession.builder.appName("Taxi Task B")
        .config("spark.sql.csv.parser.columnPruning.enabled", "false")
        .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
        .config("spark.sql.timestampType", "TIMESTAMP_NTZ")
        .getOrCreate()
    )
    try:
        trips = spark.read.csv(
            args.input_folder, schema=TRIP_SCHEMA, header=False, mode="DROPMALFORMED", escape='"'
        )

        pickup = F.try_to_timestamp("tpep_pickup_datetime", F.lit("yyyy-MM-dd HH:mm:ss"))
        values = trips.where(F.length("tpep_pickup_datetime") == 19).select(
            pickup.alias("pickup"),
            parse_amount("fare_amount").alias("fare"),
            parse_amount("tip_amount").alias("tip"),
        )
        valid_trips = values.where(
            (F.year("pickup") > 0) & F.col("fare").isNotNull() & F.col("tip").isNotNull()
        )

        hourly = valid_trips.groupBy(F.hour("pickup").alias("hour")).agg(
            F.count("*").alias("trips"),
            F.round(F.avg("fare"), 2).alias("avg_fare"),
            F.round(F.avg("tip"), 2).alias("avg_tip"),
        )
        output = hourly.select(
            "hour",
            "trips",
            F.regexp_replace(F.col("avg_fare").cast("string"), r"\.00$", "").alias("avg_fare"),
            F.regexp_replace(F.col("avg_tip").cast("string"), r"\.00$", "").alias("avg_tip"),
        )
        output.coalesce(1).orderBy("hour").write.csv(args.output_folder, header=False)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
