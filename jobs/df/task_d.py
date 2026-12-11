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


def parse_location_id(name):
    # Most records already have an integer string. Also accept forms such as 10.0.
    integer = F.expr(f"try_cast({name} AS INT)")
    trimmed = f"regexp_replace({name}, r'(?U)^\\s+|\\s+$', '')"
    decimal_id = F.expr(f"try_cast(try_cast({trimmed} AS DECIMAL(38, 28)) AS INT)")

    mantissa = F.regexp_extract(F.expr(trimmed), r"^[+-]?([0-9.]+)", 1)
    digits = F.translate(mantissa, ".", "")
    decimal_places = F.length(F.regexp_extract(mantissa, r"\.([0-9]*)$", 1))
    trailing_zeros = F.length(F.regexp_extract(digits, r"0*$", 0))
    exponent = F.coalesce(
        F.expr(f"try_cast(regexp_extract({trimmed}, '[eE]([+-]?[0-9]+)$', 1) AS BIGINT)"),
        F.lit(0),
    )
    # Check before the decimal cast can round a fractional ID to a whole one.
    is_whole = digits.rlike(r"^0+$") | (decimal_places - trailing_zeros <= exponent)
    return F.coalesce(integer, F.when(is_whole, decimal_id))


def main():
    parser = argparse.ArgumentParser(description="Find the ten busiest NYC taxi routes.")
    parser.add_argument("input_folder")
    parser.add_argument("output_folder")
    args = parser.parse_args()

    # Check the full field count even when the job only uses a few columns.
    spark = (
        SparkSession.builder.appName("Taxi Task D")
        .config("spark.sql.csv.parser.columnPruning.enabled", "false")
        .getOrCreate()
    )
    try:
        trips = spark.read.csv(
            args.input_folder, schema=TRIP_SCHEMA, header=False, mode="DROPMALFORMED", escape='"'
        )

        valid_trips = trips.select(
            parse_location_id("PULocationID").alias("PULocationID"),
            parse_location_id("DOLocationID").alias("DOLocationID"),
        ).where((F.col("PULocationID") > 0) & (F.col("DOLocationID") > 0))

        counts = valid_trips.groupBy("PULocationID", "DOLocationID").agg(
            F.count("*").alias("trips")
        )
        top_routes = counts.orderBy(
            F.desc("trips"), F.asc("PULocationID"), F.asc("DOLocationID")
        ).limit(10)

        output = top_routes.select("PULocationID", "DOLocationID", "trips")
        output.coalesce(1).write.csv(args.output_folder, header=False)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
