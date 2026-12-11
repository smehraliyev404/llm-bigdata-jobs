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
ZONE_SCHEMA = "LocationID int, Borough string, Zone string, service_zone string"

NUMBER_PATTERN = r"(?U)^\s*[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?\s*$"


def parse_amount(name):
    text = F.col(name)
    trimmed = f"regexp_replace({name}, r'(?U)^\\s+|\\s+$', '')"
    return F.when(text.rlike(NUMBER_PATTERN), F.coalesce(
        F.expr(f"try_cast({name} AS DECIMAL(28, 18))"),
        F.expr(f"try_cast({trimmed} AS DECIMAL(28, 18))"),
    ))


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
    parser = argparse.ArgumentParser(description="Summarize NYC taxi revenue by pickup borough.")
    parser.add_argument("input_folder")
    parser.add_argument("zones_path")
    parser.add_argument("output_folder")
    args = parser.parse_args()

    # Check the full field count even when the job only uses a few columns.
    spark = (
        SparkSession.builder.appName("Taxi Task C")
        .config("spark.sql.csv.parser.columnPruning.enabled", "false")
        .getOrCreate()
    )
    try:
        trips = spark.read.csv(
            args.input_folder, schema=TRIP_SCHEMA, header=False, mode="DROPMALFORMED", escape='"'
        )

        valid_trips = trips.select(
            parse_location_id("PULocationID").alias("PULocationID"),
            parse_amount("total_amount").alias("total_amount"),
        ).where("PULocationID IS NOT NULL AND total_amount IS NOT NULL")

        zones = spark.read.csv(args.zones_path, schema=ZONE_SCHEMA, header=False)
        zones = zones.select("LocationID", F.col("Borough").alias("borough"))
        matched = valid_trips.join(
            F.broadcast(zones), valid_trips.PULocationID == zones.LocationID, "inner"
        )
        totals = matched.groupBy("borough").agg(
            F.count("*").alias("trips"),
            F.sum("total_amount").alias("revenue"),
        )
        ordered = totals.coalesce(1).orderBy(F.desc("revenue"), "borough")
        output = ordered.select(
            "borough",
            "trips",
            F.regexp_replace(F.round("revenue", 2).cast("string"), r"\.00$", "").alias("revenue"),
        )
        output.write.csv(args.output_folder, header=False)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
