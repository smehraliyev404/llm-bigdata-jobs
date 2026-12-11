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


def parse_number(name):
    text = F.col(name)
    trimmed = f"regexp_replace({name}, r'(?U)^\\s+|\\s+$', '')"
    return F.when(text.rlike(NUMBER_PATTERN), F.coalesce(
        F.expr(f"try_cast({name} AS DOUBLE)"),
        F.expr(f"try_cast({trimmed} AS DOUBLE)"),
    ))


def main():
    parser = argparse.ArgumentParser(description="Keep NYC taxi trips longer than 20 miles.")
    parser.add_argument("input_folder")
    parser.add_argument("output_folder")
    args = parser.parse_args()

    # Check the full field count even when the job only uses a few columns.
    spark = (
        SparkSession.builder.appName("Taxi Task A")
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
        distance = parse_number("trip_distance")
        # A double can round a value just above 20 down to 20.
        above_20 = F.when(
            distance == 20,
            F.col("trip_distance").rlike(r"(?U)^\s*\+?0*\.?0*2[0.]*[1-9]"),
        ).otherwise(distance > 20)

        long_trips = trips.where(
            above_20
            & (F.length("tpep_pickup_datetime") == 19)
            & (F.year(pickup) > 0)
            & parse_number("PULocationID").isNotNull()
            & parse_number("DOLocationID").isNotNull()
            & parse_number("total_amount").isNotNull()
        )
        output = long_trips.select(
            "tpep_pickup_datetime", "PULocationID", "DOLocationID", "trip_distance", "total_amount"
        )
        output.write.csv(
            args.output_folder,
            header=False,
            ignoreLeadingWhiteSpace=False,
            ignoreTrailingWhiteSpace=False,
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
