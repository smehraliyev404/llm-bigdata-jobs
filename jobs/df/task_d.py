import argparse
import csv
from decimal import Decimal, InvalidOperation

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


ROUTE_SCHEMA = "array<struct<PULocationID:int, DOLocationID:int>>"


def parse_location_id(text):
    text = text.strip()
    if not text.isascii() or "_" in text:
        raise ValueError("Expected a zone ID")
    number = Decimal(text)
    if not number.is_finite() or not 1 <= number <= 2_147_483_647:
        raise ValueError("Expected a positive Spark integer")
    location_id = int(number)
    if number != location_id:
        raise ValueError("Expected a whole number")
    return location_id


def validate_trip(line):
    try:
        fields = next(csv.reader([line], strict=True))
        if len(fields) != 19:
            return []
        pickup_id = parse_location_id(fields[7])
        dropoff_id = parse_location_id(fields[8])
    except (csv.Error, ValueError, InvalidOperation):
        return []

    return [(pickup_id, dropoff_id)]


def main():
    parser = argparse.ArgumentParser(description="Find the ten busiest NYC taxi routes.")
    parser.add_argument("input_folder")
    parser.add_argument("output_folder")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("Taxi Task D").getOrCreate()
    try:
        lines = spark.read.text(args.input_folder)
        validate = F.udf(validate_trip, ROUTE_SCHEMA)
        trips = lines.select(F.inline(validate("value")))

        route_counts = trips.groupBy("PULocationID", "DOLocationID").agg(
            F.count("*").alias("trips")
        )
        top_routes = route_counts.orderBy(
            F.desc("trips"), F.asc("PULocationID"), F.asc("DOLocationID")
        ).limit(10)

        output = top_routes.select("PULocationID", "DOLocationID", "trips")
        output.coalesce(1).write.csv(args.output_folder, header=False)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
