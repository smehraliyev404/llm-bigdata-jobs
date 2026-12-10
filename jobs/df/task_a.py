import argparse
import csv
from datetime import datetime
from decimal import Decimal, InvalidOperation

from pyspark.sql import SparkSession
from pyspark.sql.functions import inline, udf


PICKUP_FORMAT = "%Y-%m-%d %H:%M:%S"
VALID_TRIP_SCHEMA = """array<struct<
    tpep_pickup_datetime:string,
    PULocationID:string,
    DOLocationID:string,
    trip_distance:string,
    total_amount:string,
    is_long_trip:boolean
>>"""


def parse_number(text):
    text = text.strip()
    if not text.isascii() or "_" in text:
        raise ValueError("Expected a number")
    number = Decimal(text)
    if not number.is_finite():
        raise ValueError("Expected a finite number")
    return number


def validate_trip(line):
    try:
        fields = next(csv.reader([line], strict=True))
    except csv.Error:
        return []

    # Count fields before Spark has a chance to pad or truncate the row.
    if len(fields) != 19:
        return []

    pickup_time = fields[1]
    distance_text = fields[4]
    pickup_id, dropoff_id = fields[7:9]
    total = fields[16]

    try:
        timestamp = datetime.strptime(pickup_time, PICKUP_FORMAT)
        if timestamp.isoformat(sep=" ") != pickup_time:
            return []
        parse_number(pickup_id)
        parse_number(dropoff_id)
        distance = parse_number(distance_text)
        parse_number(total)
    except (ValueError, InvalidOperation):
        return []

    return [(pickup_time, pickup_id, dropoff_id, distance_text, total, distance > 20)]


def main():
    parser = argparse.ArgumentParser(description="Keep NYC taxi trips longer than 20 miles.")
    parser.add_argument("input_folder")
    parser.add_argument("output_folder")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("Taxi Task A").getOrCreate()
    try:
        lines = spark.read.text(args.input_folder)
        validate = udf(validate_trip, VALID_TRIP_SCHEMA)
        # Each input line yields zero or one validated row.
        valid_trips = lines.select(inline(validate("value")))
        long_trips = valid_trips.filter("is_long_trip")
        output = long_trips.select(
            "tpep_pickup_datetime",
            "PULocationID",
            "DOLocationID",
            "trip_distance",
            "total_amount",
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
