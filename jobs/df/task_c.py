import argparse
import csv
from decimal import Context, Decimal, InvalidOperation, ROUND_HALF_UP

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


AMOUNT_PRECISION = 28
AMOUNT_SCALE = 18
AMOUNT_UNIT = Decimal(f"1e-{AMOUNT_SCALE}")
AMOUNT_CONTEXT = Context(prec=AMOUNT_PRECISION, rounding=ROUND_HALF_UP)
TRIP_SCHEMA = f"""array<struct<
    PULocationID:int,
    total_amount:decimal({AMOUNT_PRECISION}, {AMOUNT_SCALE})
>>"""
ZONE_SCHEMA = "LocationID int, Borough string, Zone string, service_zone string"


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

    if len(fields) != 19:
        return []

    try:
        pickup_id = parse_number(fields[7])
        if not -2_147_483_648 <= pickup_id <= 2_147_483_647:
            return []
        location_id = int(pickup_id)
        if pickup_id != location_id:
            return []
        amount = parse_number(fields[16]).quantize(AMOUNT_UNIT, context=AMOUNT_CONTEXT)
    except (ValueError, InvalidOperation):
        return []

    return [(location_id, amount)]


def main():
    parser = argparse.ArgumentParser(description="Summarize NYC taxi revenue by pickup borough.")
    parser.add_argument("input_folder")
    parser.add_argument("zones_path")
    parser.add_argument("output_folder")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("Taxi Task C").getOrCreate()
    try:
        lines = spark.read.text(args.input_folder)
        validate = F.udf(validate_trip, TRIP_SCHEMA)
        trips = lines.select(F.inline(validate("value")))

        zones = spark.read.csv(args.zones_path, schema=ZONE_SCHEMA, header=False)
        zones = zones.select("LocationID", F.col("Borough").alias("borough"))
        matched = trips.join(F.broadcast(zones), trips.PULocationID == zones.LocationID, "inner")

        totals = matched.groupBy("borough").agg(
            F.count("*").alias("trips"),
            F.sum("total_amount").alias("revenue"),
        )
        # The borough totals are small enough for one sorted part file.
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
