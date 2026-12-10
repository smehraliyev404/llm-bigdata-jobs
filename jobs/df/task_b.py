import argparse
import csv
from datetime import datetime
from decimal import Context, Decimal, InvalidOperation, ROUND_HALF_UP

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


PICKUP_FORMAT = "%Y-%m-%d %H:%M:%S"
AMOUNT_PRECISION = 28
AMOUNT_SCALE = 18
AMOUNT_UNIT = Decimal(f"1e-{AMOUNT_SCALE}")
AMOUNT_CONTEXT = Context(prec=AMOUNT_PRECISION, rounding=ROUND_HALF_UP)
TRIP_SCHEMA = f"""array<struct<
    hour:int,
    fare:decimal({AMOUNT_PRECISION}, {AMOUNT_SCALE}),
    tip:decimal({AMOUNT_PRECISION}, {AMOUNT_SCALE})
>>"""


def parse_amount(text):
    text = text.strip()
    if not text.isascii() or "_" in text:
        raise ValueError("Expected a number")
    amount = Decimal(text)
    if not amount.is_finite():
        raise ValueError("Expected a finite number")
    # Match the Spark decimal type so an out-of-range amount can be dropped here.
    return amount.quantize(AMOUNT_UNIT, context=AMOUNT_CONTEXT)


def validate_trip(line):
    try:
        fields = next(csv.reader([line], strict=True))
    except csv.Error:
        return []

    if len(fields) != 19:
        return []

    try:
        pickup_text = fields[1]
        pickup_time = datetime.strptime(pickup_text, PICKUP_FORMAT)
        if pickup_time.isoformat(sep=" ") != pickup_text:
            return []
        fare = parse_amount(fields[10])
        tip = parse_amount(fields[13])
    except (ValueError, InvalidOperation):
        return []

    return [(pickup_time.hour, fare, tip)]


def main():
    parser = argparse.ArgumentParser(description="Summarize NYC taxi trips by pickup hour.")
    parser.add_argument("input_folder")
    parser.add_argument("output_folder")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("Taxi Task B").getOrCreate()
    try:
        lines = spark.read.text(args.input_folder)
        validate = F.udf(validate_trip, TRIP_SCHEMA)
        trips = lines.select(F.inline(validate("value")))

        hourly = trips.groupBy("hour").agg(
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
        # There are at most 24 rows, so write them in order in one part file.
        output.coalesce(1).orderBy("hour").write.csv(args.output_folder, header=False)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
