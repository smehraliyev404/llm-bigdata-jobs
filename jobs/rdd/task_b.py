import sys
from pyspark import SparkContext
from decimal import Decimal, ROUND_HALF_UP, InvalidOperation
from datetime import datetime

sc = SparkContext(appName="TaskB")

# take input and output paths from command line arguments
input_path = sys.argv[1]
output_path = sys.argv[2]

# separate lines and keep only those with 19 columns
rdd = sc.textFile(input_path).map(lambda line: line.split(",")).filter(lambda x: len(x) == 19)


# validate required fields
def is_valid(x):
    try:
        datetime.strptime(x[1], "%Y-%m-%d %H:%M:%S")
        fare = Decimal(x[10])
        tip = Decimal(x[13])
        return fare.is_finite() and tip.is_finite()
    except (ValueError, InvalidOperation):
        return False


valid_rdd = rdd.filter(is_valid)

# extract hour, count, fare and tip
mapped_rdd = valid_rdd.map(lambda x: (
    datetime.strptime(x[1], "%Y-%m-%d %H:%M:%S").hour,
    (1, Decimal(x[10]), Decimal(x[13]))
))

# aggregate by hour
totals = mapped_rdd.reduceByKey(
    lambda a, b: (a[0] + b[0], a[1] + b[1], a[2] + b[2])
)

# calculate average fare and tip
averages = totals.mapValues(lambda x: (
    x[0],
    (x[1] / x[0]).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP),
    (x[2] / x[0]).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
))

sorted_rdd = averages.sortByKey()

# format output
fields = sorted_rdd.map(lambda x: (
    f"{x[0]},{x[1][0]},{x[1][1]},{x[1][2]}"
))

# save results
fields.saveAsTextFile(output_path)


sc.stop()