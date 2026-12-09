import sys
from pyspark import SparkContext
from decimal import Decimal, ROUND_HALF_UP, InvalidOperation

sc = SparkContext(appName="TaskC")

# take input, output and lookup paths from command line arguments
input_path = sys.argv[1]
output_path = sys.argv[2]
lookup_path = sys.argv[3]

# read trips and zones datasets
trips_rdd = sc.textFile(input_path).map(lambda line: line.split(",")).filter(lambda x: len(x) == 19)

zones_rdd = sc.textFile(lookup_path).map(lambda line: line.split(",")).filter(lambda x: len(x) == 4)


# validate required fields from trips
def is_valid(x):
    try:
        int(x[7])
        total = Decimal(x[16])
        return total.is_finite()
    except (ValueError, InvalidOperation):
        return False


# validate required fields from zones
def is_valid_zone(x):
    try:
        int(x[0])
        return x[1] != ""
    except ValueError:
        return False


valid_rdd = trips_rdd.filter(is_valid)
valid_zones = zones_rdd.filter(is_valid_zone)

# create key-value pairs
trips = valid_rdd.map(lambda x: (int(x[7]), Decimal(x[16])))
zones = valid_zones.map(lambda x: (int(x[0]), x[1]))

# join trips with zones using location ID
joined_rdd = trips.join(zones)

# extract borough, count and total amount
mapped_rdd = joined_rdd.map(lambda x: (
    x[1][1],
    (1, x[1][0])
))

# aggregate by borough
totals = mapped_rdd.reduceByKey(
    lambda a, b: (a[0] + b[0], a[1] + b[1])
)

# sort by revenue
sorted_rdd = totals.sortBy(lambda x: x[1][1], ascending=False)

# round revenue
rounded_rdd = sorted_rdd.mapValues(lambda x: (
    x[0],
    x[1].quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
))

# format output
fields = rounded_rdd.map(lambda x: (
    f"{x[0]},{x[1][0]},{x[1][1]}"
))

fields.saveAsTextFile(output_path)


sc.stop()
