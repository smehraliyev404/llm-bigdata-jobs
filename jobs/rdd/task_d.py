import sys
from pyspark import SparkContext

sc = SparkContext(appName="TaskD")

# take input and output paths from command line arguments
input_path = sys.argv[1]
output_path = sys.argv[2]

# separate lines and keep only those with 19 columns
rdd = sc.textFile(input_path).map(lambda line: line.split(",")).filter(lambda x: len(x) == 19)


# validate required fields
def is_valid(x):
    try:
        int(x[7])
        int(x[8])
        return True
    except ValueError:
        return False


valid_rdd = rdd.filter(is_valid)

# extract pickup and dropoff locations
mapped_rdd = valid_rdd.map(lambda x: (
    (int(x[7]), int(x[8])),
    1
))

# count trips for each route
totals = mapped_rdd.reduceByKey(lambda a, b: a + b)

# get top 10 routes
top_routes = totals.takeOrdered(
    10, key=lambda x: (-x[1], x[0][0], x[0][1])
)

# format output
fields = sc.parallelize(top_routes, 1).map(lambda x: (
    f"{x[0][0]},{x[0][1]},{x[1]}"
))

fields.saveAsTextFile(output_path)

sc.stop()