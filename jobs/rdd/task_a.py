import sys
from pyspark import SparkContext
from datetime import datetime
import math

sc = SparkContext(appName="TaskA")

# take input and output paths from command line arguments
input_path = sys.argv[1]
output_path = sys.argv[2]

#seperate lines and keep only those with 19 columns
rdd = sc.textFile(input_path).map(lambda line: line.split(",")).filter(lambda x: len(x) == 19)

def is_valid(x):
    try:
        datetime.strptime(x[1], "%Y-%m-%d %H:%M:%S")
        int(x[7])
        int(x[8])
        distance = float(x[4])
        total = float(x[16])
        return math.isfinite(distance) and math.isfinite(total)
    except ValueError:
        return False



valid_rdd = rdd.filter(is_valid)

filtered_rdd = valid_rdd.filter(lambda x: float(x[4]) > 20)

selected = filtered_rdd.map(lambda x: [x[1], x[7], x[8], x[4], x[16]])
fields = selected.map(lambda x: ",".join(x))


fields.saveAsTextFile(output_path)

sc.stop()

