import re
import sys
from operator import add

from pyspark import SparkConf, SparkContext

INT_RE = re.compile(r"^[+-]?[0-9]+$")


def parse(line):
    """Return ((pu, do), 1) for a valid row, otherwise None."""
    parts = line.rstrip("\r\n").split(",")
    if len(parts) != 19:
        return None
    pu = parts[7]
    do = parts[8]
    if not INT_RE.match(pu) or not INT_RE.match(do):
        return None
    return ((int(pu), int(do)), 1)


def main():
    if len(sys.argv) != 3:
        sys.stderr.write("usage: task_d.py <input> <output>\n")
        sys.exit(1)

    input_path = sys.argv[1]
    output_path = sys.argv[2]

    conf = SparkConf().setAppName("task_d_busiest_routes_rdd")
    sc = SparkContext(conf=conf)

    counts = (
        sc.textFile(input_path)
        .map(parse)
        .filter(lambda x: x is not None)
        .reduceByKey(add)
    )

    # trips desc, then PULocationID asc, then DOLocationID asc (numeric)
    top10 = counts.takeOrdered(10, key=lambda kv: (-kv[1], kv[0][0], kv[0][1]))

    lines = ["%d,%d,%d" % (k[0], k[1], n) for k, n in top10]
    sc.parallelize(lines, 1).saveAsTextFile(output_path)

    sc.stop()


if __name__ == "__main__":
    main()