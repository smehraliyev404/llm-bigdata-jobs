import re
import sys
from decimal import Decimal, ROUND_HALF_UP

from pyspark import SparkConf, SparkContext

INT_RE = re.compile(r"^[+-]?\d+$")
NUM_RE = re.compile(r"^[+-]?(\d+(\.\d*)?|\.\d+)([eE][+-]?\d+)?$")


def parse_trip(line):
    """Return [(PULocationID, (1, Decimal(total_amount)))] or [] for a bad row."""
    parts = line.rstrip("\r\n").split(",")
    if len(parts) != 19:
        return []
    pu = parts[7].strip()
    total = parts[16].strip()
    if not INT_RE.match(pu) or not NUM_RE.match(total):
        return []
    return [(int(pu), (1, Decimal(total)))]


def parse_zone(line):
    """Return [(LocationID, Borough)] or [] for a bad lookup row."""
    parts = line.rstrip("\r\n").split(",")
    if len(parts) < 2:
        return []
    loc = parts[0].strip()
    if not INT_RE.match(loc):
        return []
    return [(int(loc), parts[1])]


def merge(a, b):
    return (a[0] + b[0], a[1] + b[1])


def fmt(rec):
    borough, trips, rev = rec
    return "%s,%d,%s" % (borough, trips, format(rev, "f"))


def main():
    in_path, out_path, lookup_path = sys.argv[1], sys.argv[2], sys.argv[3]

    conf = SparkConf().setAppName("task_c_rdd_borough_revenue")
    sc = SparkContext(conf=conf)

    trips = sc.textFile(in_path).flatMap(parse_trip)
    per_zone = trips.reduceByKey(merge)  # (PULocationID, (count, revenue))

    zones = sc.textFile(lookup_path).flatMap(parse_zone)  # (LocationID, Borough)

    joined = per_zone.join(zones)  # inner join: (loc, ((count, rev), borough))
    per_borough = (
        joined.map(lambda kv: (kv[1][1], kv[1][0]))
        .reduceByKey(merge)
    )

    cents = Decimal("0.01")

    def finalize(kv):
        borough, (n, rev) = kv
        rev = rev.quantize(cents, rounding=ROUND_HALF_UP)
        if rev == 0:
            rev = Decimal("0.00")
        return (borough, n, rev)

    result = (
        per_borough.map(finalize)
        .sortBy(lambda r: (-r[2], r[0]), ascending=True, numPartitions=1)
        .map(fmt)
    )

    result.saveAsTextFile(out_path)
    sc.stop()


if __name__ == "__main__":
    main()