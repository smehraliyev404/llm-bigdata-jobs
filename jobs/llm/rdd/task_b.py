import math
import sys
from datetime import datetime
from decimal import Decimal, ROUND_HALF_UP

from pyspark import SparkConf, SparkContext


def parse_num(s):
    if s == "" or "_" in s:
        return None
    try:
        v = float(s)
    except ValueError:
        return None
    if not math.isfinite(v):
        return None
    return v


def parse_hour(ts):
    # Expects "yyyy-MM-dd HH:mm:ss"; returns hour or None if invalid.
    if len(ts) != 19:
        return None
    if ts[4] != "-" or ts[7] != "-" or ts[10] != " " or ts[13] != ":" or ts[16] != ":":
        return None
    digits = ts[0:4] + ts[5:7] + ts[8:10] + ts[11:13] + ts[14:16] + ts[17:19]
    if not (digits.isascii() and digits.isdigit()):
        return None
    try:
        dt = datetime(int(ts[0:4]), int(ts[5:7]), int(ts[8:10]),
                      int(ts[11:13]), int(ts[14:16]), int(ts[17:19]))
    except ValueError:
        return None
    return dt.hour


def partition_agg(lines):
    acc = {}  # hour -> [count, fare_sum, tip_sum]
    for line in lines:
        f = line.split(",")
        if len(f) != 19:
            continue
        hour = parse_hour(f[1])
        if hour is None:
            continue
        fare = parse_num(f[10])
        if fare is None:
            continue
        tip = parse_num(f[13])
        if tip is None:
            continue
        a = acc.get(hour)
        if a is None:
            acc[hour] = [1, fare, tip]
        else:
            a[0] += 1
            a[1] += fare
            a[2] += tip
    return iter(acc.items())


def merge(a, b):
    return (a[0] + b[0], a[1] + b[1], a[2] + b[2])


def r2(x):
    d = Decimal(repr(x)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    if d == 0:
        d = abs(d)
    return format(d, "f")


def to_line(kv):
    hour, (n, fare_sum, tip_sum) = kv
    return "%d,%d,%s,%s" % (hour, n, r2(fare_sum / n), r2(tip_sum / n))


def main():
    in_path, out_path = sys.argv[1], sys.argv[2]
    sc = SparkContext(conf=SparkConf().setAppName("task_b_rdd"))

    agg = (sc.textFile(in_path)
             .mapPartitions(partition_agg)
             .reduceByKey(merge, 1)
             .collect())

    agg.sort(key=lambda kv: kv[0])
    lines = [to_line(kv) for kv in agg]

    sc.parallelize(lines, 1).saveAsTextFile(out_path)
    sc.stop()


if __name__ == "__main__":
    main()