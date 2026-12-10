import re
import sys
from datetime import datetime

from pyspark import SparkConf, SparkContext

INT_RE = re.compile(r"^[+-]?[0-9]+$")
DBL_RE = re.compile(r"^[+-]?([0-9]+(\.[0-9]*)?|\.[0-9]+)([eE][+-]?[0-9]+)?$")
TS_RE = re.compile(r"^[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}$")


def valid_ts(s):
    if not TS_RE.match(s):
        return False
    try:
        datetime.strptime(s, "%Y-%m-%d %H:%M:%S")
        return True
    except ValueError:
        return False


def valid_dbl(s):
    if not DBL_RE.match(s):
        return False
    try:
        v = float(s)
    except ValueError:
        return False
    return v == v and v not in (float("inf"), float("-inf"))


def parse(line):
    f = line.split(",")
    if len(f) != 19:
        return []
    pickup, pu, do, dist, total = f[1], f[7], f[8], f[4], f[16]
    if not (valid_ts(pickup) and INT_RE.match(pu) and INT_RE.match(do)
            and valid_dbl(dist) and valid_dbl(total)):
        return []
    if float(dist) > 20:
        return [",".join((pickup, pu, do, dist, total))]
    return []


def main():
    if len(sys.argv) != 3:
        print("usage: task_a.py <input> <output>", file=sys.stderr)
        sys.exit(1)
    in_path, out_path = sys.argv[1], sys.argv[2]
    sc = SparkContext(conf=SparkConf().setAppName("task_a_long_trips"))
    try:
        sc.textFile(in_path).flatMap(parse).saveAsTextFile(out_path)
    finally:
        sc.stop()


if __name__ == "__main__":
    main()