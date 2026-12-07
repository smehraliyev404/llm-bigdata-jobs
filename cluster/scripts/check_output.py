#!/usr/bin/env python3
"""
Compare one job's output with the reference output. Python 3 standard library only,
so it runs inside the client container (no pandas there).

  python3 check_output.py EXPECTED ACTUAL [options]

EXPECTED / ACTUAL: a file, or a folder of part-* files (MapReduce part-r-*, Spark part-*.csv).
Files starting with _ or . (e.g. _SUCCESS) are ignored.

How lines are read:
  - a TAB (MapReduce key<TAB>value) is treated like a comma, then the line is split on commas
  - spaces around fields and "quotes" are removed; empty lines are skipped
  - a field that parses as a number is compared as a number:  |a - b| <= --tol  (default 0.01,
    so 2-decimal values that Java and Python rounded differently still match)
  - everything else must match exactly (use --ignore-case for text)

Row order:
  default    rows are sorted before comparing (filter / aggregation / join: order is not the result)
  --ordered  rows are compared in the order they appear (top-N: the order IS the result).
             Part files are read in name order, so a multi-reducer MapReduce output is
             only "ordered" if the job produces a global order.

Exit code 0 = PASS, 1 = FAIL, 2 = usage / file error.
--log FILE appends one CSV row (time, label, result, rows, mismatches, reason) for the RQ3 table.
"""
import argparse
import csv
import datetime as dt
import math
import os
import sys


def files_of(path):
    if os.path.isdir(path):
        names = sorted(n for n in os.listdir(path) if not n.startswith(("_", ".")))
        return [os.path.join(path, n) for n in names if os.path.isfile(os.path.join(path, n))]
    if os.path.isfile(path):
        return [path]
    sys.exit(f"ERROR: {path} does not exist")


def to_num(s):
    try:
        x = float(s)
    except ValueError:
        return None
    return x if math.isfinite(x) else None


def read_rows(path, skip_header, ignore_case):
    rows = []
    for fn in files_of(path):
        with open(fn, encoding="utf-8", errors="replace") as f:
            first = True
            for line in f:
                line = line.rstrip("\r\n")
                if not line.strip():
                    continue
                if first and skip_header:
                    first = False
                    continue
                first = False
                fields = [v.strip().strip('"').strip() for v in line.replace("\t", ",").split(",")]
                if ignore_case:
                    fields = [v.lower() for v in fields]
                rows.append(fields)
    return rows


def sort_key(row):
    # numbers rounded to 2 decimals so tiny rounding differences do not change the order
    return tuple((0, round(n, 2), "") if (n := to_num(v)) is not None else (1, 0.0, v) for v in row)


def same_field(a, b, tol):
    na, nb = to_num(a), to_num(b)
    if na is not None and nb is not None:
        return abs(na - nb) <= tol + 1e-9
    return a == b


def compare(exp, act, tol, show):
    problems = []
    if len(exp) != len(act):
        problems.append(f"row count differs: expected {len(exp)}, got {len(act)}")
    widths_e = {len(r) for r in exp}
    widths_a = {len(r) for r in act}
    if widths_e != widths_a:
        problems.append(f"column count differs: expected {sorted(widths_e)}, got {sorted(widths_a)}")
    bad = 0
    for i, (e, a) in enumerate(zip(exp, act)):
        if len(e) != len(a) or not all(same_field(x, y, tol) for x, y in zip(e, a)):
            bad += 1
            if bad <= show:
                problems.append(f"row {i + 1}: expected {','.join(e)}  |  got {','.join(a)}")
    if bad > show:
        problems.append(f"... {bad - show} more different row(s)")
    return bad, problems


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("expected")
    ap.add_argument("actual")
    ap.add_argument("--ordered", action="store_true", help="compare in file order (top-N)")
    ap.add_argument("--tol", type=float, default=0.01, help="numeric tolerance (default 0.01)")
    ap.add_argument("--expected-header", action="store_true", help="first line of EXPECTED is a header")
    ap.add_argument("--actual-header", action="store_true", help="first line of each ACTUAL file is a header")
    ap.add_argument("--ignore-case", action="store_true")
    ap.add_argument("--show", type=int, default=10, help="how many different rows to print")
    ap.add_argument("--label", default="", help="name for the log, e.g. a_df_llm_gen1_try0")
    ap.add_argument("--log", help="append the result as one CSV row to this file")
    args = ap.parse_args()

    exp = read_rows(args.expected, args.expected_header, args.ignore_case)
    act = read_rows(args.actual, args.actual_header, args.ignore_case)
    if not exp:
        sys.exit("ERROR: expected output is empty")
    if not args.ordered:
        exp.sort(key=sort_key)
        act.sort(key=sort_key)

    if not args.ordered and len(exp) != len(act):
        # positional diff is useless when rows are missing: list missing / extra rows instead
        from collections import Counter
        ce = Counter(sort_key(r) for r in exp)
        ca = Counter(sort_key(r) for r in act)
        fmt = lambda k: ",".join(f"{n:g}" if t == 0 else s for t, n, s in k)  # noqa: E731
        missing, extra = list((ce - ca).elements()), list((ca - ce).elements())
        problems = [f"row count differs: expected {len(exp)}, got {len(act)} "
                    f"({len(missing)} missing, {len(extra)} extra, numbers compared at 2 decimals)"]
        problems += [f"missing: {fmt(k)}" for k in missing[:args.show]]
        problems += [f"extra:   {fmt(k)}" for k in extra[:args.show]]
        bad = max(len(missing), len(extra))
    else:
        bad, problems = compare(exp, act, args.tol, args.show)
    ok = not problems
    print(f"{'PASS' if ok else 'FAIL'}  {args.label or args.actual}  "
          f"({len(act)} rows, expected {len(exp)}, {'ordered' if args.ordered else 'sorted'}, tol {args.tol})")
    for p in problems:
        print("  " + p)

    if args.log:
        new = not os.path.exists(args.log)
        with open(args.log, "a", newline="") as f:
            w = csv.writer(f)
            if new:
                w.writerow(["time", "label", "result", "rows_expected", "rows_actual", "rows_different", "first_problem"])
            w.writerow([dt.datetime.now().isoformat(timespec="seconds"), args.label, "PASS" if ok else "FAIL",
                        len(exp), len(act), bad, problems[0] if problems else ""])
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
