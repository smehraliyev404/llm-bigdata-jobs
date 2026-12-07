#!/usr/bin/env python3
"""
Group 5 dataset builder: NYC TLC Yellow Taxi trips -> headerless CSV in HDFS-friendly parts.

What it makes (in --out, default ../data):
  trips_all/part-00000.csv ...   all parts, 256 MiB each, in time order (2022-01 onwards)
  trips_1gb/  trips_5gb/  trips_10gb/   nested subsets (first 4 / 20 / 40 parts), hard links
  trips_sample/sample.csv        ~50 MB dev sample (every 20th row of the 1 GB subset)
  zones/taxi_zones.csv           lookup table for the join task (headerless)
  header.txt                     the column names, one line (for DataFrame schemas)
  PROFILE.md                     row counts, nulls and "dirty" rows per month (for the null rules + report)
  MANIFEST.csv                   which months went into which part, sizes, rows

Raw rows are kept as they are (nulls, negative fares, odd dates): the null / bad-row rules
are part of the task definitions, so every implementation must apply them itself.

Usage (on your laptop):
  python3 -m venv .venv && .venv/bin/pip install pyarrow
  .venv/bin/python prepare_data.py                     # download + build everything (~10 GiB)
  .venv/bin/python prepare_data.py --subsets-only      # on the workstation: rebuild trips_1gb/5gb/10gb links
"""
import argparse
import csv
import io
import os
import shutil
import sys
import time
import urllib.request
from pathlib import Path

BASE_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{ym}.parquet"
ZONES_URL = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"

MIB = 1024 * 1024
SUBSETS = {"1gb": 1, "5gb": 5, "10gb": 10}  # GiB

# Fixed output schema (same order in every file). Type: int | float | ts | str
COLUMNS = [
    ("VendorID", "int"),
    ("tpep_pickup_datetime", "ts"),
    ("tpep_dropoff_datetime", "ts"),
    ("passenger_count", "int"),
    ("trip_distance", "float"),
    ("RatecodeID", "int"),
    ("store_and_fwd_flag", "str"),
    ("PULocationID", "int"),
    ("DOLocationID", "int"),
    ("payment_type", "int"),
    ("fare_amount", "float"),
    ("extra", "float"),
    ("mta_tax", "float"),
    ("tip_amount", "float"),
    ("tolls_amount", "float"),
    ("improvement_surcharge", "float"),
    ("total_amount", "float"),
    ("congestion_surcharge", "float"),
    ("airport_fee", "float"),
]


def months(start, end):
    y, m = map(int, start.split("-"))
    ey, em = map(int, end.split("-"))
    while (y, m) <= (ey, em):
        yield f"{y:04d}-{m:02d}"
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)


def download(url, dest):
    if dest.exists() and dest.stat().st_size > 0:
        return dest
    tmp = dest.with_suffix(dest.suffix + ".part")
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 (INFT4836 student project)"})
    for attempt in range(3):
        try:
            with urllib.request.urlopen(req, timeout=120) as r, open(tmp, "wb") as f:
                shutil.copyfileobj(r, f, 4 * MIB)
            tmp.rename(dest)
            return dest
        except Exception as e:  # noqa: BLE001
            print(f"   download failed ({e}), retry {attempt + 1}/3", flush=True)
            time.sleep(3)
    return None


def normalise(table):
    """Select our 19 columns (case-insensitive; 2023 files say Airport_fee), cast, format as strings."""
    import pyarrow as pa
    import pyarrow.compute as pc

    by_lower = {name.lower(): name for name in table.column_names}
    cols = []
    for name, kind in COLUMNS:
        src = by_lower.get(name.lower())
        if src is None:  # column missing in this file -> all null
            cols.append(pa.nulls(table.num_rows, pa.string()))
            continue
        col = table.column(src)
        if kind == "int":
            col = col.cast(pa.int64(), safe=False)
        elif kind == "float":
            col = col.cast(pa.float64())
        elif kind == "ts":
            col = pc.strftime(col.cast(pa.timestamp("s"), safe=False), format="%Y-%m-%d %H:%M:%S")
        else:
            col = col.cast(pa.string())
        cols.append(col)
    return pa.table(cols, names=[n for n, _ in COLUMNS])


def profile(table, ym):
    """Counts the things the null / bad-row rules have to decide about."""
    import pyarrow.compute as pc

    n = table.num_rows
    nulls = {name: table.column(name).null_count for name, _ in COLUMNS}
    fare = table.column("fare_amount")
    dist = table.column("trip_distance")
    pu = table.column("tpep_pickup_datetime")
    do = table.column("tpep_dropoff_datetime")
    ym_pu = pc.utf8_slice_codeunits(pu, 0, 7)
    return {
        "month": ym,
        "rows": n,
        "null_passenger_count": nulls["passenger_count"],
        "null_RatecodeID": nulls["RatecodeID"],
        "null_congestion_surcharge": nulls["congestion_surcharge"],
        "null_airport_fee": nulls["airport_fee"],
        "fare_lt_0": pc.sum(pc.less(fare, 0)).as_py() or 0,
        "distance_le_0": pc.sum(pc.less_equal(dist, 0)).as_py() or 0,
        "dropoff_before_pickup": pc.sum(pc.less(do, pu)).as_py() or 0,
        "pickup_outside_file_month": pc.sum(pc.not_equal(ym_pu, ym)).as_py() or 0,
    }


class PartWriter:
    """Writes CSV bytes into part files of at most part_bytes, cutting only at line ends."""

    def __init__(self, folder, part_bytes, max_parts):
        self.folder, self.part_bytes, self.max_parts = folder, part_bytes, max_parts
        self.index, self.f, self.used = -1, None, 0
        self.rows_in_part, self.months_in_part = 0, set()
        self.manifest = []
        self.full = False

    def _rotate(self):
        if self.f:
            self.f.close()
            self.manifest.append((self.path.name, self.used, self.rows_in_part, ";".join(sorted(self.months_in_part))))
        self.index += 1
        if self.index >= self.max_parts:
            self.full, self.f = True, None
            return
        self.path = self.folder / f"part-{self.index:05d}.csv"
        self.f, self.used, self.rows_in_part, self.months_in_part = open(self.path, "wb"), 0, 0, set()

    def write(self, data, ym):
        if self.f is None and not self.full:
            self._rotate()
        while data and not self.full:
            room = self.part_bytes - self.used
            if len(data) <= room:
                chunk, data = data, b""
            else:
                cut = data.rfind(b"\n", 0, room) + 1
                if cut == 0:  # no full line fits: start a new part
                    self._rotate()
                    continue
                chunk, data = data[:cut], data[cut:]
            self.f.write(chunk)
            self.used += len(chunk)
            self.rows_in_part += chunk.count(b"\n")
            self.months_in_part.add(ym)
            if self.used >= self.part_bytes - 4096 or data:  # part is full
                self._rotate()

    def close(self):
        if self.f:
            self.f.close()
            if self.used == 0:  # opened but nothing written
                self.path.unlink()
                self.f = None
                return
            self.manifest.append((self.path.name, self.used, self.rows_in_part, ";".join(sorted(self.months_in_part))))
            self.f = None


def build_parts(args, out):
    import pyarrow as pa
    import pyarrow.csv as pacsv
    import pyarrow.parquet as pq

    raw = Path(args.raw_dir)
    raw.mkdir(parents=True, exist_ok=True)
    allp = out / "trips_all"
    if allp.exists():
        shutil.rmtree(allp)
    allp.mkdir(parents=True)

    part_bytes = args.part_mib * MIB
    max_parts = int(max(SUBSETS.values()) * 1024 / args.part_mib) if not args.max_parts else args.max_parts
    w = PartWriter(allp, part_bytes, max_parts)
    opts = pacsv.WriteOptions(include_header=False, quoting_style="none")
    profiles = []

    for ym in months(args.start, args.end):
        if w.full:
            break
        src = raw / f"yellow_tripdata_{ym}.parquet"
        if not args.no_download:
            print(f"== {ym}: download", flush=True)
            if download(BASE_URL.format(ym=ym), src) is None:
                print(f"   {ym} not available, stopping here")
                break
        if not src.exists():
            print(f"   {src} missing, stopping here")
            break
        table = normalise(pq.read_table(src))
        profiles.append(profile(table, ym))
        print(f"   {ym}: {table.num_rows:,} rows -> part {max(w.index, 0)}", flush=True)
        for batch in table.to_batches(max_chunksize=200_000):
            buf = pa.BufferOutputStream()
            pacsv.write_csv(pa.Table.from_batches([batch]), buf, opts)
            w.write(buf.getvalue().to_pybytes(), ym)
            if w.full:
                break
    w.close()

    got = len(w.manifest)
    if got < max_parts:
        print(f"!! Only {got} of {max_parts} parts ({got * args.part_mib / 1024:.1f} GiB). "
              f"Extend --end to get more months.", file=sys.stderr)

    with open(out / "MANIFEST.csv", "w", newline="") as f:
        cw = csv.writer(f)
        cw.writerow(["part", "bytes", "rows", "months"])
        cw.writerows(w.manifest)
    write_profile(out, profiles)
    return got


def write_profile(out, profiles):
    if not profiles:
        return
    keys = list(profiles[0].keys())
    total = {k: sum(p[k] for p in profiles) for k in keys[1:]}
    lines = ["# Dataset profile (raw rows, before any cleaning)", "",
             "Months read in full or in part; the last month may be cut off at the 10 GiB limit.", "",
             "| " + " | ".join(keys) + " |", "|" + "---|" * len(keys)]
    for p in profiles:
        lines.append("| " + " | ".join(f"{p[k]:,}" if isinstance(p[k], int) else str(p[k]) for k in keys) + " |")
    lines.append("| **total** | " + " | ".join(f"{total[k]:,}" for k in keys[1:]) + " |")
    (out / "PROFILE.md").write_text("\n".join(lines) + "\n")


def build_zones(args, out):
    zdir = out / "zones"
    zdir.mkdir(parents=True, exist_ok=True)
    src = Path(args.raw_dir) / "taxi_zone_lookup.csv"
    if not args.no_download:
        download(ZONES_URL, src)
    if not src.exists():
        print("!! taxi_zone_lookup.csv missing", file=sys.stderr)
        return
    rows = list(csv.reader(open(src, newline="", encoding="utf-8-sig")))
    fixed = 0
    with open(zdir / "taxi_zones.csv", "w", newline="") as f:
        for r in rows[1:]:  # drop header
            clean = []
            for v in r:
                if "," in v:  # keep the file splittable with a plain split(",")
                    v, fixed = v.replace(",", ";"), fixed + 1
                clean.append(v.strip())
            f.write(",".join(clean) + "\n")
    print(f"== zones: {len(rows) - 1} rows (commas replaced in {fixed} field(s))")


def build_subsets(out, part_mib):
    allp = out / "trips_all"
    parts = sorted(p for p in allp.glob("part-*.csv"))
    for label, gib in SUBSETS.items():
        need = int(gib * 1024 / part_mib)
        d = out / f"trips_{label}"
        if d.exists():
            shutil.rmtree(d)
        if len(parts) < need:
            print(f"!! trips_{label}: need {need} parts, have {len(parts)}; skipped", file=sys.stderr)
            continue
        d.mkdir()
        for p in parts[:need]:
            try:
                os.link(p, d / p.name)  # no extra disk space
            except OSError:
                shutil.copy2(p, d / p.name)  # e.g. exFAT USB drive
        size = sum((d / p.name).stat().st_size for p in parts[:need])
        print(f"== trips_{label}: {need} parts, {size / 1024**3:.2f} GiB")


def build_sample(out, stride):
    src = out / "trips_1gb"
    if not src.exists():
        src = out / "trips_all"
    d = out / "trips_sample"
    d.mkdir(exist_ok=True)
    n = kept = 0
    with open(d / "sample.csv", "wb") as f:
        for p in sorted(src.glob("part-*.csv")):
            with open(p, "rb") as g:
                for line in g:
                    if n % stride == 0:
                        f.write(line)
                        kept += 1
                    n += 1
    size = (d / "sample.csv").stat().st_size
    print(f"== trips_sample: {kept:,} rows, {size / MIB:.0f} MiB")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", default=str(Path(__file__).resolve().parent.parent / "data"))
    ap.add_argument("--raw-dir", default=str(Path(__file__).resolve().parent / "raw"), help="downloaded parquet files")
    ap.add_argument("--start", default="2022-01")
    ap.add_argument("--end", default="2025-06", help="last month to try; stops earlier once 10 GiB is reached")
    ap.add_argument("--part-mib", type=int, default=256)
    ap.add_argument("--max-parts", type=int, default=0, help="testing only")
    ap.add_argument("--sample-stride", type=int, default=20)
    ap.add_argument("--no-download", action="store_true", help="use parquet files already in --raw-dir")
    ap.add_argument("--subsets-only", action="store_true", help="only rebuild trips_1gb/5gb/10gb from trips_all")
    args = ap.parse_args()

    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    (out / "header.txt").write_text(",".join(n for n, _ in COLUMNS) + "\n")

    if not args.subsets_only:
        t0 = time.time()
        build_parts(args, out)
        build_zones(args, out)
        print(f"== converted in {time.time() - t0:.0f} s")
    build_subsets(out, args.part_mib)
    if not args.subsets_only:
        build_sample(out, args.sample_stride)
    print("Done. Next: see DATA.md (load into HDFS with cluster/scripts/load-data.sh).")


if __name__ == "__main__":
    main()
