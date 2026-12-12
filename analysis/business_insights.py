"""Reproduce the Group 5 business figures from the saved 1 GB task outputs.

Run from any directory: python analysis/business_insights.py
Only Matplotlib is required; source CSVs are read with Python's standard library.
This is descriptive analysis, separate from the benchmark jobs and runtime plots.
"""

import argparse
import csv
import hashlib
import json
import os
import tempfile
from collections import Counter
from decimal import Decimal
from pathlib import Path
from textwrap import fill

os.environ.setdefault("MPLCONFIGDIR", str(Path(tempfile.gettempdir()) / "group5-business-insights-mpl"))

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import FuncFormatter, MultipleLocator


ROOT = Path(__file__).resolve().parents[1]
NAVY = "#18354B"
TEAL = "#087F8C"
BLUE = "#3976AF"
ORANGE = "#C16B21"
PURPLE = "#75618A"
RUST = "#B96046"
GRAY = "#7D8792"
MUTED = "#526274"
SIZE = "1 GB reference outputs"


def read_rows(path, width):
    with path.open(encoding="utf-8", newline="") as stream:
        for number, row in enumerate(csv.reader(stream), 1):
            if len(row) != width:
                raise ValueError(f"{path}:{number}: expected {width} fields, got {len(row)}")
            yield row


def amount(value):
    result = Decimal(value)
    if not result.is_finite():
        raise ValueError(f"Non-finite amount: {value}")
    return result


def load_data(reference, lookup):
    zones = {}
    for loc, borough, name, _ in read_rows(lookup, 4):
        loc = int(loc)
        if loc in zones:
            raise ValueError(f"Duplicate lookup ID: {loc}")
        zones[loc] = {"borough": borough, "zone": name}

    parts = sorted((reference / "a_1gb").glob("part-*"))
    if not parts:
        raise ValueError("No Task A reference parts found")
    pickups, dropoffs = Counter(), Counter()
    long_trips = 0
    max_distance = Decimal(0)
    for part in parts:
        for _, pu, do, distance, total in read_rows(part, 5):
            distance = amount(distance)
            amount(total)
            if distance <= 20:
                raise ValueError(f"Task A contains a distance <= 20 in {part}")
            pickups[int(pu)] += 1
            dropoffs[int(do)] += 1
            long_trips += 1
            max_distance = max(max_distance, distance)

    paths = [reference / f"{task}_1gb" / "part-r-00000" for task in "bcd"]
    hourly = [
        {"hour": int(h), "trips": int(n), "fare": amount(f), "tip": amount(t)}
        for h, n, f, t in read_rows(paths[0], 4)
    ]
    if [r["hour"] for r in hourly] != list(range(24)):
        raise ValueError("Task B must contain each hour 0-23 exactly once, in order")
    boroughs = [
        {"borough": b, "trips": int(n), "revenue": amount(r)}
        for b, n, r in read_rows(paths[1], 3)
    ]
    if len({r["borough"] for r in boroughs}) != len(boroughs):
        raise ValueError("Task C has duplicate boroughs")
    boroughs.sort(key=lambda r: (-r["revenue"], r["borough"]))
    routes = [
        {"pickup": int(p), "dropoff": int(d), "trips": int(n)}
        for p, d, n in read_rows(paths[2], 3)
    ]
    if len(routes) != 10 or routes != sorted(
        routes, key=lambda r: (-r["trips"], r["pickup"], r["dropoff"])
    ):
        raise ValueError("Task D must contain ten routes in the agreed ranking order")
    if len({(r["pickup"], r["dropoff"]) for r in routes}) != len(routes):
        raise ValueError("Task D has duplicate routes")
    if any(r["trips"] <= 0 for r in hourly + boroughs + routes):
        raise ValueError("Expected positive output trip counts")
    return {
        "zones": zones, "pickups": pickups, "dropoffs": dropoffs,
        "long_trips": long_trips, "max_distance": max_distance,
        "hourly": hourly, "boroughs": boroughs, "routes": routes,
        "sources": parts + paths + [lookup],
    }


def zone_label(loc, zones):
    row = zones.get(loc)
    if row is None:
        return f"Unmatched zone ({loc})"
    if row["zone"] in ("", "N/A", "Unknown"):
        return f"Unknown zone ({loc})"
    return row["zone"]


def unknown(loc, zones):
    return loc not in zones or zones[loc]["zone"] in ("", "N/A", "Unknown")


def setup_style():
    plt.rcParams.update({
        "font.family": "DejaVu Sans", "font.size": 11,
        "text.color": NAVY, "axes.labelcolor": NAVY,
        "xtick.color": MUTED, "ytick.color": NAVY,
        "axes.spines.top": False, "axes.spines.right": False,
        "axes.spines.left": False, "axes.spines.bottom": False,
        "axes.titleweight": "bold", "axes.titlesize": 12,
        "axes.titlepad": 16, "axes.labelpad": 10,
        "figure.facecolor": "white", "axes.facecolor": "white",
        "svg.fonttype": "none", "savefig.facecolor": "white",
    })


def decorate(fig, title, subtitle, note):
    fig.text(0.025, 0.96, title, fontsize=19, weight="bold", va="top")
    fig.text(0.025, 0.904, subtitle, fontsize=10.5, color=MUTED, va="top")
    fig.text(0.025, 0.025, note, fontsize=9, color=MUTED, va="bottom")


def grid(ax, axis="x"):
    ax.set_axisbelow(True)
    ax.grid(axis=axis, color="#E4E9EE", linewidth=0.8)
    ax.tick_params(length=0)


def save(fig, output, name):
    for extension in ("png", "svg"):
        fig.savefig(output / f"{name}.{extension}", dpi=300)
    plt.close(fig)


def chart_a(data, output):
    fig, axes = plt.subplots(1, 2, figsize=(14, 7))
    fig.subplots_adjust(left=0.20, right=0.97, top=0.75, bottom=0.16, wspace=1.1)
    n, zones = data["long_trips"], data["zones"]
    decorate(fig, "A  |  Where do long trips begin and end?",
             f"{SIZE}  ·  {n:,} trips with a recorded distance > 20 miles  ·  Top 8 zones at each end",
             "Source: all Task A part files + taxi-zone lookup. Percentages use all long trips. Unknown zones are retained.\n"
             "Panels use separate scales. Recorded distances include extreme anomalies; the charts compare trip counts.")
    for ax, field, title, color in zip(
        axes, ("pickups", "dropoffs"), ("Pickup zones", "Drop-off zones"), (TEAL, BLUE)
    ):
        top = sorted(data[field].items(), key=lambda item: (-item[1], item[0]))[:8]
        counts = [count for _, count in top]
        labels = [fill(zone_label(loc, zones), 23) for loc, _ in top]
        colors = [GRAY if unknown(loc, zones) else color for loc, _ in top]
        ax.barh(range(len(top)), counts, color=colors, height=0.64)
        ax.set_yticks(range(len(top)), labels)
        ax.invert_yaxis()
        ax.set_title(title, loc="left")
        ax.set_xlabel("Long trips")
        ax.set_xlim(0, max(counts) * 1.55)
        ax.xaxis.set_major_formatter(FuncFormatter(lambda x, _: f"{x / 1000:g}k"))
        grid(ax)
        for y, count in enumerate(counts):
            ax.text(count + max(counts) * 0.025, y,
                    f"{count:,} ({count / n:.1%})", va="center", fontsize=9.5)
    save(fig, output, "task_a_long_trips")


def chart_b(data, output):
    fig, axes = plt.subplots(1, 2, figsize=(13, 5.8))
    fig.subplots_adjust(left=0.075, right=0.975, top=0.74, bottom=0.21, wspace=0.28)
    rows = data["hourly"]
    hours = [r["hour"] for r in rows]
    peak = max(rows, key=lambda r: r["trips"])
    fare_peak = max(rows, key=lambda r: r["fare"])
    decorate(fig, "B  |  Evening demand, higher early-morning fares",
             f"{SIZE}  ·  {sum(r['trips'] for r in rows):,} trips grouped by pickup hour (NYC local time)",
             "Source: Task B reference output. Hours are pooled across days.\n"
             "Recorded tip averages cover all included trips; cash tips are absent from the tip field.")
    demand, money = axes
    counts = [r["trips"] for r in rows]
    demand.plot(hours, counts, color=TEAL, linewidth=2.5, marker="o", markersize=3.5)
    demand.fill_between(hours, counts, color=TEAL, alpha=0.09)
    demand.set_title("Trip count by pickup hour", loc="left")
    demand.set_ylabel("Trips (thousands)")
    demand.yaxis.set_major_formatter(FuncFormatter(lambda x, _: f"{x / 1000:,.0f}"))
    demand.set_ylim(0, max(counts) * 1.24)
    demand.annotate(f"{peak['hour']:02d}:00 · {peak['trips']:,} trips",
                    xy=(peak["hour"], peak["trips"]), xytext=(10, max(counts) * 1.12),
                    fontsize=10, weight="bold", color=TEAL,
                    arrowprops={"arrowstyle": "-", "color": TEAL})
    for field, label, color in (("fare", "Average fare", BLUE), ("tip", "Average recorded tip", ORANGE)):
        money.plot(hours, [float(r[field]) for r in rows], label=label,
                   color=color, linewidth=2.5, marker="o", markersize=3.5)
    money.set_title("Average fare and recorded tip", loc="left")
    money.set_ylabel("USD per trip")
    money.set_ylim(0, float(fare_peak["fare"]) * 1.3)
    money.annotate(f"{fare_peak['hour']:02d}:00 · ${fare_peak['fare']:.2f} fare",
                   xy=(fare_peak["hour"], float(fare_peak["fare"])),
                   xytext=(7.5, float(fare_peak["fare"]) * 1.13),
                   fontsize=10, color=BLUE,
                   arrowprops={"arrowstyle": "-", "color": BLUE})
    tip_peak = max(rows, key=lambda r: r["tip"])
    money.annotate(f"{tip_peak['hour']:02d}:00 · ${tip_peak['tip']:.2f} recorded tip",
                   xy=(tip_peak["hour"], float(tip_peak["tip"])), xytext=(5, 6.6),
                   fontsize=9.5, color=ORANGE,
                   arrowprops={"arrowstyle": "-", "color": ORANGE})
    money.legend(loc="lower right", bbox_to_anchor=(1, 0.15), frameon=False, fontsize=9.5)
    for ax in axes:
        ax.set_xlabel("Pickup hour")
        ax.set_xlim(0, 23)
        ax.set_xticks([0, 3, 6, 9, 12, 15, 18, 21, 23])
        grid(ax, "y")
    save(fig, output, "task_b_hourly_patterns")


def chart_c(data, output):
    fig, ax = plt.subplots(figsize=(11, 6.4))
    fig.subplots_adjust(left=0.17, right=0.96, top=0.77, bottom=0.20)
    rows = data["boroughs"]
    total = sum(r["revenue"] for r in rows)
    decorate(fig, "C  |  Manhattan leads recorded trip revenue",
             f"{SIZE}  ·  Pickup borough/category  ·  Total recorded amount: ${total:,.2f}",
             "Source: Task C reference output. All eight lookup categories are shown, including Unknown, N/A and EWR.\n"
             "Revenue means summed total_amount (including applicable taxes/tolls/fees); it is not profit.")
    values = [float(r["revenue"]) / 1_000_000 for r in rows]
    colors = [GRAY if r["borough"] in ("Unknown", "N/A") else PURPLE for r in rows]
    ax.barh(range(len(rows)), values, color=colors, height=0.62)
    ax.set_yticks(range(len(rows)), [r["borough"] for r in rows])
    ax.invert_yaxis()
    ax.set_xlabel("Total recorded amount (USD millions)")
    ax.set_xlim(0, max(values) * 1.35)
    ax.xaxis.set_major_locator(MultipleLocator(50))
    grid(ax)
    for y, (row, value) in enumerate(zip(rows, values)):
        ax.text(value + max(values) * 0.015, y,
                f"${value:,.2f}m  ({row['revenue'] / total:.2%})",
                va="center", fontsize=10)
    save(fig, output, "task_c_borough_revenue")


def chart_d(data, output):
    fig, ax = plt.subplots(figsize=(13, 8.4))
    fig.subplots_adjust(left=0.39, right=0.96, top=0.80, bottom=0.15)
    rows, zones = data["routes"], data["zones"]
    decorate(fig, "D  |  The ten busiest pickup-to-drop-off routes",
             f"{SIZE}  ·  Directed zone pairs ranked by trip count  ·  Each direction is a separate route",
             "Source: Task D reference output + taxi-zone lookup. Zone 264 is labelled N/A in the lookup and shown as Unknown.\n"
             "Trips within the same zone and trips with unknown zones remain in the ranking.")
    labels = [f"{zone_label(r['pickup'], zones)}\n→ {zone_label(r['dropoff'], zones)}" for r in rows]
    counts = [r["trips"] for r in rows]
    colors = [GRAY if unknown(r["pickup"], zones) or unknown(r["dropoff"], zones)
              else RUST for r in rows]
    ax.barh(range(len(rows)), counts, color=colors, height=0.64)
    ax.set_yticks(range(len(rows)), labels, fontsize=10)
    ax.invert_yaxis()
    ax.set_xlabel("Trips")
    ax.set_xlim(0, max(counts) * 1.16)
    ax.xaxis.set_major_formatter(FuncFormatter(lambda x, _: f"{x:,.0f}"))
    grid(ax)
    for y, count in enumerate(counts):
        ax.text(count + max(counts) * 0.015, y, f"{count:,}", va="center", fontsize=10)
    save(fig, output, "task_d_busiest_routes")


def write_summary(data, output):
    zones = data["zones"]
    total_revenue = sum(r["revenue"] for r in data["boroughs"])
    summary = {
        "dataset": "1 GB / 1 GiB nested reference subset",
        "scope": "Source files cover January-April 2022 (partial April); anomalous dates are retained.",
        "task_a": {
            "part_files_read": len([p for p in data["sources"] if p.parent.name == "a_1gb"]),
            "long_trips": data["long_trips"], "max_recorded_distance_miles": data["max_distance"],
            **{field: [{"location_id": loc, "zone": zone_label(loc, zones), "trips": n,
                        "share_of_long_trips": n / data["long_trips"]}
                       for loc, n in sorted(data[field].items(), key=lambda x: (-x[1], x[0]))]
               for field in ("pickups", "dropoffs")},
        },
        "task_b": {"valid_trips": sum(r["trips"] for r in data["hourly"]), "hourly": data["hourly"]},
        "task_c": {"total_recorded_amount_usd": total_revenue,
                   "boroughs": [{**r, "revenue_share": r["revenue"] / total_revenue,
                                 "recorded_amount_per_trip": r["revenue"] / r["trips"]}
                                for r in data["boroughs"]]},
        "task_d": [{**r, "pickup_zone": zone_label(r["pickup"], zones),
                    "dropoff_zone": zone_label(r["dropoff"], zones)} for r in data["routes"]],
        "lookup_coverage": {
            "unmatched_task_a_pickup_trips": sum(n for loc, n in data["pickups"].items() if loc not in zones),
            "unmatched_task_a_dropoff_trips": sum(n for loc, n in data["dropoffs"].items() if loc not in zones),
            "unmatched_task_d_ids": sorted({r[k] for r in data["routes"] for k in ("pickup", "dropoff")
                                             if r[k] not in zones}),
        },
        "sources": [{"path": p.relative_to(ROOT).as_posix() if p.is_relative_to(ROOT) else str(p),
                     "sha256": hashlib.sha256(p.read_bytes()).hexdigest()} for p in data["sources"]],
    }
    (output / "summary.json").write_text(json.dumps(summary, indent=2, default=str) + "\n", encoding="utf-8")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--reference", type=Path, default=ROOT / "results/reference")
    parser.add_argument("--lookup", type=Path, default=ROOT / "data/zones/taxi_zones.csv")
    parser.add_argument("--output", type=Path, default=ROOT / "results/insights")
    args = parser.parse_args()
    data = load_data(args.reference, args.lookup)
    args.output.mkdir(parents=True, exist_ok=True)
    setup_style()
    for chart in (chart_a, chart_b, chart_c, chart_d):
        chart(data, args.output)
    write_summary(data, args.output)
    print(f"Saved four figures (PNG + SVG) and summary.json to {args.output}")
    print(f"Read all {len(list((args.reference / 'a_1gb').glob('part-*')))} Task A parts: {data['long_trips']:,} long trips")
    print(f"Task B valid trips: {sum(r['trips'] for r in data['hourly']):,}")


if __name__ == "__main__":
    main()
