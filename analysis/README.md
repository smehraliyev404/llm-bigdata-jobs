# Business insight figures (Member 4)

These descriptive charts use the **1 GB reference outputs**, not the 50 MB
development sample and not `results/runtimes.csv`. They can be shared across
frameworks because the checked implementations matched the reference outputs.

From the repository root, with Python 3.10 or later:

```sh
python -m pip install -r analysis/requirements.txt
python analysis/business_insights.py
```

On Windows, if using the existing project virtual environment:

```powershell
.\.venv\Scripts\python.exe -m pip install -r analysis/requirements.txt
.\.venv\Scripts\python.exe analysis/business_insights.py
```

The lookup is an ignored data file. If it is missing, copy the team's prepared
`taxi_zones.csv` into `data/zones/`. Do not substitute a lookup with a different
schema: the expected format is four columns without a header, as documented in
`data-prep/DATA.md`.

## Inputs and outputs

| Figure | Inputs | Output stem in `results/insights/` |
|---|---|---|
| A: long-trip pickup/drop-off zones, top 8 at each end | All `results/reference/a_1gb/part-*` files and the lookup | `task_a_long_trips` |
| B: hourly demand and mean fare/recorded tip | `results/reference/b_1gb/part-r-00000` | `task_b_hourly_patterns` |
| C: revenue for all eight borough/lookup categories | `results/reference/c_1gb/part-r-00000` | `task_c_borough_revenue` |
| D: ten busiest directed routes | `results/reference/d_1gb/part-r-00000` and the lookup | `task_d_busiest_routes` |

Every figure is saved as a 300 dpi PNG for the report and an editable vector SVG.
`summary.json` stores the derived values, lookup-coverage diagnostics, and SHA-256
hashes of the source files. Monetary values are read with `Decimal`; the plotting
step converts them to floats only for display. No source files are modified.

The script rejects malformed field counts, non-finite amounts, invalid long-trip
distances, duplicate lookup IDs/categories/routes, incomplete hourly output, and
incorrect top-ten ordering. It preserves unknown and unmatched location labels.
The two Task A panels have separate x-axis scales; compare their numeric labels.

The dataset manifest's first four parts cover January-April 2022, with April
partial. Out-of-period dates and valid anomalies were retained by the original
task rules. These are observations about this subset, not population estimates
or causal explanations. Recorded tips exclude cash tips; `total_amount` revenue
includes applicable taxes, tolls and fees and is not profit.

Report captions and interpretation are in `report/business_insights.md`.
The analysis script was generated with AI assistance; it is separate from the
frozen benchmark implementations and is not included in their developer-effort
comparison.
