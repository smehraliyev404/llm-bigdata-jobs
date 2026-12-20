# data/

The full dataset is not in git (about 10 GB). It is rebuilt from the public source with a script.

## What is in git

| File | What it is |
|---|---|
| `zones/taxi_zones.csv` | Taxi zone lookup (265 rows, no header): LocationID, Borough, Zone, service_zone. Used by task c |
| `sample/trips_1000.csv` | First 1,000 trips of the input (January 2022), same format as the real data. Enough to try every job |

## Full dataset

- Source: NYC Taxi & Limousine Commission, Yellow Taxi trip records, January 2022 onwards: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
- Rebuild: `data-prep/prepare_data.py` downloads the monthly Parquet files and writes plain CSV (19 columns, no header) in 256 MiB parts. See [../data-prep/DATA.md](../data-prep/DATA.md).
- Sizes: 1 GB = 4 parts (about 11.4 M trips), 5 GB = 20 parts (57.4 M), 10 GB = 40 parts (115.6 M). The sets are nested and in time order. `data-prep/MANIFEST.csv` lists the bytes, rows and months of every part, so a rebuild can be checked.

## Local layout (when you rebuild it)

- One folder per size: `trips_1gb/`, `trips_5gb/`, `trips_10gb/` (several CSV part files per folder are fine)
- No file or folder names starting with `_` or `.` (MapReduce skips them as hidden files)
- Load into HDFS: `cd cluster && ./scripts/load-data.sh trips_5gb /data/5gb`
