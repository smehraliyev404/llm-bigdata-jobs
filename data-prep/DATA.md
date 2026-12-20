# Dataset: NYC TLC Yellow Taxi trips (Group 5)

**Source:** NYC Taxi & Limousine Commission trip records, Yellow Taxi, monthly Parquet files from 2022-01 on, plus the taxi-zone lookup table.
https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page. It is published on NYC Open Data, free to use.
**Built by:** `data-prep/prepare_data.py` (the raw Parquet files stay in `data-prep/raw/` so the build can be reproduced).

## File format (the same for every file, so all 12 jobs read it the same way)

- Plain CSV, **no header line**, comma separated, no quotes, `\n` line ends, UTF-8.
- **Null = empty field** (`1,2022-01-01 00:35:40,...,,2.5,`). The raw data has nulls, so code must handle them.
- Timestamps: `yyyy-MM-dd HH:mm:ss` (no time zone, NYC local time).
- Integers are written without `.0`, decimals as given (e.g. `14.5`, `0`).
- Every line has exactly 19 fields (a plain `line.split(",", -1)` in Java / `line.split(",")` in Python works).
- Rows are **not cleaned**: negative fares, zero distances, drop-off before pick-up, and pick-up dates outside the month (e.g. 2008/2009) are all still there. The null / bad-row rules in the task definitions decide what to do with them. See `PROFILE.md` for the counts.

## Columns (`header.txt`)

| # | Column | Type | Notes |
|---|---|---|---|
| 0 | VendorID | int | 1, 2, (6, 7 in newer files) |
| 1 | tpep_pickup_datetime | timestamp | |
| 2 | tpep_dropoff_datetime | timestamp | |
| 3 | passenger_count | int | **can be null** |
| 4 | trip_distance | double | miles |
| 5 | RatecodeID | int | **can be null**; 99 = unknown |
| 6 | store_and_fwd_flag | string | Y / N, **can be null** |
| 7 | PULocationID | int | join key → zones.LocationID |
| 8 | DOLocationID | int | join key → zones.LocationID |
| 9 | payment_type | int | 0 = flex fare / unknown, 1 = card, 2 = cash, 3 = no charge, 4 = dispute, 5 = unknown, 6 = voided |
| 10 | fare_amount | double | USD, can be negative |
| 11 | extra | double | |
| 12 | mta_tax | double | |
| 13 | tip_amount | double | card tips only (cash tips are not recorded) |
| 14 | tolls_amount | double | |
| 15 | improvement_surcharge | double | |
| 16 | total_amount | double | |
| 17 | congestion_surcharge | double | **can be null** |
| 18 | airport_fee | double | **can be null** (called `Airport_fee` in 2023 files, renamed here) |

DataFrame code: use an explicit schema (no `inferSchema`, which reads the data an extra time and makes DF runs slower for a reason that has nothing to do with the framework).

## Lookup table: `zones/taxi_zones.csv` (265 rows, no header)

| # | Column | Type |
|---|---|---|
| 0 | LocationID | int |
| 1 | Borough | string |
| 2 | Zone | string |
| 3 | service_zone | string |

Any comma inside a name was replaced with `;`, so a plain split works. IDs 264/265 are "Unknown" / "Outside of NYC".

## Sizes (1 GB = 1 GiB = 4 parts of 256 MiB)

| Local folder | HDFS path | Parts | Content |
|---|---|---|---|
| `trips_sample/` | (dev only) | 1 file, ~50 MB | every 20th row of the 1 GB set |
| `trips_1gb/` | `/data/1gb` | 4 | first 4 parts |
| `trips_5gb/` | `/data/5gb` | 20 | first 20 parts (includes the 1 GB set) |
| `trips_10gb/` | `/data/10gb` | 40 | first 40 parts (includes the 5 GB set) |
| `zones/` | `/data/lookup` | 1 | lookup table, **kept outside the trip folders** |

The sets are nested and in time order (2022-01 onwards), so a bigger size only adds more of the same data. `MANIFEST.csv` lists which months are in which part.

## Loading into HDFS (from `cluster/`)

```bash
./scripts/load-data.sh trips_1gb  /data/1gb
./scripts/load-data.sh trips_5gb  /data/5gb
./scripts/load-data.sh trips_10gb /data/10gb
./scripts/load-data.sh zones      /data/lookup
```

Job arguments are `<trips input> <output>` for tasks a, b and d. Task c also needs the lookup file, and its position depends on the version:

| Task c version | Arguments |
|---|---|
| MapReduce, RDD and all LLM versions | `<trips input> <output> <lookup file>` |
| Our DataFrame jobs (`jobs/df/`, `jobs/df_udf/`) | `<trips input> <lookup file> <output>` |

For example:

```bash
spark-submit /jobs/rdd/task_c.py /data/5gb /out/c_rdd_hand /data/lookup/taxi_zones.csv
spark-submit /jobs/df/task_c.py /data/5gb /data/lookup/taxi_zones.csv /out/c_df_hand
```

## Moving it to the workstation

Copy only `trips_all/`, `zones/`, `header.txt`, `MANIFEST.csv`, `PROFILE.md` and `data-prep/` (about 10 GiB) to the USB drive. On the workstation, put them in `project/data/` and run
`python3 data-prep/prepare_data.py --subsets-only` to recreate `trips_1gb/5gb/10gb` as hard links (no extra disk space; needs no pyarrow).
