You are writing one big-data job. Return the complete source file in one code block.

## Framework
PySpark, RDD API only (SparkContext and RDD operations; no DataFrame, no Spark SQL).
Return ONE Python file named task_d.py. Use only PySpark and the Python 3.10 standard library.

## Environment (fixed; do not assume anything else)
- Hadoop 3.4.3 (HDFS + YARN), Spark 3.5.10 (built for Hadoop 3), Java 11 (Eclipse Temurin), Python 3.10.
- Python has only the standard library and PySpark: no pandas, numpy, pyarrow or pip installs.
- Jobs run on a YARN cluster. Spark runs in YARN client mode and the master is set in spark-defaults.conf: do not call .master(), do not use local[*], do not set memory or cores in the code.

## How the job is run
spark-submit /jobs/llm/rdd/task_d.py <input> <output>
Example: spark-submit /jobs/llm/rdd/task_d.py hdfs:///data/1gb hdfs:///out/d_rdd_llm
- <input> is an HDFS folder with many CSV part files (several GB). <output> is an HDFS folder that does not exist yet.

## Input data
Trips: CSV, no header line, comma separated, no quotes, an empty field means null. 19 columns in this order:
0 VendorID int, 1 tpep_pickup_datetime timestamp "yyyy-MM-dd HH:mm:ss", 2 tpep_dropoff_datetime timestamp,
3 passenger_count int (can be empty), 4 trip_distance double, 5 RatecodeID int (can be empty),
6 store_and_fwd_flag string (can be empty), 7 PULocationID int, 8 DOLocationID int, 9 payment_type int,
10 fare_amount double, 11 extra double, 12 mta_tax double, 13 tip_amount double, 14 tolls_amount double,
15 improvement_surcharge double, 16 total_amount double, 17 congestion_surcharge double (can be empty),
18 airport_fee double (can be empty)
Example line:
1,2022-01-01 00:35:40,2022-01-01 00:53:29,2,3.8,1,N,142,236,1,14.5,3,0.5,3.65,0,0.3,21.95,2.5,0

## Task D: Top-N: busiest routes
Count the trips per (PULocationID, DOLocationID) pair and keep the top 10.
Output 10 lines: PULocationID,DOLocationID,trips
Sorted by trips (highest first); ties broken by PULocationID ascending, then DOLocationID ascending (numeric order, not text order).
Fields used: PULocationID, DOLocationID.

Rules for every task:
- Bad rows: drop a row if it does not have exactly 19 fields, or if a field the task uses is empty or not a valid number / timestamp. Keep everything else (negative fares, 0 distance, odd dates).
- Decimals are rounded to 2 places, round half up. Whole numbers (counts, IDs, hour) are written without a decimal point.
- Output: CSV without a header line. Any number of part files is fine.
