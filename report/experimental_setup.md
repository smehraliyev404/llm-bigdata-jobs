# Experimental setup (Member 1)

## Hardware and cluster

All experiments ran on one lab workstation at ADA University: an Intel Xeon W-2295 with 18 cores, more than 100 GB of RAM and 3 TB of storage. On it we built a Hadoop cluster in Docker with Docker Compose. Every node uses the same image:

| Container | Role |
|---|---|
| namenode | HDFS NameNode |
| resourcemanager | YARN ResourceManager |
| historyserver | MapReduce JobHistory server |
| worker × N | one "node": HDFS DataNode + YARN NodeManager, each with its own disk volume |
| client | edge node; every job is submitted from here |

We control the number of workers with `--scale worker=N`. The main experiments use **3 workers**, and the scaling test uses **1 worker**.

## Software

| Component | Version |
|---|---|
| Hadoop (HDFS, YARN, MapReduce) | 3.4.3 |
| Spark | 3.5.10 (pre-built for Hadoop 3), running on YARN |
| Java | 11 (Eclipse Temurin, Ubuntu 22.04 base image) |
| Python (PySpark) | Python 3 from Ubuntu 22.04 |

The MapReduce jobs are written in Java. The Spark RDD and DataFrame jobs are written in Python (PySpark).

## Resource settings

Without limits, every container could use the whole workstation, and the data would sit in one big shared memory cache. The "nodes" would then not behave like separate machines. So we gave each worker a fixed limit, and made one task slot the same size in MapReduce and in Spark.

| Setting | Value |
|---|---|
| Worker container limit | 4 CPU cores, 12 GB RAM |
| YARN memory per NodeManager | 8192 MB |
| YARN vcores per NodeManager | 4 |
| One YARN container (MapReduce map/reduce task) | 2048 MB, 1 core (1536 MB Java heap) |
| One Spark executor | 1536 MB heap + 512 MB overhead = 2048 MB, 1 core |
| Spark executors | dynamic allocation: Spark asks YARN for executors while it has waiting tasks, like MapReduce does |
| Spark deploy mode | client (the driver runs in the client container) |
| HDFS replication | 1 for every run |
| HDFS block size | default, 128 MB (`dfs.blocksize` = 134217728 in [hdfs-default.xml](https://hadoop.apache.org/docs/r3.4.1/hadoop-project-dist/hadoop-hdfs/hdfs-default.xml)) |

So one worker runs at most 4 tasks at the same time, and 3 workers run at most 12. A MapReduce task and a Spark executor get the same memory and CPU, which keeps the comparison fair. The Spark jars are uploaded to HDFS once (`spark.yarn.archive`), so each Spark job does not upload about 250 MB before it starts.

## Data in HDFS

The input is the NYC Yellow Taxi data (see the Dataset section) as plain CSV without a header. We used three nested sizes:

| Size | HDFS path | Files |
|---|---|---|
| 1 GB | `/data/1gb` | 4 × 256 MiB |
| 5 GB | `/data/5gb` | 20 × 256 MiB |
| 10 GB | `/data/10gb` | 40 × 256 MiB |

The 265-row taxi-zone lookup table is stored separately in `/data/lookup`, and task c (the join) uses it. With 128 MB blocks, the 5 GB set is 40 blocks, so a job gets about 40 input tasks. The Spark UI shows 40 tasks for this stage (screenshot `spark_stages_rdd_b_1node.png`).

## What we ran

Every job was run as **1 warm-up run plus 3 timed runs**, and we report the **median** of the 3 timed runs. Our benchmark script (`cluster/scripts/bench.sh`) does this for one job:

1. It deletes the job's HDFS output folder. This step is not timed.
2. It runs the `hadoop jar …` or `spark-submit …` command and measures the wall-clock time from start to finish.
3. It writes one row per run to `results/runtimes.csv` (task, framework, author, size, workers, run, seconds, exit code, YARN application ID) and saves the full log in `results/logs/`.

The measured time therefore includes start-up costs: the JVM, the YARN application and, for Spark, the SparkContext and executors. This is the time a user actually waits. Jobs ran one at a time, so they never competed with each other. Long sets of runs were started overnight from plan files (`cluster/plans/*.txt`) with `cluster/scripts/run-all.sh`.

| Experiment | Versions | Sizes | Workers |
|---|---|---|---|
| Main comparison | MapReduce, RDD, DataFrame × hand-written and LLM × tasks a–d (24 jobs) | 1, 5, 10 GB | 3 |
| First DataFrame version (with Python UDFs) | DataFrame hand-written, tasks a–d | 1, 5 GB | 3 |
| Scaling test | MapReduce, RDD, DataFrame, hand-written, tasks b and c | 5 GB | 1 (compared with 3) |

In total we have **344 benchmark runs** (258 timed runs + 86 warm-ups), not counting the short test runs. Every run finished with exit code 0.

The DataFrame results in RQ1 come from the final version of the hand-written DataFrame jobs (`jobs/df/`). The first version used Python UDFs and was 1.5–3.2 times slower (at 5 GB: 2.0–3.2 times). We kept it in `jobs/df_udf/` and report it separately, because it shows how much UDFs cost.

## Correctness check

Before timing a version, we checked its output with `cluster/scripts/check_output.py`. The check works like this:

- Rows are compared after sorting, except for top-N (task d), where the order is part of the result.
- Numbers are compared with a tolerance of 0.01, because Java and Python round some averages differently.
- Text must match exactly.

The reference outputs came from the hand-written MapReduce jobs at 1 GB. All other hand-written versions (RDD, DataFrame, and the new DataFrame) and all 12 LLM versions matched the reference: **24 of 24 checks passed** (`results/correctness.csv`). Since three independently written programs give the same result, we are confident the reference itself is correct.

## Scaling test: 1 vs 3 workers

For this test we restarted the cluster with 1 worker, loaded the 5 GB set again (replication 1), and ran tasks b and c for all three hand-written frameworks.

| Job (5 GB, median s) | 3 workers | 1 worker | Speed-up with 3 workers |
|---|---|---|---|
| b MapReduce | 94.8 | 184.4 | 1.95× |
| c MapReduce | 81.7 | 163.1 | 2.0× |
| b RDD | 132.5 | 319.6 | 2.4× |
| c RDD | 137.8 | 267.1 | 1.9× |
| b DataFrame | 70.7 | 123.7 | 1.75× |
| c DataFrame | 59.8 | 80.3 | 1.34× |

Three times the workers gives a speed-up of 1.3× to 2.4×, never 3×:

- The fixed start-up time does not get shorter with more workers.
- All workers share one physical disk (see the limitations).

DataFrame gains the least. It is already fast on one worker, so the fixed start-up cost is a bigger part of its total time.

## Screenshots

`results/screenshots/` contains the HDFS UI (DataNodes, overview), the YARN UI (applications, nodes) and the Spark UI (jobs, timeline, stages, executors) for the RDD task b run on 1 worker.

## Limitations

1. **All "nodes" run on one physical machine.**
   - The workers have their own CPU and memory limits, but they share one disk, one memory bus and the Docker network inside one host. Network transfer during the shuffle is much cheaper than on a real cluster, and disk reads compete with each other.
   - Our absolute times and the scaling results are therefore not the same as on a real multi-machine cluster.
2. **Small scaling test.** We planned to compare 1 and 3 workers on all tasks at 10 GB. Because of time we ran it at 5 GB for tasks b and c only, so it shows a trend, not a full scaling study.
3. **No YARN scheduler test.**
   - Every job ran alone on the cluster with the default YARN scheduler.
   - The default is the Capacity Scheduler (`yarn.resourcemanager.scheduler.class` in [yarn-default.xml](https://hadoop.apache.org/docs/current/hadoop-yarn/hadoop-yarn-common/yarn-default.xml)).
   - We did not test several jobs running at the same time, or other scheduler settings such as the [Fair Scheduler](https://hadoop.apache.org/docs/current/hadoop-yarn/hadoop-yarn-site/FairScheduler.html). Results under shared load could be different.
4. **The LLM code was generated once per job.**
   - LLMs give different code each time they are asked. Our plan was to generate every job 3 times and report a pass rate. Because we started late, each of the 12 jobs was generated only once, with one model.
   - All 12 passed on the first try (attempt 0, no fix attempts needed). With one sample per job, we cannot say how often the same prompt gives correct code; a second generation might fail. The result also only holds for the model and the prompts we used.
5. **Data sizes are small compared with the cluster memory.** The largest set (10 GB) fits in the total memory of 3 workers (36 GB). We did not test data that is bigger than memory, where spilling to disk matters more. The optional 20–30 GB size was dropped.
6. **Language difference.**
   - The MapReduce jobs are in Java, while the Spark jobs are in Python. Spark itself runs in the JVM. Our Python functions in RDD jobs (and in Python UDFs) run in separate Python worker processes, which have to exchange data with the JVM ([PySpark debugging guide](https://spark.apache.org/docs/latest/api/python/development/debugging.html)). DataFrame jobs without UDFs, like our final DataFrame version, mostly avoid this, because the DataFrame operations run inside Spark.
   - Part of the RDD vs DataFrame vs MapReduce difference therefore comes from the language, not only from the framework.
7. **Only 3 timed runs per job.** At 5 and 10 GB the timed runs of one job differ by 3% on average (at most 10%). At 1 GB they differ by up to 25%, because the jobs are short (20–60 s) and small delays matter more. We report the median to reduce this effect.
8. **One dataset and one machine.** All results are for one dataset (NYC Yellow Taxi trips), four tasks and one hardware setup.
