# Group 5 cluster: Hadoop 3.4.3 + Spark 3.5.10 (Java 11) in Docker

One Docker image for every node. The same setup runs on a laptop (small) and on the lab workstation (big); only the settings file changes.

| Container | What it runs | UI |
|---|---|---|
| `namenode` | HDFS NameNode | http://localhost:19870 |
| `worker` (×N) | DataNode + NodeManager = one "node" | – |
| `resourcemanager` | YARN ResourceManager | http://localhost:18088 |
| `historyserver` | MapReduce JobHistory | http://localhost:19888 |
| `client` | Edge node: we submit every job from here | – |

Ports are 1xxxx (not 9870/8088) so this cluster can run next to the class lab cluster.

## 1. First time: download Hadoop and Spark (~900 MB)

```bash
./scripts/download.sh
```

This puts both tarballs into `downloads/` and checks their SHA-512. **Copy the whole `cluster/` folder (with `downloads/`) to a USB drive for the lab**, so the workstation does not need to download Hadoop and Spark again.

The build on the workstation still needs internet for the Java base image (~600 MB) and `apt-get install python3`. If the lab has no internet, build an x86 image on a laptop and carry it on the USB drive:

```bash
docker buildx build --platform linux/amd64 -t bigdata-proj:hadoop3.4.3-spark3.5.10 --load .
docker save bigdata-proj:hadoop3.4.3-spark3.5.10 | gzip > bigdata-proj.tar.gz   # on the laptop
docker load < bigdata-proj.tar.gz                                                # on the workstation
```

(The image is built for the machine's own CPU. A Mac M-chip builds ARM, the workstation needs x86, so normally just build it again on the workstation.)

## 2. Start (one command)

```bash
./scripts/start.sh                         # laptop: 1 small worker (.env)
./scripts/start.sh workstation 3           # lab: 3 workers, 4 cores / 12 GB each (workstation.env)
./scripts/start.sh workstation 1 --reset   # change the number of workers: wipes HDFS, load data again
```

It builds the image only if it does not exist yet (`REBUILD=1 ./scripts/start.sh ...` after changing the Dockerfile or `conf/`), starts everything, waits until all DataNodes and NodeManagers are up, and then runs the smoke test (HDFS put, MapReduce WordCount and PySpark WordCount on YARN). The last lines should be the top 5 words and `Executors ran on YARN, master = yarn`.
Tested on a MacBook (Apple Silicon, Docker Desktop) on 5 Dec 2026: start + smoke test in about 75 s; load-data, bench and run-all also tested.

**Laptop disk:** the image is about 3.4 GB. If the build fails with "no space left on device", or a node is `UNHEALTHY` (YARN stops using a node when its disk is over 90% full), increase Docker Desktop → Settings → Resources → Disk usage limit, or run `docker builder prune` (deletes only the build cache).

## 3. Load data

Put the files in `data/` (for example `data/trips_5gb/`), then:

```bash
./scripts/load-data.sh trips_5gb /data/5gb
./scripts/load-data.sh zones /data/lookup      # zone lookup, needed by task c
```

It copies the files into HDFS and shows how much each worker holds.
**Never start a file or folder name with `_` or `.`**: MapReduce treats those as hidden and says "Input path does not exist".

## 4. Build the MapReduce jobs

MapReduce code goes into `jobs/mr/src/` as `.java` files. Compile it inside the client container (Java 11 + Hadoop 3.4.3 are already there):

```bash
./scripts/build-mr.sh            # jobs/mr/src     -> jobs/mr/tasks.jar
./scripts/build-mr.sh llm/mr     # jobs/llm/mr/src -> jobs/llm/mr/tasks.jar
```

Then run a class with `hadoop jar /jobs/mr/tasks.jar TaskA <input> <output>`.

## 5. Benchmarks

One job: 1 warm-up run (not counted) + 3 timed runs. The output folder is deleted before every run, and the median is printed.

```bash
./scripts/bench.sh TASK IMPL AUTHOR SIZE HDFS_OUT  command ...
./scripts/bench.sh a df hand 5gb /out/a_df_hand  spark-submit /jobs/df/task_a.py hdfs:///data/5gb /out/a_df_hand
./scripts/bench.sh a mr hand 5gb /out/a_mr_hand  hadoop jar /jobs/mr/tasks.jar TaskA /data/5gb /out/a_mr_hand
```

- `IMPL` is `mr`, `rdd`, `df` or `df_udf`; `AUTHOR` is `hand` or `llm`. The number of workers is detected automatically.
- Every run, including the warm-up, becomes one row in `results/runtimes.csv`: task, impl, author, size, workers, run, seconds, exit code and YARN application id. The full job output goes to `results/logs/`.
- The output of the last run stays in `HDFS_OUT` for the correctness check.
- If a run fails, the script stops and prints the end of the log.
- Spark uses dynamic allocation: like MapReduce, it asks YARN for as many 1-core executors as it has tasks, up to the size of the cluster. Without this, Spark uses only 2 executors and waits 30 s at startup (seen in testing: 35 s → 12.5 s for the same small job).

Many jobs (for example overnight): write one `bench.sh` argument line per job into a plan file, then

```bash
./scripts/run-all.sh plans/smoke.txt                                       # small test plan
nohup ./scripts/run-all.sh plans/night.txt > ../results/night.out 2>&1 &   # keeps running after you log out
```

A failed job is skipped, and the summary at the end lists it. Plan lines cannot have spaces inside one argument.

Manual work on the edge node:

```bash
docker compose exec client bash        # shell on the edge node
hdfs dfs -ls /data
```

Folders shared with the client container:

| In the repo | In `client` |
|---|---|
| `jobs/` | `/jobs` (our code) |
| `data/` | `/local-data` (input files) |
| `results/` | `/results` (runtimes.csv, logs) |

## 6. Stop / reset

```bash
docker compose stop                    # pause, keeps HDFS data (start again with ./scripts/start.sh ...)
docker compose down                    # remove containers, keeps NameNode volume
docker compose down -v                 # full reset: deletes all HDFS data
```

## Settings that must stay the same for all benchmark runs

Both files (`.env`, `workstation.env`) contain:

- `WORKER_CPUS`, `WORKER_MEM`: Docker limit per worker, so each worker behaves like a small real machine.
- `NM_MEMORY_MB = NM_VCORES × CONTAINER_MB`: each node runs at most one task per core.
- `CONTAINER_MB`: one MapReduce task = one Spark executor (1 core, same memory), for a fair comparison.
- `HDFS_REPLICATION=1`: the same for every run.

**Changing the number of workers (1 vs 3):** `./scripts/start.sh workstation 1 --reset`, then load the data again. Otherwise the blocks sit on the old nodes. `start.sh` refuses to change the worker count without `--reset`.

**Same conditions for every run:** nothing else heavy runs on the machine during benchmarks. The warm-up run fills the OS file cache, so every timed run starts from the same (warm) state.

## Versions

- Java: Eclipse Temurin 11 (`eclipse-temurin:11-jdk-jammy`), Python 3.10.
- Hadoop 3.4.3 runs on Java 8/11. Hadoop 3.5 needs Java 17 on the server, and Spark 4 needs Java 17, which was too risky to set up in one week.
- Spark 3.5.10, built for Hadoop 3.
- Spark jars are uploaded to HDFS once (`/spark/spark-libs.zip`), so a job does not re-upload them each time. Otherwise every Spark run would include about 250 MB of upload time.

**Emergency fallback:** if this does not start on the workstation, use the class lab cluster (`big data/labs/docker-hadoop`, Hadoop 3.2.1, Java 8) and add Spark 3.5. Mention the older versions in the report.
