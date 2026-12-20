# Can LLMs Write Big Data Jobs? MapReduce vs Spark

INFT 4836 Intro to Big Data Analytics, Group 5, ADA University (Fall 2026).

We compare **MapReduce**, **Spark RDD** and **Spark DataFrame** on 4 tasks (filter, aggregation, join, top-N):

- **RQ1 Performance:** runtime at 1, 5 and 10 GB, and with 1 vs 3 DataNodes
- **RQ2 Developer effort:** lines of code and time spent
- **RQ3 LLM code:** do LLM-generated versions of the same jobs run, give correct output, and how fast are they?

## Results in short

All numbers are medians of 3 timed runs on 3 workers (`results/runtimes.csv`).

- **RQ1 Performance:** among our hand-written jobs, Spark DataFrame is the fastest on all 4 tasks at 10 GB. At 1 GB MapReduce wins tasks a–c, because Spark's start-up time dominates short jobs. Going from 1 to 3 workers gives a 1.3–2.4× speed-up, not 3×. Rewriting the DataFrame jobs without Python UDFs made them 1.5–3.2× faster.
- **RQ2 Developer effort:** the LLM versions are longer than ours for MapReduce and RDD, shorter for DataFrame (`effort/rq2_table.csv`). Time spent on the hand-written jobs: MapReduce 315 min, RDD 295 min, DataFrame 265 min (`effort/time-log.csv`).
- **RQ3 LLM code:** all 12 LLM-generated jobs ran and gave output identical to ours on the first try (`results/correctness.csv`). At 10 GB they were faster than ours for MapReduce and RDD on tasks b–d, and slower on every DataFrame task.

## Folders

| Folder | What is in it |
|---|---|
| `cluster/` | Docker cluster (Hadoop 3.4.3 + Spark 3.5.10, Java 11) and the run/benchmark scripts. See [cluster/README.md](cluster/README.md). `cluster/plans/` = the lists of benchmark runs |
| `data-prep/` | Script that builds the 1/5/10 GB CSV sets from the NYC taxi data. See [data-prep/DATA.md](data-prep/DATA.md) |
| `data/` | Zone lookup and a 1,000-row sample. The full data is not in git; see [data/README.md](data/README.md) |
| `jobs/mr/src/` | Our MapReduce jobs (Java source). Built into `jobs/mr/tasks.jar` by `cluster/scripts/build-mr.sh` |
| `jobs/rdd/` | Our Spark RDD jobs: `task_a.py` ... `task_d.py` |
| `jobs/df/` | Our Spark DataFrame jobs (final version, built-in functions only) |
| `jobs/df_udf/` | First version of our DataFrame jobs, with Python UDFs (kept for the comparison) |
| `jobs/llm/` | LLM-generated versions of all 12 jobs (`mr/`, `rdd/`, `df/`) |
| `llm/` | The prompts (`prompts/`) and the generation log (`llm_log.csv`) |
| `results/` | Benchmark runtimes (`runtimes.csv`), correctness checks, reference outputs, UI screenshots, insight charts. See [results/README.md](results/README.md) |
| `effort/` | Time log and lines-of-code analysis for RQ2. See [effort/README.md](effort/README.md) |
| `analysis/` | Business insights script and charts. See [analysis/README.md](analysis/README.md) |
| `report/` | Report sections (experimental setup, business insights) and architecture diagrams |

## Dataset

NYC TLC Yellow Taxi trip records, January 2022 onwards ([source](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)), as plain CSV with 19 columns. We used three nested sizes: 1 GB (about 11.4 M trips), 5 GB (57.4 M) and 10 GB (115.6 M). The full data is too big for git: `data-prep/prepare_data.py` rebuilds it, and `data-prep/MANIFEST.csv` lists every part so the rebuild can be checked. `data/` has the zone lookup and a 1,000-row sample to try the jobs. See [data/README.md](data/README.md).

## Rules for our own (hand-written) code

1. No AI-generated code. Docs, lab code and Stack Overflow are fine; AI may explain errors. Log both in `effort/time-log.csv`.
2. Input and output paths come from command-line arguments, never hard-coded.
3. No file or folder names starting with `_` or `.` (MapReduce skips them).
4. Same output for every version of a task: same columns and sorting, averages rounded to 2 decimals, same rules for empty/bad rows.
5. Code freeze: Thu 10 Dec, tagged `code-freeze` in git. After that, only the DataFrame jobs were rewritten, to remove the Python UDFs. The first version is kept in `jobs/df_udf/`.

## Quick start

```bash
cd cluster
./scripts/download.sh           # once: Hadoop + Spark (~900 MB)
./scripts/start.sh              # laptop (lab: ./scripts/start.sh workstation 3)
./scripts/load-data.sh trips_1gb /data/1gb
./scripts/load-data.sh zones /data/lookup   # zone lookup, needed by task c
./scripts/build-mr.sh           # compile jobs/mr/src -> jobs/mr/tasks.jar
./scripts/bench.sh a df hand 1gb /out/a_df_hand spark-submit /jobs/df/task_a.py hdfs:///data/1gb /out/a_df_hand
```

## Team

| Member | Role |
|---|---|
| Said Mehraliyev | Cluster & benchmarks |
| Zahra Shahbazli | Data & LLM code (RQ3) |
| Jamil Akbarov | MapReduce + developer effort (RQ2) |
| Zhala Tanriverdi | Spark RDD + business insights |
| Elnama Mammadova | Spark DataFrame + RQ1 + report |
