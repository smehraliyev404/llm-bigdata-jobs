# Can LLMs Write Big Data Jobs? MapReduce vs Spark

INFT 4836 Intro to Big Data Analytics, Group 5, ADA University (Fall 2026).

We compare **MapReduce**, **Spark RDD** and **Spark DataFrame** on 4 tasks (filter, aggregation, join, top-N):

- **RQ1 Performance:** runtime at 1, 5 and 10 GB, and with 1 vs 3 DataNodes
- **RQ2 Developer effort:** lines of code and time spent
- **RQ3 LLM code:** do LLM-generated versions of the same jobs run, give correct output, and how fast are they?

Full plan: [INFT4836_project_plan.md](INFT4836_project_plan.md)

## Folders

| Folder | What is in it |
|---|---|
| `cluster/` | Docker cluster (Hadoop 3.4.3 + Spark 3.5.10, Java 11) and the run/benchmark scripts. See [cluster/README.md](cluster/README.md) |
| `jobs/mr/src/` | Our MapReduce jobs (Java source). Built into `jobs/mr/tasks.jar` by `cluster/scripts/build-mr.sh` |
| `jobs/rdd/` | Our Spark RDD jobs: `task_a.py` ... `task_d.py` |
| `jobs/df/` | Our Spark DataFrame jobs: `task_a.py` ... `task_d.py` |
| `jobs/llm/` | LLM-generated jobs. **Not in git until the code freeze** (Tue 8 Dec evening) |
| `data/` | Dataset files (not in git). See [data/README.md](data/README.md) |
| `results/` | `runtimes.csv` from the benchmarks (logs are not in git) |
| `effort/` | Time log for RQ2. See [effort/README.md](effort/README.md) |

## Rules for our own (hand-written) code

1. No AI-generated code. Docs, lab code and Stack Overflow are fine; AI may explain errors. Log both in `effort/time-log.csv`.
2. Input and output paths come from command-line arguments, never hard-coded.
3. No file or folder names starting with `_` or `.` (MapReduce skips them).
4. Same output for every version of a task: same columns and sorting, averages rounded to 2 decimals, same rules for empty/bad rows.
5. Code freeze: Tue 8 Dec evening, tagged `code-freeze` in git. After that only bug fixes for wrong output.

## Quick start

```bash
cd cluster
./scripts/download.sh           # once: Hadoop + Spark (~900 MB)
./scripts/start.sh              # laptop (lab: ./scripts/start.sh workstation 3)
./scripts/load-data.sh 1gb /data/1gb
./scripts/build-mr.sh           # compile jobs/mr/src -> jobs/mr/tasks.jar
./scripts/bench.sh a df hand 1gb /out/a_df_hand spark-submit /jobs/df/task_a.py hdfs:///data/1gb /out/a_df_hand
```

## Team

| Member | Role |
|---|---|
| Member 1 | Cluster & benchmarks |
| Member 2 | Data & LLM code (RQ3) |
| Member 3 | MapReduce + developer effort (RQ2) |
| Member 4 | Spark RDD + business insights |
| Member 5 | Spark DataFrame + RQ1 + report |

Members: Jamil Akbarov, Elnama Mammadova, Said Mehraliyev, Zahra Shahbazli, Zhala Tanriverdi.
