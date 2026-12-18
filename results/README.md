# results/

| File / folder | What it is |
|---|---|
| `runtimes.csv` | One row per benchmark run (written by `cluster/scripts/bench.sh`): time, task, impl (`mr`, `rdd`, `df`, `df_udf`), author (`hand`, `llm`), size, workers, run (`warmup`, 1–3), seconds, exit code, YARN application ID, log file name. The report uses the median of runs 1–3 |
| `correctness.csv` | One row per output check (`cluster/scripts/check_output.py`): PASS/FAIL, expected and actual row counts, first difference |
| `reference/` | Reference outputs of the hand-written MapReduce jobs on the 1 GB set (`a_1gb` ... `d_1gb`). Every other version is checked against these |
| `*.out` | Console output of each benchmark plan (`cluster/plans/<name>.txt`): every run with its time and exit code |
| `screenshots/` | HDFS, YARN and Spark web UIs during the 1-worker test (RDD task b) |
| `insights/` | Business insight charts made from `reference/` by `analysis/business_insights.py` |
| `task_*_sample.csv` | Outputs of tasks a–d on the 50 MB development sample |

The full job logs (`logs/`) are not in git because of their size.
