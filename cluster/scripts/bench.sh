#!/usr/bin/env bash
# Time one job: 1 warm-up run (not counted) + 3 timed runs, median printed.
# Every run is saved as one row in project/results/runtimes.csv, its full output in project/results/logs/.
#
#   ./scripts/bench.sh TASK IMPL AUTHOR SIZE HDFS_OUT  command ...
#     TASK     a | b | c | d (or any short name)
#     IMPL     mr | rdd | df
#     AUTHOR   hand | llm
#     SIZE     label of the input, e.g. 1gb 5gb 10gb
#     HDFS_OUT the job's output folder; deleted before every run
#
#   ./scripts/bench.sh a df hand 5gb /out/a_df_hand \
#       spark-submit /jobs/df/task_a.py hdfs:///data/5gb /out/a_df_hand
#   ./scripts/bench.sh a mr hand 5gb /out/a_mr_hand \
#       hadoop jar /jobs/mr/tasks.jar TaskA /data/5gb /out/a_mr_hand
#
# RUNS=5 WARMUP=0 ./scripts/bench.sh ...   to change the number of runs
set -euo pipefail
cd "$(dirname "$0")/.."
[ $# -ge 6 ] || { sed -n '2,18p' "$0"; exit 1; }
ENVF=$(cat .current-env 2>/dev/null || echo .env)
mkdir -p ../results
docker compose --env-file "$ENVF" exec -T -e RUNS="${RUNS:-3}" -e WARMUP="${WARMUP:-1}" \
  client bash /scripts/bench-in-client.sh "$@"
