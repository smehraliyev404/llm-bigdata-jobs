#!/usr/bin/env bash
# Runs INSIDE the client container. Use scripts/bench.sh instead of calling this directly.
set -uo pipefail
TASK=$1 IMPL=$2 AUTHOR=$3 SIZE=$4 OUT=$5; shift 5
case "$IMPL"   in mr|rdd|df|df_udf) ;; *) echo "IMPL must be mr, rdd, df or df_udf"; exit 2 ;; esac
case "$AUTHOR" in hand|llm)  ;; *) echo "AUTHOR must be hand or llm"; exit 2 ;; esac

CSV=/results/runtimes.csv
LOGDIR=/results/logs
mkdir -p "$LOGDIR"
[ -f "$CSV" ] || echo "time,task,impl,author,size,workers,run,seconds,exit_code,yarn_app,log" > "$CSV"

hdfs dfsadmin -safemode wait > /dev/null 2>&1     # HDFS is read-only for ~30 s after a restart
WORKERS=$(hdfs dfsadmin -report -live 2>/dev/null | grep -oP 'Live datanodes \(\K[0-9]+')
NAME="${TASK}_${IMPL}_${AUTHOR}_${SIZE}_w${WORKERS}"
echo "== $NAME: $WARMUP warm-up + $RUNS timed run(s)"

times=()
for ((i = 1 - WARMUP; i <= RUNS; i++)); do
  if (( i <= 0 )); then run=warmup; else run=$i; fi
  log="$LOGDIR/${NAME}_$(date +%m%d-%H%M%S)_run-${run}.log"
  hdfs dfs -rm -r -f -skipTrash "$OUT" > /dev/null 2>&1     # not timed

  start=$(date +%s.%N)
  "$@" > "$log" 2>&1 < /dev/null
  rc=$?
  end=$(date +%s.%N)

  secs=$(awk -v s="$start" -v e="$end" 'BEGIN { printf "%.1f", e - s }')
  app=$(grep -oE 'application_[0-9]+_[0-9]+' "$log" | head -1)
  echo "$(date -Iseconds),$TASK,$IMPL,$AUTHOR,$SIZE,$WORKERS,$run,$secs,$rc,$app,$(basename "$log")" >> "$CSV"
  echo "   run $run: $secs s (exit $rc)"
  if (( rc != 0 )); then
    echo "FAILED. Last lines of $log:"; tail -n 15 "$log"; exit 1
  fi
  if (( i > 0 )); then times+=("$secs"); fi
done

median=$(printf '%s\n' "${times[@]}" | sort -n |
  awk '{ a[NR] = $1 } END { if (NR % 2) print a[(NR + 1) / 2]; else printf "%.1f\n", (a[NR / 2] + a[NR / 2 + 1]) / 2 }')
echo "== $NAME median: $median s   (output kept in $OUT for the correctness check)"
