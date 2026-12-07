#!/usr/bin/env bash
# Correctness check of one job output in HDFS against a saved reference output.
#
# 1) Save a reference once (e.g. the hand-written DataFrame output, after the team agrees it is right):
#      ./scripts/check.sh --save-ref /out/a_df_hand a_1gb
#    -> project/results/reference/a_1gb/  (copied out of HDFS, so later benchmark runs cannot delete it)
#
# 2) Check any output against it (extra options go to check_output.py):
#      ./scripts/check.sh /out/a_mr_hand a_1gb
#      ./scripts/check.sh /out/d_rdd_llm a_1gb --ordered --label d_rdd_llm_try1
#    Every check is appended to project/results/correctness.csv.
#
# Options: --ordered (top-N), --tol 0.01, --actual-header, --ignore-case, --label NAME  (see check_output.py -h)
set -euo pipefail
cd "$(dirname "$0")/.."
ENVF=$(cat .current-env 2>/dev/null || echo .env)
dc() { docker compose --env-file "$ENVF" exec -T client bash -c "$@"; }

if [ "${1:-}" = "--save-ref" ]; then
  [ $# -eq 3 ] || { sed -n '2,16p' "$0"; exit 2; }
  dc 'set -e
      rm -rf "/results/reference/$2"; mkdir -p "/results/reference/$2"
      hdfs dfs -get "$1/part-*" "/results/reference/$2/"
      echo "Saved reference $2: $(cat /results/reference/$2/part-* | wc -l) rows"' _ "$2" "$3"
  exit 0
fi

[ $# -ge 2 ] || { sed -n '2,16p' "$0"; exit 2; }
OUT=$1 REF=$2; shift 2
dc 'set -e
    tmp=$(mktemp -d); trap "rm -rf $tmp" EXIT
    hdfs dfs -get "$1/part-*" "$tmp/" 2>/dev/null || { echo "FAIL  no part-* files in $1"; exit 1; }
    out=$1 ref=$2; shift 2
    python3 /scripts/check_output.py "/results/reference/$ref" "$tmp" --label "$out" --log /results/correctness.csv "$@"' \
  _ "$OUT" "$REF" "$@"
