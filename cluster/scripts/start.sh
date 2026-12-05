#!/usr/bin/env bash
# Start (or restart) the cluster, wait until every node is up, then run the smoke test.
#   ./scripts/start.sh                          laptop, 1 worker
#   ./scripts/start.sh workstation 3            lab, 3 workers
#   ./scripts/start.sh workstation 1 --reset    wipe HDFS first (needed when the number of workers changes)
# SKIP_SMOKE=1 ./scripts/start.sh ...           start without the smoke test
set -euo pipefail
cd "$(dirname "$0")/.."

WHERE=${1:-laptop}; WORKERS=${2:-1}; RESET=${3:-}
case "$WHERE" in
  laptop)      ENVF=.env ;;
  workstation) ENVF=workstation.env ;;
  *) echo "First argument must be 'laptop' or 'workstation'"; exit 1 ;;
esac
dc() { docker compose --env-file "$ENVF" "$@"; }
mkdir -p ../jobs ../data ../results

# With replication 1, changing the number of workers loses or strands HDFS blocks -> start from empty HDFS
EXISTING=$(dc ps -aq worker 2>/dev/null | wc -l | tr -d ' ')
if [ "$RESET" = "--reset" ]; then
  echo "== Reset: removing containers and ALL HDFS data"
  dc down -v
elif [ "$EXISTING" -gt 0 ] && [ "$EXISTING" != "$WORKERS" ]; then
  echo "The cluster has $EXISTING worker(s), you asked for $WORKERS."
  echo "Run again with --reset (deletes HDFS data; load the data again afterwards)."
  exit 1
fi

echo "$ENVF" > .current-env          # bench.sh / load-data.sh use the same settings file

# Build only if the image is missing (every rebuild leaves GBs of build cache). Force a rebuild with REBUILD=1.
IMAGE=bigdata-proj:hadoop3.4.3-spark3.5.10
if [ "${REBUILD:-0}" = 1 ] || ! docker image inspect "$IMAGE" > /dev/null 2>&1; then
  echo "== Building the image (5-10 min the first time)"
  dc build
  docker builder prune -f > /dev/null      # drop the leftover build cache
fi

echo "== Starting with $ENVF and $WORKERS worker(s)"
dc up -d --scale worker="$WORKERS"

echo "== Waiting for HDFS, YARN and $WORKERS worker(s) (can take 1-2 min)"
READY=0
for _ in $(seq 1 60); do
  if dc exec -T client bash -c '
       hdfs dfsadmin -safemode get 2>/dev/null | grep -q OFF &&
       hdfs dfs -test -e /spark/spark-libs.zip &&
       [ "$(hdfs dfsadmin -report -live 2>/dev/null | grep -oP "Live datanodes \(\K[0-9]+")" = "$1" ] &&
       [ "$(yarn node -list 2>/dev/null | grep -oP "Total Nodes:\K[0-9]+")" = "$1" ]' _ "$WORKERS" >/dev/null 2>&1
  then READY=1; break; fi
  sleep 5
done
if [ "$READY" != 1 ]; then
  echo "Cluster is NOT ready after 5 min."
  dc exec -T client yarn node -list -all 2>/dev/null | grep -E "UNHEALTHY|LOST" &&
    echo "A node is UNHEALTHY: usually the Docker disk is >90% full (check: docker system df; fix: docker builder prune)."
  echo "Logs: docker compose logs namenode worker client"
  exit 1
fi
echo "== Cluster ready: $WORKERS DataNode(s), $WORKERS NodeManager(s)"

if [ "${SKIP_SMOKE:-0}" != 1 ]; then
  dc exec -T client bash /smoke-test/run.sh
fi
echo "UIs: HDFS http://localhost:19870  YARN http://localhost:18088  History http://localhost:19888"
