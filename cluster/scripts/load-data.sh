#!/usr/bin/env bash
# Copy a file or folder from project/data/ into HDFS and show how it is spread over the workers.
#   ./scripts/load-data.sh <file or folder in project/data> <HDFS folder>
#   ./scripts/load-data.sh trips_5gb /data/5gb      (puts the folder's files into /data/5gb)
set -euo pipefail
cd "$(dirname "$0")/.."
[ $# -eq 2 ] || { sed -n '2,4p' "$0"; exit 1; }
ENVF=$(cat .current-env 2>/dev/null || echo .env)

docker compose --env-file "$ENVF" exec -T client bash -c '
  set -e
  if [ -d "/local-data/$1" ]; then src=("/local-data/$1"/*); else src=("/local-data/$1"); fi
  hdfs dfs -mkdir -p "$2"
  echo "Copying ${#src[@]} file(s) into $2 ..."
  hdfs dfs -put -f "${src[@]}" "$2"/
  hdfs dfs -du -s -h "$2"
  hdfs fsck "$2" 2>/dev/null | grep -E "Total blocks|Status" || true
  echo "Space used per worker:"
  hdfs dfsadmin -report -live 2>/dev/null | awk "/^Live datanodes/ {f=1} f && /^(Hostname|DFS Used:)/"
' _ "$1" "$2"
