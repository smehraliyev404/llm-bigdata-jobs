#!/usr/bin/env bash
# Compile MapReduce Java code into a jar INSIDE the client container (it has Java 11 + Hadoop 3.4.3),
# so nobody needs Hadoop installed on their laptop.
#   ./scripts/build-mr.sh            jobs/mr/src/**/*.java     -> jobs/mr/tasks.jar
#   ./scripts/build-mr.sh llm/mr     jobs/llm/mr/src/**/*.java -> jobs/llm/mr/tasks.jar
# Run a class from it:  hadoop jar /jobs/mr/tasks.jar <ClassName> <input> <output>
#   (with a package: hadoop jar /jobs/mr/tasks.jar group5.TaskA ...)
set -euo pipefail
cd "$(dirname "$0")/.."
DIR=${1:-mr}
ENVF=$(cat .current-env 2>/dev/null || echo .env)
docker compose --env-file "$ENVF" exec -T client bash -c '
  set -e
  cd "/jobs/$1"
  files=$(find src -name "*.java")
  [ -n "$files" ] || { echo "No .java files in jobs/$1/src"; exit 1; }
  rm -rf /tmp/mr-build && mkdir -p /tmp/mr-build
  javac -cp "$(hadoop classpath)" -d /tmp/mr-build $files
  jar cf tasks.jar -C /tmp/mr-build .
  echo "Built jobs/$1/tasks.jar with:"; jar tf tasks.jar | grep "\.class$" | grep -v "\\$" | sed "s/\.class$//; s#/#.#g; s/^/  /"
' _ "$DIR"
