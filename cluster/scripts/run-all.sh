#!/usr/bin/env bash
# Run a whole list of benchmarks (e.g. overnight). Each line of the plan file = the arguments of bench.sh.
# A failed job is skipped, the rest still run. Summary at the end.
#   ./scripts/run-all.sh plans/smoke.txt
#   nohup ./scripts/run-all.sh plans/night1.txt > ../results/night1.out 2>&1 &     (keeps running after logout)
set -uo pipefail
cd "$(dirname "$0")/.."
PLAN=${1:?usage: ./scripts/run-all.sh plans/<file>.txt}
ok=0; failed=()
echo "== $(date '+%a %H:%M') start $PLAN"
while IFS= read -r line; do
  [[ -z "${line// }" || "$line" == \#* ]] && continue
  read -ra args <<< "$line"
  if ./scripts/bench.sh "${args[@]}" < /dev/null; then ok=$((ok + 1)); else failed+=("$line"); fi
done < "$PLAN"
echo "== $(date '+%a %H:%M') done: $ok ok, ${#failed[@]} failed"
for f in "${failed[@]+"${failed[@]}"}"; do echo "   FAILED: $f"; done
