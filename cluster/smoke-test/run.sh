#!/usr/bin/env bash
# Checks HDFS, MapReduce on YARN and Spark on YARN. Run with:
#   docker compose exec client bash /smoke-test/run.sh
set -euo pipefail

echo "== 1. HDFS: live DataNodes"
hdfs dfsadmin -report | grep -E "Live datanodes"

echo "== 2. YARN: NodeManagers"
yarn node -list 2>/dev/null | grep -E "Total Nodes|RUNNING"

echo "== 3. Put a test file into HDFS"
hdfs dfs -mkdir -p /smoke
hdfs dfs -put -f $HADOOP_HOME/LICENSE.txt /smoke/input.txt
hdfs dfs -ls /smoke

echo "== 4. MapReduce WordCount on YARN"
hdfs dfs -rm -r -f -skipTrash /smoke/mr-out
hadoop jar $HADOOP_HOME/share/hadoop/mapreduce/hadoop-mapreduce-examples-*.jar \
  wordcount /smoke/input.txt /smoke/mr-out 2>&1 | grep -E "completed successfully|Job .* failed|ERROR" || true
hdfs dfs -cat /smoke/mr-out/part-r-00000 | sort -k2 -nr | head -3

echo "== 5. PySpark WordCount on YARN"
spark-submit /smoke-test/wordcount.py hdfs:///smoke/input.txt 2>&1 | grep -vE "^[0-9]{2}/[0-9]{2}/[0-9]{2} |WARN|INFO|^\s" || true

echo "== Smoke test finished"
