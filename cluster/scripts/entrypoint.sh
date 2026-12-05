#!/usr/bin/env bash
# Starts one node. ROLE = namenode | resourcemanager | historyserver | worker | client
set -euo pipefail

# 1. Fill the config templates with the values from .env
: "${HDFS_REPLICATION:?}" "${NM_MEMORY_MB:?}" "${NM_VCORES:?}" "${CONTAINER_MB:?}" "${JAVA_HEAP_MB:?}" "${SPARK_OVERHEAD_MB:?}"
VARS='${HDFS_REPLICATION} ${NM_MEMORY_MB} ${NM_VCORES} ${CONTAINER_MB} ${JAVA_HEAP_MB} ${SPARK_OVERHEAD_MB}'
for f in core-site.xml hdfs-site.xml yarn-site.xml mapred-site.xml; do
  envsubst "$VARS" < /opt/conf-templates/$f > $HADOOP_CONF_DIR/$f
done
envsubst "$VARS" < /opt/conf-templates/spark-defaults.conf > $SPARK_HOME/conf/spark-defaults.conf

# 2. Start the daemon(s) for this role
case "$ROLE" in
  namenode)
    if [ ! -d /data/nn/current ]; then
      hdfs namenode -format -force -nonInteractive
    fi
    exec hdfs namenode
    ;;
  resourcemanager)
    exec yarn resourcemanager
    ;;
  historyserver)
    exec mapred historyserver
    ;;
  worker)
    # one worker = one "node": DataNode (storage) + NodeManager (compute)
    hdfs --daemon start datanode
    exec yarn nodemanager
    ;;
  client)
    # edge node: we submit all jobs from here
    echo "Waiting for HDFS ..."
    until hdfs dfsadmin -safemode get 2>/dev/null | grep -q OFF; do sleep 3; done
    hdfs dfs -mkdir -p /spark /spark-logs /data /out
    if ! hdfs dfs -test -e /spark/spark-libs.zip; then
      hdfs dfs -put /opt/spark-libs.zip /spark/spark-libs.zip
    fi
    echo "Cluster ready."
    exec sleep infinity
    ;;
  *)
    echo "Unknown ROLE: $ROLE"; exit 1
    ;;
esac
