# One image for every node: Hadoop 3.4.3 + Spark 3.5.10 on Java 11 (Ubuntu 22.04)

# --- Stage 1: unpack the tarballs (this stage is thrown away, so the tarballs do not end up in the image)
FROM eclipse-temurin:11-jdk-jammy AS unpack
RUN apt-get update && apt-get install -y --no-install-recommends zip && rm -rf /var/lib/apt/lists/*
ARG HADOOP_VERSION=3.4.3
ARG SPARK_VERSION=3.5.10
# Tarballs come from scripts/download.sh (no download inside the build)
COPY downloads/hadoop-${HADOOP_VERSION}.tar.gz downloads/spark-${SPARK_VERSION}-bin-hadoop3.tgz /tmp/
RUN tar -xzf /tmp/hadoop-${HADOOP_VERSION}.tar.gz -C /opt \
 && mv /opt/hadoop-${HADOOP_VERSION} /opt/hadoop \
 # not needed: docs and the cloud-storage connectors (AWS/Azure SDKs, ~0.6 GB)
 && rm -rf /opt/hadoop/share/doc /opt/hadoop/share/hadoop/tools/lib \
 && tar -xzf /tmp/spark-${SPARK_VERSION}-bin-hadoop3.tgz -C /opt \
 && mv /opt/spark-${SPARK_VERSION}-bin-hadoop3 /opt/spark \
 && (cd /opt/spark/jars && zip -q -r -0 /opt/spark-libs.zip .)

# --- Stage 2: the real image
FROM eclipse-temurin:11-jdk-jammy
RUN apt-get update \
 && apt-get install -y --no-install-recommends python3 procps gettext-base \
 && rm -rf /var/lib/apt/lists/* \
 && ln -sf /usr/bin/python3 /usr/bin/python

ENV HADOOP_HOME=/opt/hadoop \
    SPARK_HOME=/opt/spark \
    HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop \
    YARN_CONF_DIR=/opt/hadoop/etc/hadoop \
    PYSPARK_PYTHON=python3 \
    PATH=$PATH:/opt/hadoop/bin:/opt/hadoop/sbin:/opt/spark/bin

COPY --from=unpack /opt/hadoop /opt/hadoop
COPY --from=unpack /opt/spark /opt/spark
COPY --from=unpack /opt/spark-libs.zip /opt/spark-libs.zip

# Config templates; entrypoint.sh fills in the ${VARIABLES} from .env / workstation.env
COPY conf/ /opt/conf-templates/
COPY scripts/entrypoint.sh /entrypoint.sh
RUN chmod +x /entrypoint.sh && mkdir -p /data

ENTRYPOINT ["/entrypoint.sh"]
