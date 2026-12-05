#!/usr/bin/env bash
# Downloads Hadoop and Spark once into cluster/downloads and checks the SHA-512.
# Copy this folder to a USB drive so the lab machine does not have to download them again.
set -euo pipefail

HADOOP_VERSION=3.4.3
SPARK_VERSION=3.5.10
MIRROR=https://dlcdn.apache.org
ARCHIVE=https://archive.apache.org/dist   # fallback when a version leaves dlcdn

cd "$(dirname "$0")/../downloads"

get() {
  local path=$1 file
  file=$(basename "$path")
  if [ ! -f "$file" ]; then
    echo "Downloading $file ..."
    curl -fL -o "$file" "$MIRROR/$path" || curl -fL -o "$file" "$ARCHIVE/$path"
  fi
  curl -fsL -o "$file.sha512" "$MIRROR/$path.sha512" || curl -fsL -o "$file.sha512" "$ARCHIVE/$path.sha512"
  # Apache .sha512 files come in two formats, so compare only the hash itself
  expected=$(tr -d '\n ' < "$file.sha512" | grep -oiE '[0-9a-f]{128}' | tr 'A-F' 'a-f')
  actual=$(shasum -a 512 "$file" | cut -d' ' -f1)
  if [ "$expected" != "$actual" ]; then
    echo "Checksum FAILED for $file (delete it and run again)"; exit 1
  fi
  echo "OK  $file"
}

get hadoop/common/hadoop-$HADOOP_VERSION/hadoop-$HADOOP_VERSION.tar.gz
get spark/spark-$SPARK_VERSION/spark-$SPARK_VERSION-bin-hadoop3.tgz
