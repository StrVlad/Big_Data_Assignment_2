#!/bin/bash
set -euo pipefail

source .venv/bin/activate

export PYSPARK_DRIVER_PYTHON=$(which python)
export PYSPARK_PYTHON=./.venv/bin/python

LOCAL_DATA_DIR="data"
HDFS_DATA_DIR="/data"
HDFS_INPUT_DIR="/input/data"

if [[ ! -d "${LOCAL_DATA_DIR}" ]]; then
  echo "Local data directory ${LOCAL_DATA_DIR} is missing." >&2
  exit 1
fi

DOC_COUNT=$(find "${LOCAL_DATA_DIR}" -maxdepth 1 -type f -name '*.txt' | wc -l)
if [[ "${DOC_COUNT}" -lt 1000 ]]; then
  echo "Expected at least 1000 text documents in ${LOCAL_DATA_DIR}, found ${DOC_COUNT}." >&2
  exit 1
fi

hdfs dfs -rm -r -f "${HDFS_DATA_DIR}" >/dev/null 2>&1 || true
hdfs dfs -rm -r -f "${HDFS_INPUT_DIR}" >/dev/null 2>&1 || true
hdfs dfs -mkdir -p /
hdfs dfs -put -f "${LOCAL_DATA_DIR}" /

spark-submit \
  --master yarn \
  --deploy-mode client \
  --archives /app/.venv.tar.gz#.venv \
  --py-files ir_utils.py \
  --conf spark.yarn.jars=local:/usr/local/spark/jars/* \
  --conf spark.executorEnv.PYSPARK_PYTHON=./.venv/bin/python \
  --conf spark.yarn.appMasterEnv.PYSPARK_PYTHON=./.venv/bin/python \
  prepare_data.py \
  --input "${HDFS_DATA_DIR}" \
  --output "${HDFS_INPUT_DIR}"

echo "Prepared HDFS input data:"
hdfs dfs -count "${HDFS_DATA_DIR}"
hdfs dfs -ls "${HDFS_INPUT_DIR}"
