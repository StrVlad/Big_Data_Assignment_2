#!/bin/bash
set -euo pipefail

QUERY="${*:-}"
if [[ -z "${QUERY}" ]]; then
  echo "Usage: bash search.sh \"your query\"" >&2
  exit 1
fi

source .venv/bin/activate

export PYSPARK_DRIVER_PYTHON=$(which python)
export PYSPARK_PYTHON=./.venv/bin/python

spark-submit \
  --master yarn \
  --deploy-mode client \
  --archives /app/.venv.tar.gz#.venv \
  --py-files ir_utils.py \
  --conf spark.yarn.jars=local:/usr/local/spark/jars/* \
  --conf spark.executorEnv.PYSPARK_PYTHON=./.venv/bin/python \
  --conf spark.yarn.appMasterEnv.PYSPARK_PYTHON=./.venv/bin/python \
  query.py "${QUERY}"
