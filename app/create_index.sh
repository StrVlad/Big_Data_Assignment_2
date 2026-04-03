#!/bin/bash
set -euo pipefail

INPUT_PATH="${1:-/input/data}"
TMP_BASE="/tmp/indexer"
INDEX_BASE="/indexer"
PIPELINE1_OUTPUT="${INDEX_BASE}/pipeline1"
PIPELINE2_OUTPUT="${INDEX_BASE}/pipeline2"
PIPELINE3_OUTPUT="${INDEX_BASE}/pipeline3"

echo "Creating index from input path ${INPUT_PATH}"

hdfs dfs -test -e "${INPUT_PATH}" || {
  echo "Input path ${INPUT_PATH} does not exist in HDFS." >&2
  exit 1
}

hdfs dfs -rm -r -f "${TMP_BASE}" >/dev/null 2>&1 || true
hdfs dfs -rm -r -f "${INDEX_BASE}" >/dev/null 2>&1 || true
hdfs dfs -mkdir -p "${TMP_BASE}"
hdfs dfs -mkdir -p "${INDEX_BASE}"

echo "Pipeline 1: document tokenization and term-frequency counting"
mapred streaming \
  -D mapreduce.job.name="assignment2-pipeline1" \
  -D mapreduce.job.reduces=1 \
  -files mapreduce/mapper1.py,mapreduce/reducer1.py \
  -input "${INPUT_PATH}" \
  -output "${PIPELINE1_OUTPUT}" \
  -mapper "python3 mapper1.py" \
  -reducer "python3 reducer1.py"

echo "Pipeline 2: vocabulary and postings creation"
mapred streaming \
  -D mapreduce.job.name="assignment2-pipeline2" \
  -D mapreduce.job.reduces=1 \
  -files mapreduce/mapper2.py,mapreduce/reducer2.py \
  -input "${PIPELINE1_OUTPUT}" \
  -output "${PIPELINE2_OUTPUT}" \
  -mapper "python3 mapper2.py" \
  -reducer "python3 reducer2.py"

echo "Pipeline 3: global BM25 statistics"
mapred streaming \
  -D mapreduce.job.name="assignment2-pipeline3" \
  -D mapreduce.job.reduces=1 \
  -files mapreduce/mapper3.py,mapreduce/reducer3.py \
  -input "${PIPELINE2_OUTPUT}" \
  -output "${PIPELINE3_OUTPUT}" \
  -mapper "python3 mapper3.py" \
  -reducer "python3 reducer3.py"

echo "Index created in HDFS:"
hdfs dfs -ls "${INDEX_BASE}"
