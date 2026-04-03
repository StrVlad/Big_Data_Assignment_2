#!/bin/bash
set -euo pipefail

INPUT_PATH="${1:-/input/data}"

echo "Building the Hadoop index from ${INPUT_PATH}"
bash create_index.sh "${INPUT_PATH}"

echo "Storing the index in Cassandra"
bash store_index.sh
