#!/bin/bash
set -euo pipefail

LOCAL_FILE="${1:-}"
if [[ -z "${LOCAL_FILE}" ]]; then
  echo "Usage: bash add_to_index.sh /path/to/<doc_id>_<doc_title>.txt" >&2
  exit 1
fi

if [[ ! -f "${LOCAL_FILE}" ]]; then
  echo "File ${LOCAL_FILE} does not exist." >&2
  exit 1
fi

TARGET_NAME=$(basename "${LOCAL_FILE}")
cp "${LOCAL_FILE}" "data/${TARGET_NAME}"

echo "Added ${TARGET_NAME} to the local corpus. Rebuilding the prepared dataset and the index."
bash prepare_data.sh
bash index.sh
