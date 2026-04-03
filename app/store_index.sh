#!/bin/bash
set -euo pipefail

source .venv/bin/activate
python app.py --index-path /indexer/pipeline2/part-* --stats-path /indexer/pipeline3/part-*
