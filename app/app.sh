#!/bin/bash
set -euo pipefail

service ssh restart
bash start-services.sh

python3 -m venv .venv
source .venv/bin/activate
pip install --no-cache-dir -r requirements.txt
venv-pack -f -o .venv.tar.gz

echo "Preparing data"
bash prepare_data.sh
echo "Indexing data"
bash index.sh

echo "Running example queries"
bash search.sh "black holes physics"
bash search.sh "christmas carol"
bash search.sh "dog"

echo "Search engine demo completed. Services stay up for inspection."
tail -f /dev/null
