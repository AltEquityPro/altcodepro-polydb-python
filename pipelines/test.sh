#!/usr/bin/env bash
# The tests that need no running database or emulator. test.sh <venv>
# pipelines/known-failures.txt lists tests that already failed when publishing was set up (most want a live
# Postgres, Mongo or RabbitMQ). Remove lines as they are fixed.
set -euo pipefail
cd "$(dirname "$0")/.."
args=""
while read -r id; do case "$id" in ''|\#*) ;; *) args="$args --deselect=$id" ;; esac; done < pipelines/known-failures.txt
set -f
"$1/bin/pytest" -q -p no:cacheprovider --no-cov -m "not (postgresql or mongodb or azure or aws or gcp or vercel or multi_engine or slow)" $args
