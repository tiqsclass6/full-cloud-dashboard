#!/usr/bin/env bash
# pytest in the image's test stage (pytest pinned at build; pyspark comes from the Spark image).
#   usage: ./run-tests.sh [pytest args]     e.g. ./run-tests.sh -k aggregate -x
set -euo pipefail
export MSYS_NO_PATHCONV=1
cd "$(dirname "${BASH_SOURCE[0]}")"
docker build -q --target test -t lakehouse/spark-jobs:test . >/dev/null
docker run --rm lakehouse/spark-jobs:test "$@"
