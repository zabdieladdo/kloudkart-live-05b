#!/usr/bin/env bash
# Default checks are offline. Integration requires the lab containers.
set -euo pipefail
cd "$(dirname "$0")"
if (( $# > 1 )) || [[ ${1-check} != check && ${1-check} != integration ]]; then
    echo "Usage: bash run_all.sh [check|integration]" >&2
    exit 2
fi

ruff check jobs tools evidence tests
ruff format --check jobs tools evidence tests
find tools tests evidence run_all.sh -type f -name '*.sh' -print0 |
    xargs -0 -r -n 1 bash -n
(cd tests/fixtures/landing_60 && sha256sum --quiet -c ../landing_60.sha256)
python3 evidence/alert/rule_check.py
bash tests/check_benchmark_guards.sh
echo "Offline checks passed"

if [[ ${1-check} == integration ]]; then
    bash tests/run_pipeline_tests.sh
fi
