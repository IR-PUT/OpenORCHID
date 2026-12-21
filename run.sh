#!/usr/bin/env bash
# Reproducible run (e.g. Code Ocean capsule): unit tests, then the example scenarios from the article.
# Everything runs in-process with mocked Kafka, NATS and LLM - no Docker or network needed.
#
#   ./run.sh                                     # results in /results (Code Ocean) or ./results
#   PYTHON="uv run python" ./run.sh              # local run with uv
#   RESULTS_DIR=out ./run.sh
#
# Dependencies (pyproject.toml) must already be installed for $PYTHON, e.g. in the capsule's environment setup:
#   pip install aiohttp aiokafka fastapi loguru nats-py pydantic pyyaml uvicorn pytest
# Tested with Python 3.12 and 3.13.
set -u
cd "$(dirname "$0")"

PYTHON=${PYTHON:-python}
if [ -z "${RESULTS_DIR:-}" ]; then
    if [ -d /results ]; then RESULTS_DIR=/results; else RESULTS_DIR=results; fi
fi
SCENARIOS=(multi_domain basic)

status=0

echo "=== Unit tests ==="
$PYTHON -m pytest -m "not scenario" -q -p no:cacheprovider || status=1

for name in "${SCENARIOS[@]}"; do
    echo
    echo "=== Scenario: $name ==="
    # Exit code 1 when an expectation of the scenario fails
    $PYTHON -m idmo_system run "scenarios/$name.yaml" --output-dir "$RESULTS_DIR" --log-level ERROR || status=1
done

echo
if [ $status -eq 0 ]; then
    echo "All checks passed. Logs and report.json: $RESULTS_DIR/<scenario>/"
else
    echo "Some checks FAILED (see above)."
fi
exit $status
