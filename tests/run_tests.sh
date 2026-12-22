#!/bin/sh
# Run every offline test against a throwaway Redis on port 6390 (no Docker, stream, grader or LLM).
# Needs redis-server on the PATH and a Python with the consumer's packages:
#   pip install -r consumer/requirements.txt
#   sh tests/run_tests.sh              # or: PYTHON=/path/to/python sh tests/run_tests.sh
cd "$(dirname "$0")"
PYTHON=${PYTHON:-python3}
PORT=${TEST_REDIS_PORT:-6390}
[ "$PORT" = 6379 ] && { echo "use a throwaway port, not 6379"; exit 1; }

redis-server --port "$PORT" --save "" --appendonly no --daemonize yes > /dev/null
trap 'redis-cli -p "$PORT" shutdown nosave > /dev/null 2>&1' EXIT
sleep 0.5

failed=0
for t in test_eos.py test_notes.py test_card_testing.py test_cashout.py; do
    echo "=== $t"
    out=$(TEST_REDIS_PORT=$PORT "$PYTHON" "$t" 2>&1) || { failed=1; echo "$out" | tail -n 5; }
    # summary only (FAIL lines and the totals); VERBOSE=1 shows every line, including consumer logs
    if [ -n "$VERBOSE" ]; then echo "$out"; else echo "$out" | grep -E "^FAIL|checks passed"; fi
done
echo "=== throughput"
out=$(TEST_REDIS_PORT=$PORT "$PYTHON" perf_synthetic.py 2>&1) || failed=1
echo "$out" | tail -n 1
[ $failed = 0 ] && echo "ALL OFFLINE TESTS PASSED" || echo "SOME TESTS FAILED"
exit $failed
