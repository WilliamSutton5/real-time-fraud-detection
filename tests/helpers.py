"""
Shared setup for the offline tests. Import this before main.py: main.py reads its configuration
from environment variables when it is imported.

- Dummy values for every variable main.py, alerts.py and notes.py read. No real credentials are
  read or needed, and nothing connects to the stream, the grader or the LLM.
- Redis is a throwaway local server on TEST_REDIS_PORT (default 6390; run_tests.sh starts one).
  The tests FLUSH it, so they refuse to run against the usual 6379.
- The tests run in a temporary directory, so the consumer's log files don't land in ./logs.
"""
import json, os, sys, tempfile

REDIS_PORT = int(os.environ.get("TEST_REDIS_PORT", "6390"))
if REDIS_PORT == 6379:
    sys.exit("refusing to run: the tests flush Redis, use a throwaway server (TEST_REDIS_PORT != 6379)")

os.environ.update(KAFKA_BROKER="none:9092", REDIS_HOST="127.0.0.1", REDIS_PORT=str(REDIS_PORT),
                  GRADER_URL="http://grader.invalid", WS_TOKEN="dummy-not-a-token",
                  NVIDIA_API_KEY="dummy-not-a-key", STUDENT_ID="test")
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "consumer"))
os.chdir(tempfile.mkdtemp(prefix="fraud-tests-"))

results = []


def check(name, cond, detail=""):
    """Record and print one check."""
    results.append(bool(cond))
    print(("PASS " if cond else "FAIL ") + name + (f"  [{detail}]" if detail else ""))


def finish():
    """Print the total and exit non-zero if any check failed."""
    print(f"\n{sum(results)}/{len(results)} checks passed")
    sys.exit(0 if all(results) else 1)


def test_redis():
    """A client for the throwaway Redis, emptied."""
    import redis
    r = redis.Redis(host="127.0.0.1", port=REDIS_PORT, decode_responses=True)
    r.flushall()
    return r


class FakeProducer:
    """Stands in for the Kafka producer: keeps what would have been written to fraud-alerts."""
    def __init__(self): self.sent = []
    def produce(self, topic, key, value): self.sent.append(json.loads(value))
    def flush(self, *a): pass
