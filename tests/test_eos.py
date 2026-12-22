"""Offline tests: a failed batch containing EOS must still write the EOS marker, and /submit
failures are logged. Redis is a stub that always fails, so no Redis server is needed."""
from helpers import check, finish, FakeProducer
import redis
import main, alerts


class BrokenRedis:
    """Every Redis call fails, as if the server were down."""
    def pipeline(self, **kw): raise redis.ConnectionError("simulated Redis outage")
    def __getattr__(self, name):
        def fail(*a, **kw): raise redis.ConnectionError("simulated Redis outage")
        return fail


def swipe(t="2030-01-08T09:14:01.077Z"):
    return {"type": "swipe", "txn_id": "tx1", "card_id": "C-TEST", "channel": "in_person",
            "lat": 38.0, "lon": -78.5, "event_time": t}

bos = {"type": "BOS", "round_id": "R-TEST"}
eos = {"type": "EOS", "total_events": 3, "events_received": 3}

# 1. Redis fails in the EOS batch: dedup fails (1) and the pattern 3 flush at EOS fails (1);
#    both are counted, and the marker is still written last
p = FakeProducer()
main.process_batch(BrokenRedis(), p, [bos, swipe(), eos])
marker = p.sent[-1]
check("Redis down in the EOS batch -> marker still written", marker["type"] == "EOS" and marker["round_id"] == "R-TEST", marker)
check("failures counted in the marker", marker["failed_batches"] == 2 and marker["failed_swipes"] == 1, marker)

# 2. Malformed event_time (ValueError before any Redis call) -> counted, marker still written
p = FakeProducer()
main.process_batch(BrokenRedis(), p, [swipe("not-a-time"), eos])
check("bad event_time -> counted, marker written", p.sent[-1]["type"] == "EOS" and p.sent[-1]["failed_batches"] >= 3)

# 3. EOS alone -> marker written
p = FakeProducer()
main.process_batch(BrokenRedis(), p, [eos])
check("EOS alone -> marker written", p.sent[-1]["type"] == "EOS")

# 4. /submit rejected -> ERROR logged
lines = []
s = alerts.AlertSender(lines.append)
class Resp:
    status_code, text = 400, '{"error": "bad"}'
    def json(self): return {"error": "bad"}
s.post = lambda path, body: Resp()
s.finish_round(dict(marker, type="EOS"))
check("sender warns about failed_batches", any("WARNING: detector reported failed_batches=2" in l for l in lines))
check("/submit 400 logged as ERROR", any("ERROR: /submit rejected with status 400" in l for l in lines))

# 5. No response at all -> ERROR logged
lines.clear(); s.post = lambda path, body: None
s.submit(marker)
check("no /submit response -> 'round NOT submitted' logged", any("round NOT submitted" in l for l in lines))

finish()
