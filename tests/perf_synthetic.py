"""Synthetic throughput test: random swipes (with duplicates, late swipes, tiny swipes and
cash-outs) through all three detectors on the throwaway Redis, in batches of 500 like main.py."""
import random, sys, time
from datetime import datetime, timedelta, timezone
from helpers import test_redis, FakeProducer
import main

N, CARDS = int(sys.argv[1]) if len(sys.argv) > 1 else 100_000, 3000
r = test_redis()
main.process_batch(r, FakeProducer(), [{"type": "BOS", "round_id": "R-PERF"}])
random.seed(1)
t0 = datetime(2030, 1, 8, tzinfo=timezone.utc)
swipes = []
for i in range(N):
    minute = i * 1440 / N
    if random.random() < 0.02:
        minute -= random.uniform(1, 30)                 # late
    kind = random.random()
    amount, category = random.uniform(3, 200), "grocery"
    if kind < 0.01:
        amount = round(random.uniform(0.5, 1.99), 2)     # tiny
    elif kind < 0.015:
        amount, category = random.uniform(500, 2000), random.choice(["electronics", "gift_card"])
    swipes.append({"type": "swipe", "txn_id": f"p{i}", "card_id": f"C-{random.randrange(CARDS)}",
                   "channel": random.choice(["in_person", "in_person", "online"]), "amount": amount,
                   "category": category, "lat": 38 + random.uniform(-0.2, 0.2), "lon": -78.5 + random.uniform(-0.2, 0.2),
                   "event_time": (t0 + timedelta(minutes=minute)).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"})
    if random.random() < 0.005:
        swipes.append(dict(swipes[-1]))                 # duplicate
swipes.append({"type": "EOS", "total_events": len(swipes), "events_received": len(swipes)})

p = FakeProducer()
start = time.time()
for i in range(0, len(swipes), 500):
    main.process_batch(r, p, swipes[i:i + 500])
secs = time.time() - start
mem = r.info("memory")["used_memory"] / 1e6
print(f"{len(swipes):,} messages in {secs:.1f} s = {len(swipes) / secs:,.0f}/s; Redis memory {mem:.1f} MB; "
      f"failed_batches={main.stats['failed_batches']}; alerts={main.stats['alerts_written']}; "
      f"marker last={p.sent[-1].get('type') == 'EOS'}")
sys.exit(0 if main.stats["failed_batches"] == 0 and p.sent[-1].get("type") == "EOS" else 1)
