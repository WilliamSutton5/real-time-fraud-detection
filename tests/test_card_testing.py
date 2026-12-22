"""Offline tests for pattern 2 (card testing) and its integration with pattern 1, against the
throwaway Redis and a fake Kafka producer. No credentials, no network."""
import random
from datetime import datetime, timedelta, timezone
from helpers import check, finish, test_redis, FakeProducer
import main, card_testing

r = test_redis()
main.round_state["round_id"] = "R-TEST"

T0 = datetime(2030, 1, 8, 9, 0, tzinfo=timezone.utc)
def iso(minutes): return (T0 + timedelta(minutes=minutes)).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"
n = [0]
def sw(card, minutes, amount=1.25, channel="online", txn=None, lat=38.03, lon=-78.48):
    n[0] += 1
    return {"type": "swipe", "txn_id": txn or f"tx{n[0]:05d}", "card_id": card, "channel": channel,
            "amount": amount, "lat": lat, "lon": lon, "event_time": iso(minutes)}

def run(*batches):
    """Feed batches through process_batch; return the card_testing / travel alerts written."""
    p = FakeProducer()
    for b in batches:
        main.process_batch(r, p, [dict(m) for m in b])
    ct = [a for a in p.sent if a.get("pattern") == "card_testing"]
    it = [a for a in p.sent if a.get("pattern") == "impossible_travel"]
    return ct, it, p

# 1. Threshold: 4 tiny -> nothing; the 5th -> one alert with all 5 txn_ids and the 5th's event_time
b = [sw("C-A", m) for m in (0, 2, 4, 6)]
ct, _, _ = run(b)
check("4 tiny swipes in 10 min -> no alert", ct == [])
fifth = sw("C-A", 8)
ct, _, _ = run([fifth])
check("5th tiny swipe -> one alert", len(ct) == 1)
a = ct[0]
check("alert format: round_id, pattern, card_id, txn_ids, event_time",
      set(a) == {"round_id", "pattern", "card_id", "txn_ids", "event_time"} and a["round_id"] == "R-TEST")
check("event_time is the 5th swipe's", a["event_time"] == fifth["event_time"], a["event_time"])
check("txn_ids are the 5 swipes in the window", a["txn_ids"] == [s["txn_id"] for s in b] + [fifth["txn_id"]])

# 2. Exact boundary: first to 5th exactly 10:00 apart counts; 10:00.001 doesn't
ct, _, _ = run([sw("C-B", m) for m in (0, 3, 5, 7, 10)])
check("first-to-5th exactly 10:00 apart -> alert (inclusive)", len(ct) == 1)
ct, _, _ = run([sw("C-B2", m) for m in (0, 3, 5, 7, 10 + 1 / 60000)])
check("first-to-5th 10:00.001 apart -> no alert", ct == [])

# 3. Eligibility
ct, _, _ = run([sw("C-C", m, amount=2.00) for m in (0, 1, 2, 3, 4)])
check("amount exactly 2.00 is not tiny -> no alert", ct == [])
ct, _, _ = run([sw("C-C2", m, amount=1.99, channel=ch) for m, ch in
                ((0, "online"), (1, "in_person"), (2, "online"), (3, "in_person"), (4, "online"))])
check("1.99, online and in-person mixed -> alert", len(ct) == 1)
ct, _, _ = run([sw("C-C3", m, amount=a) for m, a in ((0, 1), (1, 50), (2, 1), (3, 80), (4, 1), (5, 1), (6, 300))])
check("4 tiny + big swipes in the same window -> no alert", ct == [])
check("missing / string / bool amounts are not tiny",
      not card_testing.is_tiny({}) and not card_testing.is_tiny({"amount": "1.0"}) and not card_testing.is_tiny({"amount": True}))

# 4. Transit decoy: small fares every 30+ minutes all day
ct, _, _ = run([sw("C-T", m, amount=1.75) for m in range(0, 16 * 60, 31)])
check("transit fares every 31 min for 16 h -> no alert", ct == [])

# 5. Duplicates
b = [sw("C-D", m) for m in (0, 2, 4, 6)]
dup = dict(b[3], event_time=iso(6 + 3 / 60))  # same txn_id, 3 simulated seconds later
before = main.stats["duplicates"]
ct, _, _ = run(b, [dup])
check("4 unique + 1 duplicate txn_id -> no alert", ct == [])
check("duplicate counted in stats", main.stats["duplicates"] - before == 1)
ct, _, _ = run([b[0], b[1]])  # replayed again later
check("replayed txn_ids still don't reach 5", ct == [])

# 6. Late and out-of-order arrivals
b = [sw("C-L", m) for m in (0, 2, 4, 6)]
late = sw("C-L", 1)
ct, _, _ = run(b, [late])
check("late probe (earlier event_time) completes the burst -> alert", len(ct) == 1)
check("late burst: event_time is the 5th by event time, not by arrival", ct and ct[0]["event_time"] == iso(6),
      ct and ct[0]["event_time"])
check("late burst: txn_ids sorted by event time", ct and ct[0]["txn_ids"] == [b[0]["txn_id"], late["txn_id"], b[1]["txn_id"], b[2]["txn_id"], b[3]["txn_id"]])

b = [sw("C-H", m) for m in (0, 2, 4, 6)]
newer = [sw("C-H", 180), sw("C-H", 240, amount=40)]  # the card moves on 3-4 hours later
late = sw("C-H", 8)
ct, _, _ = run(b, newer, [late])
check("probe arriving ~4 simulated hours late still completes the burst", len(ct) == 1 and ct[0]["event_time"] == iso(8))

b = [sw("C-X", m) for m in (0, 2, 4, 6)]
newest = sw("C-X", 13 * 60); newest_txn = newest["txn_id"]
ct, _, _ = run(b, [newest], [sw("C-X", 8)])
check("KNOWN LIMIT: probe >12 simulated h older than the card's newest tiny swipe is trimmed -> no alert", ct == [])
check("trim keeps exactly 12 h: newest at +13 h removed swipes older than +1 h",
      all(r.zscore("tiny:C-X", x["txn_id"]) is None for x in b) and r.zscore("tiny:C-X", newest_txn) is not None)
check("tiny: and ct_alerts: keys have bounded TTLs",
      0 < r.ttl("tiny:C-A") <= card_testing.KEY_TTL and 0 < r.ttl("ct_alerts:C-A") <= card_testing.KEY_TTL)

burst = [sw("C-S", m) for m in (0, 1, 3, 4, 6, 7, 9)]
for seed in range(5):
    random.seed(seed)
    shuffled = [dict(s, card_id=f"C-S{seed}", txn_id=s["txn_id"] + f"-{seed}") for s in burst]
    random.shuffle(shuffled)
    ct, _, _ = run(*[[s] for s in shuffled])
    ok = len(ct) == 1 and ct[0]["event_time"] in {iso(m) for m in (0, 1, 3, 4, 6, 7, 9)}
    if not ok: break
check("7-probe burst in 5 random arrival orders (one per batch) -> exactly one alert, event_time inside the burst", ok,
      ct and ct[0]["event_time"])
ct, _, _ = run([dict(s, card_id="C-S1B", txn_id=s["txn_id"] + "-b") for s in burst])
check("whole burst in one batch -> exactly one alert", len(ct) == 1 and ct[0]["event_time"] == iso(6))

# 7. Incidents
ct, _, _ = run(*[[sw("C-E", m)] for m in range(0, 16, 2)])  # 8 probes, 14 min
check("8 probes in one burst -> one alert", len(ct) == 1)
ct, _, _ = run([sw("C-F", m) for m in (0, 2, 4, 6, 8)], [sw("C-F", m) for m in (120, 122, 124, 126, 128)])
check("two bursts 2 h apart on one card -> two alerts", len(ct) == 2)
ct, _, _ = run([sw("C-G", m) for m in (0, 2, 4, 6, 8)], [sw("C-G", m) for m in (25, 27, 29, 31, 33)])
check("KNOWN LIMIT: second burst 25 min after the first -> suppressed (+-30 min)", len(ct) == 1)
ct, _, _ = run([sw("C-G2", m) for m in (0, 2, 4, 6, 8)], [sw("C-G2", m) for m in (40, 42, 44, 46, 48)])
check("second burst 40 min after the first -> second alert", len(ct) == 2)
ct, _, _ = run(*[[sw("C-J", m)] for m in range(0, 46, 2)])  # one probe every 2 min for 44 min
check("KNOWN LIMIT: one continuous 44-min run of probes -> 2 alerts (5th swipes 30+ min apart)", len(ct) == 2,
      [a["event_time"][11:16] for a in ct])
ct, _, _ = run([sw("C-K1", m) for m in (0, 2, 4, 6, 8)] + [sw("C-K2", m) for m in (1, 3, 5, 7, 9)])
check("bursts on two cards at the same time -> two alerts", sorted(a["card_id"] for a in ct) == ["C-K1", "C-K2"])
late_first = [sw("C-M", m) for m in (5, 7, 9, 11, 13)]
ct, _, _ = run(late_first, [sw("C-M", 1)])
check("late probe that creates an earlier window for an alerted burst -> no second alert", len(ct) == 1)

# 8. Pattern 1 regression and isolation
far = dict(lat=33.45, lon=-112.07)
ct, it, _ = run([sw("C-P", 0, amount=30, channel="in_person"), sw("C-P", 30, amount=30, channel="in_person", **far)])
check("P1 still alerts on an impossible in-person pair", len(it) == 1 and it[0]["event_time"] == iso(30))
ct, it, _ = run([sw("C-P2", 0, amount=30, channel="in_person"), sw("C-P2", 30, amount=30, channel="online", **far)])
check("P1 still ignores online swipes", it == [])
d1 = sw("C-P3", 0, amount=30, channel="in_person")
ct, it, _ = run([d1, sw("C-P3", 30, amount=30, channel="in_person", **far)], [dict(d1, event_time=iso(3 / 60))])
check("P1 duplicate in-person swipe dropped, one alert", len(it) == 1)
ct, it, _ = run([sw("C-P4", m, amount=1.0, channel="in_person", **(far if m == 8 else {})) for m in (0, 2, 4, 6, 8)])
check("tiny in-person swipes feed both patterns", len(ct) == 1 and len(it) == 1)

real = card_testing.find_bursts
card_testing.find_bursts = lambda r_, s_: (_ for _ in ()).throw(RuntimeError("simulated P2 bug"))
fb = main.stats["failed_batches"]
ct, it, p = run([sw("C-Q", 0, amount=1.0, channel="in_person"), sw("C-Q", 30, amount=30, channel="in_person", **far),
                 {"type": "EOS", "total_events": 2, "events_received": 2}])
card_testing.find_bursts = real
check("P2 exception: P1 alert still written, failure counted, EOS marker last",
      len(it) == 1 and main.stats["failed_batches"] == fb + 1 and p.sent[-1].get("type") == "EOS")

ct, it, p = run([sw("C-R", m) for m in (0, 2, 4, 6, 8)] + [{"type": "EOS", "total_events": 5, "events_received": 5}])
check("EOS in the same batch as a burst -> alert written before the marker",
      [m.get("pattern", m.get("type")) for m in p.sent] == ["card_testing", "EOS"])
check("EOS marker carries counts for /submit", p.sent[-1]["events_received"] == 5 and p.sent[-1]["round_id"] == "R-TEST")

print("stats:", {k: main.stats[k] for k in ("tiny", "ct_bursts", "ct_suppressed", "testing_alerts", "travel_alerts")})
finish()
