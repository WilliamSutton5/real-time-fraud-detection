"""Offline tests for pattern 3 (test then cash-out) and its integration with patterns 1 and 2,
against the throwaway Redis and a fake Kafka producer. No credentials, no network."""
from datetime import datetime, timedelta, timezone
from helpers import check, finish, test_redis, FakeProducer
import main, card_testing, test_then_cashout as ttc

r = test_redis()
main.round_state["round_id"] = "R-TEST"
HOLD_MIN = ttc.HOLD_MS / 60000

T0 = datetime(2030, 1, 8, 9, 0, tzinfo=timezone.utc)
def iso(minutes): return (T0 + timedelta(minutes=minutes)).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"
n = [0]
def sw(card, minutes, amount=1.25, category="online_retail", channel="online", txn=None, lat=38.03, lon=-78.48):
    n[0] += 1
    return {"type": "swipe", "txn_id": txn or f"tx{n[0]:05d}", "card_id": card, "channel": channel,
            "amount": amount, "category": category, "lat": lat, "lon": lon, "event_time": iso(minutes)}
def cash(card, minutes, amount=650.0, category="electronics", channel="online"):
    return sw(card, minutes, amount=amount, category=category, channel=channel)
def tick(minutes):
    """An ordinary swipe on another card: moves the stream clock to `minutes`."""
    return sw("C-CLOCK", minutes, amount=25.0, category="grocery", channel="online")

def fresh():
    """Start each scenario like a new round: empty Redis, clock reset."""
    r.flushall()
    ttc.reset_clock()

def run(*batches, eos=False):
    """Feed batches through process_batch (optionally ending with EOS); return the alerts by pattern."""
    p = FakeProducer()
    for b in batches:
        main.process_batch(r, p, [dict(m) for m in b])
    if eos:
        main.process_batch(r, p, [{"type": "EOS", "total_events": 0, "events_received": 0}])
    by = lambda pat: [a for a in p.sent if a.get("pattern") == pat]
    return by("test_then_cashout"), p

# 1. Basic match, held until the stream clock is HOLD past the cash-out
fresh()
probe, c = sw("C-A", 0), cash("C-A", 5)
got, _ = run([probe, c], [tick(5 + HOLD_MIN - 0.01)])
check("1 probe + cash-out -> not alerted before the 30-minute hold", got == [])
got, _ = run([tick(5 + HOLD_MIN)])
check("alerted once the clock reaches cash-out + 30 sim min", len(got) == 1)
a = got[0] if got else {}
check("alert format: round_id, pattern, card_id, txn_ids, event_time",
      set(a) == {"round_id", "pattern", "card_id", "txn_ids", "event_time"} and a.get("round_id") == "R-TEST")
check("txn_ids = the cash-out only, event_time = the cash-out's",
      a.get("txn_ids") == [c["txn_id"]] and a.get("event_time") == c["event_time"])
check("ttc_pending emptied after the decision", r.zcard(ttc.PENDING_KEY) == 0)

fresh()
got, _ = run([sw("C-B", 0), sw("C-B", 3, channel="in_person"), cash("C-B", 10, category="gift_card", channel="in_person")],
             [tick(10 + HOLD_MIN)])
check("2 probes + gift_card cash-out, in person -> alert", len(got) == 1)

# 2. Amount and category boundaries
fresh()
got, _ = run([sw("C-C1", 0), cash("C-C1", 5, amount=500.00)],
             [sw("C-C2", 0), cash("C-C2", 5, amount=499.99)],
             [sw("C-C3", 0), cash("C-C3", 5, category="online_retail")],
             [sw("C-C4", 0, amount=2.00), cash("C-C4", 5)],
             [sw("C-C5", 0, amount=1.99), cash("C-C5", 5)],
             [tick(60)])
check("500.00 counts; 499.99, other categories and a 2.00 'probe' don't; 1.99 does",
      sorted(x["card_id"] for x in got) == ["C-C1", "C-C5"], sorted(x["card_id"] for x in got))
check("missing / string / bool amounts are not cash-outs",
      not ttc.is_cashout({"category": "electronics"}) and not ttc.is_cashout({"amount": "900", "category": "electronics"})
      and not ttc.is_cashout({"amount": True, "category": "gift_card"}))

# 3. Timing boundaries
fresh()
got, _ = run([sw("C-D1", 0), cash("C-D1", 15)],                    # exactly 15:00 after the probe
             [sw("C-D2", 0), cash("C-D2", 15 + 1 / 60000)],         # 15:00.001
             [cash("C-D3", 0), sw("C-D3", 2)],                       # probe after the cash-out
             [sw("C-D4", 0), dict(cash("C-D4", 0))],                 # probe at the cash-out's own time
             [tick(60)])
check("exactly 15:00 -> alert; 15:00.001, probe after, probe at the same time -> none",
      [x["card_id"] for x in got] == ["C-D1"], [x["card_id"] for x in got])

# 4. Not this pattern
fresh()
base = main.stats["ttc_too_many"]
got, p = run([cash("C-E1", 5)],
             [sw("C-E2", m) for m in (0, 2, 4)] + [cash("C-E2", 6)],
             [sw("C-E3", m) for m in (0, 1, 2, 3, 4)] + [cash("C-E3", 8)],
             [tick(60)])
check("large purchase with no probe -> no alert", not any(x["card_id"] == "C-E1" for x in got))
check("3 tiny swipes, 5-probe burst -> no pattern 3 alert", got == [] and main.stats["ttc_too_many"] - base == 2)
check("the 5-probe burst still gets its pattern 2 alert",
      [x["card_id"] for x in p.sent if x.get("pattern") == "card_testing"] == ["C-E3"])

# 5. Duplicates
fresh()
p1, p2 = sw("C-F", 0), sw("C-F", 2)
c = cash("C-F", 6)
got, _ = run([p1, p2], [dict(p2, event_time=iso(2 + 3 / 60))], [c, dict(c)], [tick(60)])
check("duplicate probe doesn't turn 2 probes into 3; duplicate cash-out alerts once", len(got) == 1)

# 6. Arrival order and late swipes
fresh()
c, probe = cash("C-G", 5), sw("C-G", 1)
got, _ = run([c], [probe], [tick(5 + HOLD_MIN)])
check("cash-out arrives before its probe -> alert", len(got) == 1 and got[0]["event_time"] == c["event_time"])

fresh()
c = cash("C-H", 5)
got, _ = run([c], [tick(25)], [sw("C-H", 1), tick(26)], [tick(5 + HOLD_MIN)])
check("probe arriving 20 sim min after the cash-out -> still counted", len(got) == 1)

fresh()
c = cash("C-I", 5)
got, _ = run([c], [tick(45)], [sw("C-I", 1)], [tick(90)])
check("KNOWN LIMIT: probe arriving 40 sim min late (after the decision) -> missed", got == [])

fresh()
got, _ = run([tick(120)], [sw("C-J", 5), cash("C-J", 10)], [tick(120 + HOLD_MIN - 1)])
check("late cash-out (clock already 110 min past it) -> held 30 min from arrival, not decided at once", got == [])
got, _ = run([sw("C-J", 3)], [tick(120 + HOLD_MIN)])
check("late cash-out: decided after the hold, a later late probe still counted (2 probes)", len(got) == 1)

# 7. One alert per incident
fresh()
got, _ = run([sw("C-K", 0), cash("C-K", 5), cash("C-K", 8, category="gift_card")], [tick(60)])
check("two cash-outs after the same probe -> one alert, the earlier one",
      len(got) == 1 and got[0]["event_time"] == iso(5))

fresh()
got, _ = run([sw("C-L", 0), cash("C-L", 5)], [tick(40)], [sw("C-L", 3)], [cash("C-L", 10)], [tick(90)])
check("late probe becomes the new last probe for a 2nd cash-out -> still one alert (probes overlap)",
      len(got) == 1, [x["event_time"] for x in got])

fresh()
got, _ = run([sw("C-M", 0), cash("C-M", 5)], [sw("C-M", 120), cash("C-M", 125)], [tick(200)])
check("two incidents 2 h apart on one card -> two alerts", len(got) == 2)
fresh()
got, _ = run([sw("C-N1", 0), sw("C-N2", 1), cash("C-N1", 5), cash("C-N2", 6)], [tick(60)])
check("two cards at once -> two alerts", sorted(x["card_id"] for x in got) == ["C-N1", "C-N2"])

# 8. Timeliness: the decision comes at most one batch after the hold, far inside 2 simulated hours
fresh()
c = cash("C-O", 5)
stream = [[sw("C-O", 1), c]] + [[tick(5 + m)] for m in range(1, 60)]
p = FakeProducer()
decided_at = None
for i, b in enumerate(stream):
    main.process_batch(r, p, b)
    if decided_at is None and any(x.get("pattern") == "test_then_cashout" for x in p.sent):
        decided_at = ttc.clock["ms"]
lag_min = (decided_at - main.to_ms(c["event_time"])) / 60000 if decided_at else None
check("alert written when the clock is 30 sim min past the cash-out (limit: 120)", lag_min == HOLD_MIN, lag_min)

# 9. EOS
fresh()
got, p = run([sw("C-P", 0), cash("C-P", 5)], eos=True)
check("EOS: cash-out still held -> decided and written before the marker",
      [x.get("pattern", x.get("type")) for x in p.sent] == ["test_then_cashout", "EOS"])
fresh()
got, p = run([sw("C-Q", 0), cash("C-Q", 5), {"type": "EOS", "total_events": 2, "events_received": 2}])
check("EOS in the same batch as the cash-out -> alert before the marker",
      [x.get("pattern", x.get("type")) for x in p.sent] == ["test_then_cashout", "EOS"])
fresh()
got, p = run([cash("C-R", 5)], eos=True)
check("EOS: pending cash-out without probe -> no alert, pending emptied", got == [] and r.zcard(ttc.PENDING_KEY) == 0)

# 10. Clock, TTLs
fresh()
run([sw("C-S", 0), cash("C-S", 5)])
check("ttc_pending has a bounded TTL", 0 < r.ttl(ttc.PENDING_KEY) <= ttc.KEY_TTL)
run([tick(60)])
check("ttc_alerts:{card} has a bounded TTL", 0 < r.ttl("ttc_alerts:C-S") <= ttc.KEY_TTL)
main.process_batch(r, FakeProducer(), [{"type": "BOS", "round_id": "R-TEST"}])
check("BOS resets the stream clock", ttc.clock["ms"] == 0)

# 11. Integration and failure isolation
fresh()
far = dict(lat=33.45, lon=-112.07)
mixed = ([sw("C-T", 0, amount=30, channel="in_person"), sw("C-T", 30, amount=30, channel="in_person", **far)]
         + [sw("C-U", m) for m in (0, 2, 4, 6, 8)]
         + [sw("C-V", 0), cash("C-V", 5)])
got, p = run(mixed, [tick(60)])
check("all three patterns alert in one stream",
      sorted(x.get("pattern") for x in p.sent) == ["card_testing", "impossible_travel", "test_then_cashout"])

fresh()
real = ttc.decide_due
ttc.decide_due = lambda *a: (_ for _ in ()).throw(RuntimeError("simulated P3 bug"))
fb = main.stats["failed_batches"]
got, p = run(mixed, [{"type": "EOS", "total_events": 1, "events_received": 1}])
ttc.decide_due = real
kinds = [x.get("pattern", x.get("type")) for x in p.sent]
check("P3 exception: P1 and P2 alerts still written, EOS marker last",
      sorted(kinds[:-1]) == ["card_testing", "impossible_travel"] and kinds[-1] == "EOS", kinds)
check("P3 failures counted (batch + EOS flush)", main.stats["failed_batches"] - fb == 3, main.stats["failed_batches"] - fb)

print("stats:", {k: main.stats[k] for k in ("cashouts", "ttc_pending", "ttc_no_probe", "ttc_too_many",
                                             "ttc_suppressed", "cashout_alerts")})
finish()
