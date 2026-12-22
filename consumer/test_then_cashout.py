"""
Pattern 3, test then cash-out: 1 or 2 swipes under $2.00 on a card, then a purchase of $500.00 or
more in electronics or gift_card within 15 minutes after the last of them (event time).

Called from main.py with swipes that are already deduplicated (seen:{txn_id}) and have "ms" set,
after pattern 2 has stored this batch's tiny swipes. The probes are read from pattern 2's
tiny:{card_id} history (card_testing.py), so tiny swipes are stored only once.

The cash-out can arrive before its probes, so it isn't decided right away. It waits in
ttc_pending until the stream clock (the latest event_time seen) is HOLD_MS past the later of its
own event_time and the clock when it arrived. A late cash-out therefore also gets the full hold
for its own late probes. At EOS every pending cash-out is decided (decide_due with clock_ms=None).

Redis keys:
  ttc_pending          sorted set of cash-outs waiting to be decided,
                       member = "card_id|txn_id|event_time ms", score = due time (ms of stream clock)
  ttc_alerts:{card_id} set of the probe txn_ids of this card's test_then_cashout alerts; a cash-out
                       whose probes include one of them is the same incident and is not sent
  tiny:{card_id}       read only, owned by card_testing.py
"""

from card_testing import tiny_key

CASHOUT_AMOUNT = 500.00                       # "amount >= 500.00"
CASHOUT_CATEGORIES = ("electronics", "gift_card")
PROBE_WINDOW_MS = 15 * 60 * 1000              # probes in [cash-out - 15 min, cash-out); exactly 15:00 counts
MIN_PROBES, MAX_PROBES = 1, 2                 # "1 or 2" tiny swipes; 3 or more is not this pattern
HOLD_MS = 30 * 60 * 1000                      # simulated minutes a cash-out waits for late probes
PENDING_KEY = "ttc_pending"
KEY_TTL = 30 * 60                             # real seconds; backstop (a round is ~19 real minutes)

clock = {"ms": 0}  # stream clock: the latest event_time (ms) seen this round


def reset_clock():
    """Start a new round (called at BOS)."""
    clock["ms"] = 0


def advance_clock(swipes):
    """Move the stream clock to the latest event_time in this batch. Returns the clock (ms)."""
    for s in swipes:
        clock["ms"] = max(clock["ms"], s["ms"])
    return clock["ms"]


def is_cashout(swipe):
    """True for a purchase of CASHOUT_AMOUNT or more in one of CASHOUT_CATEGORIES."""
    amount = swipe.get("amount")
    return (isinstance(amount, (int, float)) and not isinstance(amount, bool)
            and amount >= CASHOUT_AMOUNT and swipe.get("category") in CASHOUT_CATEGORIES)


def store_pending(r, cashouts, clock_ms):
    """Hold each cash-out until the stream clock passes max(its event_time, clock_ms) + HOLD_MS."""
    if not cashouts:
        return
    pipe = r.pipeline(transaction=False)
    for s in cashouts:
        member = f"{s['card_id']}|{s['txn_id']}|{s['ms']}"
        pipe.zadd(PENDING_KEY, {member: max(s["ms"], clock_ms) + HOLD_MS})
    pipe.expire(PENDING_KEY, KEY_TTL)
    pipe.execute()


def decide_due(r, clock_ms):
    """
    Decide every pending cash-out that is due at clock_ms (all of them if clock_ms is None, at EOS).
    Returns (alerts, outcomes, still_pending). Each alert has card_id, txn_id, ms and probe_txn_ids;
    outcomes counts the cash-outs rejected: no_probe, too_many (3+ tiny swipes), suppressed.
    """
    members = r.zrangebyscore(PENDING_KEY, "-inf", "+inf" if clock_ms is None else clock_ms)
    outcomes = {"no_probe": 0, "too_many": 0, "suppressed": 0}
    if not members:
        return [], outcomes, r.zcard(PENDING_KEY)

    cashouts = []
    for m in members:
        card_id, txn_id, ms = m.rsplit("|", 2)
        cashouts.append({"card_id": card_id, "txn_id": txn_id, "ms": int(ms)})
    cashouts.sort(key=lambda c: c["ms"])  # earliest first, so it is the one alerted for its probes

    # Pipeline 1: the tiny swipes before each cash-out, and the card's probes already alerted on
    pipe = r.pipeline(transaction=False)
    for c in cashouts:
        pipe.zrangebyscore(tiny_key(c["card_id"]), c["ms"] - PROBE_WINDOW_MS, f"({c['ms']}")
        pipe.smembers(f"ttc_alerts:{c['card_id']}")
    rows = pipe.execute()

    # Pipeline 2: record the alerts' probes and remove every decided cash-out
    alerts, used = [], {}  # used: card_id -> probe txn_ids already alerted (Redis + this call)
    pipe = r.pipeline(transaction=False)
    for i, c in enumerate(cashouts):
        probes, alerted = rows[2 * i], rows[2 * i + 1]
        card_used = used.setdefault(c["card_id"], set(alerted))
        if len(probes) < MIN_PROBES:
            outcomes["no_probe"] += 1
        elif len(probes) > MAX_PROBES:
            outcomes["too_many"] += 1
        elif card_used.intersection(probes):
            outcomes["suppressed"] += 1  # these probes were already reported with another cash-out
        else:
            card_used.update(probes)
            key = f"ttc_alerts:{c['card_id']}"
            pipe.sadd(key, *probes)
            pipe.expire(key, KEY_TTL)
            alerts.append(dict(c, probe_txn_ids=probes))
    pipe.zrem(PENDING_KEY, *members)
    pipe.zcard(PENDING_KEY)
    still_pending = pipe.execute()[-1]
    return alerts, outcomes, still_pending
