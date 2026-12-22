"""
Pattern 2, card testing: 5 or more swipes under $2.00 on one card within any 10 minutes of event time.

Called from main.py with swipes that are already deduplicated (seen:{txn_id}) and have "ms" set.
Each new tiny swipe is stored in its card's history in event-time order, then every 10-minute
window that contains it is checked. A late swipe therefore lands in its correct place and can
complete a burst when it arrives; nothing is held back, so nothing needs flushing at EOS.
Sliding windows on event time, kept in Redis (no in-memory windows, no grace period that drops
late events). Pipelines as in main.py.

Redis keys:
  tiny:{card_id}       sorted set of tiny swipes, score = event_time (ms), member = txn_id.
                       Trimmed to TINY_HISTORY_MS of simulated time. Pattern 3 can reuse it.
  ct_alerts:{card_id}  sorted set of this card's card_testing alert times (ms of the 5th swipe);
                       a burst within SUPPRESS_MS of an earlier alert is the same incident
"""

TINY_AMOUNT = 2.00                      # "amount < 2.00", online or in person
WINDOW_MS = 10 * 60 * 1000              # any 10-minute span; exactly 10:00 apart counts (inclusive)
MIN_SWIPES = 5                          # 5 or more tiny swipes in one window
TINY_HISTORY_MS = 12 * 60 * 60 * 1000   # 12 simulated hours, same as pattern 1, for late probes
SUPPRESS_MS = 30 * 60 * 1000            # provisional: one alert per card per +-30 simulated minutes
KEY_TTL = 30 * 60                       # real seconds; backstop (a round is ~19 real minutes)


def is_tiny(swipe):
    """True for a swipe under TINY_AMOUNT. A missing or non-numeric amount is not tiny."""
    amount = swipe.get("amount")
    return isinstance(amount, (int, float)) and not isinstance(amount, bool) and amount < TINY_AMOUNT


def tiny_key(card_id):
    return f"tiny:{card_id}"


def store_tiny(r, swipes):
    """Add tiny swipes to their cards' histories and trim each history to TINY_HISTORY_MS (pipeline 1).
    Trimming is relative to the swipe being added, so a late swipe never trims newer ones."""
    pipe = r.pipeline(transaction=False)
    for s in swipes:
        key = tiny_key(s["card_id"])
        pipe.zadd(key, {s["txn_id"]: s["ms"]})
        pipe.zremrangebyscore(key, "-inf", s["ms"] - TINY_HISTORY_MS - 1)
        pipe.expire(key, KEY_TTL)
    pipe.execute()


def first_window(nearby, me):
    """
    nearby: sorted list of (ms, txn_id) on one card, within WINDOW_MS of me on either side.
    Return the earliest 10-minute window [start, start + WINDOW_MS] that contains me and holds
    at least MIN_SWIPES swipes, as a list of (ms, txn_id); or None.
    """
    for i, (start, _) in enumerate(nearby):
        if start > me[0]:
            break  # later windows can't contain me
        window = [x for x in nearby[i:] if x[0] - start <= WINDOW_MS]
        if me in window and len(window) >= MIN_SWIPES:
            return window
    return None


def find_bursts(r, swipes):
    """
    Store new tiny swipes, then check every window that contains each one (pipeline 2).
    Returns bursts as dicts: card_id, txn_ids (all swipes in the window), ms and txn_id of the
    5th swipe by event time (the swipe that crossed the threshold).
    """
    if not swipes:
        return []
    store_tiny(r, swipes)
    pipe = r.pipeline(transaction=False)
    for s in swipes:
        pipe.zrangebyscore(tiny_key(s["card_id"]), s["ms"] - WINDOW_MS, s["ms"] + WINDOW_MS, withscores=True)

    bursts, found = [], set()
    for s, rows in zip(swipes, pipe.execute()):
        nearby = sorted((int(score), txn_id) for txn_id, score in rows)
        window = first_window(nearby, (s["ms"], s["txn_id"]))
        if not window:
            continue
        fifth_ms, fifth_txn = window[MIN_SWIPES - 1]
        if (s["card_id"], fifth_txn) in found:
            continue  # the same window found again from another swipe in this batch
        found.add((s["card_id"], fifth_txn))
        bursts.append({"card_id": s["card_id"], "ms": fifth_ms, "txn_id": fifth_txn,
                       "txn_ids": [txn for _, txn in window]})
    return bursts


def new_incidents(r, bursts):
    """
    One alert per incident: drop a burst if the card already has a card_testing alert within
    SUPPRESS_MS of its 5th swipe (either side, since swipes arrive late), stored in Redis or
    accepted earlier in this batch. Record the rest (pipelines 3 and 4).
    Returns (bursts to alert on, number suppressed).
    """
    if not bursts:
        return [], 0
    bursts.sort(key=lambda b: b["ms"])
    pipe = r.pipeline(transaction=False)
    for b in bursts:
        pipe.zcount(f"ct_alerts:{b['card_id']}", b["ms"] - SUPPRESS_MS, b["ms"] + SUPPRESS_MS)
    counts = pipe.execute()

    new, suppressed, accepted = [], 0, {}  # accepted: card_id -> alert times in this batch
    pipe = r.pipeline(transaction=False)
    for b, count in zip(bursts, counts):
        in_batch = accepted.setdefault(b["card_id"], [])
        if count > 0 or any(abs(b["ms"] - t) <= SUPPRESS_MS for t in in_batch):
            suppressed += 1
            continue
        in_batch.append(b["ms"])
        key = f"ct_alerts:{b['card_id']}"
        pipe.zadd(key, {b["txn_id"]: b["ms"]})
        pipe.expire(key, KEY_TTL)
        new.append(b)
    pipe.execute()
    return new, suppressed
