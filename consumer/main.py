"""
Consumer: reads swipes from Kafka and detects fraud pattern 1 (impossible travel), pattern 2
(card testing, card_testing.py) and pattern 3 (test then cash-out, test_then_cashout.py). Every
swipe is deduplicated once, then in-person swipes go to pattern 1, swipes under $2.00 go to
pattern 2, and pattern 3 gets all of them (for its stream clock and cash-outs; its probes are
pattern 2's tiny:{card_id} history). Each pattern runs in its own try block.

Each suspected case is logged and written to the fraud-alerts topic. At EOS an EOS marker is written
to fraud-alerts after the last alert. The alert sender (alerts.py) runs as a thread in this process,
reads fraud-alerts with its own consumer group, POSTs alerts to the grader, and then POSTs /submit.
The note parser (notes.py) runs as another thread and uses an LLM to read cardholder notes, so
shared cards (a second user in another city) are not alerted on.
A running count is logged every REPORT_EVERY seconds.

Distances come from Redis GEO commands.
Messages are handled in small batches so each batch needs only a few Redis round trips (pipelines).

Redis keys:
  seen:{txn_id}      dedup marker, SET NX, expires after DEDUP_TTL real seconds
  travel:{card_id}   sorted set of in-person swipes, score = event_time (ms), member = txn_id
  geo:{card_id}      GEO set of the same swipes (member = txn_id), used for GEODIST; the note
                     parser also adds note cities here (member = note:{note_id})
  notes:{card_id}    travel notes parsed by the LLM (notes.py): city and dates
  note_pending:{id}  set while a card's note is being parsed; that card's suspects are held
  alerts:{card_id}   sorted set of this card's alert times (ms); a new alert within
                     SUPPRESS_MS of an earlier one is the same incident and is not sent
  tiny:{card_id}, ct_alerts:{card_id}   pattern 2 keys, see card_testing.py
  ttc_pending, ttc_alerts:{card_id}     pattern 3 keys, see test_then_cashout.py
"""

import json
import math
import os
import threading
import time
import traceback
from datetime import datetime, timezone

import redis
from quixstreams import Application
from quixstreams.models import TopicConfig

import card_testing
import test_then_cashout
from notes import NoteParser
from alerts import AlertSender


KAFKA_BROKER = os.environ["KAFKA_BROKER"]  # set in docker-compose.yml, e.g. redpanda:9092
REDIS_HOST = os.environ["REDIS_HOST"]
REDIS_PORT = int(os.environ["REDIS_PORT"])

TOPIC_NAME = "swipes"
TOPIC_PARTITIONS = 1                     # must match producer/main.py NUM_PARTITIONS
TOPIC_RETENTION_MS = 1 * 60 * 60 * 1000  # must match producer/main.py TOPIC_RETENTION_MS
ALERTS_TOPIC = "fraud-alerts"
ALERTS_RETENTION_MS = 1 * 60 * 60 * 1000  # 1 hour, same as swipes
HISTORY_MS = 12 * 60 * 60 * 1000  # keep 12 simulated hours of in-person swipes per card
SUPPRESS_MS = 2 * 60 * 60 * 1000  # one alert per card per 2 simulated hours (one incident)
DEDUP_TTL = 10 * 60               # real seconds; duplicates arrive within 5 simulated seconds
KEY_TTL = 30 * 60                 # real seconds; backstop for travel:/geo:/alerts: keys (a round is ~19 min)
MAX_SPEED_KMH = 900
NOTE_RADIUS_KM = 100              # a swipe this close to a note's city matches the note
HOLD_SECS = 10                    # real seconds to hold a suspect while its card's note is parsed
BATCH_SIZE = 500                  # max messages per batch
BATCH_WAIT = 0.5                  # max real seconds to fill a batch
REPORT_EVERY = 10                 # real seconds between metrics log lines

# Running totals, written by the main thread and read by the reporter thread
stats = {"messages": 0, "swipes": 0, "in_person": 0, "duplicates": 0,
         "suspected": 0, "suppressed": 0, "excused": 0, "alerts_written": 0,
         "travel_alerts": 0, "tiny": 0, "ct_bursts": 0, "ct_suppressed": 0, "testing_alerts": 0,
         "cashouts": 0, "ttc_pending": 0, "ttc_no_probe": 0, "ttc_too_many": 0, "ttc_suppressed": 0,
         "cashout_alerts": 0,
         "failed_batches": 0, "failed_swipes": 0}
round_state = {"round_id": None}  # set from BOS; every alert carries it
held_suspects = []                # suspects waiting (<= HOLD_SECS) for a note to finish parsing


# One log file per run, e.g. logs/consumer-20261204-142000.log (./logs on the host, see docker-compose.yml)
os.makedirs("logs", exist_ok=True)
LOG_FILE = f"logs/consumer-{datetime.now().strftime('%Y%m%d-%H%M%S')}.log"
log_lock = threading.Lock()


def log(msg):
    """Print a timestamped line to stdout (docker compose logs) and append it to LOG_FILE."""
    line = f"{datetime.now().strftime('%H:%M:%S')} [consumer] {msg}"
    with log_lock:
        print(line, flush=True)
        with open(LOG_FILE, "a") as f:
            f.write(line + "\n")


def reporter():
    """Log running totals every REPORT_EVERY seconds."""
    while True:
        time.sleep(REPORT_EVERY)
        log(f"messages={stats['messages']} swipes={stats['swipes']} in_person={stats['in_person']} "
            f"duplicates={stats['duplicates']} suspected_travel={stats['suspected']} "
            f"suppressed={stats['suppressed']} excused={stats['excused']} held={len(held_suspects)} "
            f"tiny={stats['tiny']} ct_bursts={stats['ct_bursts']} ct_suppressed={stats['ct_suppressed']} "
            f"alerts_written={stats['alerts_written']} travel_alerts={stats['travel_alerts']} "
            f"testing_alerts={stats['testing_alerts']} cashouts={stats['cashouts']} "
            f"ttc_pending={stats['ttc_pending']} ttc_no_probe={stats['ttc_no_probe']} "
            f"ttc_too_many={stats['ttc_too_many']} ttc_suppressed={stats['ttc_suppressed']} "
            f"cashout_alerts={stats['cashout_alerts']} "
            f"failed_batches={stats['failed_batches']} failed_swipes={stats['failed_swipes']}")


# ---------- Helpers ----------

def to_ms(event_time):
    """Convert an ISO event_time like '2030-01-08T09:14:01.077Z' to epoch milliseconds."""
    return int(datetime.fromisoformat(event_time).timestamp() * 1000)


def to_iso(ms):
    """Convert epoch milliseconds back to the stream's format, e.g. '2030-01-08T09:14:01.077Z'."""
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def nearest(candidates, swipe, before):
    """
    Pick the neighbor immediately before (or after) swipe in the card's history.
    Order is (event_time, txn_id), the same order Redis uses, so ties are handled consistently.
    """
    me = (swipe["ms"], swipe["txn_id"])
    if before:
        older = [c for c in candidates if c < me]
        return max(older, default=None)
    newer = [c for c in candidates if c > me]
    return min(newer, default=None)


# ---------- Detection ----------

def drop_duplicates(r, swipes):
    """Return only swipes whose txn_id has not been seen before (pipeline 1)."""
    pipe = r.pipeline(transaction=False)
    for s in swipes:
        pipe.set(f"seen:{s['txn_id']}", 1, nx=True, ex=DEDUP_TTL)
    results = pipe.execute()
    new = [s for s, ok in zip(swipes, results) if ok]
    stats["duplicates"] += len(swipes) - len(new)
    return new


def store_and_find_pairs(r, swipes):
    """
    Add each swipe to its card's time-ordered history and GEO set, trim old history, and find
    the swipes just before and after it by event time (pipeline 2). A late swipe can land between
    two stored swipes, so both pairs are returned.
    Returns a list of (card_id, earlier, later), where earlier/later are (ms, txn_id).
    """
    pipe = r.pipeline(transaction=False)
    for s in swipes:
        travel, geo = f"travel:{s['card_id']}", f"geo:{s['card_id']}"
        pipe.zadd(travel, {s["txn_id"]: s["ms"]})
        pipe.zremrangebyscore(travel, "-inf", s["ms"] - HISTORY_MS)
        pipe.expire(travel, KEY_TTL)
        pipe.geoadd(geo, [s["lon"], s["lat"], s["txn_id"]])
        pipe.expire(geo, KEY_TTL)
    for s in swipes:
        travel = f"travel:{s['card_id']}"
        # 3 on each side so a tie on event_time can't hide the true neighbour
        pipe.zrevrangebyscore(travel, s["ms"], "-inf", start=0, num=3, withscores=True)
        pipe.zrangebyscore(travel, s["ms"], "+inf", start=0, num=3, withscores=True)
    lookups = pipe.execute()[5 * len(swipes):]

    pairs = set()
    for i, s in enumerate(swipes):
        raw = lookups[2 * i] + lookups[2 * i + 1]
        candidates = [(int(score), txn_id) for txn_id, score in raw]
        me = (s["ms"], s["txn_id"])
        prev = nearest(candidates, s, before=True)
        nxt = nearest(candidates, s, before=False)
        if prev:
            pairs.add((s["card_id"], prev, me))
        if nxt:
            pairs.add((s["card_id"], me, nxt))
    return list(pairs)


def find_suspects(r, pairs):
    """
    Measure each pair with GEODIST (pipeline 3) and keep the impossible ones:
    speed > MAX_SPEED_KMH, or no time between swipes but some distance.
    The later swipe of a fast pair is the one reported.
    """
    if not pairs:
        return []
    pipe = r.pipeline(transaction=False)
    for card_id, earlier, later in pairs:
        pipe.geodist(f"geo:{card_id}", earlier[1], later[1], unit="km")
    suspects = []
    for (card_id, earlier, later), km in zip(pairs, pipe.execute()):
        if km is None:  # a member expired from the GEO set
            continue
        hours = (later[0] - earlier[0]) / 3_600_000
        if hours == 0:
            speed = math.inf if km > 0 else 0
        else:
            speed = km / hours
        if speed > MAX_SPEED_KMH:
            suspects.append({"card_id": card_id, "txn_id": later[1], "ms": later[0], "speed": speed,
                             "earlier_txn": earlier[1], "earlier_ms": earlier[0]})
    return suspects


def check_notes(r, suspects):
    """
    Decide which suspects a cardholder note explains (shared cards). Pipelines 4a and 4b.

    A suspect is excused if EITHER swipe of the fast pair is within NOTE_RADIUS_KM of a travel
    note's city and that swipe's date is within the note's dates. Either swipe, because the
    return leg (remote -> home) has its later swipe at home.
    While a card's note is still being parsed (note_pending), its suspects are held for up to
    HOLD_SECS real seconds, then decided with whatever notes exist.

    Returns (ready, excused, held): suspects to alert on, suspects explained by a note,
    and suspects to check again on the next batch.
    """
    if not suspects:
        return [], [], []
    pipe = r.pipeline(transaction=False)
    for s in suspects:
        pipe.lrange(f"notes:{s['card_id']}", 0, -1)
        pipe.exists(f"note_pending:{s['card_id']}")
    results = pipe.execute()

    now = time.time()
    ready, held, to_measure = [], [], []
    for i, s in enumerate(suspects):
        notes, pending = [json.loads(n) for n in results[2 * i]], results[2 * i + 1]
        s.setdefault("held_since", now)
        if pending and now - s["held_since"] < HOLD_SECS:
            held.append(s)
        elif not notes:
            ready.append(s)
        else:
            to_measure.append((s, notes))

    # Distance from each note's city to each swipe of the pair (the city is in geo:{card_id})
    pipe = r.pipeline(transaction=False)
    checks = []
    for s, notes in to_measure:
        for n in notes:
            for txn_id, ms in ((s["txn_id"], s["ms"]), (s["earlier_txn"], s["earlier_ms"])):
                pipe.geodist(f"geo:{s['card_id']}", f"note:{n['note_id']}", txn_id, unit="km")
                checks.append((s, n, to_iso(ms)[:10]))
    distances = pipe.execute() if checks else []

    explained = {}  # id(suspect) -> the note that explains it
    for (s, n, swipe_date), km in zip(checks, distances):
        if km is not None and km <= NOTE_RADIUS_KM and n["start"] <= swipe_date <= n["end"]:
            explained.setdefault(id(s), n)

    excused = []
    for s, _ in to_measure:
        if id(s) in explained:
            s["note"] = explained[id(s)]
            excused.append(s)
        else:
            ready.append(s)
    return ready, excused, held


def log_excused(excused):
    """Log suspects that a cardholder note explains; they are not alerted on."""
    for s in excused:
        stats["excused"] += 1
        n = s["note"]
        log(f"EXCUSED impossible_travel card={s['card_id']} txn={s['txn_id']} "
            f"event_time={to_iso(s['ms'])} note={n['note_id']} city={n['city']} {n['start']}..{n['end']}")


def decide(r, producer, suspects):
    """Check suspects (new ones plus any held ones) against notes, then alert on the rest."""
    suspects = held_suspects + suspects
    ready, excused, held = check_notes(r, suspects)
    held_suspects[:] = held
    log_excused(excused)
    report_new_suspects(r, producer, ready)


def write_alert(producer, alert, key):
    """Produce one alert (or the EOS marker) to fraud-alerts."""
    producer.produce(topic=ALERTS_TOPIC, key=key, value=json.dumps(alert))


def report_new_suspects(r, producer, suspects):
    """
    Send at most one alert per card per incident: skip a suspect if the card already has an
    alert within SUPPRESS_MS (either side, since swipes arrive late). Pipelines 5 and 6.
    """
    if not suspects:
        return
    suspects.sort(key=lambda s: s["ms"])
    pipe = r.pipeline(transaction=False)
    for s in suspects:
        pipe.zcount(f"alerts:{s['card_id']}", s["ms"] - SUPPRESS_MS, s["ms"] + SUPPRESS_MS)
    counts = pipe.execute()

    accepted = {}  # card_id -> alert times accepted in this batch
    pipe = r.pipeline(transaction=False)
    for s, count in zip(suspects, counts):
        stats["suspected"] += 1
        in_batch = accepted.setdefault(s["card_id"], [])
        if count > 0 or any(abs(s["ms"] - t) < SUPPRESS_MS for t in in_batch):
            stats["suppressed"] += 1
            continue
        in_batch.append(s["ms"])
        key = f"alerts:{s['card_id']}"
        pipe.zadd(key, {s["txn_id"]: s["ms"]})
        pipe.expire(key, KEY_TTL)

        event_time = to_iso(s["ms"])
        speed_txt = "inf" if s["speed"] == math.inf else f"{s['speed']:,.0f}"
        log(f"SUSPECTED impossible_travel card={s['card_id']} txn={s['txn_id']} "
            f"event_time={event_time} speed={speed_txt} km/h")
        alert = {"round_id": round_state["round_id"], "pattern": "impossible_travel",
                 "card_id": s["card_id"], "txn_ids": [s["txn_id"]], "event_time": event_time}
        write_alert(producer, alert, key=s["card_id"])
        stats["alerts_written"] += 1
        stats["travel_alerts"] += 1
    pipe.execute()
    producer.flush()  # deliver this batch's alerts now so the sender sees them promptly


def finish_round(r, producer, eos):
    """
    All swipes are processed: emit any final alerts, then write an EOS marker to fraud-alerts.
    The marker lands after every alert (one partition), so the sender knows detection is done.
    Pattern 1's only pending state is suspects held for a note still being parsed: wait for them
    (at most HOLD_SECS) and decide them first. Pattern 3 then decides every cash-out it is still
    holding, due or not. Pattern 2 holds nothing.
    The marker is always written, even if these final checks fail, so /submit still goes out.
    """
    try:
        while held_suspects:
            time.sleep(1)
            decide(r, producer, [])
    except Exception:
        log(traceback.format_exc())
        log(f"ERROR: could not decide {len(held_suspects)} held suspects at EOS, writing the marker anyway")
    try:
        report_cashouts(producer, *test_then_cashout.decide_due(r, None), decided_at="EOS")
    except Exception:
        stats["failed_batches"] += 1
        log(traceback.format_exc())
        log("ERROR: could not decide pending cash-outs at EOS, writing the marker anyway")
    marker = {"type": "EOS", "round_id": round_state["round_id"],
              "events_received": eos.get("events_received"), "total_events": eos.get("total_events"),
              "failed_batches": stats["failed_batches"], "failed_swipes": stats["failed_swipes"]}
    write_alert(producer, marker, key=None)
    producer.flush()
    log(f"EOS: detection finished, alerts_written={stats['alerts_written']} "
        f"(travel_alerts={stats['travel_alerts']} testing_alerts={stats['testing_alerts']} "
        f"cashout_alerts={stats['cashout_alerts']}), "
        f"failed_batches={stats['failed_batches']} failed_swipes={stats['failed_swipes']}, "
        f"marker sent to {ALERTS_TOPIC}")


def detect_travel(r, producer, swipes):
    """Pattern 1: run deduplicated in-person swipes through the impossible-travel detector."""
    stats["in_person"] += len(swipes)
    if swipes:
        decide(r, producer, find_suspects(r, store_and_find_pairs(r, swipes)))
    elif held_suspects:
        decide(r, producer, [])  # no new swipes, but held suspects may be ready


def detect_card_testing(r, producer, swipes):
    """Pattern 2: find bursts of tiny swipes (card_testing.py) and alert once per incident."""
    stats["tiny"] += len(swipes)
    if not swipes:
        return
    bursts = card_testing.find_bursts(r, swipes)
    new, suppressed = card_testing.new_incidents(r, bursts)
    stats["ct_bursts"] += len(bursts)
    stats["ct_suppressed"] += suppressed
    for b in new:
        event_time = to_iso(b["ms"])
        log(f"SUSPECTED card_testing card={b['card_id']} txn={b['txn_id']} event_time={event_time} "
            f"tiny_in_window={len(b['txn_ids'])}")
        alert = {"round_id": round_state["round_id"], "pattern": "card_testing",
                 "card_id": b["card_id"], "txn_ids": b["txn_ids"], "event_time": event_time}
        write_alert(producer, alert, key=b["card_id"])
        stats["alerts_written"] += 1
        stats["testing_alerts"] += 1
    if new:
        producer.flush()  # deliver this batch's alerts now so the sender sees them promptly


def detect_cashout(r, producer, swipes):
    """Pattern 3: hold new cash-outs, then decide the ones that are due (test_then_cashout.py)."""
    clock_ms = test_then_cashout.advance_clock(swipes)
    cashouts = [s for s in swipes if test_then_cashout.is_cashout(s)]
    stats["cashouts"] += len(cashouts)
    test_then_cashout.store_pending(r, cashouts, clock_ms)
    report_cashouts(producer, *test_then_cashout.decide_due(r, clock_ms), decided_at=to_iso(clock_ms))


def report_cashouts(producer, alerts, outcomes, still_pending, decided_at):
    """Write pattern 3's alerts to fraud-alerts and update its stats."""
    stats["ttc_pending"] = still_pending
    stats["ttc_no_probe"] += outcomes["no_probe"]
    stats["ttc_too_many"] += outcomes["too_many"]
    stats["ttc_suppressed"] += outcomes["suppressed"]
    for a in alerts:
        event_time = to_iso(a["ms"])
        log(f"SUSPECTED test_then_cashout card={a['card_id']} txn={a['txn_id']} event_time={event_time} "
            f"probes={','.join(a['probe_txn_ids'])} decided_at={decided_at}")
        alert = {"round_id": round_state["round_id"], "pattern": "test_then_cashout",
                 "card_id": a["card_id"], "txn_ids": [a["txn_id"]], "event_time": event_time}
        write_alert(producer, alert, key=a["card_id"])
        stats["alerts_written"] += 1
        stats["cashout_alerts"] += 1
    if alerts:
        producer.flush()  # deliver this batch's alerts now so the sender sees them promptly


def run_pattern(name, detector, r, producer, swipes):
    """Run one pattern's detector. If it fails, log and count it, so the other patterns still run."""
    try:
        detector(r, producer, swipes)
    except Exception:
        stats["failed_batches"] += 1
        stats["failed_swipes"] += len(swipes)
        log(traceback.format_exc())
        log(f"ERROR: {name} failed on this batch, {len(swipes)} swipes were not checked "
            f"(failed_batches={stats['failed_batches']})")


def detect(r, producer, swipes):
    """Deduplicate every swipe once, then hand each pattern the swipes it uses."""
    for s in swipes:
        s["ms"] = to_ms(s["event_time"])
    if swipes:
        swipes = drop_duplicates(r, swipes)
    run_pattern("impossible_travel", detect_travel, r, producer,
                [s for s in swipes if s.get("channel") == "in_person"])
    run_pattern("card_testing", detect_card_testing, r, producer,
                [s for s in swipes if card_testing.is_tiny(s)])
    # after card_testing, so this batch's probes are already in tiny:{card_id}
    run_pattern("test_then_cashout", detect_cashout, r, producer, swipes)


def process_batch(r, producer, messages):
    """
    Run one batch of decoded messages through the detectors.
    If dedup fails, the batch's swipes are counted as failed and logged (not silently dropped);
    a failure inside one pattern is handled by run_pattern(). Either way, an EOS in the same
    batch is still handled so the round is submitted.
    """
    swipes, eos = [], None
    for m in messages:
        mtype = m.get("type")
        if mtype == "BOS":
            round_state["round_id"] = m.get("round_id")
            test_then_cashout.reset_clock()
            log(f"BOS round_id={m.get('round_id')} sim_date={m.get('sim_date')}")
        elif mtype == "EOS":
            eos = m
            log(f"EOS total_events={m.get('total_events')} events_received={m.get('events_received')}")
        elif mtype == "swipe":
            stats["swipes"] += 1
            swipes.append(m)

    try:
        detect(r, producer, swipes)
    except Exception:
        stats["failed_batches"] += 1
        stats["failed_swipes"] += len(swipes)
        log(traceback.format_exc())
        log(f"ERROR: batch failed before detection (dedup), {len(swipes)} swipes were not checked "
            f"(failed_batches={stats['failed_batches']})")

    # EOS is handled last, after every swipe in this batch has been checked
    if eos:
        finish_round(r, producer, eos)


# ---------- Main loop ----------

def run_thread(name, target):
    """Run a helper thread (alert sender, note parser). If it crashes, stop the whole consumer."""
    try:
        target()
    except Exception:
        log(traceback.format_exc())
        log(f"FATAL: {name} crashed, exiting")
        os._exit(1)


def make_topics_and_producer(app):
    """
    Create both topics on the broker before anything subscribes, then return a producer.
    app.topic() fetches the topic, or creates it if missing, and returns once it exists.
    Declaring swipes here too (same config as producer/main.py) means the detector can't
    subscribe before the producer has created it. If both create it at once, quixstreams
    logs "already exists" and continues.
    """
    app.topic(
        name=TOPIC_NAME,
        value_serializer="json",
        config=TopicConfig(
            num_partitions=TOPIC_PARTITIONS,
            replication_factor=1,  # single broker
            extra_config={"retention.ms": str(TOPIC_RETENTION_MS)},
        ),
    )
    app.topic(
        name=ALERTS_TOPIC,
        value_serializer="json",
        config=TopicConfig(
            num_partitions=1,
            replication_factor=1,  # single broker
            extra_config={"retention.ms": str(ALERTS_RETENTION_MS)},
        ),
    )
    return app.get_producer()


def run():
    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    app = Application(
        broker_address=KAFKA_BROKER,
        consumer_group="fraud-detectors",
        auto_offset_reset="earliest",
    )
    producer = make_topics_and_producer(app)  # before any thread subscribes to either topic
    threading.Thread(target=reporter, daemon=True).start()
    threading.Thread(target=run_thread, args=("alert sender", AlertSender(log).run), daemon=True).start()
    threading.Thread(target=run_thread, args=("note parser", NoteParser(log).run), daemon=True).start()
    log(f"consuming {TOPIC_NAME} from {KAFKA_BROKER}")

    with app.get_consumer() as consumer:
        consumer.subscribe([TOPIC_NAME])
        while True:
            # Collect up to BATCH_SIZE messages, or whatever arrives within BATCH_WAIT seconds
            batch, last_msg = [], None
            deadline = time.time() + BATCH_WAIT
            while len(batch) < BATCH_SIZE and time.time() < deadline:
                msg = consumer.poll(0.1)
                if msg is None:
                    continue
                if msg.error() is not None:
                    raise Exception(msg.error())
                try:
                    batch.append(json.loads(msg.value()))
                except json.JSONDecodeError:
                    log(f"skipping bad JSON at offset {msg.offset()}")
                last_msg = msg

            if not batch:
                if held_suspects:
                    decide(r, producer, [])  # stream is quiet; still release held suspects on time
                continue
            process_batch(r, producer, batch)  # logs and counts its own detection failures
            stats["messages"] += len(batch)
            consumer.store_offsets(last_msg)  # commit once per batch, not per message


if __name__ == "__main__":
    run()
