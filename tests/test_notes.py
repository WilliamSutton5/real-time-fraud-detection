"""Offline tests for the note parser (pattern 1) and the excuse rule. Uses the throwaway Redis,
a fake HTTP client (no NVIDIA calls) and a fake Kafka consumer. No credentials are read."""
import json, sys, time
from helpers import check, finish, test_redis, FakeProducer
import httpx
import main, notes

r = test_redis()
logs = []

# ---------- Fake LLM HTTP replies ----------
REQ = httpx.Request("POST", notes.LLM_URL)
def reply(content=None, status=200, body=None):
    if body is None:
        body = {"choices": [{"message": {"content": content}}]}
    raw = body if isinstance(body, str) else json.dumps(body)
    return httpx.Response(status, text=raw, request=REQ)

class FakeClient:
    def __init__(self, replies): self.replies, self.calls = list(replies), 0
    def post(self, url, json=None, timeout=None):
        self.calls += 1
        x = self.replies.pop(0)
        if isinstance(x, Exception): raise x
        return x

sleeps = []
notes.time.sleep = lambda s: sleeps.append(s)   # no real waiting; record rate-limit sleeps

NOTE = {"type": "cardholder_note", "note_id": "nt1", "card_id": "C-1",
        "text": "My husband will use our card in Phoenix from today through Friday.",
        "event_time": "2030-01-08T08:00:00.000Z"}
GOOD = '```json\n{"is_travel": true, "city": "Phoenix", "lat": 33.45, "lon": -112.07, "start": "2030-01-08", "end": "2030-01-11"}\n```'

def parse_with(replies):
    p = notes.NoteParser(logs.append)
    p.client = FakeClient(replies)
    res, err = p.parse(NOTE)
    return res, err, p.client.calls

# ---------- 1. Validation and API failures ----------
res, err, n = parse_with([reply(GOOD)])
check("valid reply in ``` fences is parsed", res and res["city"] == "Phoenix" and res["end"] == "2030-01-11" and n == 1)
res, err, n = parse_with([reply('{"is_travel": false, "city": null}')])
check("non-travel note -> is_travel False", res == {"is_travel": False})
res, err, n = parse_with([reply('{"is_travel": true, "city": "Phoenix", "lat": 33.4, "lon": -112, "start": "2030-01-11", "end": "2030-01-08"}')])
check("reversed dates are swapped", res["start"] == "2030-01-08" and res["end"] == "2030-01-11")

malformed = {
    "no JSON in reply": reply("Sure! The city is Phoenix."),
    "empty content (None)": reply(None),
    "content is a list (TypeError)": reply(["not", "text"]),
    "empty choices (IndexError)": reply(body={"choices": []}),
    "missing choices (KeyError)": reply(body={"error": "x"}),
    "200 with non-JSON body": reply(body="<html>oops</html>"),
    "start date is a number (TypeError)": reply('{"is_travel": true, "city": "Phoenix", "lat": 33.4, "lon": -112, "start": 20300108, "end": null}'),
    "lat is a boolean": reply('{"is_travel": true, "city": "Phoenix", "lat": true, "lon": -112, "start": "2030-01-08", "end": "2030-01-09"}'),
    "lat out of range": reply('{"is_travel": true, "city": "Phoenix", "lat": 933, "lon": -112, "start": "2030-01-08", "end": "2030-01-09"}'),
    "city missing": reply('{"is_travel": true, "city": "", "lat": 33, "lon": -112, "start": "2030-01-08", "end": "2030-01-09"}'),
    "bad date string": reply('{"is_travel": true, "city": "Phoenix", "lat": 33, "lon": -112, "start": "Friday", "end": null}'),
    "is_travel not boolean": reply('{"is_travel": "yes"}'),
    "HTTP 500": reply(status=500, body={"error": "server"}),
    "HTTP 410 (model retired)": reply(status=410, body={"error": "gone"}),
    "HTTP 401 (bad key)": reply(status=401, body={"error": "unauthorized"}),
    "timeout": httpx.ReadTimeout("timed out", request=REQ),
    "connection error": httpx.ConnectError("refused", request=REQ),
}
for name, bad in malformed.items():
    res, err, n = parse_with([bad, bad])
    check(f"malformed/failed: {name} -> skipped after 2 tries", res is None and err and n == 2, err)

res, err, n = parse_with([reply("garbage"), reply(GOOD)])
check("retry succeeds after one malformed reply", res and res["city"] == "Phoenix" and n == 2)

sleeps.clear()
res, err, n = parse_with([reply(status=429, body={}), reply(GOOD)])
check("429 backs off 5 s, then retries", res and 5 in sleeps, f"sleeps={sleeps}")

# Rate limit: two calls back to back must be >= MIN_CALL_GAP apart
sleeps.clear()
p = notes.NoteParser(logs.append); p.client = FakeClient([reply(GOOD), reply(GOOD)])
p.parse(NOTE); p.parse(NOTE)
check("calls spaced by MIN_CALL_GAP (40/min limit)", sleeps and max(sleeps) > 1.4, f"sleeps={[round(s,2) for s in sleeps]}")

# ---------- 2. handle(): Redis state ----------
p = notes.NoteParser(logs.append); p.client = FakeClient([reply(GOOD)])
p.handle(NOTE)
stored = [json.loads(x) for x in r.lrange("notes:C-1", 0, -1)]
check("travel note stored in notes:C-1", stored and stored[0]["city"] == "Phoenix")
check("note city added to geo:C-1", r.geopos("geo:C-1", "note:nt1")[0] is not None)
check("notes:/geo: keys have bounded TTLs", 0 < r.ttl("notes:C-1") <= notes.KEY_TTL and 0 < r.ttl("geo:C-1") <= notes.KEY_TTL)
check("note_pending cleared after parsing", not r.exists("note_pending:C-1"))
p.client = FakeClient([reply("junk"), reply("junk")])
p.handle(dict(NOTE, note_id="nt-bad", card_id="C-BAD"))
check("malformed note stores nothing and clears pending", not r.exists("notes:C-BAD") and not r.exists("note_pending:C-BAD"))

# ---------- 3. run(): a crashing note doesn't stop the parser ----------
class Msg:
    def __init__(self, v): self.v = json.dumps(v).encode()
    def error(self): return None
    def value(self): return self.v
class FakeConsumer:
    def __init__(self, msgs): self.msgs = msgs; self.stored = 0
    def __enter__(self): return self
    def __exit__(self, *a): return False
    def subscribe(self, topics): pass
    def poll(self, t):
        if not self.msgs: raise KeyboardInterrupt  # end of test input
        return self.msgs.pop(0)
    def store_offsets(self, m): self.stored += 1
fc = FakeConsumer([Msg(dict(NOTE, note_id="nt-boom", card_id="C-BOOM")),
                   Msg({"type": "swipe", "txn_id": "x", "card_id": "C-9"}),
                   Msg(dict(NOTE, note_id="nt-ok", card_id="C-OK"))])
class FakeApp:
    def __init__(self, **kw): pass
    def get_consumer(self): return fc
notes.Application = FakeApp
p = notes.NoteParser(logs.append)
handled = []
real_handle = p.handle
def handle(note):
    if note["note_id"] == "nt-boom": raise redis.ConnectionError("simulated Redis outage")
    handled.append(note["note_id"])
p.handle = handle
logs.clear()
try: p.run()
except KeyboardInterrupt: pass
check("Redis error on one note is logged, parser keeps going", handled == ["nt-ok"] and fc.stored == 3
      and any("ERROR: note nt-boom" in l for l in logs))

# ---------- 4. Excuse rule (main.check_notes) against real GEODIST ----------
HOME, PHX, SEA = (38.03, -78.48), (33.45, -112.07), (47.61, -122.33)
def ms(t): return main.to_ms(t)
def add(card, txn, pos):
    r.geoadd(f"geo:{card}", [pos[1], pos[0], txn])
def suspect(card, e_txn, e_t, l_txn, l_t):
    return {"card_id": card, "txn_id": l_txn, "ms": ms(l_t), "speed": 2000,
            "earlier_txn": e_txn, "earlier_ms": ms(e_t)}
for card in ("C-1", "C-2"):
    add(card, "home1", HOME); add(card, "phx1", PHX); add(card, "phx_late", PHX); add(card, "sea1", SEA); add(card, "home2", HOME)

cases = [
    ("outbound: home -> Phoenix, in note dates", suspect("C-1", "home1", "2030-01-08T09:00:00Z", "phx1", "2030-01-08T10:00:00Z"), "excused"),
    ("return:   Phoenix -> home, in note dates", suspect("C-1", "phx1", "2030-01-09T12:00:00Z", "home2", "2030-01-09T13:00:00Z"), "excused"),
    ("Phoenix swipe after note dates (Jan 12)", suspect("C-1", "home1", "2030-01-12T09:00:00Z", "phx_late", "2030-01-12T10:00:00Z"), "ready"),
    ("Phoenix swipe before note dates (Jan 7)", suspect("C-1", "home1", "2030-01-07T09:00:00Z", "phx_late", "2030-01-07T10:00:00Z"), "ready"),
    ("same trip on a card with no note (C-2)", suspect("C-2", "home1", "2030-01-08T09:00:00Z", "phx1", "2030-01-08T10:00:00Z"), "ready"),
    ("fraud in a third city: home -> Seattle", suspect("C-1", "home1", "2030-01-08T09:00:00Z", "sea1", "2030-01-08T10:00:00Z"), "ready"),
    ("KNOWN LIMIT: Phoenix -> Seattle (either-swipe rule)", suspect("C-1", "phx1", "2030-01-08T09:00:00Z", "sea1", "2030-01-08T10:00:00Z"), "excused"),
]
for name, s, expected in cases:
    ready, excused, held = main.check_notes(r, [s])
    got = "excused" if excused else "ready" if ready else "held"
    check(f"excuse rule: {name} -> {expected}", got == expected, f"got {got}")

# ---------- 5. Pending notes and EOS ----------
r.set("note_pending:C-2", 1, ex=60)
s = suspect("C-2", "home1", "2030-01-08T09:00:00Z", "phx1", "2030-01-08T10:00:00Z")
ready, excused, held = main.check_notes(r, [s])
check("suspect held while its card's note is pending", held == [s])
s["held_since"] = time.time() - main.HOLD_SECS
ready, excused, held = main.check_notes(r, [s])
check("held suspect released after HOLD_SECS even if still pending", ready == [s])

main.round_state["round_id"] = "R-TEST"
s = suspect("C-2", "home1", "2030-01-08T09:00:00Z", "phx1", "2030-01-08T10:00:00Z")
s.pop("held_since", None)
main.held_suspects[:] = []
fp = FakeProducer()
main.decide(r, fp, [s])                          # pending -> held
check("decide() holds the suspect (pending note never finishes)", len(main.held_suspects) == 1)
t0 = time.time()
main.finish_round(r, fp, {"type": "EOS", "total_events": 1, "events_received": 1})
waited = time.time() - t0
kinds = [m.get("type", m.get("pattern")) for m in fp.sent]
check("EOS: held suspect decided, alert written before the marker", kinds == ["impossible_travel", "EOS"], kinds)
check("EOS wait is bounded by HOLD_SECS", waited <= main.HOLD_SECS + 1.5, f"waited {waited:.1f}s")

finish()
