# Real-Time Fraud Detection Pipeline

A streaming pipeline that detects credit-card fraud in a live transaction feed of about 200,000
events, running in Docker on Kafka (Redpanda) and Redis. It catches three fraud patterns while
the stream is still running and reports each one to a scoring service within seconds.

In an officially evaluated production run on a **simulated** transaction stream, the pipeline
processed **201,107 events with zero data loss** and detected **321 of 321 planted fraud cases**
with precision, recall and F1 of **1.000** for all three implemented patterns.

> **Origin:** this project originated as University of Virginia data engineering coursework and
> was built on instructor-provided starter infrastructure (see [Project provenance](#project-provenance)).
> It was evaluated against a simulated transaction stream and has not been deployed commercially.

## Contents

- [Highlights](#highlights)
- [Technology stack](#technology-stack)
- [Architecture](#architecture)
- [Fraud detection patterns](#fraud-detection-patterns)
- [Stream processing details](#stream-processing-details)
- [Results](#results)
- [Running the project](#running-the-project)
- [Testing](#testing)
- [Monitoring and logs](#monitoring-and-logs)
- [Known limitations](#known-limitations)
- [Project provenance](#project-provenance)
- [AI-assisted development](#ai-assisted-development)

## Highlights

- **Event-time processing:** every rule uses the transaction's `event_time`, not arrival time.
  Late and out-of-order events are placed in their correct position in each card's history.
- **Duplicate-safe counting:** about 0.5% of events are resent; each `txn_id` is counted once.
- **Three detectors** sharing one deduplicated stream, with failures in one pattern isolated
  from the others.
- **Bounded state:** all detector state lives in Redis with explicit TTLs and a memory cap.
- **Reliable end-of-stream handling:** pending decisions are flushed, every alert is delivered,
  and the final submission is sent automatically (6.7 seconds after end of stream in production).
- **Runs in 2 CPUs and 4 GiB** of memory with one `docker compose up`.
- **118 automated offline tests**, using stubbed Kafka and HTTP and a throwaway Redis.

## Technology stack

| Layer | Technology |
|---|---|
| Language | Python 3 |
| Message broker | Kafka API via [Redpanda](https://redpanda.com) (single broker), Redpanda Console for inspection |
| Stream client | [`quixstreams`](https://github.com/quixio/quix-streams) (Kafka producer and consumers) |
| State store | Redis (sorted sets, GEO sets, lists, `SET NX`), `maxmemory 512mb`, `volatile-ttl` eviction |
| Ingestion | `websocket-client` |
| HTTP | `httpx` (scoring service, LLM API) |
| Language model | NVIDIA-hosted LLM (OpenAI-compatible API) for parsing free-text cardholder notes |
| Deployment | Docker Compose |

## Architecture

```mermaid
flowchart LR
    WS[WebSocket stream] --> P[producer]
    P --> S[(Kafka: swipes)]
    S --> D[detector thread]
    S --> N[note parser thread]
    N <--> L[LLM API]
    N --> R[(Redis)]
    D <--> R
    D --> A[(Kafka: fraud-alerts)]
    A --> AS[alert sender thread]
    AS --> G[Scoring service<br>/alert, /submit]
```

| Component | Code | Role |
|---|---|---|
| Producer | `producer/main.py` | Reads the WebSocket and writes every data message to the `swipes` topic. A reader thread and a Kafka writer thread are joined by a queue, so Kafka never slows down the socket. Adds `events_received` to the end-of-stream (`EOS`) message. |
| Detector | `consumer/main.py` | Deduplicates each batch, runs impossible-travel detection, and calls the other two detectors. Writes alerts to `fraud-alerts`. |
| | `consumer/card_testing.py` | Card-testing detection (sliding event-time windows). |
| | `consumer/test_then_cashout.py` | Test-then-cash-out detection (held purchases, probe matching). |
| Alert sender | `consumer/alerts.py` | Reads `fraud-alerts`, batches alerts to the scoring service, and sends the final submission. |
| Note parser | `consumer/notes.py` | Sends each cardholder note to an LLM once and stores the parsed travel plan in Redis. |
| Infrastructure | `docker-compose.yml` | Redpanda broker, Redpanda Console (http://localhost:8080) and Redis. |

The detector, alert sender and note parser run as three threads in one container, but each is a
separate module with its **own Kafka consumer group** (`fraud-detectors`, `alert-sender`,
`note-parser`). Alerts pass between them only through the `fraud-alerts` topic, never in memory.

### Kafka topics

| Topic | Partitions | Key | Retention | Written by |
|---|---|---|---|---|
| `swipes` | 1 | `card_id` (start- and end-of-stream markers have none) | 1 hour | producer |
| `fraud-alerts` | 1 | `card_id` (none for the `EOS` marker) | 1 hour | detector |

Both topics are declared with the same configuration by the producer and the consumer before
anything subscribes, so container start-up order does not matter.

**Why one partition is enough.** The stream peaks at about 480 messages per second near the end
of a round. In production, the single detector kept pace throughout: its committed-offset lag
peaked at 1,534 messages (about 3 seconds of stream) and was **0 at end of stream**. Offline, the
three detectors together process about 21,000 messages per second, roughly 40 times the peak
rate. Adding partitions would add consumers to coordinate without a throughput need. A single
partition also gives a total order, which the end-of-stream handoff below relies on. Keying by
`card_id` keeps the option open: if the topic were split later, each card's events would still
stay together on one partition.

**How the alert sender knows detection is finished.** When the detector reads `EOS` from
`swipes`, it finishes the current batch, decides every held item (pending cardholder-note checks
and held cash-outs), flushes its Kafka producer, and only then writes an `EOS` **marker** to
`fraud-alerts`. Because `fraud-alerts` has one partition, Kafka delivers that marker to the alert
sender **after every alert** the detector wrote. When the sender reads the marker, it posts its
remaining buffered alerts and then sends `/submit` with the producer's `events_received` count. If
a detection step fails, the failure is counted and logged, and the marker and submission still go
out.

### Redis state

All TTLs are in real seconds; a full stream lasts about 19 real minutes and represents one
simulated day.

| Key | Type | Contents | TTL |
|---|---|---|---|
| `seen:{txn_id}` | string, `SET NX` | deduplication marker for every transaction | 10 min |
| `travel:{card_id}` | sorted set | in-person transactions, score = event time; trimmed to 12 simulated hours | 30 min |
| `geo:{card_id}` | GEO set | location of each transaction and of each travel note's city | 30 min |
| `alerts:{card_id}` | sorted set | event times of impossible-travel alerts already sent | 30 min |
| `notes:{card_id}` | list | parsed travel notes: city, start and end dates | 30 min |
| `note_pending:{card_id}` | string | set while the card's note is being parsed | 60 s |
| `tiny:{card_id}` | sorted set | transactions under $2.00, score = event time; trimmed to 12 simulated hours | 30 min |
| `ct_alerts:{card_id}` | sorted set | event times of card-testing alerts already sent | 30 min |
| `ttc_pending` | sorted set | held cash-out purchases, score = time they are due on the stream clock | 30 min |
| `ttc_alerts:{card_id}` | set | probe transactions already reported for test-then-cash-out | 30 min |

Each detection stage uses **one Redis pipeline per batch** (up to 500 messages or 0.5 s), and
Kafka offsets are committed in batches, which keeps per-message overhead low.

## Fraud detection patterns

### 1. Impossible travel

The same card is used in person at two places too far apart for the time between them.

- Uses only `in_person` transactions (online transactions carry the merchant's registered address).
- Each new transaction is compared with the card's stored transactions **just before and just
  after** it by event time, so a late transaction is checked in its correct place.
- Distance comes from Redis `GEODIST`. A pair is suspicious if the speed exceeds **900 km/h**,
  or if the time difference is zero and the distance is above zero. The alert names the later
  transaction.
- **Cardholder notes:** some cards are legitimately shared by people in two cities, and the only
  evidence is a free-text note such as *"my husband will be using our card in Phoenix through
  Friday."* An LLM turns each note into a city, coordinates and a date range, with one call per
  note (never per transaction). A suspicious pair is excused if either transaction is within
  100 km of the note's city during its dates. While a card's note is still being parsed, its
  suspects are held for up to 10 real seconds.
- **One alert per incident:** a suspect is skipped if the card already has an alert within
  ±2 simulated hours.

### 2. Card testing

A thief checks a stolen card with many tiny purchases: **5 or more transactions under $2.00 on one
card within any 10 minutes** of event time.

- Tiny transactions are stored by event time in `tiny:{card_id}`. For each new one, the detector
  checks every 10-minute window that contains it (a true sliding window, not fixed buckets, so a
  burst is never split in two).
- Windows are rebuilt from Redis on each arrival, so a late probe lands in its correct place and
  can complete a burst. Nothing is held back, so there is nothing to flush at end of stream.
- The alert lists every transaction in the window and reports the fifth one's event time.
  A repeat burst within ±30 simulated minutes on the same card is suppressed.

### 3. Test then cash-out

A thief makes **1 or 2 tiny test purchases, then a purchase of $500 or more in electronics or gift
cards within 15 minutes** of the last one.

- Reuses the card-testing detector's tiny-transaction history, so probes are stored once.
- **Holds each large purchase on the stream clock** (the latest event time seen) for 30 simulated
  minutes after its event time, or after its arrival if it arrived late. This gives late probes
  time to arrive, including probes that arrive after the purchase they belong to.
- When due, it counts the card's tiny transactions in the 15 minutes before the purchase and alerts
  only on exactly 1 or 2 (0 is a normal purchase; 3 or more is card testing).
- A purchase is suppressed if any of its probes was already reported, so a second purchase on the
  same probes does not create a duplicate alert.
- At end of stream, every held purchase is decided before the `EOS` marker is written.

## Stream processing details

**Deduplication.** About 0.5% of transactions are sent twice, always within 5 simulated seconds.
Every transaction passes through `SET seen:{txn_id} NX EX 600` once per batch, before any
detector sees it. Duplicates are never stored, so a resent probe cannot push a card over a
threshold. In production, 1,016 duplicates were dropped.

**Late and out-of-order events.** Most events arrive seconds late; some arrive hours late in
simulated time. Each detector stores history in Redis sorted sets scored by event time, so late
events are inserted in order rather than appended:

| Pattern | How long it waits | What happens to an event that arrives later |
|---|---|---|
| Impossible travel | decided on arrival; history kept for 12 simulated hours | compared with its correct neighbours when it arrives; alerts cannot be withdrawn |
| Card testing | decided on arrival; history kept for 12 simulated hours | can still complete a burst when it arrives |
| Test then cash-out | 30 simulated minutes after the purchase (or its late arrival) | a probe arriving after its purchase was decided is missed |

**End of stream (`EOS`).** The detector decides all held work, writes the `EOS` marker, and the
alert sender submits as described in [Architecture](#kafka-topics).
Each pattern runs in its own `try` block, so a failure in one pattern is logged and counted
(`failed_batches`, `failed_swipes`) without stopping the others or the final submission.

**Delivery to the scoring service.** The alert sender uses one `httpx.Client` for the whole run,
posts buffered alerts as a JSON array at most every 10 seconds, and retries timeouts and 5xx
responses up to five times.

## Results

### Officially evaluated production run

These results are from the original, single officially evaluated production run against a
**simulated** transaction stream (one simulated day of activity from about 3,000 cards), as
confirmed by the official evaluation report. The planted fraud cases and decoys were unknown in
advance. A detailed, sanitized breakdown is in
[`logs/production-summary.md`](logs/production-summary.md).

| Pattern | Cases detected | Precision | Recall | F1 | False positives | Missed | Late |
|---|---|---|---|---|---|---|---|
| Impossible travel | 96 / 96 | 1.000 | 1.000 | 1.000 | 0 | 0 | 0 |
| Card testing | 108 / 108 | 1.000 | 1.000 | 1.000 | 0 | 0 | 0 |
| Test then cash-out | 117 / 117 | 1.000 | 1.000 | 1.000 | 0 | 0 | 0 |
| **Total** | **321 / 321** | | | | **0** | **0** | **0** |

- **201,107 of 201,107 events** received and processed, with zero data loss.
- **Final submission 6.7 seconds after end of stream** (limit: 60 seconds).
- 0 failed batches. The 321 alerts were delivered in 93 batched `POST /alert` requests, all
  returning HTTP 200.
- Peak sampled CPU was 35.9% of one core across all containers, and peak sampled memory was
  899 MiB, well under the 4 GiB limit.

A fourth optional pattern in the original project, merchant-terminal bursts, was **not
implemented**.

### Practice rounds

Before the evaluated run, the pipeline was tuned on repeated practice rounds. The final rehearsal,
with the same code and images as production, scored F1 1.000 on impossible travel and card testing
and 0.995 on test then cash-out (one missed case). One early practice round lost about 2,500
events when the host laptop went to sleep; later runs kept the machine awake, and Kafka and the
consumer had lost nothing.

## Running the project

> **External services required.** The stream and scoring service used for the evaluated run were
> private course infrastructure and are not part of this repository. To run the full pipeline
> independently, you need a compatible **WebSocket transaction stream** and **alert endpoint**
> (described below). The [offline tests](#testing) need neither.

**Expected interfaces.**

- **Stream:** a WebSocket at `{WS_HOST}/{WS_ENDPOINT}?token={WS_TOKEN}` that sends JSON text
  messages with a `type` field: a `BOS` start marker with a `round_id`, then `swipe` messages
  (`txn_id`, `card_id`, `channel`, `amount`, `category`, `lat`, `lon`, `event_time`, ...) and
  `cardholder_note` messages (`note_id`, `card_id`, `text`, `event_time`), then an `EOS` marker
  with `total_events`.
- **Alert endpoint:** an HTTP service at `GRADER_URL` that accepts `POST /alert` (a JSON array of
  alerts) and `POST /submit` (the round's final event count), authenticated with
  `Authorization: Bearer {WS_TOKEN}`.

**Requirements:** Docker with **2 CPUs and 4 GB** of memory available (Docker Desktop: Settings →
Resources). Redpanda is capped with `--smp 1 --memory 1G` and Redis with `maxmemory 512mb`.

**Configuration** comes from environment variables that `docker-compose.yml` passes to the
containers. Export them in your shell, or copy [`.env.example`](.env.example) to `.env`
(which is git-ignored). `docker compose up` stops with an error if a required variable is missing.
Secrets are never written to code or logs.

| Variable | Required | Purpose |
|---|---|---|
| `WS_HOST` | yes | WebSocket server, for example `ws://stream.example.com` |
| `WS_ENDPOINT` | yes | stream path on that server |
| `WS_TOKEN` | yes | authenticates to the stream and the alert endpoint |
| `GRADER_URL` | yes | base URL of the alert endpoint |
| `NVIDIA_API_KEY` | optional | LLM for cardholder notes; without it, detection runs but shared cards are not excused |
| `STUDENT_ID` | optional | identifier included in the final submission |

```bash
cp .env.example .env     # then fill in the values
docker compose down -v   # start from clean Kafka and Redis state
docker compose up
```

The consumer submits automatically after end of stream; no manual steps are needed.

## Testing

The `tests/` folder runs all three detectors, the alert sender and the note parser **without
Docker, the stream, the scoring service or the LLM**. It uses a fake Kafka producer, fake HTTP
replies and a throwaway Redis server on port 6390 (the tests refuse to run against 6379). Only
dummy credentials are set, and logs go to a temporary folder.

```bash
pip install -r consumer/requirements.txt   # also requires redis-server on the PATH
sh tests/run_tests.sh                       # VERBOSE=1 prints every check
```

| File | Checks | Covers |
|---|---|---|
| `test_eos.py` | 7 | marker and submission still sent when Redis or a batch fails |
| `test_notes.py` | 41 | LLM reply validation, retries, rate limiting, excuse rule, held suspects |
| `test_card_testing.py` | 38 | thresholds, exact 10-minute boundary, $2.00 vs $1.99, duplicates, late and shuffled arrivals, failure isolation |
| `test_cashout.py` | 32 | 1–2 probes, $500.00 vs $499.99, 15-minute boundary, late probes and purchases, all three patterns together |
| `perf_synthetic.py` | benchmark | about 100,000 synthetic transactions through all detectors |

All **118 checks passed**. The benchmark ran at about 21,000 messages per second with about 12 MB
of Redis memory.

## Monitoring and logs

During a run, the producer and consumer each write running totals every 10 seconds to `logs/`
(a host-mounted folder that survives `docker compose down`):

- `producer-<endpoint>-<time>.log`: messages received, produced and delivered.
- `consumer-<time>.log`: messages, duplicates, per-pattern counts, alerts written, one line per
  alert and note, and every scoring-service reply.
- `notes-<time>.jsonl`: each cardholder note and its parsed LLM result.
- `submit-<round>-<time>.json`: the final submission and its reply.

Live checks used during runs:

```bash
docker stats --no-stream                                  # CPU and memory per container
docker exec redpanda rpk group describe fraud-detectors   # consumer lag
grep -E "ERROR|WARNING" logs/consumer-*.log               # should print nothing
```

New run logs are git-ignored. The committed `logs/` folder holds the evaluated run's
[sanitized summary](logs/production-summary.md), its `docker stats` and consumer-lag snapshots
(taken about every 30 seconds), and end-of-run lag, memory and exit-status files. The raw
producer, consumer and note-parser logs are not published because they contain personal
identifiers and service addresses.

## Known limitations

- **Alerts cannot be withdrawn.** A late transaction that completes an incident triggers an alert
  only when it arrives, which may be after the on-time window.
- **Fixed suppression windows** (±2 hours for impossible travel, ±30 minutes for card testing) can
  merge two genuine incidents on the same card that occur close together.
- **Very late events** (more than about 12 simulated hours late, or a probe that arrives after its
  purchase was decided) are missed.
- **Note matching** depends on the LLM's city coordinates and date parsing. A fraudulent
  transaction in a third city, paired with one in the note's city, would be excused.
- **No replay:** the stream has no cursor, so anything sent while the producer is disconnected is lost.
- **Operational gaps:** package versions are not pinned, and containers have no restart policy.
- The detection rules (thresholds, windows, amounts) were defined by the project specification
  for a simulated dataset; they are not tuned for real-world card data.

## Project provenance

| Part | Origin |
|---|---|
| `producer/`, `docker-compose.yml` | Instructor-provided starter infrastructure. Producer logic is unchanged; the compose file was later parameterized for public use (endpoints moved to environment variables, network renamed). |
| `consumer/main.py`, `alerts.py`, `notes.py` | Instructor-provided starter code, which included the impossible-travel detector, alert sender and note parser. This project fixed a missing dependency and a start-up race, made end-of-stream submission robust to failures, made note-parsing errors non-fatal, and integrated the new detectors. |
| `consumer/card_testing.py`, `consumer/test_then_cashout.py`, `tests/` | Written in this project. |

The project specification, simulated data stream and evaluation service were also provided by the
course and are not included here.

## AI-assisted development

This project was developed with help from **Claude Code** (Anthropic), working under rules that
required a written plan and the developer's approval before each change.

- **The assistant** reviewed the starter code, found and fixed defects (the missing dependency,
  the start-up race and the submission failure path), implemented the card-testing and
  test-then-cash-out detectors to designs the developer approved, wrote the offline test suite,
  helped analyse practice and production logs, and helped draft documentation, including this README.
- **The developer** made the design decisions (deduplication and suppression windows, TTLs,
  history length, the note-excuse rule, the cash-out hold time and window boundaries, error
  handling, and resource limits), approved every change, and ran every practice and production round.
- No case IDs, card IDs or results from practice rounds are hard-coded.
