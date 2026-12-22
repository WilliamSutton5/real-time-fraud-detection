# Production Run Summary

Sanitized summary of the officially evaluated production run (one simulated day, 19 real minutes,
2026-12-09 06:59:59–07:18:59 UTC). Figures were taken from the run's raw producer, consumer,
note-parser and submission logs, which are not included in this repository because they contain
personal identifiers and service addresses. Detection accuracy comes from the official evaluation
report.

## Detection accuracy (official evaluation)

| Pattern | Cases detected | Precision | Recall | F1 | False positives | Missed | Late |
|---|---|---|---|---|---|---|---|
| Impossible travel | 96 / 96 | 1.000 | 1.000 | 1.000 | 0 | 0 | 0 |
| Card testing | 108 / 108 | 1.000 | 1.000 | 1.000 | 0 | 0 | 0 |
| Test then cash-out | 117 / 117 | 1.000 | 1.000 | 1.000 | 0 | 0 | 0 |
| **Total** | **321 / 321** | | | | **0** | **0** | **0** |

## Data completeness

| Measure | Value |
|---|---|
| Events sent by the stream (`EOS.total_events`) | 201,107 (200,000 unique transactions, 91 cardholder notes, 1,016 duplicates) |
| Events received by the producer | 201,107 |
| Messages produced / delivered to Kafka `swipes` | 201,109 / 201,109 (events plus start and end markers), 0 failed |
| Messages consumed by the detector | 201,109 |
| Duplicates dropped by the detector | 1,016 |
| Failed batches / failed transactions | 0 / 0 |

## Alerts and submission

| Measure | Value |
|---|---|
| Alerts written to `fraud-alerts` | 321 (impossible travel 96, card testing 108, test then cash-out 117) |
| Alerts posted / accepted | 321 / 321; 0 duplicates, 0 dropped |
| Batched `POST /alert` requests | 93, all HTTP 200, together carrying the 321 alerts (the sender posts its buffer as one JSON array at most every 10 s) |
| Final submission | HTTP 200, on time, **6.7 seconds after end of stream** |

## Detector internals (final counters)

| Pattern | Counter | Value |
|---|---|---|
| Impossible travel | suspect pairs / suppressed as repeats / excused by cardholder notes | 196 / 100 / 229 |
| Card testing | transactions under $2.00 / bursts found / suppressed as repeats | 1,837 / 219 / 111 |
| Test then cash-out | large purchases / no probe / 3+ probes / suppressed / pending at end | 388 / 271 / 0 / 0 / 0 |
| Cardholder notes | parsed / errors / travel notes / mean and max LLM latency | 91 / 0 / 76 / 0.86 s and 2.41 s |

## Resources

See `production-monitor.txt` (snapshots about every 32 s) and the end-of-run files in this folder.

| Measure | Value |
|---|---|
| Peak sampled CPU, all containers | 35.9% of one core |
| Peak sampled memory, all containers | 899 MiB (Docker limit 3.83 GiB) |
| Max detector lag (`fraud-detectors`) | 1,534 messages, 0 at end |
| Max alert-sender lag (`alert-sender`) | 4 messages, 0 at end |
| Peak 10-second rate, producer / consumer | 471 / 485 messages/s |
| Containers killed for memory (OOM) | none |

The consumer's exit code 137 in `production-exit-status.txt` comes from `docker compose stop`
after the run (the Python process has no SIGTERM handler, so Docker stops it after 10 seconds).

## Files in this folder

| File | Contents |
|---|---|
| `production-monitor.txt` | `docker stats` and consumer-group lag snapshots during the run |
| `production-detector-lag.txt`, `production-sender-lag.txt` | final consumer-group lag |
| `production-stats-end.txt` | container memory after the run |
| `production-exit-status.txt` | container exit codes and OOM status |
