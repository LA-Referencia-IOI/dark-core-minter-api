# Durability during active minting with a preferred Cluster coordinator

## Experiment

Omarchy, 2026-12-30. An internal Docker network hosted PostgreSQL 15, one
Besu QBFT validator, two Kubo and Cluster pairs, one Store process, Minter
and its three workers. No production service participated.

The control used Minter `9ed9a89` and Store `d87fc0e`. It rotated global
status requests between A and B and used the five-second maintenance cycle.
The candidate used the same revisions with the accompanying changes to
Store coordinator selection and Minter pacing. It preferred A for global
status, with B as fallback, and used `REPLICATION_MAINTENANCE_CYCLE_SECONDS=3`.
Both used `add_order=[A,B]`, `pin_everywhere`, one copy for publication, two
for durability, 50 ARKs per durability page, and six shared Store observation
slots with at most two allocated to first-copy checks.

The lab instrumented Store's HTTP client. It added 148 ms to a global
status request via A and 279 ms via B, plus 75 ms to a peer-local request
to B. The wait occupied a real Store slot. Cluster still returned real
peer maps. These delays model the difference between routes without
emulating a WAN for block transfer or CRDT propagation.

Each run started from a separate database copy with 600 published ARKs
already pinned at both sites and due for revalidation. A fresh shoulder
identified each run. The client reserved twelve batches of 100 new ARKs
at 6.9-second intervals, submitting metadata with four concurrent clients.
The order was control/candidate, candidate/control, control/candidate.

## Measurement

- Count the first SQL transition to COMPLETE per ARK in the fixed 82.8 s
  ingress window, including revalidations. Divide by 1.38 to get ARKs/min.
  Separate the 600 existing ARKs from newly minted ARKs.
- Measure publication throughput from the first new reservation to the last
  new publication, including the tail. Measure publication p95 from individual
  reservation times to first published transitions, pooled per variant.
- Measure Store CPU from cgroup usage deltas as a percentage of one vCPU.
  Count status requests at both the Store API and Cluster HTTP boundaries.
  Compute latency p95 for Store status batches starting during ingress.
- Compare against 870 confirmations/min, at most 5% lower publication
  throughput and at most 5% higher publication p95. Check concurrency,
  request errors and backlog growth alongside CPU.

## Results

| Pair | Variant | Confirmations/min | Full-lot publications/min | Publication p95 (s) | Store CPU (%) |
| --- | --- | ---: | ---: | ---: | ---: |
| 1 | Control | 543.5 | 852.4 | 11.391 | 9.78 |
| 1 | Candidate | 942.0 | 826.3 | 11.419 | 10.69 |
| 2 | Control | 507.2 | 799.7 | 14.012 | 9.83 |
| 2 | Candidate | 942.0 | 786.7 | 11.743 | 10.49 |
| 3 | Control | 543.5 | 775.4 | 11.522 | 10.19 |
| 3 | Candidate | 942.0 | 853.6 | 12.206 | 11.18 |

| Across three runs | Control | Candidate |
| --- | ---: | ---: |
| Confirmations/min during ingress | 531.4 | 942.0 |
| New ARKs confirmed during ingress, excluding the seed (total) | 400 | 2,100 |
| Publications/min during ingress | 795.9 | 795.9 |
| Full-lot publications/min | 807.9 | 821.3 |
| Publication p95 (s) | 13.474 | 12.072 |
| Availability stage p95 (s) | 2.410 | 2.286 |
| Status batch p95 (s) | 4.113 | 2.928 |
| Store status batches/min | 27.8 | 35.5 |
| Cluster status GETs/min across both lanes | 2,906 | 3,727 |
| Store CPU (% of one vCPU) | 9.94 | 10.79 |
| Peak concurrent observations (first-copy peak) | 6 (2) | 6 (2) |

The candidate increased confirmations by 77.3% with 28.2% more Cluster
status reads. The preferred coordinator handled all global durability
requests in the candidate. Store recorded no HTTP errors in either window
and its write p95 was 12 ms for both variants. The control in pair 2
recorded one transient worker failure with a 15-second wait. That ARK
published successfully. No permanent failures occurred.

The aggregate passed both publication margins, but pair 3 exceeded the
p95 margin (+5.9%). Among the slowest 60 publications in that pair, mean
time before availability rose from 3.15 to 4.21 s, availability from 3.12
to 3.30 s, and chain time fell from 6.80 to 6.39 s. These are descriptive
stage timings for different records. They do not establish causality.
Check a longer steady-state window before relying on the tail margin.

All 7,200 new ARKs matched unique Besu events by name, target and L1 CID.
Every run's 3,600 distinct L1/L2 CIDs, including seed records, appeared in
both recursive pin lists. This was not an offline block audit. Every recorded
completion was unique within its run and had both replica counts at target
with staged payloads cleared. The experiment stopped after publication,
without waiting for all new records to complete durability. The measured
rate includes existing pins and does not measure WAN replication capacity.
