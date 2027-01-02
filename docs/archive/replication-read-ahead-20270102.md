# Overlapping Store observations with SQL in the durability worker

## Setup and interpretation

Omarchy, 2027-01-02. The control was Minter `bf79504`. The candidate
started at most one new durability observation while committing a full,
healthy page. Store stayed at `aefae4a`. Neither the three-second start
interval nor the limit of 50 ARKs per durability page changed. Store had
six status slots with up to two for first-copy checks. Both variants used
`pin_everywhere`, one replica to publish and two for durability.

An internal Docker network hosted Minter and its three workers, PostgreSQL
15, Besu QBFT, Store and two Kubo/Cluster pairs. Each run cloned a database
with 600 already pinned and published ARKs due for revalidation, then
reserved 12 batches of 100 new ARKs under a distinct shoulder at 6.9 s
intervals. Four concurrent clients submitted metadata. No production
endpoint participated.

- Count distinct transitions to COMPLETE in the first 82.8 s (1.38 min),
  including the 600 existing ARKs. This measures Minter confirmations.
  It cannot measure the block transfer rate. Stop after the last new
  publication, leaving outstanding durability work in that run's database.
- For throughput, divide 1,200 by the mean elapsed minutes between the
  first reservation and last publication. For publication p95 pool the
  per-ARK times from reservation to publication, using nearest rank.
  A throughput loss or p95 increase above 5% misses the performance target.
- Count status batches received by Store and status GETs from Store to
  Cluster for both loops during ingress. CPU is the cgroup usage delta
  as a percentage of one vCPU. Artificial delays occupied real slots.
- Store returned real peer observations. The first profile added 148 ms
  per global GET through A. The second added 168 ms instead, plus an
  8 ms PostgreSQL trigger delay per REPLICATION to COMPLETE transition
  in both variants. Both added 279 ms for a global GET through B and
  75 ms for a local GET on B. These delays approximate request costs.
  They do not model WAN block propagation or a production database.
- The second profile also included the final two-second handoff expiry,
  explicit pinned-status check and shutdown guard. The first profile
  measured the initial implementation of the same scheduling policy.
  Compare variants within each profile.

## First profile

| Run | Variant | Confirmations/min | Published/min | Publication p95 (s) | Store CPU (%) |
| --- | --- | ---: | ---: | ---: | ---: |
| 2u1 | Control | 942.0 | 856.3 | 12.810 | 10.96 |
| 2u2 | Overlap | 942.0 | 838.7 | 11.548 | 11.18 |
| 2u3 | Overlap | 942.0 | 858.5 | 14.730 | 11.36 |
| 2u4 | Control | 942.0 | 864.2 | 13.015 | 11.50 |
| 2u5 | Control | 942.0 | 824.8 | 12.170 | 11.72 |
| 2u6 | Overlap | 942.0 | 804.4 | 13.533 | 11.70 |

Each window completed 1,300 ARKs including 700 new ones. The roughly
2.75 s Store observation and 0.19 s SQL span usually fit within three
seconds. Throughput went from 848.1 to 833.3 ARKs/min (-1.7%). Publication
p95 went from 12.826 to 13.519 s (+5.4%), just outside the target.
First-copy p95 went from 2.411 to 2.355 s. Among each variant's slowest
5% of publications the mean time from availability to publication rose
from 5.83 to 6.84 s. This breakdown does not isolate a causal effect.
Store took 36.7 vs 36.5 status batches/min and issued 3,712 vs 3,736
status GETs/min. CPU was 11.40% vs 11.41%.

## Longer Store and SQL times

| Run | Variant | Confirmations/min | Published/min | Publication p95 (s) | Store CPU (%) |
| --- | --- | ---: | ---: | ---: | ---: |
| 2v1 | Control | 724.6 | 761.1 | 13.067 | 10.65 |
| 2v2 | Overlap | 905.8 | 835.2 | 11.167 | 10.92 |
| 2v3 | Overlap | 905.8 | 863.3 | 14.040 | 11.02 |
| 2v4 | Control | 724.6 | 774.0 | 11.660 | 10.53 |

| Metric | Control | Overlap |
| --- | ---: | ---: |
| Confirmations per window (new only) | 1,000 (400) | 1,250 (650) |
| Mean interval between full page starts | 3.89 s | 3.08 s |
| Publications/min including tail | 767.45 | 848.99 |
| Publications/min during ingress | 797.1 | 797.1 |
| First-copy p95 | 2.257 s | 2.276 s |
| Publication p95 | 12.912 s | 12.387 s |
| Store status batches/min | 31.9 | 35.1 |
| Store to Cluster status GETs/min | 3,283 | 3,666 |
| Of those, durability GETs/min | 1,488 | 1,874 |
| Store CPU, one vCPU | 10.59% | 10.97% |

Each full page had 100 distinct CIDs. From first slot acquisition to last
response, Store took about 3.1 s. The span between the first and last SQL
completion markers was about 0.7 s. On the candidate, all 50 measurable
page boundaries showed the next durability GET starting before the last
SQL completion marker of the previous page. Neither control did so.
These are spans from instrumented events, not SQL execution plans.

Confirmations rose 25% with 11.7% more status GETs. The peak remained six
concurrent status GETs, at most two for availability. There were no HTTP
errors at either boundary in the measured windows. The apparent throughput
gain comes from the time to drain the final publication batch. The ingress
publication rate was identical. Pooled p95 fell 4.1%, but the second pair
had a slower candidate p95. Two pairs cannot establish a latency guarantee.

## Verification and decision

- All 12,000 new ARKs matched unique Besu creation events, destinations and
  L1 CIDs. Both Kubo recursive pin lists included all 3,600 expected CIDs
  per run including the seed records. This was a pin check, not a byte audit.
- Every recorded COMPLETE transition was unique per ARK within its run.
  Completed rows had both replica counts at least two, a purge timestamp
  and no retained payload. The JSON column may contain JSON null rather
  than SQL NULL. Outstanding rows at the end were excluded from this check.
- The full Minter suite passed as a non-root user (347 tests, three
  deprecation warnings), including real PostgreSQL lock tests. Running as
  root initially bypassed a read-only directory check. Tests cover a slow
  writer, shutdown with a page in flight, restart, stale results, changed
  CIDs, deferred rows, pressure and a missed ARK lock.

## Final build repeat at lower latency

On 2027-01-02 we repeated the first profile in the same internal network
with the final guards enabled. We checked the Python sources against the
controller checkout by hash. Each variant contributed 3,600 new ARKs.
These results are separate from the initial trials.

| Run | Variant | Confirmations/min | Published/min | Publication p95 (s) | Store CPU (%) |
| --- | --- | ---: | ---: | ---: | ---: |
| 2w1 | Control | 942.0 | 777.7 | 11.650 | 11.02 |
| 2w2 | Overlap | 942.0 | 766.4 | 12.354 | 11.60 |
| 2w3 | Overlap | 942.0 | 820.8 | 14.584 | 12.49 |
| 2w4 | Control | 905.8 | 836.5 | 15.078 | 12.78 |
| 2w5 | Control | 905.8 | 731.7 | 13.915 | 12.65 |
| 2w6 | Overlap | 942.0 | 842.0 | 12.230 | 12.96 |

Pooled publication p95 fell from 13.845 to 12.424 s (-10.3%), below
the 14.537 s ceiling. One of three pairs exceeded +5% individually.
Including the tail, throughput rose from 779.63 to 808.44 ARKs/min.
During ingress it changed from 826.6 to 819.6 (-0.8%). Confirmations
rose from 917.9 to 942.0/min, the same candidate rate as before.
That is two more pages across three windows. Store CPU was 12.15% vs
12.35%, status GETs/min were 3,727 vs 3,743 and peak concurrency stayed
at six. No measured HTTP request failed. The first-copy p95 went from
2.848 to 2.522 s.

All 7,200 new ARKs matched unique creation events with the expected
target and L1 CID. Both Kubo recursive pin lists contained all expected
CIDs. SQL completion and payload checks passed in each run. The pooled
criteria passed, with variability between pairs. The larger gain remains
most plausible when observation plus SQL regularly exceeds the interval.
