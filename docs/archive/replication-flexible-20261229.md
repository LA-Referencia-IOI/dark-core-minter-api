# Independent replication cycles and flexible Store capacity

Isolated lab, 2026-12-29. PostgreSQL 15, one Besu QBFT validator with a
two-second block period, two Kubo and Cluster peers. The client reserved
six batches of 100 synthetic ARKs, one every 6.9 seconds, with four concurrent
metadata submissions. Each run also started with 600 published ARKs awaiting
durability revalidation. Both peers already held that initial set.
The lab added 245 ms to global pin reads and 75 ms to local reads at peer B.

## Policy experiment

Three runs per configuration with independent cycles and six Store slots.
Each row pools 1,800 new publications. Rates during ingress use a fixed
41.4-second window per run. Full-lot throughput spans first reservation
through last publication. Publication p95 uses the elapsed time between
each SQL reservation and its first published transition.

| Store slots | First retry | Durability confirmations/min | Publications/min during ingress | Full-lot ARKs/min | Publication p95 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Fixed | 15 s | 362 | 718 | 687 | 10.93 s |
| Fixed | 3 s | 362 | 723 | 758 | 11.30 s |
| Flexible | 15 s | 507 | 738 | 714 | 10.74 s |
| Flexible | 3 s | 507 | 725 | 832 | 9.98 s |

All active-window confirmations came from the initial backlog. Borrowing
increased completions from five to seven 50-ARK batches per window.
The earlier retry mainly reduced the wait for the last few publications.
One flexible 15-second run recorded a transient failure with no retained
diagnostic. No permanent failures occurred. These short trials do not
establish a sustained production rate or measure block transfer latency.

## Implementation check

One additional run used the implementation in the component sources with
the default three-second retry. The lab instrumented HTTP calls and slot
usage. All 600 new names, targets and L1 CIDs matched unique chain events.
All 2,400 expected CIDs including the seed records appeared in both recursive
pin lists. This check did not read every block offline.

- 350 backlog confirmations during ingress (507/min), 592 publications
  during ingress, 600 published in 45.38 seconds and a publication p95 of
  11.31 seconds.
- Four first-pin waits, all scheduled at three seconds. No second retries.
- At most two simultaneous first-copy reads and six total. Store completed
  2,800 Cluster status reads per minute during ingress.
- A final in-flight batch completed on shutdown, bringing the count to 400.
  Restarting only the replication worker completed the remaining 800 with
  zero failures. PostgreSQL recorded 1,200 completion transitions for 1,200
  distinct ARKs. Both replica counts met the target on every record, and
  all staged payloads had been purged.
