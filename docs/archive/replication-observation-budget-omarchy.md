# Replication observation budget during minting

Omarchy, 2026-12-06. Baseline Minter `ef413f0`. The candidate used the Store status limit for durability page selection under `pin_everywhere`. Finite-policy promotion and the five-second maintenance interval used the baseline logic. The candidate worker SHA-256 was `b59b0ac6dc6e42674537f1068b250fd53f786f0121763fc119d127391ca8d737`.

Each run cloned the same PostgreSQL template at migration 0006. It replayed durability observations for 368 previously published ARKs and deposited 48 new signed records, one every 750 ms with up to four concurrent submissions. Each run used a separate NAAN and database. Both Cluster/Kubo peers, Store and the Besu chain ran on an internal Docker network. The lab proxies added 400 ms to global pin reads and 75 ms to site B local pin reads. Both policies used a 100-ARK page, a 200-CID Store limit, a 100-CID promotion budget and publication/durability thresholds of 1/2.

| Run (execution order) | Durability ARKs/min | Durability ARKs/min during minting | New ARKs published/min | Publication p95 (s) | Store status requests | Store status p95 (s) | Cluster GET /pins on A / B |
|---|---:|---:|---:|---:|---:|---:|---:|
| basea | 337.10 | 274.03 | 65.77 | 18.42 | 12 | 6.98 | 512 / 416 |
| newa | 359.69 | 348.00 | 60.52 | 28.12 | 7 | 13.98 | 512 / 416 |
| newb | 339.16 | 350.82 | 61.01 | 27.78 | 7 | 13.97 | 512 / 416 |
| baseb | 333.99 | 275.51 | 66.12 | 18.07 | 12 | 7.03 | 512 / 416 |

The full-window durability rate counts 416 transitions to COMPLETE from release of the backlog through the last completion. The minting window runs from the first new reservation to the last new publication. Publication latency runs from reservation to the first PUBLISHED transition. Rates are pooled over elapsed seconds, and pooled p95 uses the nearest rank among 96 new publications per variant. Cluster request counts use the REST access logs. All four runs verified the 48 new on-chain destinations and L1 CIDs and recorded two replicas for L1 and L2 for all 416 ARKs.

During minting, confirmations rose from 274.8 to 349.4 per minute. Publication p95 went from 18.42 to 28.12 seconds. The 5% regression budget permits at most 19.34 seconds. The p95 from metadata availability to chain eligibility went from 10.93 to 22.55 seconds. The longer in-flight status call delayed the next first-copy turn. Keep the current policy during active minting. These results characterize a two-peer lab with a ready backlog and injected latency.
