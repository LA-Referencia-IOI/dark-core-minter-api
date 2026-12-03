# Harvester reconciliation on Omarchy

The Java reconciliation worker processed the same 100 distinct published ARKs in request order with both batch views. The lab used real Minter, PostgreSQL, Store and Besu services. The harvester tracking repository was in memory. L1 had been purged from SQL for these records, so the full view exercised Store.

Each paired run measured a page after warm-up, alternating which view ran first. Times are milliseconds per page.

| View | Pair 1 | Pair 2 | Pair 3 | Median |
| --- | ---: | ---: | ---: | ---: |
| Full | 738.530 | 589.125 | 474.811 | 589.125 |
| State | 7.799 | 6.575 | 6.547 | 6.575 |

All 100 records returned PUBLISHED in each run. The state view took 98.9% less time at the median for this local-hit workload. Production tracking writes and chain fallback for missing SQL rows are outside this timing. The batch API tests cover the query count, fallback and per-item failures.
