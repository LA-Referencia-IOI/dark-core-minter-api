# L2 checkpoint benchmark

Four alternating pairs of 50 unique ARKs
per run used four concurrent metadata writes, 4 KiB L2 documents, PostgreSQL
15.20 with synchronous commits, and a writable Store backed by two IPFS
Cluster peers. The baseline was Minter `045a086`. Both workers issued 100
successful Store writes per batch. The median metadata batch took 323 ms on
the baseline and 333 ms with checkpointing. Median throughput changed from
154.9 to 150.0 ARKs/s and the median per-run p95 from 36.1 to 36.4 ms per ARK.
SQL counts per batch changed from 100 to 150 UPDATEs and 200 to 250 commits,
with 301 SELECTs in both variants. The extra commit took 1.63 ms at the
median and 3.07 ms at p95 across 200 observations. These times end at
`AVAILABILITY`. The run covered metadata writes only.
[Per-run measurements](measurements/metadata-l2-checkpoint-20261130.json) include SQL counts and individual checkpoint timings.
