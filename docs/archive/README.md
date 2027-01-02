# Historical validation and benchmarks

These records describe specific builds, test fixtures and measurement windows. Current procedures live in the [Minter README](https://github.com/LA-Referencia-IOI/dark-core-minter-api/blob/main/README.md), [development guide](../development.md) and [PostgreSQL guide](../persistence.md).

| Evidence | Scope |
| --- | --- |
| [Reconciliation benchmark](reconcile-state-benchmark.md) | Lightweight batch lookup |
| [Publication page cost](publication-page-cost.md) | SQL and RPC counts for 50 ARKs |
| [Reservation authorization](reservation-authorization-20261205.md) | Fixed cache expiry, revocation and lost response |
| [Pre-reservation Besu internal error](reservation-internal-error-20261206.md) | Retry boundary, lost response and revoked NAAN |
| [Worker singleton](worker-lock-20261206.md) | PostgreSQL session lock without an open transaction |
| [PostgreSQL queue index](replication-index-omarchy.md) | Query plan, ordered results and WAL |
| [Independent replication cycles](replication-flexible-20261229.md) | Flexible status slots, availability retries and worker restart |
| [Preferred Cluster coordinator](replication-coordinator-20261230.md) | Durability cadence, active minting and Store load |
| [Incomplete replication observations](replication-incomplete-20261231.md) | Partial peer reports, heartbeat and HTTP retry with retained content |
| [Overlapping durability reads and SQL](replication-read-ahead-20270102.md) | Active minting, Store load and publication latency at two simulated delays |
| [Larger durability batches](replication-observation-budget-omarchy.md) | Omarchy A/B experiment. The candidate exceeded the publication latency budget. |
| [L2 checkpoint benchmark](metadata-l2-checkpoint-20261130.md) | SQL cost and timing of storing the accepted CID |
| [L2](measurements/metadata-l2-checkpoint-20261130.json), [cadence](measurements/replication-maintenance-20261202.json), [overlap](measurements/replication-publication-overlap-20261202.json) | L2 checkpoints, maintenance cadence and publication overlap |

```{toctree}
:hidden:
:glob:

*
```
