# dARK Core Minter API Architecture

This document complements the main [README](https://github.com/LA-Referencia-IOI/dark-core-minter-api/blob/main/README.md). The README explains how to use and operate the service; this document focuses on how the minter is implemented internally, why it is structured this way, and which runtime guarantees it relies on.

Language note: this document is intentionally maintained in English.

## 1. Design Goals

The minter is built around a few explicit design choices:

- reservation is local and deterministic
- publication is asynchronous
- PostgreSQL is the local source of truth
- blockchain logic is delegated to `dark-core-lib`
- metadata persistence is pluggable
- each worker execution is singleton-oriented

Those choices let the service accept requests quickly, survive transient blockchain or storage failures, decouple metadata persistence from chain publication, and keep retry state outside process memory.

## 2. Module Map

The service is intentionally split into a few layers.

- HTTP API
  - [`app/main.py`](../app/main.py)
  - [`app/api/router.py`](../app/api/router.py)
  - [`app/api/arks.py`](../app/api/arks.py)
  - [`app/api/authority.py`](../app/api/authority.py)
  - [`app/api/worker.py`](../app/api/worker.py)
- Runtime dependencies
  - [`app/config.py`](../app/config.py)
  - [`app/dependencies.py`](../app/dependencies.py)
  - [`app/middleware/auth.py`](../app/middleware/auth.py)
  - [`app/middleware/signed_auth.py`](../app/middleware/signed_auth.py)
  - [`app/middleware/authority_lifecycle.py`](../app/middleware/authority_lifecycle.py)
- Persistence
  - [`app/database/models.py`](../app/database/models.py)
  - [`app/repositories/ark_repository.py`](../app/repositories/ark_repository.py)
  - [`app/repositories/noid_counter_repository.py`](../app/repositories/noid_counter_repository.py)
  - [`app/repositories/worker_runtime_repository.py`](../app/repositories/worker_runtime_repository.py)
- Metadata and validation
  - [`dark_core_lib/metadata/schemas.py`](https://github.com/LA-Referencia-IOI/dark-core-lib/blob/43e2cac2c23ed24e186d576980e4fb4a49a79368/dark_core_lib/metadata/schemas.py)
  - [`dark_core_lib/metadata/service.py`](https://github.com/LA-Referencia-IOI/dark-core-lib/blob/43e2cac2c23ed24e186d576980e4fb4a49a79368/dark_core_lib/metadata/service.py)
  - [`dark_core_lib/metadata/storage/filesystem.py`](https://github.com/LA-Referencia-IOI/dark-core-lib/blob/43e2cac2c23ed24e186d576980e4fb4a49a79368/dark_core_lib/metadata/storage/filesystem.py)
  - [`dark_core_lib/metadata/storage/store_api.py`](https://github.com/LA-Referencia-IOI/dark-core-lib/blob/43e2cac2c23ed24e186d576980e4fb4a49a79368/dark_core_lib/metadata/storage/store_api.py)
- Worker
  - [`app/main_worker.py`](../app/main_worker.py)
  - [`app/workers/publisher.py`](../app/workers/publisher.py)
- Utilities
  - [`app/utils/noid.py`](../app/utils/noid.py)
  - [`app/utils/auth_cache.py`](../app/utils/auth_cache.py)

## 3. Runtime Topology

```{mermaid}
flowchart LR
    Client["Client or Notebook"] --> API["FastAPI process"]
    API --> DB["PostgreSQL"]
    API --> Core["dark-core-lib client"]
    Core --> Chain["Authority + dARK contracts"]

    MetadataWorker["Metadata worker process"] --> DB
    MetadataWorker --> Store["Metadata storage backend"]

    ReplicationWorker["Replication worker process"] --> DB
    ReplicationWorker --> Store

    ChainWorker["Chain worker process"] --> DB
    ChainWorker --> Core

    DB --> Runtime["worker_runtime_status"]
    API --> Status["GET /api/v1/worker/status"]
    Status --> Runtime
```

The API and workers are separate processes on purpose:

- API stays responsive and transactional
- metadata worker owns storage persistence
- replication worker owns CID verification, repair, and safe payload purge
- chain worker owns blockchain publication
- retry and failure tracking stay in PostgreSQL
- deployment can scale API while keeping each worker singleton

## 4. Startup and Dependency Wiring

### API Startup

The API startup path in [`app/main.py`](../app/main.py) does three important things:

1. validates runtime configuration
2. verifies database connectivity
3. initializes non-blockchain long-lived singletons

Those singletons are created in [`app/dependencies.py`](../app/dependencies.py):

- metadata storage backend created through `dark_core_lib.metadata.get_metadata_storage(...)`

`DARKCoreClient` is lazy: endpoints that require blockchain initialize it on demand, while DB-only endpoints and worker status can remain available during RPC outages. Alembic migrations are not part of normal startup and must be run explicitly.

```{mermaid}
sequenceDiagram
    participant Main as "app/main.py"
    participant Config as "Settings"
    participant DB as "init_db()"
    participant Deps as "dependencies.py"
    participant Store as "MetadataStorage"

    Main->>Config: load .env.integration or .env
    Main->>Config: read signed-auth setting
    Main->>DB: init_db()
    Main->>Deps: init_metadata_storage()
    Deps->>Store: build filesystem/store_api backend
    Note over Main,Deps: DARKCoreClient is initialized lazily by endpoints that need blockchain
```

### Worker Startup

The worker startup path in [`app/main_worker.py`](../app/main_worker.py) supports
three modes: `metadata`, `replication`, and `chain`. Every mode adds lifecycle
controls on top of normal dependency init:

- pidfile guard
- PostgreSQL advisory lock
- post-cycle sleep loop
- heartbeat persistence, including a supervisor thread for long-running cycles

```{mermaid}
flowchart TD
    A["worker process start"] --> B["create pidfile guard by worker name"]
    B --> C["init_db()"]
    C --> D["acquire PostgreSQL advisory lock"]
    D -->|metadata worker| E["init metadata storage"]
    D -->|replication worker| E
    D -->|chain worker| F["check RPC health"]
    F -->|unavailable| P["write PAUSED_RPC_UNAVAILABLE heartbeat and sleep"]
    P --> F
    F -->|available| Q["init dark-core-lib with retry"]
    E --> G["start heartbeat supervisor"]
    Q --> G
    G --> H["start post-cycle sleep loop"]
    H --> I["write RUNNING heartbeat"]
    D -->|failure| X["abort startup"]
```

## 5. Request Path: Reserve

The reserve flow is implemented in [`app/api/arks.py`](../app/api/arks.py) and backed by [`app/repositories/noid_counter_repository.py`](../app/repositories/noid_counter_repository.py).

### Why reservation is local

Reservation is deliberately not a blockchain operation. The goal is:

- fast request latency
- deterministic ARK generation
- no on-chain contention for every reserve
- ability to stage metadata before paying transaction cost

### Flow

```{mermaid}
sequenceDiagram
    participant Client as "Client"
    participant API as "reserve_ark"
    participant Cache as "auth_cache"
    participant Core as "dark-core-lib"
    participant Counter as "NoidCounterRepository"
    participant Repo as "ARKRepository"
    participant DB as "PostgreSQL"

    Client->>API: POST /api/v1/arks
    API->>API: enforce authority identity
    API->>Cache: authorization lookup
    opt No valid positive entry for authority and NAAN
        Cache->>Core: Read authority from Besu
        Core-->>Cache: Active status and authorized NAANs
    end
    API->>Counter: allocate_next(namespace_key)
    Counter->>DB: update namespace counter
    DB-->>Counter: next counter
    API->>API: mint_ark_id()
    API->>Repo: create_reserved()
    Repo->>DB: INSERT state=RESERVED
    API->>DB: COMMIT
    API-->>Client: ARKResponse
```

### Reservation Guarantees

- the namespace is `NAAN + shoulder`
- generated names use base29 NOID encoding
- a checkdigit can be appended and enforced
- uniqueness is protected by DB constraints plus retry on collision
- the ARK exists locally before any publish attempt is made

## 6. Request Path: Metadata Staging

The update flow is also implemented in [`app/api/arks.py`](../app/api/arks.py), but the actual state transitions live in [`app/repositories/ark_repository.py`](../app/repositories/ark_repository.py).

### Why staging exists

Staging separates client write success from blockchain publication success.

That gives us:

- predictable HTTP latency
- explicit `DRAFT` and `UPDATE` states
- retries outside the request thread
- room for metadata storage failures and blockchain failures without losing intent

### Flow

```{mermaid}
sequenceDiagram
    participant Client as "Client"
    participant API as "update_ark_metadata"
    participant Repo as "ARKRepository"
    participant DB as "PostgreSQL"
    participant Core as "dark-core-lib"
    participant Chain as "Blockchain"

    Client->>API: PUT /api/v1/arks/{ark}
    API->>API: validate checkdigit and authority identity
    alt ARK exists locally
        API->>Repo: create_or_update_metadata()
        API->>Repo: update_to_draft/update_to_update
        Repo->>DB: CAS state transition
    else ARK missing locally
        API->>Core: get_ark / get_authority
        Core->>Chain: read on-chain state
        API->>API: validate on-chain owner matches authority wallet
        API->>Repo: create_published_import()
        API->>Repo: create_or_update_metadata()
        API->>Repo: update_to_update()
    end
    API->>DB: COMMIT
    API-->>Client: staged response
```

### Important Rules

- reserve endpoints only allocate ARKs; `target` is supplied later during `PUT /arks/{ark}`
- `RESERVED -> DRAFT` requires a non-empty `target`
- `DRAFT` rejects further `PUT` requests until the worker publishes or tombstones it
- `PUBLISHED -> UPDATE` stages a blockchain update
- `UPDATE` rejects further `PUT` requests until the worker publishes or tombstones it
- `TOMBSTONE` is terminal for write flows

## 7. Worker-Owned Slow Paths

The slow-path logic lives in [`app/workers/publisher.py`](../app/workers/publisher.py). Workers do not keep long-lived in-memory queues. Each worker queries PostgreSQL every cycle, claims work there, and records retry state in the same rows.

### Why metadata, replication, and chain publication are separate

Storage writes and blockchain transactions have different failure modes, latency profiles, and operational dependencies. Splitting them keeps each stage easier to reason about:

- metadata CIDs are produced before any chain call
- blockchain retries can reuse previously stored CIDs
- local metadata payloads remain available for repair until both CIDs meet the
  configured replication target
- blockchain calls happen outside the request path
- publication metrics can be derived from DB and worker heartbeat
- minter and resolver can share the same Level-1 schema and storage contract without duplicating code

### Metadata Persistence Cycle

```{mermaid}
sequenceDiagram
    participant Supervisor as "worker loop"
    participant Worker as "MetadataPersistenceWorker"
    participant Repo as "ARKRepository"
    participant DB as "PostgreSQL"
    participant Store as "Metadata backend"

    Supervisor->>Worker: run_publish_cycle()
    Worker->>Repo: get_metadata_pending_persist()
    Repo->>DB: SELECT DRAFT/UPDATE with incomplete CIDs
    loop each selected ARK
        Worker->>DB: acquire advisory lock and recheck eligibility
        Worker->>Repo: load record + metadata
        Worker->>Store: store Level-2
        Store-->>Worker: original_cid
        Worker->>DB: commit original_cid while L1 is pending
        Worker->>Store: store Level-1 with embedded original_cid
        Store-->>Worker: level1_cid
        Worker->>Repo: update CIDs and advance to AVAILABILITY/READY
        Worker->>DB: commit
    end
```

#### Diagnosing a retry between L2 and L1

The worker commits the accepted L2 CID while L1 is pending. It keeps the ARK lock
until it commits L1 and the transition to `AVAILABILITY`, or exits.
With INFO logging, filter by ARK and group events by `attempt_id`. Each accepted
Store call records the level and its elapsed milliseconds. `metadata_ready`
marks the SQL commit. On a handled error, `metadata_attempt` records the step,
exception and cause types, elapsed time at that step, committed status and next
UTC action time. The same attempt ID appears in the ARK's SQL error detail
until the next successful transition clears it.

| Interruption with both CIDs initially absent | Evidence before the retry | Store requests across both attempts |
| --- | --- | --- |
| Worker exits after the L2 commit, before sending L1 | SQL contains the L2 CID. The ARK remains ready in the metadata stage. | L2, then only L1 after restart |
| L1 returns HTTP 503 after L2 succeeds | SQL records `WAITING`, `STORAGE_UNAVAILABLE` and a retry time. The retry budget is preserved. | L2 and L1, then only L1 when due |

A fresh worker uses the committed L2 CID when building L1. If the process
dies between Store acceptance and the L2 commit, the next worker can resend
the same L2 bytes. Staging new content clears both CIDs. Content durability is checked in the next
stage. In `GET /api/v1/worker/status`, the metadata worker's last cycle counts
committed attempts as advanced, waiting or failed. A skipped ARK contributes
nothing to those counts. Reproduce both interruptions locally with
`pytest tests/test_store_write_retry.py -k retry_after_l2_acceptance`.

See the [L2 checkpoint benchmark](archive/metadata-l2-checkpoint-20261130.md) for measured SQL cost.

### Replication Reconciliation Cycle

```{mermaid}
sequenceDiagram
    participant Supervisor as "worker loop"
    participant Worker as "ReplicationReconciliationWorker"
    participant Repo as "ARKRepository"
    participant DB as "PostgreSQL"
    participant Store as "Metadata backend"

    Supervisor->>Worker: run_publish_cycle()
    Worker->>Repo: get_reconciliation_candidates(page_size, stage)
    Repo->>DB: select due AVAILABILITY and paced REPLICATION candidates within one page
    Worker->>Store: POST /v1/status/batch for selected CIDs
    loop each selected ARK (configurable concurrency)
        Worker->>DB: acquire advisory lock and recheck eligibility
        opt CID is unpinned or has a real Cluster error after grace/cooldown
            Worker->>Store: restore from retained payload
            Worker->>Worker: verify regenerated CID matches expected CID
        end
        Worker->>DB: lock metadata row and compare both current CIDs
        Worker->>DB: update replica counts and check timestamp
        opt both purge targets are met
            Worker->>DB: clear Level-1 and Level-2 local payloads
        end
    end
```

`pin_queued` and `pinning` are normal Cluster progress. Each ARK receives a
persisted per-ARK audit time: first pins are revisited after 3 seconds, one
minute and then five minutes; post-publication durability is revisited after
five minutes, fifteen minutes and then hourly. Repairs are attempted only with
evidence of a real Cluster error or missing pin, never while Cluster still owns
an assignment.

### Chain Publication Cycle

```{mermaid}
sequenceDiagram
    participant Supervisor as "worker loop"
    participant Worker as "ChainPublisherWorker"
    participant Repo as "ARKRepository"
    participant DB as "PostgreSQL"
    participant Core as "dark-core-lib"
    participant Chain as "Blockchain"

    Supervisor->>Worker: run_publish_cycle()
    Worker->>Repo: get_chain_pending_publish()
    Repo->>DB: select CHAIN work after verified availability
    Worker->>Worker: group selected ARKs by authority_id

    loop each authority group
        Worker->>Core: publish_ark_operations(operations, pipeline_size)
        Core->>Chain: send signed txs with sequential pending nonces
        Core->>Chain: wait receipts and return one result per ARK
        Worker->>DB: acquire advisory lock to apply each result
        alt result confirmed
            Worker->>Repo: update_to_published()
        else reverted, ambiguous, send_failed, or not_sent
            Worker->>Core: get_ark(naan, name)
            alt on-chain target + CID match expected state
                Worker->>Repo: update_to_published()
            else missing/divergent on-chain state
                Worker->>Repo: mark retryable or permanent failure
            end
        end
        Worker->>DB: commit
    end
```

The chain worker's normal success path is intentionally write-only after the local claim. It calls `dark-core-lib` through `publish_ark_operations(...)`, so the worker path does not run routine `exists()` before create/update writes, and it does not run routine `get()` after successful receipts. The core library sends individual transactions with sequential pending nonces per authority window; `CHAIN_WORKER_PAGE_SIZE` sets the nominal maximum claim size and pipeline window (default `100`); chain-capacity checks can reduce the effective size.

Reconcile is reserved for error handling. It is a verification step, not a mutation step:

- if on-chain `url` and `cid` already match the expected `target` and `level1_cid`, the worker finalizes local state as `PUBLISHED`;
- if a `DRAFT` create finds an existing but different ARK, the worker treats it as a permanent conflict and does not automatically run `update_ark`;
- if an `UPDATE` finds a different or missing on-chain ARK, the original error class decides retry vs permanent failure;
- if the reconcile read itself fails, the worker falls back to the original error classification.

### Storage Ordering

The ordering is intentional:

1. store the Level-2 raw payload and checkpoint its CID while Level-1 is pending
2. inject `original_metadata.cid` into Level-1 JSON
3. store finalized Level-1 JSON
4. commit the Level-1 CID and move the ARK to availability verification
5. observe both CIDs until they reach the publication threshold
6. publish the Level-1 CID on-chain, then promote and observe the durability target
7. purge local `level1_json` and `original_content` only after both targets are met

This makes Level-1 the canonical chain-facing entry point while still preserving the original payload.

The concrete implementation of these steps is now shared through `dark_core_lib.metadata.MetadataService`.

## 8. State Transition Model

The lifecycle enum is defined in [`app/models/states.py`](../app/models/states.py), but the business meaning comes from how API and worker cooperate.

```{mermaid}
stateDiagram-v2
    [*] --> RESERVED: reserve
    RESERVED --> DRAFT: stage create
    DRAFT --> PUBLISHED: worker create_ark
    PUBLISHED --> UPDATE: stage update
    UPDATE --> PUBLISHED: worker update_ark
    RESERVED --> TOMBSTONE: local delete
    DRAFT --> TOMBSTONE: local delete
    UPDATE --> TOMBSTONE: local delete
    PUBLISHED --> TOMBSTONE: local delete
```

### Compare-and-Set Transitions

The repository uses compare-and-set style updates for critical transitions:

- expected current state is part of the SQL predicate
- if `rowcount == 0`, caller reloads and treats it as conflict

This is one of the main protections against races between API and worker or between multiple update attempts.

## 9. Concurrency Model

The minter relies on PostgreSQL semantics for most of its concurrency guarantees.

### Summary

```{mermaid}
flowchart LR
    A["NOID counter"] --> B["atomic counter allocation"]
    C["Pending worker work"] --> D["PostgreSQL advisory lock per ARK"]
    E["Lifecycle transitions"] --> F["CAS SQL updates"]
    G["Worker singleton"] --> H["advisory lock + pidfile"]
    I["Scheduled normal action"] --> J["next_action_at + processing_wait_reason"]
```

### Counter Allocation

The counter repository uses:

- a namespace row in `noid_counters`
- atomic increment on PostgreSQL
- fallback logic for non-PostgreSQL dialects

Operationally, the minter is designed around PostgreSQL deployment, and that is where the strongest guarantees exist.

### Worker Claims

The repository selection methods return eligible candidates; selection itself
does not acquire a per-ARK advisory lock. Metadata and replication workers
acquire the lock later, recheck eligibility and hold the session lock during
their per-ARK work, including storage I/O. The chain pipeline groups selected
operations by authority and submits them without holding those per-ARK locks.
It acquires a lock when reconciling and applying each result. Consequently the
lock does not exclude API mutations throughout the chain RPC operation. The
worker-level singleton lock is separate from these per-ARK locks.

### Retry Policy

Retry state is persisted in the DB, not memory:

- `processing_stage` and `processing_status` (compact numeric workflow codes)
- `processing_attempt_count`, `next_action_at`, and `processing_wait_reason`
- `processing_error_code` and optional `processing_error_detail`

That means retries survive:

- process restart
- container recreation
- worker crashes

The processing fields describe the current stage. After metadata persistence,
the worker advances the record to AVAILABILITY and resets its attempt and wait
fields. Replication records observation details in `replication_checked_at` and
`replication_last_error`, while scheduling subsequent work through the
processing fields. Before writing counts or purging, it locks the metadata row
and requires both CIDs to still equal the values it checked.

## 10. Worker Runtime Status

Worker liveness is represented in the database through `worker_runtime_status`, not by inspecting process internals over IPC.

```{mermaid}
sequenceDiagram
    participant Worker as "main_worker metadata/replication/chain"
    participant Repo as "WorkerRuntimeRepository"
    participant DB as "PostgreSQL"
    participant API as "/api/v1/worker/status"

    Worker->>Repo: upsert_status(worker_name, RUNNING, heartbeat, counters)
    Worker->>Repo: supervisor upsert during long cycles
    Repo->>DB: UPSERT worker_runtime_status
API->>Repo: get_by_names(all three runtime names)
    Repo->>DB: one SELECT over worker_runtime_status
API->>API: read persisted process state and next_wake_at
    API-->>Client: combined worker status payload
```

This makes worker status available even when:

- API and worker are different containers
- worker logs are not directly accessible
- only the shared database is visible

`GET /api/v1/worker/status` returns a low-cost liveness summary by default:

- `overall`: `ok`, `degraded`, or `down`
- `source`: `db_heartbeat`
- `workers.metadata`, `workers.replication`, and `workers.chain`: process state, liveness, heartbeat age,
  last-cycle summary, and last runtime error

The default path performs one bounded query over `worker_runtime_status`. It
does not contact RPC or Store API and does not query `ark_records` or
`ark_metadata`.

In compact mode, `last_cycle.observed`, `advanced`, `waiting`, `repaired` and
`failed` describe only the latest cycle. They are not lifetime counters and
are not queue sizes. The heartbeat persists the actual `next_wake_at`; the API
does not infer sleeping from the previous cycle. Full mode also reports
`no_progress_cycles` and `stalled_suspected` when attempts produce no advance.

`GET /api/v1/worker/status?detail=full` performs the diagnostic work: external
health probes, bounded workload aggregates, permanent errors and last-cycle
data. `READY` work and `WAITING` work are deliberately separate; a waiting row
always reports its reason and next scheduled action.
It should be used interactively rather than as a frequent liveness probe. The
full result intentionally remains bounded: one aggregate per stage/status/wait
reason, plus the earliest next action, permanent failures, infrastructure
probes, and the recorded last cycle.

### Interpreting replication status

Both `detail=workload` and `detail=full` report the configured
`configuration.replication.pin_everywhere` boolean. Its value comes from
`REPLICATION_PIN_EVERYWHERE` in the API process. The deployer supplies the same
setting to the worker. Reading this field adds no query or remote probe.

- With `true`, Cluster manages pinning on all peers. Minter checks the
  publication threshold and durability target for both L1 and L2.
- With `false`, the worker may also request increases in allocation. Critical
  work can defer those requests while durability checks continue.
- With the flag absent, the allocation policy is unknown.

`workload.replication.by_stage` separates `availability` from `replication`.
Within each group `ready_now` includes due retries and `waiting` counts future
turns. `arks_awaiting_durability` counts published ARKs awaiting confirmation.
A pending check cannot establish which peers already have the blocks.
`maintenance_blocked_by` reports critical backlog, not a stopped worker.

`workers.replication.replication_metrics` summarizes the last reported
cycle by observed CID. Specifically, `confirmed_cids` met or
exceeded the target, and `pending_cids` fell short in that observation.
A scoped first-copy observation can be a lower bound. Neither counter is a
count of missing blocks across the network.

## Logging Policy

API and worker processes write to stdout by default so the deployment runtime
can collect and rotate container logs. `MINTER_LOG_FILE` is optional and uses a
rotating handler; it should only be enabled when a local file is explicitly
needed. `MINTER_LOG_LEVEL` controls the root threshold and accepts `DEBUG`,
`INFO`, `WARNING`, `ERROR`, or `CRITICAL`. `MINTER_LOG_JSON=true` emits records
with timestamp, level, logger, message, and exception fields for structured
collectors.

At the default `INFO` level, lifecycle events, successful mutating operations,
and operational failures remain visible. High-volume successful reads, idle
worker cycles, per-ARK reconciliation details, chain pipeline submissions,
and detailed replication summaries are `DEBUG` only. Repeating worker pause
warnings are rate-limited by `MINTER_LOG_WARNING_REPEAT_SECONDS` (300 seconds
by default), while state changes and failures remain visible immediately.

Uvicorn access logs are disabled by default with `MINTER_UVICORN_ACCESS_LOG=false`
when the edge proxy already owns request logging. `DATABASE_ECHO=false` should
remain set in production to avoid SQL statement logging.

## 11. Data Model

```{mermaid}
erDiagram
    ARK_RECORDS {
        int id PK
        string naan
        string name
        string state "R,D,U,P,T"
        string authority_id
        string target
        string client_item_id
        smallint processing_stage
        smallint processing_status
        smallint processing_attempt_count
        smallint processing_error_code
    }

    ARK_METADATA {
        int id PK
        int ark_record_id FK
        json level1_json "nullable after purge"
        string level1_cid
        text original_content "nullable after purge"
        string original_schema
        string original_media_type
        string original_cid
    }

    NOID_COUNTERS {
        string namespace_key PK
        bigint next_value
        datetime updated_at
    }

    WORKER_RUNTIME_STATUS {
        string worker_name PK
        string instance_id
        string host
        int pid
        string status
        datetime last_heartbeat_at
        datetime started_at
        datetime last_cycle_at
        float last_cycle_duration_seconds
        int last_cycle_processed
        int last_cycle_succeeded
        int last_cycle_failed
        int total_processed
        int total_succeeded
        int total_failed
        int total_permanent_failures
    }
```

### Table Roles

- `ark_records`
  - lifecycle state and identity of each ARK
- `ark_metadata`
  - staged metadata payloads, published CIDs, and schema/media-type fields
  - `level1_json` and `original_content` become nullable after publication and confirmation of the target replica count for both CIDs
- `noid_counters`
  - deterministic namespace counters
- `worker_runtime_status`
  - distributed worker heartbeat and counters

## 12. Security Model

Mutation routes depend on `require_mutation_identity`, which first resolves the
authority through `require_authority_identity` and then checks assignment to
the Minter. Depending on the route, fresh authority/ownership checks and
NAAN authorization also apply.

- With `MINTER_SIGNED_AUTH_ENABLED=false` (the source default), the
  `X-DARK-Authority-Id` header supplies identity without proving possession of
  a credential. Use an independently enforced trusted access boundary; the
  header alone is not authentication against untrusted callers.
- With `MINTER_SIGNED_AUTH_ENABLED=true`, the API verifies the six DARK2
  headers, the exact request and the Ed25519 key registered for the authority.
  It commits a nonce to PostgreSQL before business execution. A successful
  signature does not replace business authorization.
- ARK, authority and worker reads, including `POST /arks/status/batch`, have no
  authentication dependency in the Minter router. A gateway can apply
  additional restrictions.

The legacy `MTLS_ENABLED` setting and certificate helper remain in the code,
but current routes do not use `require_mtls`, and the standard server entrypoint
does not configure TLS. They do not activate client-certificate authentication.
HTTPS or additional mTLS may be configured independently at a trusted gateway;
protect direct access to the upstream API.

See [security.md](security.md) for the route matrix, nonce and cache behavior,
deployment prerequisites and client integration reference.

## 13. Deployment Notes

### Monorepo Docker Deployment

```{mermaid}
flowchart LR
    ENV["components/blockchain/dark-env"] --> NET["dark-net"]
    MINTER["components/services/dark-core-minter-api"] --> NET
    MINTER --> PG["postgres container"]
    MINTER --> API["minter-api"]
    MINTER --> MW["minter-metadata-worker"]
    MINTER --> RW["minter-replication-worker"]
    MINTER --> CW["minter-chain-worker"]
    API --> VOL["metadata-storage volume"]
    MW --> VOL
    RW --> VOL
```

Important deployment assumptions:

- blockchain is already running on `dark-net`
- API and all three workers share PostgreSQL
- API, metadata worker, and replication worker share metadata storage when filesystem backend is used
- chain worker does not need local metadata payloads; it only needs target, authority, ARK identity, and CIDs
- `.env.integration` is the preferred deployed config file

## 14. Tradeoffs and Current Limits

Some tradeoffs are intentional and worth documenting explicitly.

- tombstone is currently local, not an on-chain revoke
- publication is eventually consistent, not immediate
- PostgreSQL is the real operational target; non-PostgreSQL fallback paths are weaker
- request success for staging does not mean on-chain success yet
- worker heartbeat is best-effort status reporting, not a hard availability proof

## 15. Reading Order

If you are onboarding to the codebase, this order works well:

1. [README.md](https://github.com/LA-Referencia-IOI/dark-core-minter-api/blob/main/README.md)
2. [`app/main.py`](../app/main.py)
3. [`app/api/arks.py`](../app/api/arks.py)
4. [`app/repositories/ark_repository.py`](../app/repositories/ark_repository.py)
5. [`app/workers/publisher.py`](../app/workers/publisher.py)
6. [`app/main_worker.py`](../app/main_worker.py)
7. [`app/middleware/auth.py`](../app/middleware/auth.py)

## 16. Pinning and publication: implemented behavior

Store returns a CID after accepting the write and handling the required pin assignment. The worker observes pin visibility separately. The `ReplicationReconciliationWorker` later
observes the `queued`, `pinning` and `pinned` states of L1 and L2.

While either first pin is missing, the ARK stays in `AVAILABILITY/WAITING`. When
both CIDs reach `REPLICATION_PUBLISH_AFTER_REPLICAS` it moves to `CHAIN/READY`.
After a successful publication it continues in `REPLICATION` until both CIDs reach
`REPLICATION_TARGET_REPLICAS`; only then is the local payload purged.

### Independent availability and durability checks

The replication process runs independent loops when `REPLICATION_PIN_EVERYWHERE`
is enabled, publication requires one replica, worker concurrency is at least
two and the idle sweep is off. One reconciliation slot is dedicated to
durability. The others serve availability. Both loops share one advisory
lock and one Store client. Each owns its SQL sessions, cache and clock.
Their heartbeat sums cumulative counters and reports the most recently
completed cycle. The foreground sleep deadline describes availability.
An unexpected failure in either loop stops the process. Shutdown waits
for outstanding work before closing Store and releasing the lock.

Availability selects up to 100 ARKs by default. It asks Store for first-copy
evidence for both CIDs. If either is still propagating, the first retry
becomes eligible after 3 seconds. Actual pickup also depends on polling
and load. Subsequent waits are 60 and 300 seconds unless the pin changes
state or makes progress. Incomplete responses and infrastructure errors
retain at least 15 seconds of backoff. An existing database deadline survives
a restart or configuration change.

Durability selects up to 50 ARKs with the default promotion budget of
100 CIDs. It always requires full observations of L1 and L2, including
CIDs shared with availability. First-copy evidence cannot authorize a purge.
Each loop batches up to 200 unique CIDs per request. Store's default budget
allows two concurrent first-copy observations and four full observations.
Full observations can borrow unused first-copy slots.

Other configurations retain shared turns so finite promotions and idle
sweeps still see critical work. Due durability uses spare page slots and
takes one even on a full page. Shared CIDs receive a full observation.

The independent loop measures `REPLICATION_MAINTENANCE_CYCLE_SECONDS` (default
5) between starts of full, fully confirmed pages. At 3 seconds, a 2.25-second
cycle leaves 0.75 seconds to wait. When all CIDs on a full page have reached
the target without pressure or errors, a single reader can start the next
Store observation at the deadline while the writer finishes SQL. Store
reads for durability run one at a time. The first-copy loop retains its
own budget.

The reader excludes the current ARK IDs from the existing ordered query.
An offset would skip work as rows complete. The reader closes its SQL
session before contacting Store. Only the writer applies observations,
in page order. It rechecks eligibility, stage, record ID and both CIDs
under the ARK lock. It refreshes a page held for two seconds or more.
A missed lock or an unsuccessful write discards the next page. Shutdown
joins the reader before releasing the process lock. Reading ahead never
claims rows, so a restart uses the normal due queue.

Incomplete pages, queued or pinning replicas, and errors require the full
interval after processing, with a five-second minimum. The same floor applies
to idle polling. This setting does not advance individual retry deadlines.

Shared turns count work time for full maintenance pages where at least one
ARK completes and observations succeed. Otherwise they wait the configured
interval after processing. Cluster manages assignments under `pin_everywhere`.
Finite policies can request promotions within their budget when critical work
permits. The default durability rechecks are scheduled at five minutes,
15 minutes and then hourly.

### Idle durability observations

The default, `REPLICATION_IDLE_SWEEP_INTERVAL_SECONDS=0`, disables early checks.
For example, set it to `30` on the replication worker to use an empty maintenance
turn to observe published ARKs waiting for their next durability check. Each
batch uses one Store status request for up to 25 ARKs, bounded by the worker
page size and CID batch size. Pages follow scheduled time and ARK record ID.

When both CIDs reach the configured target, the worker takes the ARK lock,
rechecks the CIDs and the pending check, and completes durability. A successful
batch can continue on the next empty maintenance turn. After a miss, an empty
page or a Store error, the worker waits the configured interval. An incomplete
observation preserves the payload, the scheduled retry and its observation
count. Due work always takes priority. The worker keeps separate in-memory
counters for sweep batches, requested CIDs and early completions.

The virtual-clock regression in `tests/test_idle_sweep_schedule.py` schedules
a check at 300 seconds and makes the second L2 copy visible at 20 seconds.
With a 30-second sweep, the worker confirms at 30 seconds after two requests
to Store. With the default settings, it confirms at 300 seconds after one request.
