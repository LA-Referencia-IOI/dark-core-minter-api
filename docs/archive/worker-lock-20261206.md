# Worker lock validation (2026-12-06)

An isolated PostgreSQL 15 instance on Omarchy ran the real
`python -m app.main_worker chain` command in separate containers. The lab applied
the existing migrations and used an internal Docker network without a chain endpoint.

| Check | Observation |
| --- | --- |
| First worker holds its lock | PostgreSQL reported `idle` with `xact_start IS NULL` while `pg_locks` showed the granted advisory lock. |
| Second worker starts with the same runtime name | The process exited with status 1 and reported that the lock was held. The incumbent heartbeat kept its instance ID. |
| First worker receives SIGTERM | The worker exited with status 0 and its lock disappeared. A third process acquired it on another PostgreSQL session. |

The full pytest run returned 297 passed, 17 skipped and zero failures.
The integration and pytest log SHA-256 values were
`4334d70e8ff1c51ed6d35d13569ca538f673d5141e9f4d9a4bc7f203f1c7cd45`
and `8eba5fbc42b27673a5cc0db1d6fecfd547ad9bc774055da4823daac816d429b5`.
