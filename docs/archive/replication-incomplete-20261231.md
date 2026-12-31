# Incomplete replication observations in Omarchy

On 2026-12-31 we tested the Minter changes based on `cee2d17` with Store
based on `aefae4a`. SHA-256 checks matched the modified code and tests
against the files used in the isolated lab.

## Regression suite

Run `python -m pytest -q -p no:cacheprovider tests` with the default SQLite
fixtures, a sibling Resolver checkout and `ARK_LOCK_TEST_DATABASE_URL` set
to a disposable PostgreSQL 15 database for the advisory-lock tests.
The suite completed with 340 passes and three deprecation warnings in 27.66 s.

* [Replication turns](../../tests/test_replication_turns.py) covers L1, L2
  and both levels returning unknown. Each affected ARK counts once, retains
  prior replica counts and content, and resumes at its existing deadline.
  The cases cover the 15 s floor and a 21 s configured interval. A batch
  timeout still increments the failure counter.
* [PostgreSQL exclusion](../../tests/test_ark_exclusion.py) checks that a cycle
  with only incomplete observations increments the no-progress counter even
  though the heartbeat reports a waiting ARK and zero failures.

## Separate HTTP integration run

We seeded one published ARK awaiting durability in disposable PostgreSQL.
The worker called the Store batch route through the existing core-lib client
over HTTP. A simulated Cluster returned two pinned peers for L1 but only
one unpinned peer for L2 in a two-peer configuration. Store reported
`partial_peer_map` and returned `unknown` for L2.

| UTC | Observation |
| --- | --- |
| 09:58:49 | One deferred ARK, zero failures, payload retained, zero retry attempts consumed. SQL scheduled the next check 15 s later. |
| 09:59:04 | The harness ran the next cycle after a real 15.1 s wait. Both levels reported two pins. The worker completed durability and marked the payload purged. |

```text
replication_incomplete mode=maintenance deferred_arks=1 checked_arks=1
deferred=1 failed=0 delay= 15.0 payload retained
complete L1=2 L2=2 elapsed_s= 15.17
```

The two observations used four Cluster GETs in total. The fixture rejected
any write. The integration case passed in 15.25 s with two deprecation
warnings. It verifies worker behavior with simulated peer reports and
does not establish physical replica availability or the cause of earlier
production events.
