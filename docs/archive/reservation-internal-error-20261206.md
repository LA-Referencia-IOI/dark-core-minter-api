# Pre-reservation Besu internal error (2026-12-06)

The Omarchy lab used an isolated Docker network, a disposable Besu 26.6.1 chain
and PostgreSQL 15. The authority reader injected the JSON-RPC response
`-32603 / Internal error` before allocation. Successful reads and the NAAN
revocation used the lab chain.

| Fault or action | Observed result |
| --- | --- |
| Fail both authority reads on a batch reservation | The API returned 503 with `X-DARK-Retryable: true`. PostgreSQL held zero reservations. |
| Fail the first read, allow the second, then drop the HTTP response after commit | Repeating the request with the same authority, NAAN and client item ID returned the original ARK. PostgreSQL held one reservation and the NOID counter was one. |
| Revoke the NAAN during the fixed 60-second authorization cache | The contract rejected publication. Once the cached grant expired, the API returned 403 with `AUTHORIZATION_FAILED` and allocated no additional identifier. |

The Minter regression tests also exercise a tombstone request. The same RPC
response during that check produces one read and a non-retryable 503.
