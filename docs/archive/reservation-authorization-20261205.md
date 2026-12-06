# Reservation authorization validation (2026-12-05)

The Omarchy lab used a disposable Besu 26.6.1 chain and PostgreSQL 15
database on an internal Docker network. The integration harness used the
reservation HTTP endpoint and the Authority and dARK contract artifacts.

| Check | Observed |
| --- | --- |
| Drop the HTTP response after PostgreSQL commits | Repeating the request with the original authority, NAAN and client item ID returned the same ARK. The database held one row and the counter advanced once. |
| Revoke the NAAN while the positive cache entry is valid | Besu included the revocation in block 6. The publication transaction reverted in block 7 and the contract recorded zero ARKs. |
| Retry a reservation after the fixed 60-second deadline | The API read Besu again, returned HTTP 403 and allocated no identifier. There was one authorization lookup before expiry and one after expiry. |

The focused Minter run used the component's core-lib dependency and returned
92 passed for `test_batch_idempotency.py`, `test_persistence.py`,
`test_auth_cache.py`, `test_error_headers.py` and `test_signed_auth.py`.
The full run returned 294 passed, 17 skipped and one failure in
`test_replication_pidfile_blocks_duplicate_local_process`. The previous
revision reproduced the same failure in the same container.

Raw lab log SHA-256
`2f6d19a5168f06725f0b34a05f4ce75aa19db584abef3e85326287bec50d368c`.
Focused pytest log SHA-256
`cd960faf44b11150b6e25c9ab047b0fecc8d8c16118e8d55bf5996431c54f647`.
