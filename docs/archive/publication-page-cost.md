# Publication cost for a 50-ARK page

Run `python -m pytest -q -s tests/test_publication_batch.py::test_publish_page_of_50`
with the corresponding core-lib installed. The test uses SQLite, an in-process
Web3 provider and a test signer. It stages 25 creates and 25 updates for one
authority and counts statements and RPC methods during one worker cycle.
It signs 50 transactions and checks the final state of all 50 records.
The provider returns a successful receipt on the first poll for every transaction.

| Calls during one cycle | Before (Minter 5c09b00, core-lib 3dc7477) | With the signing projection and per-window gas price |
| --- | ---: | ---: |
| SQL SELECT for page preparation | 51 | 1 |
| SQL SELECT for confirmation | 150 | 150 |
| SQL UPDATE for confirmation | 50 | 50 |
| eth_getTransactionCount (pending nonce) | 1 | 1 |
| eth_gasPrice | 50 | 1 |
| eth_sendRawTransaction | 50 | 50 |
| eth_getTransactionReceipt | 50 | 50 |

The signing query projects only the fields needed to prepare operations.
Confirmation still rechecks each submitted record before updating it.
Core-lib samples a new gas price for each signing window. An uncertain
submission or receipt retains the existing stop-and-reconcile behavior.
The counts exclude supervisor probes, authority credential lookup and
PostgreSQL advisory lock statements. A live chain may require additional
receipt polls.
