# Local development and tests

## Local development (including a checkout inside `dark-deployer`)

From this component's root, use a separate Python 3.14 environment:

```bash
python3.14 -m venv .venv
.venv/bin/python -m pip install -e '.[dev]'
.venv/bin/python -m pip install -e ../dark-core-lib
source .venv/bin/activate
```

The sibling `dark-core-lib` checkout is required. Do not install several APIs
into the controller environment: they each contain a package named `app`.
Run the commands below from **this component directory**. Set the documented
runtime configuration first; installing Python packages does not start the
chain, Store or databases. The [platform onboarding guide](https://github.com/LA-Referencia-IOI/dark-deployer/blob/main/docs/developer-onboarding.md)
provides the complete local stack, internal Docker endpoints and a working-tree
Resolver example. Keep component tests in this isolated environment.

## Run API and Worker Manually

```bash
# Run schema migrations explicitly before starting API/workers
python -m app.database migrate

# API
uvicorn app.main:app --host 0.0.0.0 --port 8001 --reload

# Metadata worker
python -m app.main_worker metadata

# Replication reconciliation worker
python -m app.main_worker replication

# Chain worker
python -m app.main_worker chain

# Legacy chain-worker status helper
dark-core-worker-status
```

## Tests

From this component directory, after installing the isolated dev environment:

```bash
.venv/bin/python -m pytest
```

The default test database is a temporary SQLite file. `TEST_DATABASE_URL`
overrides it, and fixtures drop/recreate the test schema: use only a disposable
database for that override. PostgreSQL-specific concurrency/locking behavior
requires a separate PostgreSQL integration run. The notebooks test the complete
published lifecycle against the deployed stack; unit tests are not that check.

## End-to-end testing

Use the [notebook guide](https://github.com/LA-Referencia-IOI/dark-core-minter-api/blob/main/notebooks/README.md) with a disposable deployed stack for authority, reservation, publication and Resolver checks. Start with the [consolidated Minter notebook](../notebooks/minter_api_test.ipynb). The [archive](archive/README.md) records historical experiments and their scope.

## Build the HTML documentation

From the component root, install the documentation extras in the same Python
environment as Minter and core-lib, then build with warnings treated as errors.

```bash
.venv/bin/python -m pip install -e '.[docs]'
.venv/bin/sphinx-build -b html -W docs docs/_build/html
```

Open `docs/_build/html/architecture.html` to see the diagrams. The browser
loads the pinned Mermaid module from jsDelivr.
