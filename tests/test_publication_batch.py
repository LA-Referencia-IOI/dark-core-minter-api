"""Measure a full worker page with real SQL and a local, immediate-receipt RPC provider."""

from collections import Counter
from types import SimpleNamespace
from unittest.mock import Mock

from sqlalchemy import event
from sqlalchemy.orm import Session, sessionmaker
from web3 import Web3
from web3.providers.base import BaseProvider

from dark_core_lib.abi import DARK_ABI
from dark_core_lib.services.ark import ARKService
from app.database.models import ARKMetadata, ARKRecord
from app.models.processing import ProcessingStage, ProcessingStatus
from app.workers import publisher


class LocalRPC(BaseProvider):
    def __init__(self):
        super().__init__()
        self.calls = Counter()
        self.sent = set()
        self.receipts = set()

    def make_request(self, method, params):
        self.calls[method] += 1
        if method == "eth_getTransactionCount":
            assert params[1] == "pending"
            result = "0x0"
        elif method == "eth_gasPrice":
            result = "0x7"
        elif method == "eth_sendRawTransaction":
            result = Web3.to_hex(Web3.keccak(hexstr=params[0]))
            self.sent.add(result)
        elif method == "eth_getTransactionReceipt":
            tx_hash, = params
            assert tx_hash in self.sent
            self.receipts.add(tx_hash)
            result = {"status": "0x1", "transactionHash": tx_hash}
        else:
            raise AssertionError(f"Unexpected publication RPC method: {method}")
        return {"jsonrpc": "2.0", "id": 1, "result": result}


def test_publish_page_of_50(test_db_engine, monkeypatch):
    with Session(test_db_engine) as db:
        for idx in range(50):
            record = ARKRecord(
                naan="12345", name=f"batch-{idx}", state="D" if idx % 2 == 0 else "U",
                authority_id="local", target=f"https://example.org/item/{idx}",
                processing_stage=ProcessingStage.CHAIN, processing_status=ProcessingStatus.READY,
            )
            db.add(record)
            db.flush()
            db.add(ARKMetadata(
                ark_record_id=record.id, original_schema="dc", level1_cid=f"l1-{idx}",
                original_cid=f"l2-{idx}", original_content="retained",
            ))
        db.commit()

    rpc = LocalRPC()
    w3 = Web3(rpc)
    account = w3.eth.account.create()
    authority = Mock()
    authority.get_signing_credentials.return_value = (account.address, account.key)
    contract = w3.eth.contract(address="0x" + "12" * 20, abi=DARK_ABI)
    config = SimpleNamespace(read_only=False, default_gas_limit=500000, tx_timeout_seconds=1, chain_id=1337)
    service = ARKService(w3, contract, config, authority)
    client = SimpleNamespace(publish_ark_operations=service.publish_operations)
    worker = publisher.ChainPublisherWorker(client, page_size=50, rpc_batch_size=50)
    monkeypatch.setattr(publisher, "SessionLocal", lambda: sessionmaker(bind=test_db_engine))
    monkeypatch.setattr(publisher, "acquire_ark_lock", lambda _: Session(test_db_engine))

    sql = Counter()
    def count_sql(conn, cursor, statement, parameters, context, executemany):
        phase = "confirmation" if rpc.calls else "selection"
        sql[phase, statement.split()[0].upper()] += 1

    event.listen(test_db_engine, "before_cursor_execute", count_sql)
    try:
        worker.run_publish_cycle()
    finally:
        event.remove(test_db_engine, "before_cursor_execute", count_sql)
    print(f"Publication page of 50: SQL={dict(sql)}, RPC={dict(rpc.calls)}")
    assert worker.stats["total_succeeded"] == 50
    assert rpc.sent == rpc.receipts and len(rpc.receipts) == 50
    with Session(test_db_engine) as db:
        assert db.query(ARKRecord).filter_by(state="P", processing_stage=ProcessingStage.REPLICATION).count() == 50
    assert sql["selection", "SELECT"] == 1


def test_signing_page_skips_ineligible_rows_before_applying_limit(test_db_engine):
    from datetime import timedelta

    from app.repositories.ark_repository import ARKRepository

    now = publisher._now()
    cases = [
        ("future", ProcessingStatus.WAITING, now + timedelta(hours=1), "l2"),
        ("empty", ProcessingStatus.READY, None, ""),
        ("missing", ProcessingStatus.READY, None, None),
        ("failed", ProcessingStatus.FAILED, None, "l2"),
        ("due", ProcessingStatus.WAITING, now - timedelta(seconds=1), "l2"),
    ]
    with Session(test_db_engine) as db:
        for name, status, due_at, l2 in cases:
            record = ARKRecord(
                naan="12345", name=name, authority_id="local", state="D",
                processing_stage=ProcessingStage.CHAIN, processing_status=status, next_action_at=due_at,
            )
            db.add(record)
            db.flush()
            db.add(ARKMetadata(ark_record_id=record.id, level1_cid="l1", original_cid=l2, original_schema="dc"))
        db.commit()
        row, = ARKRepository(db).get_chain_publication_inputs(1)
        assert row.name == "due"
