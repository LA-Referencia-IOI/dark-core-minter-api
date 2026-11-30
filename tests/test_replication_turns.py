"""Verify replication and publication turns under sustained first-pin traffic."""

from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from sqlalchemy.orm import Session, sessionmaker

from dark_core_lib import ARKPublishResult
from app.database.models import ARKMetadata, ARKRecord
from app.models.processing import ProcessingStage, ProcessingStatus
from app.repositories import ark_repository
from app.workers import publisher


def enqueue(db, name, *, published=False):
    record = ARKRecord(
        naan="12345", name=name, authority_id="authority", target="https://example.org/item",
        state="P" if published else "D",
        processing_stage=ProcessingStage.REPLICATION if published else ProcessingStage.AVAILABILITY,
        processing_status=ProcessingStatus.READY,
    )
    db.add(record)
    db.flush()
    db.add(ARKMetadata(
        ark_record_id=record.id, level1_cid=f"{name}-l1", original_cid=f"{name}-l2",
        original_schema="dc", original_content="retained",
    ))


@pytest.mark.parametrize(("page_size", "everywhere"), [(1, True), (3, True), (3, False)])
def test_due_durability_finishes_while_new_arks_keep_publishing(
    test_db_engine, monkeypatch, page_size, everywhere,
):
    start = publisher._now()
    elapsed = 0

    def now():
        return start + timedelta(seconds=elapsed)

    monkeypatch.setattr(publisher, "_now", now)
    monkeypatch.setattr(ark_repository, "_utc_now", now)
    monkeypatch.setattr(publisher, "monotonic", lambda: elapsed, raising=False)
    monkeypatch.setattr(publisher, "SessionLocal", lambda: sessionmaker(bind=test_db_engine))
    monkeypatch.setattr(publisher, "acquire_ark_lock", lambda _: Session(test_db_engine))

    storage = Mock()

    def observe(cids):
        # The second copy of L2 arrives later. L1 alone cannot complete durability.
        return {cid: SimpleNamespace(
            total_replicas=2 if cid == "older-l1" or (cid == "older-l2" and elapsed >= 5) else 1,
            assigned_replicas=1, status="pinned",
        ) for cid in cids}

    storage.get_replication_statuses.side_effect = observe
    worker = publisher.ReplicationReconciliationWorker(
        storage, page_size=page_size, concurrency=1, pin_everywhere=everywhere,
        publish_after_replicas=1, target_replicas=2, maintenance_cycle_seconds=5,
        durability_recheck_seconds=5, status_batch_size=2 * page_size,
    )
    rpc = Mock()
    rpc.publish_ark_operations.side_effect = lambda **kw: [
        ARKPublishResult(ref=op.ref, action=op.action, status="confirmed") for op in kw["operations"]
    ]
    chain = publisher.ChainPublisherWorker(rpc)
    with Session(test_db_engine) as db:
        enqueue(db, "older", published=True)
        db.commit()

    for turn, elapsed in enumerate([0, 1, *range(5, 81, 5)]):
        with Session(test_db_engine) as db:
            for slot in range(page_size):
                enqueue(db, f"new-{turn}-{slot}")
            db.commit()

        storage.get_replication_statuses.reset_mock()
        worker.run_publish_cycle()
        storage.get_replication_statuses.assert_called_once()
        cids, = storage.get_replication_statuses.call_args.args
        assert len(cids) <= 2 * page_size
        if elapsed == 1:
            assert all(cid.startswith("new-") for cid in cids)
            assert worker.stats["last_reconciliation_mode"] == "first_pin"
        chain.run_publish_cycle()

        with Session(test_db_engine) as db:
            older = db.query(ARKRecord).filter_by(name="older").one()
            metadata = db.query(ARKMetadata).filter_by(ark_record_id=older.id).one()
            if elapsed == 0:
                assert older.processing_status == ProcessingStatus.WAITING
                assert older.next_action_at == start + timedelta(seconds=5)
                assert metadata.original_content == "retained"
                assert (metadata.level1_replica_count, metadata.level2_replica_count) == (2, 1)
            if elapsed == 80:
                assert older.processing_stage == ProcessingStage.COMPLETE
                assert older.processing_status == ProcessingStatus.DONE
                assert (metadata.level1_replica_count, metadata.level2_replica_count) == (2, 2)
                assert metadata.payload_purged_at is not None
                published = db.query(ARKRecord).filter(
                    ARKRecord.name.like("new-%"), ARKRecord.state == "P",
                ).count()
                # Even with a one-slot page, first pins get at least every other turn.
                assert published >= (turn + 1) // 2
    storage.ensure_replication.assert_not_called()


def test_finite_promotion_waits_for_critical_work_and_uses_only_due_pins(test_db_engine, monkeypatch):
    clock = 100
    monkeypatch.setattr(publisher, "monotonic", lambda: clock)
    monkeypatch.setattr(publisher, "SessionLocal", lambda: sessionmaker(bind=test_db_engine))
    monkeypatch.setattr(publisher, "acquire_ark_lock", lambda _: Session(test_db_engine))
    with Session(test_db_engine) as db:
        enqueue(db, "first")
        db.flush()
        pending = db.query(ARKRecord).filter_by(name="first").one()
        pending.processing_status = ProcessingStatus.WAITING
        pending.next_action_at = publisher._now() + timedelta(hours=1)
        enqueue(db, "durable", published=True)
        db.commit()

    storage = Mock()
    storage.get_replication_statuses.side_effect = lambda cids: dict.fromkeys(
        cids, SimpleNamespace(total_replicas=1, assigned_replicas=1, status="pinned"),
    )
    storage.ensure_replication.return_value = {}
    worker = publisher.ReplicationReconciliationWorker(storage, maintenance_cycle_seconds=5)
    worker.run_publish_cycle()
    storage.ensure_replication.assert_not_called()
    assert worker.stats["last_maintenance_block_reason"] == "critical_backlog"

    with Session(test_db_engine) as db:
        db.query(ARKRecord).filter_by(name="first").one().processing_stage = ProcessingStage.CHAIN
        db.query(ARKRecord).filter_by(name="durable").one().next_action_at = publisher._now()
        db.commit()
    assert worker.next_wake_plan({}) == (5, "maintenance_paced")
    clock += 5
    assert worker.next_wake_plan({})[0] == 0
    worker.run_publish_cycle()
    storage.ensure_replication.assert_called_once_with(
        ["durable-l1", "durable-l2"], 2, assigned_replicas={"durable-l1": 1, "durable-l2": 1},
    )
