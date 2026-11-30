"""Compare early confirmation with the regular durability deadline, using a virtual clock."""

from datetime import datetime, timedelta
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from sqlalchemy.orm import Session

from app.config import Settings
from app.database.models import ARKMetadata, ARKRecord
from app.models.processing import ProcessingStage, ProcessingStatus, ProcessingWaitReason
from app.repositories import ark_repository
from app.workers import publisher


@pytest.fixture
def pending_check(test_db_engine, monkeypatch):
    start = datetime(2026, 1, 1)
    deadline = start + timedelta(minutes=5)
    clock = SimpleNamespace(seconds=0)

    def now():
        return start + timedelta(seconds=clock.seconds)

    monkeypatch.setattr(publisher, "_now", now)
    monkeypatch.setattr(ark_repository, "_utc_now", now)
    monkeypatch.setattr(publisher, "monotonic", lambda: clock.seconds)
    monkeypatch.setattr(publisher, "SessionLocal", lambda: lambda: Session(test_db_engine))
    monkeypatch.setattr(publisher, "acquire_ark_lock", lambda _: Session(test_db_engine))
    with Session(test_db_engine) as db:
        record = ARKRecord(
            naan="12345", name="waiting", authority_id="local", state="P",
            processing_stage=ProcessingStage.REPLICATION, processing_status=ProcessingStatus.WAITING,
            processing_wait_reason=ProcessingWaitReason.REPLICA_TARGET, next_action_at=deadline,
        )
        db.add(record)
        db.flush()
        db.add(ARKMetadata(
            ark_record_id=record.id, level1_cid="l1", original_cid="l2",
            original_schema="dc", level1_json={"title": "Example"}, original_content="retained",
            replication_observation_count=1,
        ))
        db.commit()
    return clock, deadline


@pytest.mark.parametrize(("interval", "confirmed_at", "requests"), [(0, 300, [300]), (30, 30, [0, 30])])
def test_confirmation_time(test_db_engine, monkeypatch, pending_check, interval, confirmed_at, requests):
    clock, deadline = pending_check
    monkeypatch.delenv("REPLICATION_IDLE_SWEEP_INTERVAL_SECONDS", raising=False)
    if interval:
        monkeypatch.setenv("REPLICATION_IDLE_SWEEP_INTERVAL_SECONDS", str(interval))
    settings = Settings(_env_file=None)
    monkeypatch.setattr(publisher, "get_settings", lambda: settings)
    calls = []

    def observe(cids):
        calls.append(clock.seconds)
        assert set(cids) == {"l1", "l2"}
        return {
            "l1": SimpleNamespace(status="pinned", total_replicas=2),
            "l2": SimpleNamespace(status="pinned", total_replicas=2 if clock.seconds >= 20 else 1),
        }

    storage = Mock()
    storage.get_replication_statuses.side_effect = observe
    worker = publisher.ReplicationReconciliationWorker(storage, pin_everywhere=True, idle_sleep_seconds=5)
    while clock.seconds <= 300:
        worker.run_publish_cycle()
        with Session(test_db_engine) as db:
            row = db.query(ARKRecord).one()
            meta = db.query(ARKMetadata).one()
            if row.processing_status == ProcessingStatus.DONE:
                assert row.processing_stage == ProcessingStage.COMPLETE
                assert (meta.level1_replica_count, meta.level2_replica_count) == (2, 2)
                assert meta.payload_purged_at == publisher._now()
                break
            assert row.next_action_at == deadline
            assert row.processing_wait_reason == ProcessingWaitReason.REPLICA_TARGET
            assert meta.replication_observation_count == 1
            assert (meta.level1_json, meta.original_content) == ({"title": "Example"}, "retained")
        sleep, _ = worker.next_wake_plan({})
        assert sleep > 0
        clock.seconds += sleep
    assert clock.seconds == confirmed_at
    assert calls == requests
    storage.ensure_replication.assert_not_called()
    storage.store_document.assert_not_called()


@pytest.mark.parametrize("change", ["reschedule", "replace_cid"])
def test_stale_store_observation_cannot_complete_a_changed_check(
    test_db_engine, monkeypatch, pending_check, change,
):
    _, deadline = pending_check
    monkeypatch.setenv("REPLICATION_IDLE_SWEEP_INTERVAL_SECONDS", "30")
    settings = Settings(_env_file=None)
    monkeypatch.setattr(publisher, "get_settings", lambda: settings)

    def observe(cids):
        with Session(test_db_engine) as db:
            if change == "reschedule":
                db.query(ARKRecord).one().next_action_at = deadline + timedelta(minutes=1)
            else:
                db.query(ARKMetadata).one().original_cid = "replacement"
            db.commit()
        return dict.fromkeys(cids, SimpleNamespace(status="pinned", total_replicas=2))

    storage = Mock()
    storage.get_replication_statuses.side_effect = observe
    publisher.ReplicationReconciliationWorker(storage).run_publish_cycle()
    storage.get_replication_statuses.assert_called_once()
    with Session(test_db_engine) as db:
        assert db.query(ARKRecord).one().processing_status == ProcessingStatus.WAITING
        assert db.query(ARKMetadata).one().original_content == "retained"
