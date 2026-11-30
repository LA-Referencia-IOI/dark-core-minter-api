"""Unit coverage for worker policy that does not require a database server."""

from unittest.mock import Mock
from types import SimpleNamespace
import pytest
from app.models.processing import ProcessingStage, ProcessingErrorCode
from datetime import datetime, timezone

from dark_core_lib import ARKPublishResult

from app.workers.publisher import ChainPublisherWorker, ReplicationReconciliationWorker


def test_replication_policy_never_allows_purge_before_publication():
    worker = ReplicationReconciliationWorker(
        Mock(), publish_after_replicas=2, target_replicas=1
    )
    assert worker.publish_after == 2
    assert worker.target_replicas == 2


def test_cluster_wait_uses_the_explicit_first_pin_cadence():
    worker = ReplicationReconciliationWorker(
        Mock(),
        first_pin_recheck_seconds=15,
        first_pin_second_recheck_seconds=60,
        first_pin_max_recheck_seconds=300,
        durability_recheck_seconds=300,
        durability_second_recheck_seconds=900,
        durability_max_recheck_seconds=3600,
    )
    first = worker._first_pin_wait_at(1)
    second = worker._first_pin_wait_at(2)
    later = worker._first_pin_wait_at(3)
    durability_first = worker._durability_wait_at(1)
    durability_second = worker._durability_wait_at(2)
    durability_later = worker._durability_wait_at(3)
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    assert 14 <= (first - now).total_seconds() <= 16
    assert 59 <= (second - now).total_seconds() <= 61
    assert 299 <= (later - now).total_seconds() <= 301
    assert 299 <= (durability_first - now).total_seconds() <= 301
    assert 899 <= (durability_second - now).total_seconds() <= 901
    assert 3599 <= (durability_later - now).total_seconds() <= 3601


def test_replication_promotion_budget_follows_observed_pressure():
    worker = ReplicationReconciliationWorker(
        Mock(), promotion_batch_size=100, promotion_min_batch_size=20,
        promotion_pressure_medium_percent=50, promotion_pressure_high_percent=80,
    )
    assert worker._update_promotion_budget(50) == 50
    assert worker._update_promotion_budget(80) == 20
    assert worker._update_promotion_budget(20) == 20
    assert worker._update_promotion_budget(20) == 20
    assert worker._update_promotion_budget(20) == 100
    assert worker._update_promotion_budget(40) == 100


def test_replication_promotes_only_underallocated_cids_regardless_of_pin_state():
    worker = ReplicationReconciliationWorker(Mock(), target_replicas=2)
    observed = {
        "remote-at-target": Mock(assigned_replicas=2, total_replicas=1),
        "queued-at-target": Mock(assigned_replicas=2, total_replicas=0),
        "underallocated": Mock(assigned_replicas=1, total_replicas=1),
    }
    assert worker._promotion_candidates(list(observed), observed) == ["underallocated"]


def test_chain_reconciliation_requires_exact_target_and_level1_cid():
    core = Mock()
    core.get_ark.return_value = Mock(url="https://example.org/object", cid="bafy-l1")
    worker = ChainPublisherWorker(core)

    assert worker._chain_matches("12345", "2000000x", "https://example.org/object", "bafy-l1")
    assert not worker._chain_matches("12345", "2000000x", "https://example.org/other", "bafy-l1")


@pytest.mark.parametrize("retryable", [True, False])
def test_metadata_metrics_follow_committed_error_policy(test_db_engine, monkeypatch, retryable, caplog):
    from sqlalchemy.orm import Session
    from app.database.models import ARKMetadata, ARKRecord, ProcessingErrorCodeModel
    from app.models.processing import ProcessingStatus
    from app.workers import publisher

    code = int(ProcessingErrorCode.STORAGE_INVALID_RESPONSE)
    with Session(test_db_engine) as db:
        db.merge(ProcessingErrorCodeModel(id=code, code="storage_invalid_response",
                                          retryable=retryable, description="Invalid response"))
        record = ARKRecord(naan="12345", name="metrics", authority_id="authority", state="D",
                           processing_stage=int(ProcessingStage.METADATA),
                           processing_status=int(ProcessingStatus.READY))
        db.add(record)
        db.flush()
        db.add(ARKMetadata(ark_record_id=record.id, original_schema="dc",
                           original_content="text", original_media_type="text/plain"))
        db.commit()

    storage = Mock()
    storage.store_document.side_effect = ValueError("missing CID")
    monkeypatch.setattr(publisher, "acquire_ark_lock", lambda _: Session(test_db_engine))
    worker = publisher.MetadataPersistenceWorker(storage)
    assert not worker.persist_single_ark("ark:12345/metrics")
    assert not worker.persist_single_ark("ark:12345/metrics")  # Already waiting or failed.
    with Session(test_db_engine) as db:
        stored = db.query(ARKRecord).filter_by(name="metrics").one()
        status = ProcessingStatus.WAITING if retryable else ProcessingStatus.FAILED
        assert stored.processing_status == status
        diagnostics = [r.getMessage() for r in caplog.records if r.msg.startswith("metadata_attempt ")]
        assert len(diagnostics) == 1
        assert "ark=ark:12345/metrics attempt_id=" in diagnostics[0]
        assert f"step=L2 result={status.name}" in diagnostics[0]
        assert f"next_action_at_utc={stored.next_action_at}" in diagnostics[0]
    assert worker.stats["total_processed"] == 1
    assert worker.stats["total_skipped"] == 1
    assert worker.stats["total_deferred"] == int(retryable)
    assert worker.stats["total_failed"] == worker.stats["total_permanent_failures"] == int(not retryable)


def test_chain_page_reads_signing_inputs_in_one_query(test_db_engine):
    from sqlalchemy import event
    from sqlalchemy.orm import Session
    from app.database.models import ARKMetadata, ARKRecord
    from app.models.processing import ProcessingStatus
    from app.repositories.ark_repository import ARKRepository

    with Session(test_db_engine) as db:
        for i in range(50):
            record = ARKRecord(naan="12345", name=str(i), authority_id="authority", state="D",
                               processing_stage=int(ProcessingStage.CHAIN),
                               processing_status=int(ProcessingStatus.READY))
            db.add(record)
            db.flush()
            db.add(ARKMetadata(ark_record_id=record.id, original_schema="dc",
                               level1_cid=f"l1-{i}", original_cid=f"l2-{i}"))
        db.commit()
        statements = []
        event.listen(db.connection(), "before_cursor_execute",
                     lambda conn, cursor, statement, *args: statements.append(statement))
        rows = ARKRepository(db).get_chain_publication_inputs(50)
        assert {row.level1_cid for row in rows} == {f"l1-{i}" for i in range(50)}
        assert len(statements) == 1
        assert "original_content" not in statements[0] and "level1_json" not in statements[0]


def test_uncertain_pipeline_result_is_deferred_without_consuming_retry_budget():
    core = Mock()
    # The ARK was not created, so it is safe to retry it later.
    from dark_core_lib.exceptions import ARKNotFoundError

    core.get_ark.side_effect = ARKNotFoundError("not found")
    worker = ChainPublisherWorker(core)
    repo = Mock()
    item = {
        "ark": "ark:12345/2000000x",
        "target": "https://example.org/object",
        "cid": "bafy-l1",
        "authority_id": "original",
        "state": "D",
    }
    repo.get_by_ark.return_value = SimpleNamespace(id=1, authority_id="original", state="D", target=item["target"], processing_stage=int(ProcessingStage.CHAIN))
    repo.get_metadata_by_ark_id.return_value = SimpleNamespace(level1_cid=item["cid"])
    core.get_authority_by_uuid.return_value = SimpleNamespace(active=True, wallet_address="0xaaa")
    core.is_authorized_for_naan.return_value = True

    published = worker._handle_pipeline_result(
        repo,
        item,
        ARKPublishResult(
            ref=item["ark"], action="create", status="not_sent", error="nonce gap"
        ),
    )

    assert not published
    repo.defer_processing_retry.assert_called_once()
    repo.mark_processing_failed.assert_not_called()


def test_reverted_pipeline_result_remains_permanent_after_exact_chain_check():
    core = Mock()
    from dark_core_lib.exceptions import ARKNotFoundError

    core.get_ark.side_effect = ARKNotFoundError("not found")
    worker = ChainPublisherWorker(core)
    repo = Mock()
    item = {
        "ark": "ark:12345/2000000x",
        "target": "https://example.org/object",
        "cid": "bafy-l1",
        "authority_id": "original",
        "state": "D",
    }
    repo.get_by_ark.return_value = SimpleNamespace(id=1, authority_id="original", state="D", target=item["target"], processing_stage=int(ProcessingStage.CHAIN))
    repo.get_metadata_by_ark_id.return_value = SimpleNamespace(level1_cid=item["cid"])
    core.get_authority_by_uuid.return_value = SimpleNamespace(active=True, wallet_address="0xaaa")
    core.is_authorized_for_naan.return_value = True

    published = worker._handle_pipeline_result(
        repo,
        item,
        ARKPublishResult(ref=item["ark"], action="create", status="reverted", error="revert"),
    )

    assert not published
    repo.mark_processing_failed.assert_called_once()
    repo.defer_processing_retry.assert_not_called()


@pytest.mark.parametrize("status", ["confirmed", "reverted", "ambiguous"])
@pytest.mark.parametrize("changed", ["authority_id", "target", "state", "cid"])
def test_old_pipeline_result_cannot_mutate_replacement_payload(status, changed):
    core, repo = Mock(), Mock()
    worker = ChainPublisherWorker(core)
    item = dict(ark="ark:12345/test", authority_id="original", state="U", target="old-url", cid="old-cid")
    values = dict(id=1, authority_id="original", state="U", target="old-url", processing_stage=int(ProcessingStage.CHAIN))
    metadata = SimpleNamespace(level1_cid="old-cid")
    if changed == "cid":
        metadata.level1_cid = "new-cid"
    else:
        values[changed] = "replacement"
    repo.get_by_ark.return_value = SimpleNamespace(**values)
    repo.get_metadata_by_ark_id.return_value = metadata
    result = ARKPublishResult(ref=item["ark"], action="update", status=status)
    assert not worker._handle_pipeline_result(repo, item, result)
    repo.mark_processing_failed.assert_not_called()
    repo.defer_processing_retry.assert_not_called()
    repo.update_to_published.assert_not_called()
    core.get_ark.assert_not_called()


def test_failed_old_owner_is_permanent_and_keeps_identity():
    core, repo = Mock(), Mock()
    worker = ChainPublisherWorker(core)
    record = SimpleNamespace(authority_id="original")
    repo.get_by_ark.return_value = record
    core.get_authority_by_uuid.return_value = SimpleNamespace(active=True, wallet_address="0xaaa")
    core.get_ark.return_value = SimpleNamespace(owner="0xbbb")
    assert worker._reconcile_failed_identity(repo, "ark:12345/test")
    assert record.authority_id == "original"
    assert repo.mark_processing_failed.call_args.args[2] == int(ProcessingErrorCode.CHAIN_STATE_CONFLICT)
    assert repo.mark_processing_failed.call_args.kwargs["is_permanent"]
    repo.defer_processing_retry.assert_not_called()


def test_unavailable_chain_never_proves_ownership_loss():
    core, repo = Mock(), Mock()
    worker = ChainPublisherWorker(core)
    repo.get_by_ark.return_value = SimpleNamespace(authority_id="original")
    core.get_authority_by_uuid.side_effect = TimeoutError()
    assert worker._reconcile_failed_identity(repo, "ark:12345/test")
    repo.defer_processing_retry.assert_called_once()
    repo.mark_processing_failed.assert_not_called()


def test_pin_everywhere_observes_one_for_publication_and_two_for_durability(test_db_engine, monkeypatch):
    from sqlalchemy.orm import Session
    from app.database.models import ARKMetadata, ARKRecord
    from app.models.processing import ProcessingStatus
    from app.workers import publisher

    ark = "ark:12345/everywhere"
    monkeypatch.setattr(publisher, "acquire_ark_lock", lambda _: Session(test_db_engine))
    with Session(test_db_engine) as db:
        record = ARKRecord(
            naan="12345", name="everywhere", state="D", authority_id="authority",
            processing_stage=int(ProcessingStage.AVAILABILITY),
            processing_status=int(ProcessingStatus.READY),
        )
        db.add(record)
        db.flush()
        record_id = record.id
        db.add(ARKMetadata(
            ark_record_id=record_id, level1_cid="level1", original_cid="level2",
            original_schema="dc", original_content="payload",
        ))
        db.commit()

    worker = ReplicationReconciliationWorker(Mock(), pin_everywhere=True)
    one = dict.fromkeys(
        ("level1", "level2"), SimpleNamespace(total_replicas=1, assigned_replicas=1, status="pinned")
    )
    assert worker._promotion_candidates(list(one), one) == []
    assert worker._reconcile(ark, one)["advanced"] == 1
    with Session(test_db_engine) as db:
        record = db.get(ARKRecord, record_id)
        assert record.processing_stage == int(ProcessingStage.CHAIN)
        # Simulate the result of successful publication by the chain worker.
        record.state = "P"
        record.processing_stage = int(ProcessingStage.REPLICATION)
        db.commit()

    assert worker._reconcile(ark, one)["waiting"] == 1
    with Session(test_db_engine) as db:
        record = db.get(ARKRecord, record_id)
        assert db.query(ARKMetadata).filter_by(ark_record_id=record_id).one().original_content == "payload"
        record.next_action_at = None
        record.processing_status = int(ProcessingStatus.READY)
        db.commit()

    two = dict.fromkeys(
        ("level1", "level2"), SimpleNamespace(total_replicas=2, assigned_replicas=2, status="pinned")
    )
    assert worker._reconcile(ark, two)["purged"] == 1
    with Session(test_db_engine) as db:
        assert db.get(ARKRecord, record_id).processing_stage == int(ProcessingStage.COMPLETE)
    worker.storage.ensure_replication.assert_not_called()


@pytest.mark.parametrize("target", [2, 3])
def test_idle_sweep_preserves_turn_on_miss_and_finishes_on_confirmation(test_db_engine, monkeypatch, target):
    from datetime import timedelta
    from sqlalchemy.orm import Session
    from app.database.models import ARKMetadata, ARKRecord
    from app.models.processing import ProcessingStatus, ProcessingWaitReason
    from app.workers import publisher

    monkeypatch.setattr(publisher, "acquire_ark_lock", lambda _: Session(test_db_engine))
    monkeypatch.setattr(publisher, "SessionLocal", lambda: lambda: Session(test_db_engine))
    worker = ReplicationReconciliationWorker(Mock(), target_replicas=target)
    worker._sweep_interval = 30
    clock = [100.0]
    monkeypatch.setattr(publisher, "monotonic", lambda: clock[0])
    scheduled = publisher._now() + timedelta(hours=1)
    with Session(test_db_engine) as db:
        r = ARKRecord(naan="12345", name="idle", state="P", authority_id="a",
                      processing_stage=int(ProcessingStage.REPLICATION), processing_status=int(ProcessingStatus.WAITING),
                      processing_wait_reason=int(ProcessingWaitReason.REPLICA_TARGET), next_action_at=scheduled)
        db.add(r)
        db.flush()
        key = r.id
        db.add(ARKMetadata(ark_record_id=key, level1_cid="one", original_cid="two", original_content="kept",
                           original_schema="dc", replication_observation_count=4))
        db.commit()
    worker.storage.get_replication_statuses.return_value = {
        "one": SimpleNamespace(total_replicas=target, status="pinned"),
        "two": SimpleNamespace(total_replicas=1, status="pinned"),
    }
    worker.run_publish_cycle()
    with Session(test_db_engine) as db:
        assert db.get(ARKRecord, key).next_action_at == scheduled
        m = db.query(ARKMetadata).filter_by(ark_record_id=key).one()
        assert (m.original_content, m.replication_observation_count) == ("kept", 4)
    clock[0] += 10
    worker.run_publish_cycle()
    assert worker.storage.get_replication_statuses.call_count == 1
    clock[0] += 20
    worker.storage.get_replication_statuses.return_value["two"].total_replicas = target
    worker.run_publish_cycle()
    assert worker._next_sweep == clock[0]
    clock[0] += worker.maintenance_cycle_seconds
    worker.run_publish_cycle()  # Empty queue uses the slower interval.
    assert worker._next_sweep == clock[0] + 30
    assert worker.stats["idle_sweep_completed"] == 1
    assert worker.storage.get_replication_statuses.call_count == 2
    worker.storage.ensure_replication.assert_not_called()


def test_idle_sweep_cursor_rotates_on_missing_status_and_yields_to_due_work(test_db_engine, monkeypatch):
    from datetime import timedelta
    from sqlalchemy.orm import Session
    from app.database.models import ARKMetadata, ARKRecord
    from app.models.processing import ProcessingStatus, ProcessingWaitReason
    from app.workers import publisher

    monkeypatch.setattr(publisher, "SessionLocal", lambda: lambda: Session(test_db_engine))
    worker = ReplicationReconciliationWorker(Mock(), page_size=1)
    worker._sweep_interval = 30
    scheduled = publisher._now() + timedelta(minutes=10)
    with Session(test_db_engine) as db:
        for number in range(3):
            record = ARKRecord(naan="12345", name=str(number), authority_id="a", state="P",
                               processing_stage=ProcessingStage.REPLICATION, processing_status=ProcessingStatus.WAITING,
                               processing_wait_reason=ProcessingWaitReason.REPLICA_TARGET, next_action_at=scheduled)
            db.add(record)
            db.flush()
            db.add(ARKMetadata(ark_record_id=record.id, level1_cid=f"a{number}", original_cid=f"b{number}", original_schema="dc"))
        db.commit()
    worker.storage.get_replication_statuses.side_effect = [TimeoutError(), {}, {}]
    for _ in range(3):
        worker._next_sweep = worker._next_maintenance_poll = 0
        worker.run_publish_cycle()
        assert worker._next_sweep > publisher.monotonic() + 29
    assert [call.args[0] for call in worker.storage.get_replication_statuses.call_args_list] == [
        ["a0", "b0"], ["a1", "b1"], ["a2", "b2"]
    ]
    with Session(test_db_engine) as db:
        assert all(row.next_action_at == scheduled for row in db.query(ARKRecord))
        row = db.query(ARKRecord).filter_by(name="1").one()
        row.next_action_at = publisher._now() - timedelta(seconds=1)
        db.commit()
    worker._next_sweep = worker._next_maintenance_poll = 0
    monkeypatch.setattr(worker, "_idle_sweep", lambda _: pytest.fail("due work takes precedence"))
    monkeypatch.setattr(worker, "_reconcile", lambda *args: {"checked": 1})
    worker.pin_everywhere = True
    worker.storage.get_replication_statuses.side_effect = None
    worker.storage.get_replication_statuses.return_value = {}
    worker.run_publish_cycle()
    assert worker.storage.get_replication_statuses.call_args.args[0] == ["a1", "b1"]
