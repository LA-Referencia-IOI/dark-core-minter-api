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


@pytest.mark.parametrize(("published", "fresh", "page_size", "last_status", "expected_pause"), [
    (3, 0, 4, "pinned", 1),  # Two confirmed in the capped page, one queued for the next turn.
    (1, 0, 4, "pinned", 5),  # A short last page.
    (2, 1, 4, "pinned", 5),  # Mixed with a first copy.
    (1, 1, 1, "pinned", 5),  # Single maintenance slot with a displaced first pin.
    (2, 0, 4, "pinning", 1),  # A healthy response, one confirmed and one still replicating.
    (2, 0, 4, "unknown", 5),  # One ARK succeeded and the other needs a retry.
    (2, 0, 4, "all-pending", 5),  # The site is still down.
    (2, 0, 4, "peer-error", 5),  # Store returned a peer error alongside a confirmation.
])
def test_maintenance_cadence_after_store_work(
    test_db_engine, monkeypatch, published, fresh, page_size, last_status, expected_pause,
):
    clock = 100
    monkeypatch.setattr(publisher, "monotonic", lambda: clock)
    monkeypatch.setattr(publisher, "SessionLocal", lambda: sessionmaker(bind=test_db_engine))
    monkeypatch.setattr(publisher, "acquire_ark_lock", lambda _: Session(test_db_engine))
    with Session(test_db_engine) as db:
        for i in range(published):
            enqueue(db, f"old-{i}", published=True)
        if fresh:
            enqueue(db, "new")
        db.commit()

    def observe(cids):
        nonlocal clock
        clock += 4
        if last_status == "all-pending":
            return {cid: SimpleNamespace(total_replicas=1, status="pinning") for cid in cids}
        observed = {cid: SimpleNamespace(total_replicas=2, status="pinned") for cid in cids}
        if "old-1-l2" in observed:
            observed["old-1-l2"] = SimpleNamespace(
                total_replicas=2 if last_status == "pinned" else 1,
                status="error" if last_status == "peer-error" else last_status,
                error_replicas=int(last_status == "peer-error"),
            )
        return observed

    storage = Mock()
    storage.get_replication_statuses.side_effect = observe
    worker = publisher.ReplicationReconciliationWorker(
        storage, page_size=page_size, promotion_batch_size=4, concurrency=1, pin_everywhere=True,
        maintenance_cycle_seconds=5,
    )
    worker.run_publish_cycle()
    assert worker._maintenance_delay() == expected_pause
    storage.get_replication_statuses.assert_called_once()
    if published == 3:
        assert worker.next_wake_plan({}) == (1, "maintenance_paced")
        worker.run_publish_cycle()
        storage.get_replication_statuses.assert_called_once()
        clock += 1
        worker.run_publish_cycle()
        assert storage.get_replication_statuses.call_args.args[0] == ["old-2-l1", "old-2-l2"]


def test_due_retries_get_turns_and_future_retries_keep_their_schedule(test_db_engine):
    now = publisher._now()
    with Session(test_db_engine) as db:
        for i in range(25):
            enqueue(db, f"fresh-{i}")
        for i in range(5):
            name = f"retry-{i}"
            enqueue(db, name)
            row = db.query(ARKRecord).filter_by(name=name).one()
            row.processing_status = ProcessingStatus.WAITING
            row.next_action_at = now + timedelta(minutes=i - 3)
        db.commit()
        repo = ark_repository.ARKRepository(db)
        selected = repo.get_reconciliation_candidates(20, int(ProcessingStage.AVAILABILITY))
        assert len({row.record_id for row in selected}) == 20
        assert [row.ark for row in selected[:2]] == ["ark:12345/retry-0", "ark:12345/retry-1"]
        assert all("/fresh-" in row.ark for row in selected[2:])


@pytest.mark.parametrize("threshold", [1, 2])
def test_shared_and_durability_cids_always_use_full_status(test_db_engine, monkeypatch, threshold):
    monkeypatch.setattr(publisher, "SessionLocal", lambda: lambda: Session(test_db_engine))
    monkeypatch.setattr(publisher, "acquire_ark_lock", lambda _: Session(test_db_engine))
    with Session(test_db_engine) as db:
        enqueue(db, "fresh")
        enqueue(db, "old", published=True)
        db.flush()
        db.query(ARKMetadata).update({ARKMetadata.original_cid: "shared"})
        db.commit()

    class Storage:
        scope = None

        def get_scoped_statuses(self, cids, *, first_copy_cids):
            self.scope = set(first_copy_cids)
            return self.get_replication_statuses(cids)

        def get_replication_statuses(self, cids):
            return {cid: SimpleNamespace(status="pinned", total_replicas=1) for cid in cids}

    storage = Storage()
    worker = publisher.ReplicationReconciliationWorker(
        storage, concurrency=1, publish_after_replicas=threshold, target_replicas=2, pin_everywhere=True,
    )
    worker.run_publish_cycle()
    assert storage.scope == ({"fresh-l1"} if threshold == 1 else None)
    with Session(test_db_engine) as db:
        assert db.query(ARKRecord).filter_by(name="old").one().processing_stage == ProcessingStage.REPLICATION
        expected = ProcessingStage.CHAIN if threshold == 1 else ProcessingStage.AVAILABILITY
        assert db.query(ARKRecord).filter_by(name="fresh").one().processing_stage == expected


@pytest.mark.parametrize("everywhere,threshold,concurrency,sweep", [
    (False, 1, 2, 0), (True, 2, 2, 0), (True, 1, 1, 0), (True, 1, 2, 30),
])
def test_shared_turns_for_policies_that_need_coordination(
    monkeypatch, everywhere, threshold, concurrency, sweep,
):
    monkeypatch.setattr(publisher.get_settings(), "replication_idle_sweep_interval_seconds", sweep)
    worker = publisher.ReplicationReconciliationWorker.for_worker(
        Mock(), pin_everywhere=everywhere, publish_after_replicas=threshold, concurrency=concurrency,
    )
    assert worker.durability_worker is None
    assert worker.concurrency == concurrency
    repo = Mock()
    repo.get_reconciliation_candidates.return_value = []
    worker._select_page(repo)
    assert [call.args[1] for call in repo.get_reconciliation_candidates.call_args_list] == [
        ProcessingStage.AVAILABILITY, ProcessingStage.REPLICATION,
    ]


def test_slow_durability_does_not_block_first_copies(test_db_engine, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event

    monkeypatch.setattr(publisher, "SessionLocal", lambda: lambda: Session(test_db_engine))
    monkeypatch.setattr(publisher, "acquire_ark_lock", lambda _: Session(test_db_engine))
    started, release = Event(), Event()

    class Storage:
        def get_replication_statuses(self, cids):
            assert set(cids) == {"old-l1", "shared"}
            started.set()
            assert release.wait(5)
            return {cid: SimpleNamespace(status="pinned", total_replicas=2) for cid in cids}

        def get_scoped_statuses(self, cids, *, first_copy_cids):
            assert set(first_copy_cids) == set(cids)
            return {cid: SimpleNamespace(status="pinned", total_replicas=1) for cid in cids}

    with Session(test_db_engine) as db:
        enqueue(db, "old", published=True)
        db.flush()
        db.query(ARKMetadata).update({ARKMetadata.original_cid: "shared"})
        db.commit()

    worker = publisher.ReplicationReconciliationWorker.for_worker(
        Storage(), page_size=1, concurrency=2, pin_everywhere=True,
    )
    durability = worker.durability_worker
    assert worker.concurrency == durability.concurrency == 1
    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(durability.run_publish_cycle)
        try:
            assert started.wait(3)
            for name in ("early", "later"):
                with Session(test_db_engine) as db:
                    enqueue(db, name)
                    db.flush()
                    db.query(ARKMetadata).filter_by(original_cid=f"{name}-l2").update(
                        {ARKMetadata.original_cid: "shared"}
                    )
                    db.commit()
                worker.run_publish_cycle()
                with Session(test_db_engine) as db:
                    assert db.query(ARKRecord).filter_by(name=name).one().processing_stage == ProcessingStage.CHAIN
                    old = db.query(ARKRecord).filter_by(name="old").one()
                    assert db.query(ARKMetadata).filter_by(ark_record_id=old.id).one().original_content
            assert worker.next_wake_plan({})[0] == worker.idle_sleep_seconds
            assert worker.runtime_stats()["total_succeeded"] == 2
        finally:
            release.set()
        future.result()
    assert worker.runtime_stats()["total_succeeded"] == 3
    assert worker.runtime_stats()["last_reconciliation_purged"] == 1
    assert durability.next_wake_plan({})[0] > 0
    with Session(test_db_engine) as db:
        old = db.query(ARKRecord).filter_by(name="old").one()
        assert old.processing_stage == ProcessingStage.COMPLETE
        assert db.query(ARKMetadata).filter_by(ark_record_id=old.id).one().original_content is None


def test_default_first_retry_is_persisted_and_respected_after_restart(test_db_engine, monkeypatch):
    now = publisher._now()
    monkeypatch.setattr(publisher, "_now", lambda: now)
    monkeypatch.setattr(ark_repository, "_utc_now", lambda: now)
    monkeypatch.setattr(publisher, "SessionLocal", lambda: lambda: Session(test_db_engine))
    monkeypatch.setattr(publisher, "acquire_ark_lock", lambda _: Session(test_db_engine))
    with Session(test_db_engine) as db:
        enqueue(db, "new")
        db.commit()
    storage = Mock()
    storage.get_replication_statuses.side_effect = lambda cids: {
        cid: SimpleNamespace(status="queued", total_replicas=0) for cid in cids
    }
    assert publisher.get_settings().replication_first_pin_recheck_seconds == 3
    for attempt, seconds in enumerate((3, 60, 300), 1):
        worker = publisher.ReplicationReconciliationWorker.for_worker(storage, pin_everywhere=True)
        worker.run_publish_cycle()
        with Session(test_db_engine) as db:
            row = db.query(ARKRecord).one()
            assert row.processing_stage == ProcessingStage.AVAILABILITY
            assert row.next_action_at == now + timedelta(seconds=seconds)
        now += timedelta(seconds=seconds - 1)
        worker.run_publish_cycle()
        assert storage.get_replication_statuses.call_count == attempt
        now += timedelta(seconds=1)


@pytest.mark.parametrize(("scenario", "duration", "delay"), [
    ("complete", 2.25, 0.75),
    ("complete", 3.25, 0),
    ("partial", 1.25, 5),
    ("missing", 1.25, 5),
    ("pressure", 1.25, 5),
    ("peer-error", 1.25, 5),
    ("timeout", 1.25, 5),
    ("short", 1.25, 5),
    ("empty", 0, 5),
])
def test_short_interval_only_for_complete_independent_pages(
    test_db_engine, monkeypatch, scenario, duration, delay,
):
    clock = 100.0
    monkeypatch.setattr(publisher, "monotonic", lambda: clock)
    monkeypatch.setattr(publisher, "SessionLocal", lambda: lambda: Session(test_db_engine))
    monkeypatch.setattr(publisher, "acquire_ark_lock", lambda _: Session(test_db_engine))
    count = {"short": 1, "empty": 0}.get(scenario, 2)
    with Session(test_db_engine) as db:
        for i in range(count):
            enqueue(db, f"old-{i}", published=True)
        db.commit()

    def observe(cids):
        nonlocal clock
        clock += duration
        if scenario == "timeout":
            raise TimeoutError("offline")
        observed = {cid: SimpleNamespace(total_replicas=2, status="pinned") for cid in cids}
        if scenario == "missing":
            del observed["old-1-l2"]
        elif scenario == "partial":
            observed["old-1-l2"].total_replicas = 1
        elif scenario == "pressure":
            observed["old-1-l2"].queued_replicas = 1
        elif scenario == "peer-error":
            observed["old-1-l2"].error_replicas = 1
        return observed

    storage = Mock()
    storage.get_replication_statuses.side_effect = observe
    worker = publisher.ReplicationReconciliationWorker.for_worker(
        storage, page_size=2, concurrency=2, pin_everywhere=True, maintenance_cycle_seconds=3,
    ).durability_worker
    read_ahead = Mock()
    pending = worker.run_publish_cycle(read_ahead=read_ahead)
    if scenario == "complete":
        assert pending is read_ahead.return_value
        read_ahead.assert_called_once()
        deadline, excluded = read_ahead.call_args.args
        assert deadline == 103 and len(set(excluded)) == 2
    else:
        assert pending is None
        read_ahead.assert_not_called()
    assert worker.next_wake_plan({}) == (delay, "maintenance_paced")
    if delay:
        clock += delay - 0.01
        worker.run_publish_cycle()
    assert storage.get_replication_statuses.call_count == int(count > 0)
    storage.ensure_replication.assert_not_called()


def test_unavailable_store_keeps_backoff_for_both_loops(test_db_engine, monkeypatch):
    now = publisher._now()
    monkeypatch.setattr(ark_repository, "_utc_now", lambda: now)
    monkeypatch.setattr(publisher, "SessionLocal", lambda: lambda: Session(test_db_engine))
    monkeypatch.setattr(publisher, "acquire_ark_lock", lambda _: Session(test_db_engine))
    with Session(test_db_engine) as db:
        enqueue(db, "new")
        enqueue(db, "old", published=True)
        db.commit()
    storage = Mock()
    storage.get_replication_statuses.side_effect = TimeoutError("offline")
    worker = publisher.ReplicationReconciliationWorker.for_worker(storage, pin_everywhere=True)
    worker.run_publish_cycle()
    worker.durability_worker.run_publish_cycle()
    assert worker.runtime_stats()["total_failed"] == 2
    with Session(test_db_engine) as db:
        for record in db.query(ARKRecord):
            assert record.next_action_at == now + timedelta(seconds=15)
            assert record.processing_status == ProcessingStatus.WAITING
        assert all(m.original_content for m in db.query(ARKMetadata))


@pytest.mark.parametrize(("published", "delay", "unknown_levels"), [
    (False, 3, ("L1",)),
    (True, 3, ("L2",)),
    (True, 21, ("L1", "L2")),
])
def test_unknown_is_one_deferral_and_retries_on_schedule(
    test_db_engine, monkeypatch, caplog, published, delay, unknown_levels,
):
    now = publisher._now()
    start = now
    monkeypatch.setattr(publisher, "monotonic", lambda: (now - start).total_seconds())
    monkeypatch.setattr(publisher, "_now", lambda: now)
    monkeypatch.setattr(ark_repository, "_utc_now", lambda: now)
    monkeypatch.setattr(publisher, "SessionLocal", lambda: lambda: Session(test_db_engine))
    monkeypatch.setattr(publisher, "acquire_ark_lock", lambda _: Session(test_db_engine))
    caplog.set_level("DEBUG", logger=publisher.__name__)
    with Session(test_db_engine) as db:
        enqueue(db, "item", published=published)
        meta = db.query(ARKMetadata).one()
        meta.level1_replica_count = meta.level2_replica_count = int(published)
        db.commit()

    storage = Mock()
    worker = publisher.ReplicationReconciliationWorker.for_worker(
        storage, pin_everywhere=True, first_pin_recheck_seconds=delay,
    )
    loop = worker.durability_worker if published else worker
    pinned = SimpleNamespace(status="pinned", total_replicas=2)
    unknown = SimpleNamespace(status="unknown", total_replicas=0)
    storage.get_replication_statuses.return_value = {
        f"item-{level.lower()}": unknown if level in unknown_levels else pinned
        for level in ("L1", "L2")
    }
    loop.run_publish_cycle()
    stats = worker.runtime_stats()
    assert stats["total_deferred"] == stats["last_reconciliation_waiting"] == 1
    assert stats["total_failed"] == stats["last_reconciliation_failed"] == 0
    assert not stats["recent_errors"]
    assert "deferred_arks=1" in caplog.text
    assert f"levels={','.join(unknown_levels)} reason=unknown" in caplog.text
    due = now + timedelta(seconds=max(15, delay))
    with Session(test_db_engine) as db:
        row = db.query(ARKRecord).one()
        meta = db.query(ARKMetadata).one()
        assert row.next_action_at == due
        assert row.processing_status == ProcessingStatus.WAITING
        assert row.processing_error_code == 200
        assert row.processing_attempt_count == 0
        assert meta.level1_replica_count == meta.level2_replica_count == int(published)
        assert meta.original_content == "retained" and meta.payload_purged_at is None
    # Poll one maintenance interval early, then again exactly at the deadline.
    now = due - timedelta(seconds=5)
    loop.run_publish_cycle()
    storage.get_replication_statuses.assert_called_once()
    now = due
    storage.get_replication_statuses.return_value = {"item-l1": pinned, "item-l2": pinned}
    loop.run_publish_cycle()
    assert storage.get_replication_statuses.call_count == 2
    assert worker.runtime_stats()["total_succeeded"] == 1
    assert worker.runtime_stats()["total_deferred"] == 1
    with Session(test_db_engine) as db:
        row = db.query(ARKRecord).one()
        assert row.processing_stage == (ProcessingStage.COMPLETE if published else ProcessingStage.CHAIN)
    storage.ensure_replication.assert_not_called()


@pytest.mark.parametrize("interrupt", [False, True])
def test_durability_reads_next_page_while_sql_is_busy(test_db_engine, monkeypatch, interrupt):
    """Hold the first ARK before its commit and require the second page to arrive."""
    from threading import Event, Timer

    from app import main_worker as main

    stop, second_read = Event(), Event()
    monkeypatch.setattr(main, "_shutdown_event", stop)
    monkeypatch.setattr(main, "check_metadata_storage_health", lambda _: {"available": True})
    monkeypatch.setattr(publisher, "SessionLocal", lambda: sessionmaker(bind=test_db_engine))
    monkeypatch.setattr(publisher, "acquire_ark_lock", lambda _: Session(test_db_engine))
    with Session(test_db_engine) as db:
        for i in range(3):
            enqueue(db, f"page-{i}", published=True)
        db.commit()

    calls = []

    def observe(cids):
        calls.append(cids)
        if len(calls) == 2:
            if interrupt:
                stop.set()
            second_read.set()
        return dict.fromkeys(cids, SimpleNamespace(status="pinned", total_replicas=2))

    storage = Mock()
    storage.get_replication_statuses.side_effect = observe
    worker = publisher.ReplicationReconciliationWorker.for_worker(
        storage, pin_everywhere=True, page_size=2, maintenance_cycle_seconds=1,
    ).durability_worker
    reconcile = worker._reconcile
    writes = []

    def guarded(ark, *args):
        writes.append(ark)
        if len(writes) == 1:
            assert second_read.wait(4)
        result = reconcile(ark, *args)
        if len(writes) == 3:
            stop.set()
        return result

    monkeypatch.setattr(worker, "_reconcile", guarded)
    watchdog = Timer(8, stop.set)
    watchdog.start()
    try:
        main._run_durability(worker, {})
    finally:
        watchdog.cancel()
    assert calls == [
        ["page-0-l1", "page-0-l2", "page-1-l1", "page-1-l2"],
        ["page-2-l1", "page-2-l2"],
    ]
    if interrupt:
        assert len(writes) == worker.stats["total_succeeded"] == 2
        with Session(test_db_engine) as db:
            assert db.query(ARKMetadata).filter_by(original_content="retained").count() == 1
        # The next process must observe the unfinished row again, never replay the first page.
        restarted = publisher.ReplicationReconciliationWorker.for_worker(
            storage, pin_everywhere=True, page_size=2,
        ).durability_worker
        restarted.run_publish_cycle()
        assert restarted.stats["total_succeeded"] == 1
        assert calls[2:] == [["page-2-l1", "page-2-l2"]]
    else:
        assert len(set(writes)) == len(writes) == worker.stats["total_succeeded"] == 3
    with Session(test_db_engine) as db:
        assert all(m.original_content is None for m in db.query(ARKMetadata))


@pytest.mark.parametrize("change", ["cid", "defer", "stage", "expired"])
def test_prefetched_result_rechecks_the_locked_row(test_db_engine, monkeypatch, change):
    monkeypatch.setattr(publisher, "SessionLocal", lambda: sessionmaker(bind=test_db_engine))
    monkeypatch.setattr(publisher, "acquire_ark_lock", lambda _: Session(test_db_engine))
    with Session(test_db_engine) as db:
        enqueue(db, "pending", published=True)
        db.commit()
    storage = Mock()
    storage.get_replication_statuses.side_effect = lambda cids: dict.fromkeys(
        cids, SimpleNamespace(status="pinned", total_replicas=2)
    )
    worker = publisher.ReplicationReconciliationWorker.for_worker(
        storage, pin_everywhere=True,
    ).durability_worker
    page = worker.observe_page()
    with Session(test_db_engine) as db:
        row = db.query(ARKRecord).one()
        if change == "expired":
            monkeypatch.setattr(publisher, "monotonic", lambda: page.observed_at + 6)
            storage.get_replication_statuses.side_effect = lambda cids: dict.fromkeys(
                cids, SimpleNamespace(status="unknown", total_replicas=0)
            )
        elif change == "cid":
            db.query(ARKMetadata).one().original_cid = "replacement-l2"
        elif change == "defer":
            row.processing_status = ProcessingStatus.WAITING
            row.next_action_at = publisher._now() + timedelta(hours=1)
        else:
            row.processing_stage = ProcessingStage.METADATA
        db.commit()
    if change == "expired":
        monkeypatch.setattr(publisher, "_now", lambda: page.started + timedelta(seconds=6))
    worker.run_publish_cycle(page=page)
    if change == "expired":
        assert worker.stats["last_reconciliation_incomplete"] == 1
        assert storage.get_replication_statuses.call_count == 2
    else:
        assert worker.stats["last_reconciliation_checked"] == 0
        assert storage.get_replication_statuses.call_count == 1
    with Session(test_db_engine) as db:
        meta = db.query(ARKMetadata).one()
        assert meta.original_content == "retained" and meta.payload_purged_at is None


def test_lock_miss_drops_lookahead_and_preserves_retry(test_db_engine, monkeypatch):
    from concurrent.futures import Future

    monkeypatch.setattr(publisher, "SessionLocal", lambda: sessionmaker(bind=test_db_engine))
    monkeypatch.setattr(publisher, "monotonic", lambda: 10.0)
    with Session(test_db_engine) as db:
        for i in range(2):
            enqueue(db, f"row-{i}", published=True)
        db.commit()
    storage = Mock()
    storage.get_replication_statuses.side_effect = lambda cids: dict.fromkeys(
        cids, SimpleNamespace(status="pinned", total_replicas=2)
    )
    worker = publisher.ReplicationReconciliationWorker.for_worker(
        storage, page_size=1, pin_everywhere=True, maintenance_cycle_seconds=3,
    ).durability_worker
    monkeypatch.setattr(worker, "_reconcile", lambda *args: {"checked": 0})

    def read_ahead(deadline, excluded):
        assert deadline == 13.0
        future = Future()
        page = worker.observe_page(excluded)
        assert [r.ark for r in page.durability] == ["ark:12345/row-1"]
        future.set_result(page)
        return future

    assert worker.run_publish_cycle(read_ahead=read_ahead) is None
    assert worker.next_wake_plan({}) == (5, "maintenance_paced")
    with Session(test_db_engine) as db:
        assert all(m.original_content == "retained" for m in db.query(ARKMetadata))
