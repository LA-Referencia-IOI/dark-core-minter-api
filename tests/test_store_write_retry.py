"""Exercise the metadata worker with the real Store client and a simulated HTTP peer."""

import json
import logging
import re
from datetime import timedelta

import httpx
import pytest
from sqlalchemy import event
from sqlalchemy.orm import Session, sessionmaker

from dark_core_lib.metadata import StoreApiMetadataStorage
from app import main_worker
from app.database.models import ARKMetadata, ARKRecord, ProcessingErrorCodeModel
from app.models.processing import ProcessingErrorCode, ProcessingStage, ProcessingStatus
from app.workers import publisher


@pytest.fixture
def pending_ark(test_db_engine):
    with Session(test_db_engine) as db:
        record = ARKRecord(
            naan="12345", name="retry", state="D", authority_id="authority",
            processing_stage=ProcessingStage.METADATA, processing_status=ProcessingStatus.READY,
        )
        db.add(record)
        db.flush()
        db.add(ARKMetadata(
            ark_record_id=record.id, original_content="source", original_schema="dc",
            original_media_type="text/plain", level1_json={
                "title": "Test", "authors": ["Author"], "year": 2026,
                "original_metadata": {"schema": "dc", "media_type": "text/plain"},
            },
        ))
        # Match the default policy for invalid Store responses.
        db.merge(ProcessingErrorCodeModel(
            id=ProcessingErrorCode.STORAGE_INVALID_RESPONSE, code="storage_invalid_response",
            retryable=True, description="Invalid Store response",
        ))
        db.commit()

    return "ark:12345/retry"


@pytest.mark.parametrize("http_status", [500, 503, 400])
def test_store_write_retry_policy(test_db_engine, monkeypatch, http_status, pending_ark):
    ark = pending_ark
    calls = []

    def store_endpoint(request):
        assert (request.method, request.url.path) == ("POST", "/v1/store")
        calls.append(request.content)
        if len(calls) == 1:
            # Misleading text on 400 catches accidental fallback to keyword matching.
            detail = "invalid timeout parameter" if http_status == 400 else "write failed"
            return httpx.Response(http_status, json={"detail": detail})
        return httpx.Response(200, json={"cid": "l2" if request.content == b"source" else "l1"})

    monkeypatch.setattr(publisher, "acquire_ark_lock", lambda _: Session(test_db_engine))
    storage = StoreApiMetadataStorage("http://store.test")
    storage.close()
    with httpx.Client(transport=httpx.MockTransport(store_endpoint)) as storage.client:
        worker = publisher.MetadataPersistenceWorker(storage)
        worker.persist_single_ark(ark)
        with Session(test_db_engine) as db:
            record = db.query(ARKRecord).one()
            assert record.processing_stage == ProcessingStage.METADATA
            assert record.processing_status == ProcessingStatus.WAITING
            assert record.next_action_at > publisher._now()
            assert db.query(ARKMetadata).one().original_cid is None
            if http_status == 400:
                assert record.processing_error_code == ProcessingErrorCode.STORAGE_INVALID_RESPONSE
                assert record.processing_attempt_count == 1
                return
            assert record.processing_error_code == ProcessingErrorCode.STORAGE_UNAVAILABLE
            assert record.processing_attempt_count == 0

        worker.persist_single_ark(ark)
        assert calls == [b"source"]  # Do not contact Store before the retry is due.
        with Session(test_db_engine) as db:
            db.query(ARKRecord).one().next_action_at = publisher._now() - timedelta(seconds=1)
            db.commit()
        worker.persist_single_ark(ark)

    with Session(test_db_engine) as db:
        record = db.query(ARKRecord).one()
        assert record.processing_stage == ProcessingStage.AVAILABILITY
        assert record.processing_status == ProcessingStatus.READY
        assert record.processing_error_code is None
        metadata = db.query(ARKMetadata).one()
        assert (metadata.original_cid, metadata.level1_cid) == ("l2", "l1")
    assert len(calls) == 3


@pytest.mark.parametrize("cut", ["before_l1", "l1_unavailable"])
def test_retry_after_l2_acceptance(cut, pending_ark, test_db_engine, monkeypatch, caplog, client):
    sessions = sessionmaker(bind=test_db_engine)
    monkeypatch.setattr(publisher, "acquire_ark_lock", lambda _: sessions())
    monkeypatch.setattr(publisher, "SessionLocal", lambda: sessions)
    monkeypatch.setattr(main_worker, "SessionLocal", lambda: sessions)
    caplog.set_level(logging.INFO, logger=publisher.__name__)
    calls = []

    def store_endpoint(request):
        assert (request.method, request.url.path) == ("POST", "/v1/store")
        calls.append(request.content)
        if request.content == b"source":
            return httpx.Response(200, json={"cid": "l2"})
        assert json.loads(request.content)["original_metadata"]["cid"] == "l2"
        if cut == "l1_unavailable" and len(calls) == 2:
            return httpx.Response(503, json={"detail": "offline"})
        return httpx.Response(200, json={"cid": "l1"})

    def last_cycle(worker):
        main_worker._persist_worker_heartbeat(
            "metadata-publisher", "test", "localhost", 1, "RUNNING", publisher._now(), worker,
        )
        response = client.get("/api/v1/worker/status")
        assert response.status_code == 200
        cycle = response.json()["workers"]["metadata"]["last_cycle"]
        return tuple(cycle[key] for key in ("observed", "advanced", "waiting", "failed"))

    storage = StoreApiMetadataStorage("http://store.test")
    storage.close()
    with httpx.Client(transport=httpx.MockTransport(store_endpoint)) as storage.client:
        worker = publisher.MetadataPersistenceWorker(storage)
        if cut == "before_l1":
            def stop_before_l1(*args):
                raise SystemExit("simulated worker exit")

            monkeypatch.setattr(worker.service, "store_level1_with_level2_reference", stop_before_l1)
            with pytest.raises(SystemExit, match="simulated worker exit"):
                worker.run_publish_cycle()
            assert calls == [b"source"]
        else:
            worker.run_publish_cycle()
            assert last_cycle(worker) == (1, 0, 1, 0)
            worker.run_publish_cycle()
            assert last_cycle(worker) == (0, 0, 0, 0)
            assert len(calls) == 2

        events = [r.getMessage() for r in caplog.records if r.name == publisher.__name__]
        accepted = next(e for e in events if "step=L2 result=accepted" in e)
        first_id = re.search(r"attempt_id=([0-9a-f]{32})", accepted)[1]
        failures = [e for e in events if e.startswith("metadata_attempt ")]
        with sessions() as db:
            record = db.query(ARKRecord).one()
            metadata = db.query(ARKMetadata).one()
            assert record.ark == pending_ark
            assert record.processing_stage == ProcessingStage.METADATA
            assert record.processing_attempt_count == 0
            assert metadata.original_cid == "l2" and metadata.level1_cid is None
            if cut == "before_l1":
                assert not failures
                assert record.processing_status == ProcessingStatus.READY
                assert record.next_action_at is None
            else:
                assert record.processing_status == ProcessingStatus.WAITING
                assert record.processing_error_code == ProcessingErrorCode.STORAGE_UNAVAILABLE
                assert f"L1 (attempt_id={first_id})" in record.processing_error_detail
                assert len(failures) == 1
                assert f"attempt_id={first_id} step=L1 result=WAITING" in failures[0]
                assert "exception=StorageError cause=HTTPStatusError" in failures[0]
                assert f"next_action_at_utc={record.next_action_at}" in failures[0]
                assert record.next_action_at > publisher._now()
                record.next_action_at = publisher._now() - timedelta(seconds=1)
                db.commit()

        # A fresh worker has only SQL and the content-addressed Store to resume from.
        caplog.clear()
        restarted = publisher.MetadataPersistenceWorker(storage)
        restarted.run_publish_cycle()
        assert last_cycle(restarted) == (1, 1, 0, 0)

    assert calls.count(b"source") == 1
    assert calls[0] == b"source"
    if cut == "before_l1":
        assert len(calls) == 2
    else:
        assert len(calls) == 3 and calls[1] == calls[2]
    events = [r.getMessage() for r in caplog.records if r.name == publisher.__name__]
    second_id = re.search(r"attempt_id=([0-9a-f]{32})", next(e for e in events if e.startswith("metadata_ready ")))[1]
    assert second_id != first_id
    assert any(f"attempt_id={second_id} step=L1 result=accepted" in e for e in events)
    assert not any("step=L2 result=accepted" in e for e in events)
    with sessions() as db:
        record = db.query(ARKRecord).one()
        metadata = db.query(ARKMetadata).one()
        assert (record.processing_stage, record.processing_status) == (ProcessingStage.AVAILABILITY, ProcessingStatus.READY)
        assert record.next_action_at is None and record.processing_error_code is None
        assert (metadata.original_cid, metadata.level1_cid) == ("l2", "l1")


@pytest.mark.parametrize("existing_l1", [None, "l1"])
def test_interrupted_l2_commit_keeps_ark_runnable(existing_l1, test_db_engine, pending_ark, monkeypatch):
    sessions = sessionmaker(bind=test_db_engine)
    with sessions.begin() as db:
        db.query(ARKMetadata).one().level1_cid = existing_l1

    def stop_before_commit(db):
        if any(isinstance(row, ARKMetadata) and row.original_cid for row in db.dirty):
            # With L1 already present there must be no intermediate commit that
            # would leave two CIDs in METADATA and disappear from the work queue.
            record = next((row for row in db.dirty if isinstance(row, ARKRecord)), None)
            if existing_l1:
                assert record is not None and record.processing_stage == ProcessingStage.AVAILABILITY
            else:
                assert record is None
            raise SystemExit("uncommitted L2")

    calls = []

    def store(request):
        calls.append(request.content)
        return httpx.Response(200, json={"cid": "l2" if request.content == b"source" else "l1"})

    monkeypatch.setattr(publisher, "acquire_ark_lock", lambda _: sessions())
    monkeypatch.setattr(publisher, "SessionLocal", lambda: sessions)
    storage = StoreApiMetadataStorage("http://store.test")
    storage.close()
    with httpx.Client(transport=httpx.MockTransport(store)) as storage.client:
        event.listen(sessions, "before_commit", stop_before_commit)
        with pytest.raises(SystemExit, match="uncommitted L2"):
            publisher.MetadataPersistenceWorker(storage).persist_single_ark(pending_ark)
        event.remove(sessions, "before_commit", stop_before_commit)
        with sessions() as db:
            assert db.query(ARKMetadata).one().original_cid is None
            assert db.query(ARKRecord).one().processing_stage == ProcessingStage.METADATA
        retry = publisher.MetadataPersistenceWorker(storage)
        retry.run_publish_cycle()
        assert retry.stats["total_succeeded"] == 1

    assert calls.count(b"source") == 2
    assert len(calls) == (2 if existing_l1 else 3)
    with sessions() as db:
        metadata = db.query(ARKMetadata).one()
        assert (metadata.original_cid, metadata.level1_cid) == ("l2", "l1")
        assert db.query(ARKRecord).one().processing_stage == ProcessingStage.AVAILABILITY
