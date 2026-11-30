"""Exercise the metadata worker with the real Store client and a simulated HTTP peer."""

from datetime import timedelta

import httpx
import pytest
from sqlalchemy.orm import Session

from dark_core_lib.metadata import StoreApiMetadataStorage
from app.database.models import ARKMetadata, ARKRecord, ProcessingErrorCodeModel
from app.models.processing import ProcessingErrorCode, ProcessingStage, ProcessingStatus
from app.workers import publisher


@pytest.mark.parametrize("http_status", [500, 503, 400])
def test_store_write_retry_policy(test_db_engine, monkeypatch, http_status):
    ark = "ark:12345/retry"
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
