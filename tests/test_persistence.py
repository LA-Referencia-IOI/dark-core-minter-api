"""
Additional tests for ARK persistence and error handling.
"""

import json
from types import SimpleNamespace
import pytest
from unittest.mock import patch
from dark_core_lib.metadata import StoredDocument
import app.dependencies as dependencies_module
from app.models.states import ARKState
from app.database.models import ARKRecord, ARKMetadata
from app.config import get_settings
from app.utils.noid import ALPHABET, compute_checkdigit, encode_counter


def _expected_name(naan: str, counter: int) -> str:
    """Build expected deterministic name using current runtime settings."""
    settings = get_settings()
    stem = f"{settings.minter_shoulder}{encode_counter(counter, settings.minter_noid_length)}"
    if settings.minter_noid_checkdigit:
        return f"{stem}{compute_checkdigit(f'{naan}/{stem}')}"
    return stem


def _build_update_payload(
    authority_id: str = "test-uuid",
    target: str = "https://example.org/resource",
    title: str = "Test Resource",
    year: int = 2024,
    metadata_schema: str = "dublin_core",
    original_metadata: str = "<raw>metadata</raw>",
    metadata_media_type: str = "application/xml",
) -> dict:
    """Build a valid two-level metadata update payload."""
    return {
        "authority_id": authority_id,
        "target": target,
        "minimal_metadata": {
            "title": title,
            "authors": ["Test Author"],
            "year": year,
        },
        "original_metadata": original_metadata,
        "metadata_schema": metadata_schema,
        "metadata_media_type": metadata_media_type,
    }


def test_reserve_ark_persists_to_db(client, test_db, mock_corelib):
    """Test that reserving an ARK persists to database."""
    # Ensure authorization passes
    mock_corelib.is_authorized_for_naan.return_value = True
    
    response = client.post(
        "/api/v1/arks",
        json={
            "authority_id": "test-uuid",
            "naan": "12345",
        },
    )
    
    assert response.status_code == 201
    data = response.json()
    
    # Parse the returned ARK to get naan and name
    from app.repositories.ark_repository import parse_ark
    naan, name = parse_ark(data["ark"])
    
    # Verify in database using naan and name
    db_ark = test_db.query(ARKRecord).filter_by(naan=naan, name=name).first()
    assert db_ark is not None
    assert db_ark.state == ARKState.RESERVED
    assert db_ark.authority_id == "test-uuid"
    assert db_ark.naan == "12345"


@pytest.mark.parametrize(
    "identifier",
    ("ark:12345/2000000000c", "ark:/12345/2000000000c"),
)
def test_parse_ark_accepts_compact_and_uri_forms(identifier):
    """Both public ARK spellings resolve to the same persisted components."""
    from app.repositories.ark_repository import parse_ark

    assert parse_ark(identifier) == ("12345", "2000000000c")


def test_reserve_ark_uses_counter_sequence(client, mock_corelib):
    """Reserved ARKs should use deterministic sequence values per namespace."""
    mock_corelib.is_authorized_for_naan.return_value = True
    first = client.post(
        "/api/v1/arks",
        json={"authority_id": "test-uuid", "naan": "12345"},
    )
    second = client.post(
        "/api/v1/arks",
        json={"authority_id": "test-uuid", "naan": "12345"},
    )

    assert first.status_code == 201
    assert second.status_code == 201

    first_name = first.json()["ark"].split("/", 1)[1]
    second_name = second.json()["ark"].split("/", 1)[1]

    expected_first = _expected_name("12345", 0)
    expected_second = _expected_name("12345", 1)

    assert first_name == expected_first
    assert second_name == expected_second


def test_reserve_ark_normalizes_authority_and_naan(client, test_db, mock_corelib):
    """Whitespace in identity fields should not leak into auth checks or persisted rows."""
    mock_corelib.is_authorized_for_naan.return_value = True

    response = client.post(
        "/api/v1/arks",
        json={"authority_id": " test-uuid\t", "naan": " 24680 "},
    )

    assert response.status_code == 201
    mock_corelib.is_authorized_for_naan.assert_called_once_with("test-uuid", "24680")

    ark = response.json()["ark"]
    from app.repositories.ark_repository import parse_ark

    naan, name = parse_ark(ark)
    db_ark = test_db.query(ARKRecord).filter_by(naan=naan, name=name).first()
    assert db_ark.authority_id == "test-uuid"
    assert db_ark.naan == "24680"


def test_reserve_ark_skips_collided_counter_value(client, test_db, mock_corelib):
    """If a generated name already exists, reservation should advance to next counter."""
    mock_corelib.is_authorized_for_naan.return_value = True
    first_name = _expected_name("12345", 0)

    from app.repositories import ARKRepository

    ARKRepository(test_db).create_reserved(
        naan="12345",
        name=first_name,
        authority_id="someone-else",
    )
    test_db.commit()

    response = client.post(
        "/api/v1/arks",
        json={"authority_id": "test-uuid", "naan": "12345"},
    )

    assert response.status_code == 201
    name = response.json()["ark"].split("/", 1)[1]
    expected = _expected_name("12345", 1)
    assert name == expected


def test_reserve_ark_unauthorized_naan(client, mock_corelib):
    """Test that unauthorized NAAN is rejected."""
    # Simulate authorization failure
    mock_corelib.is_authorized_for_naan.return_value = False
    
    response = client.post(
        "/api/v1/arks",
        json={
            "authority_id": "test-uuid",
            "naan": "99999",
        },
    )
    
    assert response.status_code == 403
    assert "not authorized" in response.json()["detail"].lower()
    assert response.headers["X-DARK-Error-Code"] == "AUTHORIZATION_FAILED"
    assert response.headers["X-DARK-Retryable"] == "false"


def test_reserve_ark_authorization_check_unavailable_is_retriable(client, mock_corelib):
    """Authorization read failures should not be reported as permission denial."""
    mock_corelib.is_authorized_for_naan.side_effect = Exception("RPC timeout")

    response = client.post(
        "/api/v1/arks",
        json={
            "authority_id": "test-uuid",
            "naan": "55555",
        },
    )

    assert response.status_code == 503
    assert "authorization check unavailable" in response.json()["detail"].lower()
    assert "not authorized" not in response.json()["detail"].lower()
    assert response.headers["X-DARK-Error-Code"] == "AUTHORIZATION_CHECK_UNAVAILABLE"
    assert response.headers["X-DARK-Retryable"] == "true"


def test_batch_reserve_authorization_check_unavailable_is_retriable(client, mock_corelib):
    """Batch authorization read failures should return a retriable error."""
    mock_corelib.is_authorized_for_naan.side_effect = Exception("RPC timeout")

    response = client.post(
        "/api/v1/arks/batch",
        json={
            "authority_id": "test-uuid",
            "naan": "77777",
            "items": [{"client_item_id": "item-1"}],
        },
    )

    assert response.status_code == 503
    assert "authorization check unavailable" in response.json()["detail"].lower()
    assert "not authorized" not in response.json()["detail"].lower()
    assert response.headers["X-DARK-Error-Code"] == "AUTHORIZATION_CHECK_UNAVAILABLE"
    assert response.headers["X-DARK-Retryable"] == "true"


def test_reserve_rejects_mismatched_authority_header(client):
    """Mutating requests must authenticate as the same authority they declare."""
    response = client.post(
        "/api/v1/arks",
        headers={"X-DARK-Authority-Id": "other-uuid"},
        json={
            "authority_id": "test-uuid",
            "naan": "12345",
        },
    )

    assert response.status_code == 403
    assert "does not match" in response.json()["detail"].lower()
    assert response.headers["X-DARK-Error-Code"] == "AUTHORITY_MISMATCH"
    assert response.headers["X-DARK-Retryable"] == "false"


def test_reserve_requires_authority_header_when_mtls_disabled(client):
    """Local/dev mode must not allow anonymous mutating requests."""
    response = client.post(
        "/api/v1/arks",
        headers={"X-DARK-Authority-Id": " "},
        json={
            "authority_id": "test-uuid",
            "naan": "12345",
        },
    )

    assert response.status_code == 401
    assert "authority header required" in response.json()["detail"].lower()
    assert response.headers["X-DARK-Error-Code"] == "AUTHORITY_IDENTITY_REQUIRED"
    assert response.headers["X-DARK-Retryable"] == "false"


def test_update_ark_to_draft(client, test_db, mock_corelib):
    """Test updating ARK from RESERVED to DRAFT."""
    mock_corelib.is_authorized_for_naan.return_value = True
    
    # 1. Reserve an ARK
    reserve_response = client.post(
        "/api/v1/arks",
        json={
            "authority_id": "test-uuid",
            "naan": "12345",
        },
    )
    assert reserve_response.status_code == 201
    ark = reserve_response.json()["ark"]
    
    # 2. Update to DRAFT with two-level metadata payload
    update_response = client.put(
        f"/api/v1/arks/{ark}",
        json=_build_update_payload(target="https://example.org/resource"),
    )
    
    assert update_response.status_code == 200
    data = update_response.json()
    assert data["state"] == ARKState.DRAFT
    assert data["target"] == "https://example.org/resource"
    assert data.get("metadata_cid") is None
    assert data.get("metadata_schema") == "dublin_core"
    
    # 3. Verify in database (ARK + two-level metadata)
    from app.repositories.ark_repository import parse_ark
    naan, name = parse_ark(ark)
    db_ark = test_db.query(ARKRecord).filter_by(naan=naan, name=name).first()
    assert db_ark.state == ARKState.DRAFT
    assert db_ark.target == "https://example.org/resource"

    db_meta = test_db.query(ARKMetadata).filter_by(ark_record_id=db_ark.id).first()
    assert db_meta is not None
    assert db_meta.original_schema == "dublin_core"
    assert db_meta.level1_json["title"] == "Test Resource"
    assert db_meta.level1_json["original_metadata"]["media_type"] == "application/xml"
    assert db_meta.level1_json["original_metadata"]["cid"] is None
    assert db_meta.level1_cid is None
    assert db_meta.original_cid is None


@pytest.mark.parametrize(("initial_state", "staged_state"), [
    (ARKState.RESERVED, ARKState.DRAFT),
    (ARKState.PUBLISHED, ARKState.UPDATE),
])
def test_invalid_deposit_can_be_corrected_before_staging(client, test_db, initial_state, staged_state):
    from app.repositories import ARKRepository

    repo = ARKRepository(test_db)
    item = {"naan": "12345", "name": _expected_name("12345", 43), "authority_id": "test-uuid"}
    if initial_state == ARKState.RESERVED:
        record = repo.create_reserved(**item)
    else:
        record = repo.create_published_import(**item, target="https://example.org/previous")
        test_db.add(ARKMetadata(
            ark_record_id=record.id, level1_json={"title": "Previous"},
            original_content="<previous/>", original_schema="dc", original_media_type="application/xml",
        ))
    test_db.commit()
    initial_processing = (record.processing_stage, record.processing_status)
    path = f"/api/v1/arks/{record.ark}"
    content = " \r\n<record>Título</record>\r\n"
    payload = _build_update_payload(
        original_metadata=content, metadata_schema="local:xoai",
        metadata_media_type=" Application/XML ; charset=UTF-8",
    )
    payload["minimal_metadata"] = {"title": "Título"}

    invalid_values = (
        ("minimal_metadata", {}), ("minimal_metadata", {"title": " \t\n"}),
        ("target", " \t"), ("original_metadata", ""), ("original_metadata", "\r\n"),
        ("metadata_schema", "  "), ("metadata_media_type", "; charset=UTF-8"),
        ("metadata_media_type", " "), ("metadata_media_type", "text/" + "x" * 251),
    )
    for field, value in invalid_values:
        response = client.put(path, json={**payload, field: value})
        assert response.status_code == 422, (field, response.text)
        test_db.refresh(record)
        assert record.state == initial_state
        assert (record.processing_stage, record.processing_status) == initial_processing
        previous = repo.get_metadata_by_ark_id(record.id)
        if initial_state == ARKState.PUBLISHED:
            assert previous.level1_json == {"title": "Previous"}
            assert previous.original_content == "<previous/>"
            assert record.target == "https://example.org/previous"
        else:
            assert previous is None

    response = client.put(path, json=payload)
    assert response.status_code == 200, response.text
    assert response.json()["state"] == staged_state
    metadata = repo.get_metadata_by_ark_id(record.id)
    assert metadata.original_content == content
    assert metadata.original_media_type == "application/xml"
    assert metadata.level1_json["original_metadata"] == {
        "schema": "local:xoai", "media_type": "application/xml", "cid": None,
    }


def test_update_ark_in_draft_is_rejected_without_overwrite(client, test_db, mock_corelib):
    """Updating an ARK already in DRAFT should not overwrite pending payload."""
    mock_corelib.is_authorized_for_naan.return_value = True
    
    # Create a DRAFT ARK directly in DB
    from app.repositories import ARKRepository
    ark_repo = ARKRepository(test_db)
    name = _expected_name("12345", 42)
    db_ark = ark_repo.create_reserved(
        naan="12345",
        name=name,
        authority_id="test-uuid",
    )
    test_db.flush()
    # Manually change to DRAFT with existing two-level metadata
    db_ark.state = ARKState.DRAFT
    db_ark.target = "https://example.org"
    old_meta = ark_repo.create_or_update_metadata(
        ark_record_id=db_ark.id,
        level1_json={
            "title": "Old title",
            "authors": ["Old Author"],
            "year": 2021,
            "original_metadata": {
                "schema": "dublin_core",
                "media_type": "application/xml",
                "cid": None,
            },
        },
        original_content="<old>raw</old>",
        original_schema="dublin_core",
    )
    old_meta.level1_cid = "old-l1-cid"
    old_meta.original_cid = "old-l2-cid"
    test_db.commit()
    
    response = client.put(
        f"/api/v1/arks/ark:12345/{name}",
        json=_build_update_payload(
            target="https://new-url.org",
            title="New title",
            year=2026,
            original_metadata="<new>raw</new>",
        ),
    )

    assert response.status_code == 409
    assert response.json()["detail"] == "ARK already has pending creation"

    test_db.refresh(db_ark)
    assert db_ark.state == ARKState.DRAFT
    assert db_ark.target == "https://example.org"
    db_meta = test_db.query(ARKMetadata).filter_by(ark_record_id=db_ark.id).first()
    assert db_meta.level1_json["title"] == "Old title"
    assert db_meta.original_content == "<old>raw</old>"
    assert db_meta.level1_cid == "old-l1-cid"
    assert db_meta.original_cid == "old-l2-cid"


def test_update_ark_published_transitions_to_update(client, test_db, mock_corelib):
    """Updating a local PUBLISHED ARK should transition it to UPDATE."""
    from app.repositories import ARKRepository

    repo = ARKRepository(test_db)
    name = _expected_name("12345", 43)
    db_ark = repo.create_published_import(
        naan="12345",
        name=name,
        authority_id="test-uuid",
        target="https://published.example/original",
    )
    test_db.commit()

    response = client.put(
        f"/api/v1/arks/ark:12345/{name}",
        json=_build_update_payload(
            target="https://published.example/new",
            title="Updated Title",
            year=2025,
            original_metadata="<updated>raw</updated>",
        ),
    )

    assert response.status_code == 200
    data = response.json()
    assert data["state"] == ARKState.UPDATE
    assert data["target"] == "https://published.example/new"
    assert data.get("metadata_cid") is None
    assert data["metadata_schema"] == "dublin_core"
    assert data.get("level1_cid") is None
    assert data.get("level2_cid") is None

    test_db.refresh(db_ark)
    assert db_ark.state == ARKState.UPDATE
    db_meta = test_db.query(ARKMetadata).filter_by(ark_record_id=db_ark.id).first()
    assert db_meta is not None
    assert db_meta.level1_json["title"] == "Updated Title"
    assert db_meta.level1_cid is None
    assert db_meta.original_cid is None


def test_update_ark_in_update_is_rejected_without_overwrite(client, test_db, mock_corelib):
    """Updating an ARK already in UPDATE should not overwrite pending payload."""
    from app.repositories import ARKRepository

    repo = ARKRepository(test_db)
    name = _expected_name("12345", 44)
    db_ark = repo.create_published_import(
        naan="12345",
        name=name,
        authority_id="test-uuid",
        target="https://published.example/original",
    )
    test_db.flush()
    db_ark.state = ARKState.UPDATE
    db_ark.target = "https://published.example/pending"
    db_meta = repo.create_or_update_metadata(
        ark_record_id=db_ark.id,
        level1_json={
            "title": "Pending title",
            "authors": ["Pending Author"],
            "year": 2024,
            "original_metadata": {
                "schema": "dublin_core",
                "media_type": "application/xml",
                "cid": None,
            },
        },
        original_content="<pending>raw</pending>",
        original_schema="dublin_core",
        original_media_type="application/xml",
    )
    test_db.commit()

    response = client.put(
        f"/api/v1/arks/ark:12345/{name}",
        json=_build_update_payload(
            target="https://published.example/newer",
            title="Newer Title",
            year=2025,
            original_metadata="<newer>raw</newer>",
        ),
    )

    assert response.status_code == 409
    assert response.json()["detail"] == "ARK already has pending update"

    test_db.refresh(db_ark)
    test_db.refresh(db_meta)
    assert db_ark.state == ARKState.UPDATE
    assert db_ark.target == "https://published.example/pending"
    assert db_meta.level1_json["title"] == "Pending title"
    assert db_meta.original_content == "<pending>raw</pending>"


def test_update_ark_imports_blockchain_record_when_missing(client, test_db, mock_corelib):
    """If ARK is missing in DB but exists on-chain, API imports and queues UPDATE."""
    imported_name = _expected_name("12345", 700)
    mock_corelib.ark_exists.return_value = True
    mock_corelib.get_ark.return_value = SimpleNamespace(
        naan="12345",
        name=imported_name,
        url="https://chain.example/original",
        cid="cid-chain",
        owner="0xabc",
    )
    mock_corelib.get_authority_by_uuid.return_value = SimpleNamespace(
        uuid="test-uuid",
        wallet_address="0xabc",
        naans=["12345"],
        active=True,
    )

    response = client.put(
        f"/api/v1/arks/ark:12345/{imported_name}",
        json=_build_update_payload(
            target="https://chain.example/new",
            title="Imported then updated",
            year=2022,
            original_metadata="<imported>raw</imported>",
        ),
    )

    assert response.status_code == 200
    data = response.json()
    assert data["ark"] == f"ark:12345/{imported_name}"
    assert data["state"] == ARKState.UPDATE
    assert data["target"] == "https://chain.example/new"
    assert data["metadata_cid"] == "cid-chain"
    assert data["metadata_schema"] == "dublin_core"

    db_ark = test_db.query(ARKRecord).filter_by(naan="12345", name=imported_name).first()
    assert db_ark is not None
    assert db_ark.state == ARKState.UPDATE
    assert db_ark.authority_id == "test-uuid"
    db_meta = test_db.query(ARKMetadata).filter_by(ark_record_id=db_ark.id).first()
    assert db_meta is not None
    assert db_meta.level1_json["title"] == "Imported then updated"


def test_update_import_rejects_non_owner(client, mock_corelib):
    """Import-on-update must verify the requested authority owns the on-chain ARK."""
    imported_name = _expected_name("12345", 701)
    mock_corelib.ark_exists.return_value = True
    mock_corelib.get_ark.return_value = SimpleNamespace(
        naan="12345",
        name=imported_name,
        url="https://chain.example/original",
        cid="cid-chain",
        owner="0xabc",
    )
    mock_corelib.get_authority_by_uuid.return_value = SimpleNamespace(
        uuid="test-uuid",
        wallet_address="0xdef",
        naans=["12345"],
        active=True,
    )

    response = client.put(
        f"/api/v1/arks/ark:12345/{imported_name}",
        json=_build_update_payload(
            target="https://chain.example/new",
            title="Unauthorized import",
            year=2022,
            original_metadata="<imported>raw</imported>",
        ),
    )

    assert response.status_code == 403
    assert "does not own on-chain ark" in response.json()["detail"].lower()


def test_update_to_published_requires_draft_state(test_db):
    """Repository CAS should reject publish transition when state is not DRAFT."""
    from app.repositories import ARKRepository

    repo = ARKRepository(test_db)
    name = _expected_name("12345", 52)
    repo.create_reserved(
        naan="12345",
        name=name,
        authority_id="test-uuid",
    )
    test_db.commit()

    with pytest.raises(ValueError, match=r"one of \[D, U\]"):
        repo.update_to_published(f"ark:12345/{name}")


def test_update_draft_content_rejects_pending_overwrite(test_db):
    """Repository guard should reject legacy DRAFT in-place updates."""
    from app.repositories import ARKRepository

    repo = ARKRepository(test_db)
    name = _expected_name("12345", 54)
    db_ark = repo.create_reserved(
        naan="12345",
        name=name,
        authority_id="test-uuid",
    )
    test_db.flush()
    db_ark.state = ARKState.DRAFT
    db_ark.target = "https://example.org/original"
    test_db.commit()

    with pytest.raises(ValueError, match="pending creation"):
        repo.update_draft_content(f"ark:12345/{name}", target="https://example.org/new")

    test_db.refresh(db_ark)
    assert db_ark.state == ARKState.DRAFT
    assert db_ark.target == "https://example.org/original"


def test_update_to_update_requires_published_state(test_db):
    """Repository CAS should reject UPDATE -> UPDATE overwrites."""
    from app.repositories import ARKRepository

    repo = ARKRepository(test_db)
    name = _expected_name("12345", 55)
    db_ark = repo.create_published_import(
        naan="12345",
        name=name,
        authority_id="test-uuid",
        target="https://example.org/pending",
    )
    test_db.flush()
    db_ark.state = ARKState.UPDATE
    test_db.commit()

    with pytest.raises(ValueError, match="PUBLISHED state"):
        repo.update_to_update(f"ark:12345/{name}", target="https://example.org/new")

    test_db.refresh(db_ark)
    assert db_ark.state == ARKState.UPDATE
    assert db_ark.target == "https://example.org/pending"


def test_tombstone_transition_is_idempotent(test_db):
    """Tombstone transition should be safe to call multiple times."""
    from app.repositories import ARKRepository

    repo = ARKRepository(test_db)
    name = _expected_name("12345", 56)
    repo.create_reserved(
        naan="12345",
        name=name,
        authority_id="test-uuid",
    )
    test_db.commit()

    first = repo.update_to_tombstone(f"ark:12345/{name}")
    test_db.commit()
    second = repo.update_to_tombstone(f"ark:12345/{name}")
    test_db.commit()

    assert first.state == ARKState.TOMBSTONE
    assert second.state == ARKState.TOMBSTONE


def test_batch_partial_failure(client, test_db, mock_corelib):
    """Test batch reservation with some failures."""
    mock_corelib.is_authorized_for_naan.return_value = True
    
    # Create a conflict by pre-creating an ARK
    from app.repositories import ARKRepository
    ark_repo = ARKRepository(test_db)
    existing_ark = ark_repo.create_reserved(
        naan="12345",
        name="conflict",
        authority_id="test-uuid",
    )
    test_db.commit()
    
    response = client.post(
        "/api/v1/arks/batch",
        json={
            "authority_id": "test-uuid",
            "naan": "12345",
            "items": [
                {"client_item_id": "item-1"},
                {"client_item_id": "item-2"},
                {"client_item_id": "item-3"},
            ],
        },
    )
    
    assert response.status_code == 200
    data = response.json()
    
    # Should have some successes
    assert len(data["results"]) > 0
    
    # Check that each result has valid data
    for result in data["results"]:
        assert result["state"] == ARKState.RESERVED
        assert result["ark"].startswith("ark:12345/")


def test_batch_partial_failure_preserves_previous_successes(client, test_db, mock_corelib):
    """A failed batch item must not rollback previously successful items."""
    mock_corelib.is_authorized_for_naan.return_value = True

    with patch(
        "app.api.arks.mint_ark_id",
        side_effect=[
            "ark:12345/fixed-a",  # success
            "ark:12345/fixed-a",  # duplicate -> fail
            "ark:12345/fixed-b",  # success
        ],
    ):
        response = client.post(
            "/api/v1/arks/batch",
            json={
                "authority_id": "test-uuid",
                "naan": "12345",
                "items": [
                    {"client_item_id": "item-1"},
                    {"client_item_id": "item-2"},
                    {"client_item_id": "item-3"},
                ],
            },
        )

    assert response.status_code == 200
    data = response.json()

    assert len(data["results"]) == 2
    assert len(data["errors"]) == 1

    returned_arks = {result["ark"] for result in data["results"]}
    assert returned_arks == {"ark:12345/fixed-a", "ark:12345/fixed-b"}

    persisted_arks = {row.ark for row in test_db.query(ARKRecord).all()}
    assert persisted_arks == returned_arks


def test_get_ark_from_db(client, test_db, mock_corelib):
    """Test getting ARK that only exists in DB (RESERVED/DRAFT)."""
    mock_corelib.is_authorized_for_naan.return_value = True
    
    # Create ARK in DB with level1 alternate identifiers
    from app.repositories import ARKRepository
    ark_repo = ARKRepository(test_db)
    name = _expected_name("12345", 77)
    db_ark = ark_repo.create_reserved(
        naan="12345",
        name=name,
        authority_id="test-uuid",
    )
    test_db.flush()
    db_ark.state = ARKState.DRAFT
    ark_repo.create_or_update_metadata(
        ark_record_id=db_ark.id,
        level1_json={
            "title": "Resource with DOI",
            "authors": ["Test Author"],
            "year": 2024,
            "alternate_identifiers": [{"schema": "doi", "value": "10.1234/test"}],
            "original_metadata": {
                "schema": "dublin_core",
                "media_type": "application/xml",
                "cid": None,
            },
        },
        original_content="<raw>metadata</raw>",
        original_schema="dublin_core",
    )
    test_db.commit()
    
    # Get ARK
    response = client.get(f"/api/v1/arks/ark:12345/{name}")
    
    assert response.status_code == 200
    data = response.json()
    assert data["ark"] == f"ark:12345/{name}"
    assert data["state"] == ARKState.DRAFT
    assert "metadata_format" not in data
    assert data["minimal_metadata"]["alternate_identifiers"][0]["schema"] == "doi"


def test_get_ark_after_metadata_payload_purge(client, test_db, mock_corelib):
    """GET should load minimal metadata from storage when local payloads are purged."""
    mock_corelib.is_authorized_for_naan.return_value = True
    dependencies_module._metadata_storage.get_document.return_value = StoredDocument(
        content=json.dumps(
            {
                "title": "Purged Resource",
                "authors": ["Test Author"],
                "year": 2024,
                "original_metadata": {
                    "schema": "dublin_core",
                    "media_type": "application/xml",
                    "cid": "cid-level-2",
                },
            }
        ).encode("utf-8"),
        content_type="application/json",
    )

    from app.repositories import ARKRepository

    ark_repo = ARKRepository(test_db)
    name = _expected_name("12345", 78)
    db_ark = ark_repo.create_reserved(
        naan="12345",
        name=name,
        authority_id="test-uuid",
    )
    test_db.flush()
    db_ark.state = ARKState.DRAFT
    ark_repo.create_or_update_metadata(
        ark_record_id=db_ark.id,
        level1_json={
            "title": "Purged Resource",
            "authors": ["Test Author"],
            "year": 2024,
            "original_metadata": {
                "schema": "dublin_core",
                "media_type": "application/xml",
                "cid": None,
            },
        },
        original_content="<raw>metadata</raw>",
        original_schema="dublin_core",
        original_media_type="application/xml",
    )
    test_db.flush()
    ark_repo.update_metadata_cids(
        db_ark.id,
        level1_cid="cid-level-1",
        level2_cid="cid-level-2",
        purge_local=True,
        reset_processing=True,
    )
    test_db.commit()

    response = client.get(f"/api/v1/arks/ark:12345/{name}")

    assert response.status_code == 200
    data = response.json()
    assert data["metadata_cid"] == "cid-level-1"
    assert data["level1_cid"] == "cid-level-1"
    assert data["level2_cid"] == "cid-level-2"
    assert data["metadata_schema"] == "dublin_core"
    assert data["minimal_metadata"]["title"] == "Purged Resource"
    dependencies_module._metadata_storage.get_document.assert_called_once_with("cid-level-1")


def test_get_ark_after_metadata_payload_purge_storage_failure_is_best_effort(
    client,
    test_db,
    mock_corelib,
):
    """GET should still return CIDs/schema if storage lookup fails."""
    mock_corelib.is_authorized_for_naan.return_value = True
    dependencies_module._metadata_storage.get_document.side_effect = RuntimeError("store unavailable")

    from app.repositories import ARKRepository

    ark_repo = ARKRepository(test_db)
    name = _expected_name("12345", 79)
    db_ark = ark_repo.create_reserved(
        naan="12345",
        name=name,
        authority_id="test-uuid",
    )
    test_db.flush()
    db_ark.state = ARKState.DRAFT
    ark_repo.create_or_update_metadata(
        ark_record_id=db_ark.id,
        level1_json={
            "title": "Purged Resource",
            "authors": ["Test Author"],
            "year": 2024,
            "original_metadata": {
                "schema": "dublin_core",
                "media_type": "application/xml",
                "cid": None,
            },
        },
        original_content="<raw>metadata</raw>",
        original_schema="dublin_core",
        original_media_type="application/xml",
    )
    test_db.flush()
    ark_repo.update_metadata_cids(
        db_ark.id,
        level1_cid="cid-level-1",
        level2_cid="cid-level-2",
        purge_local=True,
        reset_processing=True,
    )
    test_db.commit()

    response = client.get(f"/api/v1/arks/ark:12345/{name}")

    assert response.status_code == 200
    data = response.json()
    assert data["metadata_cid"] == "cid-level-1"
    assert data["level1_cid"] == "cid-level-1"
    assert data["level2_cid"] == "cid-level-2"
    assert data["metadata_schema"] == "dublin_core"
    assert "minimal_metadata" not in data


def test_tombstone_ark(client, test_db, mock_corelib):
    """Test tombstoning an unpublished ARK."""
    from dark_core_lib.exceptions import ARKNotFoundError
    mock_corelib.get_ark.side_effect = ARKNotFoundError("not published")
    mock_corelib.is_authorized_for_naan.return_value = True
    
    # Create ARK
    from app.repositories import ARKRepository
    ark_repo = ARKRepository(test_db)
    name = _expected_name("12345", 88)
    db_ark = ark_repo.create_reserved(
        naan="12345",
        name=name,
        authority_id="test-uuid",
    )
    test_db.commit()
    
    # Delete/Tombstone
    response = client.delete(f"/api/v1/arks/ark:12345/{name}")
    
    assert response.status_code == 200
    
    # Verify in DB
    test_db.refresh(db_ark)
    assert db_ark.state == ARKState.TOMBSTONE
    assert db_ark.tombstoned_at is not None


def test_tombstone_rejects_non_owner(client, test_db):
    """DELETE must enforce ARK ownership."""
    from app.repositories import ARKRepository

    ark_repo = ARKRepository(test_db)
    name = _expected_name("12345", 89)
    ark_repo.create_reserved(
        naan="12345",
        name=name,
        authority_id="test-uuid",
    )
    test_db.commit()

    response = client.delete(
        f"/api/v1/arks/ark:12345/{name}",
        headers={"X-DARK-Authority-Id": "other-uuid"},
    )

    assert response.status_code == 403
    assert response.json()["detail"] == "CHAIN_OWNER_CHANGED"


def test_get_ark_rejects_invalid_checkdigit_when_enabled(client):
    """GET should reject ARKs with invalid checkdigit when strict mode is enabled."""
    settings = get_settings()
    if not settings.minter_noid_checkdigit:
        pytest.skip("checkdigit validation disabled")

    stem = f"{settings.minter_shoulder}{encode_counter(0, settings.minter_noid_length)}"
    valid = compute_checkdigit(f"12345/{stem}")
    invalid = next(ch for ch in ALPHABET if ch != valid)
    response = client.get(f"/api/v1/arks/ark:12345/{stem}{invalid}")

    assert response.status_code == 400
    assert "checkdigit" in response.json()["detail"].lower()


def test_health_check_with_db(client):
    """Test health check includes database status."""
    response = client.get("/health")
    
    assert response.status_code == 200
    data = response.json()
    assert "database" in data
    assert data["database"] == "healthy"
    assert "status" in data
