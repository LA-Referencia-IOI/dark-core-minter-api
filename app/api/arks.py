"""
ARK Native REST Endpoints.

Implements the ARK lifecycle: reserved -> draft -> published -> tombstone.
"""

import json
import logging
from typing import Literal, Optional
from fastapi import APIRouter, Depends, HTTPException, Path, Query
from pydantic import ValidationError
from sqlalchemy.orm import Session
from sqlalchemy.exc import IntegrityError

from dark_core_lib import DARKCoreClient
from dark_core_lib.exceptions import ARKNotFoundError
from dark_core_lib.metadata import Level1Metadata, MetadataStorage

from app.dependencies import get_corelib_client, get_db, get_metadata_storage
from app.database.ark_locks import acquire_ark_lock
from app.middleware.auth import (
    enforce_authority_match,
    require_authority_identity,
)
from app.utils.noid import mint_ark_id, validate_name_checkdigit
from app.utils.auth_cache import AuthorizationCheckUnavailable, check_authorization_cached
from app.utils.error_headers import (
    AUTHORIZATION_CHECK_UNAVAILABLE,
    AUTHORIZATION_FAILED,
    dark_http_exception,
)
from app.models.states import ARKState
from app.repositories import ARKRepository, NoidCounterRepository
from app.models.requests import (
    ReserveARKRequest,
    ReserveBatchRequest,
    ARKStatusBatchRequest,
    UpdateARKMetadataRequest,
)
from app.models.responses import (
    ARKResponse,
    ARKBatchResponse,
    ARKStatusBatchError,
    ARKStatusBatchResponse,
    ARKStatusBatchResult,
)
from app.middleware.authority_lifecycle import require_mutation_identity, require_current_owner
from app.config import get_settings

logger = logging.getLogger(__name__)

router = APIRouter()


async def get_locked_ark_db(ark: str):
    """Serialize mutations with workers without waiting for external I/O."""
    from app.repositories.ark_repository import parse_ark
    try:
        parse_ark(ark)
    except ValueError:
        raise HTTPException(status_code=400, detail="Invalid ARK format")
    with acquire_ark_lock(ark) as db:
        if db is None:
            raise HTTPException(status_code=409, detail="ARK is being processed; retry later")
        yield db


def _normalize_wallet(value: Optional[str]) -> Optional[str]:
    """Normalize wallet addresses for case-insensitive comparison."""
    if not isinstance(value, str):
        return None
    cleaned = value.strip()
    return cleaned.lower() if cleaned else None


def _is_unique_violation(exc: IntegrityError) -> bool:
    """Return True when integrity error is caused by uniqueness constraints."""
    detail = str(getattr(exc, "orig", exc))
    lowered = detail.lower()
    return "unique" in lowered or "duplicate" in lowered


def _ark_batch_response_item(db_ark) -> ARKResponse:
    """Build the compact batch response item for a persisted ARK."""
    return ARKResponse(
        ark=db_ark.ark,
        state=db_ark.state,
        target=db_ark.target,
        client_item_id=db_ark.client_item_id,
    )


def _validate_ark_checkdigit_if_enabled(naan: str, name: str) -> None:
    """Validate ARK name checkdigit when MINTER_NOID_CHECKDIGIT is enabled."""
    settings = get_settings()
    if not settings.minter_noid_checkdigit:
        return
    try:
        validate_name_checkdigit(naan, name)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=f"Invalid ARK checkdigit: {exc}") from exc


def _extract_minimal_metadata(level1_json: Optional[dict]) -> Optional[dict]:
    """Return validated minimal (Level-1) metadata payload when available."""
    if not isinstance(level1_json, dict):
        return None
    return level1_json


def _load_minimal_metadata_from_storage(
    level1_cid: Optional[str],
    storage: MetadataStorage,
) -> Optional[dict]:
    """Best-effort load of Level-1 metadata from persisted storage."""
    if not level1_cid:
        return None

    try:
        document = storage.get_document(level1_cid)
        raw_content = document.content
        if isinstance(raw_content, bytes):
            raw_content = raw_content.decode("utf-8")
        return _extract_minimal_metadata(json.loads(raw_content))
    except Exception as exc:
        logger.warning(f"Could not load Level 1 metadata from storage for CID {level1_cid}: {exc}")
        return None


def _resolve_minimal_metadata(
    db_metadata,
    storage: MetadataStorage,
    fallback_level1_cid: Optional[str] = None,
) -> Optional[dict]:
    """Return Level-1 metadata from DB first, then storage by CID."""
    minimal_metadata = _extract_minimal_metadata(
        db_metadata.level1_json if db_metadata else None
    )
    if minimal_metadata is not None:
        return minimal_metadata

    level1_cid = db_metadata.level1_cid if db_metadata else fallback_level1_cid
    return _load_minimal_metadata_from_storage(level1_cid or fallback_level1_cid, storage)


def _ensure_authorized_for_naan(
    corelib_client: DARKCoreClient,
    authority_id: str,
    naan: str,
) -> None:
    """Validate authority/NAAN authorization without masking read failures."""
    try:
        is_authorized = check_authorization_cached(corelib_client, authority_id, naan)
    except AuthorizationCheckUnavailable as exc:
        raise dark_http_exception(
            status_code=503,
            detail=str(exc),
            error_code=AUTHORIZATION_CHECK_UNAVAILABLE,
            retryable=True,
        ) from exc

    if not is_authorized:
        raise dark_http_exception(
            status_code=403,
            detail=f"Authority {authority_id} not authorized for NAAN {naan}",
            error_code=AUTHORIZATION_FAILED,
            retryable=False,
        )


@router.post(
    "",
    response_model=ARKResponse,
    response_model_exclude_none=True,
    status_code=201,
    summary="Reserve ARK",
    description="Reserve a new ARK identifier. Initial state is 'reserved'.",
)
async def reserve_ark(
    request: ReserveARKRequest,
    identity: dict = Depends(require_mutation_identity),
    corelib_client: DARKCoreClient = Depends(get_corelib_client),
    db: Session = Depends(get_db),
) -> ARKResponse:
    """
    Reserve a single ARK.
    
    Generates a unique ID and persists in database.
    """
    authority_id = enforce_authority_match(identity, request.authority_id)
    naan = request.naan.strip()

    # 1. Validate authorization (with cache)
    _ensure_authorized_for_naan(corelib_client, authority_id, naan)
    
    # 2. Allocate deterministic counter and persist reservation
    settings = get_settings()
    ark_repo = ARKRepository(db)
    counter_repo = NoidCounterRepository(db)
    namespace_key = counter_repo.build_namespace_key(naan, settings.minter_shoulder)

    max_retries = 8
    full_ark = ""
    for attempt in range(max_retries):
        try:
            # Allocate next sequence number for this namespace.
            counter_value = counter_repo.allocate_next(namespace_key)

            # Build deterministic ARK from allocated counter.
            full_ark = mint_ark_id(
                naan=naan,
                counter=counter_value,
                shoulder=settings.minter_shoulder,
                min_length=settings.minter_noid_length,
                checkdigit=settings.minter_noid_checkdigit,
            )

            # Extract name from ARK (format: ark:{naan}/{name})
            name = full_ark.split("/", 1)[1] if "/" in full_ark else ""

            # Savepoint isolates ARK insert errors without rolling back allocated counter.
            with db.begin_nested():
                db_ark = ark_repo.create_reserved(
                    naan=naan,
                    name=name,
                    authority_id=authority_id,
                    client_item_id=None,
                )
                db.flush()

            db.commit()
            db.refresh(db_ark)

            logger.info(f"Reserved ARK: {db_ark.ark} for {authority_id}")

            return ARKResponse(
                ark=db_ark.ark,
                state=db_ark.state,
                target=db_ark.target,
            )

        except IntegrityError as e:
            # Uniqueness collisions are retried with a new counter value.
            if _is_unique_violation(e):
                logger.warning(
                    f"ARK insert unique collision for {full_ark} "
                    f"(attempt {attempt + 1}/{max_retries})"
                )
                if attempt < max_retries - 1:
                    # Persist consumed counter allocation so retries advance.
                    db.commit()
                    continue

                db.commit()
                raise HTTPException(
                    status_code=409,
                    detail="Generated ARK already exists after retries. Please retry.",
                )

            db.rollback()
            logger.error(f"Database integrity error: {e}")
            raise HTTPException(status_code=500, detail=f"Database integrity error: {str(e.orig)}")
        except Exception as e:
            db.rollback()
            logger.error(f"Error creating ARK: {e}")
            raise HTTPException(status_code=500, detail=str(e))


@router.post(
    "/batch",
    response_model=ARKBatchResponse,
    response_model_exclude_none=True,
    summary="Batch Reserve ARKs",
    description="Reserve multiple ARKs in a single request.",
)
async def batch_reserve_ark(
    request: ReserveBatchRequest,
    identity: dict = Depends(require_mutation_identity),
    corelib_client: DARKCoreClient = Depends(get_corelib_client),
    db: Session = Depends(get_db),
) -> ARKBatchResponse:
    """
    Reserve multiple ARKs with individual error handling.
    """
    authority_id = enforce_authority_match(identity, request.authority_id)
    naan = request.naan.strip()

    # Validate authorization once for the batch (with cache)
    _ensure_authorized_for_naan(corelib_client, authority_id, naan)
    
    settings = get_settings()
    ark_repo = ARKRepository(db)
    counter_repo = NoidCounterRepository(db)
    namespace_key = counter_repo.build_namespace_key(naan, settings.minter_shoulder)
    results = []
    errors = []
    active_by_client_item_id = ark_repo.get_active_by_client_item_ids(
        authority_id=authority_id,
        naan=naan,
        client_item_ids=[item.client_item_id for item in request.items],
    )

    max_retries_per_item = 8

    for idx, item in enumerate(request.items):
        existing_ark = (
            active_by_client_item_id.get(item.client_item_id)
            if item.client_item_id is not None
            else None
        )
        if existing_ark is not None:
            results.append(_ark_batch_response_item(existing_ark))
            continue

        item_saved = False
        last_error = None

        for attempt in range(max_retries_per_item):
            try:
                counter_value = counter_repo.allocate_next(namespace_key)
                full_ark = mint_ark_id(
                    naan=naan,
                    counter=counter_value,
                    shoulder=settings.minter_shoulder,
                    min_length=settings.minter_noid_length,
                    checkdigit=settings.minter_noid_checkdigit,
                )

                name = full_ark.split("/", 1)[1] if "/" in full_ark else ""

                with db.begin_nested():
                    db_ark = ark_repo.create_reserved(
                        naan=naan,
                        name=name,
                        authority_id=authority_id,
                        client_item_id=item.client_item_id,
                    )
                    db.flush()

                if item.client_item_id is not None:
                    active_by_client_item_id[item.client_item_id] = db_ark
                results.append(_ark_batch_response_item(db_ark))
                item_saved = True
                break
            except IntegrityError as e:
                last_error = e
                existing_ark = ark_repo.get_active_by_client_item_id(
                    authority_id=authority_id,
                    naan=naan,
                    client_item_id=item.client_item_id,
                )
                if existing_ark is not None:
                    if item.client_item_id is not None:
                        active_by_client_item_id[item.client_item_id] = existing_ark
                    results.append(_ark_batch_response_item(existing_ark))
                    item_saved = True
                    break

                if _is_unique_violation(e):
                    logger.warning(
                        f"Batch ARK unique collision for item {idx} "
                        f"(client_item_id={item.client_item_id}) "
                        f"attempt {attempt + 1}/{max_retries_per_item}"
                    )
                    continue
                break
            except Exception as e:
                last_error = e
                break

        if not item_saved:
            errors.append(
                {
                    "client_item_id": item.client_item_id,
                    "error": str(last_error) if last_error else "Unknown error",
                    "index": idx,
                }
            )

    try:
        db.commit()
        logger.info(f"Batch reserved {len(results)} ARKs for {authority_id} ({len(errors)} errors)")
    except Exception as e:
        db.rollback()
        logger.error(f"Error committing batch: {e}")
        raise HTTPException(status_code=500, detail=f"Error committing batch: {str(e)}")

    return ARKBatchResponse(
        results=results,
        errors=errors if errors else None,
    )


def _parse_status_ark(ark: str) -> tuple[str, str]:
    from app.repositories.ark_repository import parse_ark

    try:
        naan, name = parse_ark(ark)
        _validate_ark_checkdigit_if_enabled(naan, name)
    except ValueError as exc:
        raise HTTPException(
            status_code=400,
            detail="Invalid ARK format. Expected ark:NAAN/suffix",
        ) from exc
    return naan, name


def _get_ark_status(
    ark: str,
    corelib_client: DARKCoreClient,
    storage: MetadataStorage,
    db: Session,
) -> ARKResponse:
    """Resolve one ARK using the public GET endpoint's read semantics."""
    naan, name = _parse_status_ark(ark)
    ark = f"ark:{naan}/{name}"

    ark_repo = ARKRepository(db)
    db_ark = ark_repo.get_by_ark(ark)

    if db_ark:
        db_metadata = ark_repo.get_metadata_by_ark_id(db_ark.id)
        metadata_cid = db_metadata.level1_cid if db_metadata else None
        metadata_schema = db_metadata.original_schema if db_metadata else None
        minimal_metadata = _resolve_minimal_metadata(db_metadata, storage)

        if db_ark.state in [ARKState.RESERVED, ARKState.DRAFT, ARKState.UPDATE]:
            return ARKResponse(
                ark=db_ark.ark, state=db_ark.state, target=db_ark.target,
                metadata_cid=metadata_cid, metadata_schema=metadata_schema,
                minimal_metadata=minimal_metadata,
                level1_cid=db_metadata.level1_cid if db_metadata else None,
                level2_cid=db_metadata.original_cid if db_metadata else None,
                client_item_id=db_ark.client_item_id,
            )
        if db_ark.state == ARKState.PUBLISHED:
            try:
                info = corelib_client.get_ark(naan, name)
                chain_minimal_metadata = minimal_metadata or _resolve_minimal_metadata(
                    db_metadata, storage, fallback_level1_cid=info.cid,
                )
                return ARKResponse(
                    ark=ark, state=ARKState.PUBLISHED, target=info.url,
                    metadata_cid=info.cid, metadata_schema=metadata_schema,
                    minimal_metadata=chain_minimal_metadata,
                    level1_cid=db_metadata.level1_cid if db_metadata else None,
                    level2_cid=db_metadata.original_cid if db_metadata else None,
                    client_item_id=db_ark.client_item_id,
                )
            except Exception as exc:
                # Preserve GET's best-effort fallback to locally persisted data.
                logger.warning(f"Blockchain query failed for {ark}: {exc}")
        return ARKResponse(
            ark=db_ark.ark, state=db_ark.state, target=db_ark.target,
            metadata_cid=metadata_cid, metadata_schema=metadata_schema,
            minimal_metadata=minimal_metadata,
            level1_cid=db_metadata.level1_cid if db_metadata else None,
            level2_cid=db_metadata.original_cid if db_metadata else None,
            client_item_id=db_ark.client_item_id,
        )

    if not corelib_client.ark_exists(naan, name):
        raise HTTPException(status_code=404, detail="ARK not found")
    info = corelib_client.get_ark(naan, name)
    return ARKResponse(
        ark=ark, state=ARKState.PUBLISHED, target=info.url, metadata_cid=info.cid,
    )


def _status_batch_error(exc: Exception) -> ARKStatusBatchError:
    """Translate an isolated lookup failure without leaking it to sibling ARKs."""
    if isinstance(exc, HTTPException):
        if exc.status_code == 400:
            return ARKStatusBatchError(code="invalid_ark", message=str(exc.detail))
        if exc.status_code == 404:
            return ARKStatusBatchError(code="not_found", message=str(exc.detail))
        return ARKStatusBatchError(
            code="blockchain_error" if exc.status_code >= 500 else "internal_error",
            message=str(exc.detail), retryable=exc.status_code >= 500,
        )
    return ARKStatusBatchError(code="blockchain_error", message=str(exc), retryable=True)


def _get_batch_states(arks: list[str], client: DARKCoreClient, db: Session) -> list[ARKStatusBatchResult]:
    identifiers = {}
    errors = {}
    for ark in dict.fromkeys(arks):
        try:
            identifiers[ark] = _parse_status_ark(ark)
        except HTTPException as exc:
            errors[ark] = _status_batch_error(exc)

    states = ARKRepository(db).get_states_by_identifier(set(identifiers.values()))
    by_identifier = {}
    for identifier in dict.fromkeys(identifiers.values()):
        naan, name = identifier
        state = states.get(identifier)
        if state is None:
            # Local lifecycle state takes precedence. Only a missing row needs Besu.
            try:
                client.get_ark(naan, name)
                state = ARKState.PUBLISHED
            except ARKNotFoundError:
                by_identifier[identifier] = (None, ARKStatusBatchError(code="not_found", message="ARK not found"))
                continue
            except Exception as exc:
                logger.warning("Batch state lookup failed for ark:%s/%s: %s", naan, name, exc)
                by_identifier[identifier] = (None, _status_batch_error(exc))
                continue

        by_identifier[identifier] = (ARKResponse(ark=f"ark:{naan}/{name}", state=state), None)

    results = []
    for ark in arks:
        status, error = (None, errors[ark]) if ark in errors else by_identifier[identifiers[ark]]
        results.append(ARKStatusBatchResult(ark=ark, status=status, error=error))
    return results


@router.post(
    "/status/batch",
    response_model=ARKStatusBatchResponse,
    response_model_exclude_none=True,
    summary="Batch ARK status lookup",
    description=(
        "Version v1. Resolves up to 100 ARKs using GET /arks/{ark} semantics by default. "
        "Use view=state for lifecycle states without metadata. "
        "Each result is independent: malformed, absent, and blockchain-failed "
        "ARKs are represented by a structured per-item error."
    ),
)
async def batch_get_ark_status(
    request: ARKStatusBatchRequest,
    corelib_client: DARKCoreClient = Depends(get_corelib_client),
    db: Session = Depends(get_db),
    view: Literal["full", "state"] = Query("full"),
) -> ARKStatusBatchResponse:
    """Read up to 100 ARKs without allowing one failed lookup to abort the batch."""
    if view == "state":
        return ARKStatusBatchResponse(results=_get_batch_states(request.arks, corelib_client, db))

    storage = get_metadata_storage()
    results = []
    for ark in request.arks:
        try:
            results.append(ARKStatusBatchResult(ark=ark, status=_get_ark_status(ark, corelib_client, storage, db)))
        except Exception as exc:
            logger.warning("Batch status lookup failed for %s: %s", ark, exc)
            results.append(ARKStatusBatchResult(ark=ark, error=_status_batch_error(exc)))
    return ARKStatusBatchResponse(results=results)


@router.get(
    "/{ark:path}",
    response_model=ARKResponse,
    response_model_exclude_none=True,
    summary="Get ARK",
    description="Retrieve ARK details.",
)
async def get_ark(
    ark: str = Path(..., description="Full ARK identifier (e.g. ark:/12345/xyz)"),
    corelib_client: DARKCoreClient = Depends(get_corelib_client),
    storage: MetadataStorage = Depends(get_metadata_storage),
    db: Session = Depends(get_db),
) -> ARKResponse:
    """
    Get ARK details from database or blockchain.
    """
    return _get_ark_status(ark, corelib_client, storage, db)


def _reconcile_local_owner(client, db, repo, record, authority_id, naan, name, ark):
    """After a local ownership rejection, import the current owner's record.

    Caller holds the ARK lock. Superseded content is audit-only, never a job
    signed by the replacement authority. The surrounding request commits it.
    """
    chain_info = require_current_owner(client, authority_id, naan, name)
    from sqlalchemy import text
    from app.models.processing import ProcessingStage, ProcessingStatus, ProcessingWaitReason
    import json
    previous_metadata = repo.get_metadata_by_ark_id(record.id)
    def snapshot(row):
        return {column.name: getattr(row, column.name) for column in row.__table__.columns} if row else None
    # Retain old payload under its original identity for audit/manual review.
    # It is never converted into a new-owner worker job.
    db.execute(text("INSERT INTO superseded_ark_jobs(ark,original_authority_id,replacement_authority_id,snapshot) VALUES (:ark,:source,:target,CAST(:snapshot AS JSON))"),
        {'ark': ark, 'source': record.authority_id, 'target': authority_id,
         'snapshot': json.dumps({'record':snapshot(record), 'metadata':snapshot(previous_metadata)}, default=str)})
    if previous_metadata is not None:
        db.delete(previous_metadata)
        db.flush()
    record.authority_id = authority_id
    record.state = ARKState.PUBLISHED.value
    record.target = chain_info.url
    record.tombstoned_at = None
    record.client_item_id = None
    record.processing_stage = int(ProcessingStage.NONE)
    record.processing_status = int(ProcessingStatus.DONE)
    record.processing_wait_reason = int(ProcessingWaitReason.NONE)
    record.processing_attempt_count = 0
    record.processing_error_code = None
    record.processing_error_detail = None
    record.next_action_at = None
    db.flush()

    return chain_info


@router.put(
    "/{ark:path}",
    response_model=ARKResponse,
    response_model_exclude_none=True,
    summary="Stage ARK metadata",
    description="Stage the target and metadata for initial publication or an update.",
)
async def update_ark_metadata(
    request: UpdateARKMetadataRequest,
    ark: str = Path(..., description="Full ARK identifier"),
    identity: dict = Depends(require_mutation_identity),
    corelib_client: DARKCoreClient = Depends(get_corelib_client),
    db: Session = Depends(get_locked_ark_db),
) -> ARKResponse:
    """Commit L1 and L2 in PostgreSQL for the asynchronous publication workers."""
    authority_id = enforce_authority_match(identity, request.authority_id)

    # Parse ARK using repository helper
    from app.repositories.ark_repository import parse_ark
    try:
        naan, name = parse_ark(ark)
        ark = f"ark:{naan}/{name}"
        _validate_ark_checkdigit_if_enabled(naan, name)
    except ValueError:
        raise HTTPException(status_code=400, detail="Invalid ARK format")
    
    # 1. Get ARK from database
    ark_repo = ARKRepository(db)
    db_ark = ark_repo.get_by_ark(ark)
    known_chain_cid: Optional[str] = None

    # 2. If local record is missing, import from blockchain as PUBLISHED.
    if not db_ark:
        if not corelib_client.ark_exists(naan, name):
            raise HTTPException(status_code=404, detail="ARK not found")

        try:
            chain_info = corelib_client.get_ark(naan, name)
            known_chain_cid = getattr(chain_info, "cid", None)
        except Exception as e:
            logger.error(f"Failed to fetch ARK from blockchain for local import {ark}: {e}")
            raise HTTPException(status_code=502, detail="Failed to read ARK from blockchain")

        try:
            authority_info = corelib_client.get_authority_by_uuid(authority_id)
        except Exception as e:
            logger.error(f"Failed to resolve authority {authority_id} during import of {ark}: {e}")
            raise HTTPException(status_code=502, detail="Failed to verify importing authority")

        if not getattr(authority_info, "active", False):
            raise HTTPException(
                status_code=403,
                detail=f"Authority {authority_id} is not active",
            )

        chain_owner = _normalize_wallet(getattr(chain_info, "owner", None))
        authority_wallet = _normalize_wallet(getattr(authority_info, "wallet_address", None))
        if not chain_owner or not authority_wallet or chain_owner != authority_wallet:
            raise HTTPException(
                status_code=403,
                detail=(
                    f"Authority {authority_id} does not own on-chain ARK {ark}"
                ),
            )

        try:
            with db.begin_nested():
                db_ark = ark_repo.create_published_import(
                    naan=naan,
                    name=name,
                    authority_id=authority_id,
                    target=getattr(chain_info, "url", None),
                )
                db.flush()
        except IntegrityError:
            # Lost race importing same on-chain ARK; fetch the row created by concurrent request.
            db_ark = ark_repo.get_by_ark(ark)
            if not db_ark:
                db.rollback()
                raise HTTPException(status_code=500, detail="Failed to import ARK from blockchain")

    if db_ark.authority_id != authority_id:
        chain_info = _reconcile_local_owner(corelib_client, db, ark_repo, db_ark,
                                           authority_id, naan, name, ark)
        known_chain_cid = chain_info.cid

    # 3. Tombstone records cannot be modified.
    if db_ark.state == ARKState.TOMBSTONE:
        raise HTTPException(status_code=409, detail="ARK is tombstoned and cannot be updated")

    # 4. Validate ownership
    if db_ark.authority_id != authority_id:
        raise HTTPException(
            status_code=403,
            detail=f"Authority {authority_id} does not own this ARK"
        )

    # Pending create/update payloads are worker-owned. Do not allow API overwrites
    # while metadata persistence or chain publication may be in flight.
    if db_ark.state == ARKState.DRAFT:
        raise HTTPException(status_code=409, detail="ARK already has pending creation")
    if db_ark.state == ARKState.UPDATE:
        raise HTTPException(status_code=409, detail="ARK already has pending update")
    
    # The worker fills in the CID after it has persisted L2.
    try:
        l1_model = Level1Metadata.model_validate({
            **request.minimal_metadata,
            "ark": ark,
            "original_metadata": {
                "schema": request.metadata_schema,
                "media_type": request.metadata_media_type,
            },
        })
    except ValidationError as e:
        logger.error(f"Level 1 metadata validation failed: {e}")
        raise HTTPException(
            status_code=422,
            detail=f"Level 1 metadata validation failed: {e}"
        )

    # 6. Store metadata in DB (Level 1 + Level 2)
    # We do NOT store to IPFS here. The worker will do that.
    level1_json = l1_model.model_dump(mode="json", by_alias=True)
    try:
        db_metadata = ark_repo.create_or_update_metadata(
            ark_record_id=db_ark.id,
            level1_json=level1_json,
            original_content=request.original_metadata,
            original_schema=request.metadata_schema,
            original_media_type=request.metadata_media_type,
        )
    except Exception as e:
        logger.error(f"Failed to store metadata in DB for {ark}: {e}")
        raise HTTPException(status_code=500, detail="Database error storing metadata")
    
    # 7. Apply state-aware transition/update.
    # Note: We no longer pass metadata_cid/format to these methods.
    try:
        if db_ark.state == ARKState.RESERVED:
            # New local ARK: pending create_ark.
            db_ark = ark_repo.update_to_draft(
                ark=ark,
                target=request.target,
            )
        elif db_ark.state == ARKState.PUBLISHED:
            # Existing on-chain ARK: queue update_ark via worker.
            db_ark = ark_repo.update_to_update(
                ark=ark,
                target=request.target,
            )
        else:
            raise ValueError(f"ARK state {db_ark.state} cannot be updated")

        db.commit()
        db.refresh(db_ark)
        db.refresh(db_metadata)
        
        logger.info(f"ARK {ark} updated to state {db_ark.state} (schema: {request.metadata_schema})")
        
        return ARKResponse(
            ark=db_ark.ark,
            state=db_ark.state,
            target=db_ark.target,
            metadata_cid=db_metadata.level1_cid or known_chain_cid,
            # Return new two-level metadata fields
            metadata_schema=db_metadata.original_schema,
            minimal_metadata=level1_json,
            level1_cid=db_metadata.level1_cid,
            level2_cid=db_metadata.original_cid,
            client_item_id=db_ark.client_item_id,
        )
            
    except ValueError as e:
        db.rollback()
        raise HTTPException(status_code=409, detail=str(e))
    except Exception as e:
        db.rollback()
        logger.error(f"Error updating ARK {ark}: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@router.delete(
    "/{ark:path}",
    summary="Deactivate ARK (Tombstone)",
    description="Mark ARK as deleted/tombstone. Cannot be undone.",
)
async def delete_ark(
    ark: str = Path(..., description="Full ARK identifier"),
    identity: dict = Depends(require_mutation_identity),
    corelib_client: DARKCoreClient = Depends(get_corelib_client),
    db: Session = Depends(get_locked_ark_db),
) -> None:
    """
    Tombstone an ARK (soft delete).
    """
    # Parse ARK
    from app.repositories.ark_repository import parse_ark
    try:
        naan, name = parse_ark(ark)
        ark = f"ark:{naan}/{name}"
        _validate_ark_checkdigit_if_enabled(naan, name)
    except ValueError:
        raise HTTPException(status_code=400, detail="Invalid ARK format")
    
    # Get ARK from database
    ark_repo = ARKRepository(db)
    db_ark = ark_repo.get_by_ark(ark)
    
    if not db_ark:
        raise HTTPException(status_code=404, detail="ARK not found")

    if identity['authority_id'] != db_ark.authority_id:
        _reconcile_local_owner(corelib_client, db, ark_repo, db_ark,
                               identity['authority_id'], naan, name, ark)
    authenticated_authority = enforce_authority_match(identity, db_ark.authority_id)
    logger.info(f"Authenticated authority {authenticated_authority} requested tombstone for {ark}")
    
    require_current_owner(corelib_client, authenticated_authority, naan, name,
                          allow_missing=db_ark.state in (ARKState.RESERVED, ARKState.DRAFT))

    # Update to TOMBSTONE state
    try:
        ark_repo.update_to_tombstone(ark)
        db.commit()
        
        logger.info(f"ARK {ark} marked as TOMBSTONE")
        
        # TODO: dark-core-lib needs delete_ark or tombstone_ark method
        # Currently not supported on-chain.
        logger.warning(f"Tombstone state saved in DB, but not yet propagated to blockchain")
        
        return None
    
    except Exception as e:
        db.rollback()
        logger.error(f"Error tombstoning ARK {ark}: {e}")
        raise HTTPException(status_code=500, detail=str(e))
