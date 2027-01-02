"""Independent workers for metadata, replication and blockchain publication.

Each attempt takes a PostgreSQL advisory lock for its ARK. The lock remains
held during external I/O and the same session stores the result, so API writes
and workers cannot process the same ARK concurrently.
"""

from __future__ import annotations

import logging
from collections import defaultdict
from concurrent.futures import Future, ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from math import ceil
from time import monotonic
from typing import Any, Callable, Optional
from uuid import uuid4

import httpx

from app.config import get_settings

from dark_core_lib import ARKPublishOperation, ARKPublishResult, DARKCoreClient
from dark_core_lib.exceptions import (
    ARKNotFoundError,
    AuthorityNotFoundError,
    AuthorizationError,
    ConnectionError as DarkConnectionError,
)
from dark_core_lib.metadata import MetadataService, MetadataStorage, StorageError

from app.database.ark_locks import acquire_ark_lock
from app.database.connection import SessionLocal
from app.database.models import ARKRecord
from app.models.processing import (
    ProcessingErrorCode,
    ProcessingStage,
    ProcessingStatus,
    ProcessingWaitReason,
)
from app.models.states import ARKState
from app.repositories.ark_repository import ARKRepository, ReconciliationCandidate, _ready_for_processing, parse_ark
from app.utils.logging import rate_limited_warning

logger = logging.getLogger(__name__)


def _now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def _is_infrastructure_error(exc: Exception) -> bool:
    if isinstance(exc, StorageError):
        # Prefer the HTTP status to words in the response body.
        cause = exc.__cause__
        if isinstance(cause, httpx.HTTPStatusError):
            return cause.response.status_code in (408, 429) or cause.response.is_server_error
        if isinstance(cause, httpx.RequestError):
            return True
    if isinstance(exc, (DarkConnectionError, TimeoutError, ConnectionError)):
        return True
    text = str(exc).lower()
    return any(
        word in text for word in ("connection", "timeout", "unavailable", "refused", "temporarily")
    )


def _has_cluster_assignment(status: Any) -> bool:
    """Return whether Cluster still owns a pin attempt for this CID.

    The explicit count is authoritative.  The status fallback keeps the
    worker safe with non-Store API implementations of MetadataStorage.
    """
    assigned = getattr(status, "assigned_replicas", None)
    if assigned is not None:
        return int(assigned) > 0
    return str(getattr(status, "status", "")).lower() in {"pinned", "pinning", "queued"}


class _Stats:
    def _init_stats(self) -> None:
        self.stats: dict[str, Any] = {
            "total_processed": 0,
            "total_succeeded": 0,
            "total_failed": 0,
            "total_deferred": 0,
            "total_permanent_failures": 0,
            "last_run_at": None,
            "last_run_duration": None,
            "last_run_processed": 0,
            "last_run_succeeded": 0,
            "last_run_failed": 0,
            "last_run_deferred": 0,
            "last_run_page_size": 0,
            "recent_errors": [],
            "last_reconciliation_at": None,
            "last_reconciliation_checked": 0,
            "last_reconciliation_advanced": 0,
            "last_reconciliation_waiting": 0,
            "last_reconciliation_repaired": 0,
            "last_reconciliation_purged": 0,
            "last_reconciliation_failed": 0,
            "last_reconciliation_mode": "first_pin",
            "last_maintenance_block_reason": None,
            "last_replication_promotions": 0,
            "last_replication_promotions_accepted": 0,
            "last_replication_confirmed_cids": 0,
            "last_replication_pending_cids": 0,
            "last_replication_batch_latency_ms": 0,
            "last_replication_assigned_target": 0,
            "last_replication_queued_cids": 0,
            "last_replication_pinning_cids": 0,
            "last_replication_remote_cids": 0,
        }

    def get_stats(self) -> dict[str, Any]:
        result = dict(self.stats)
        for key in ("last_run_at", "last_reconciliation_at"):
            if result[key]:
                result[key] = result[key].isoformat()
        return result

    def _start(self) -> tuple[datetime, tuple[int, int, int, int]]:
        return _now(), tuple(
            self.stats[f"total_{key}"] for key in ("processed", "succeeded", "failed", "deferred")
        )

    def _finish(self, started: datetime, before: tuple[int, int, int, int]) -> None:
        self.stats["last_run_at"] = _now()
        self.stats["last_run_duration"] = (_now() - started).total_seconds()
        for key, value in zip(("processed", "succeeded", "failed", "deferred"), before):
            self.stats[f"last_run_{key}"] = self.stats[f"total_{key}"] - value

    def _error(self, ark: str, message: str) -> None:
        self.stats["recent_errors"] = [
            {"ark": ark, "error": message, "timestamp": _now().isoformat()}
        ] + self.stats["recent_errors"][:9]


class MetadataPersistenceWorker(_Stats):
    """Persist L2 then L1 and hand the ARK to availability verification."""

    def __init__(
        self,
        metadata_storage: MetadataStorage,
        page_size: int = 100,
        concurrency: int = 4,
        max_retries: int = 5,
        backoff_base: float = 2.0,
    ):
        self.service = MetadataService(metadata_storage)
        self.page_size = max(int(page_size), 1)
        self.concurrency = max(int(concurrency), 1)
        self.max_retries = max(int(max_retries), 1)
        self.backoff_base = float(backoff_base)
        self._init_stats()
        self.stats["total_skipped"] = 0

    def _persist(self, ark: str) -> tuple[ProcessingStatus, str | None] | None:
        with acquire_ark_lock(ark) as db:
            if db is None:
                return None
            repo = ARKRepository(db)
            step = "load"
            # Transient deferrals do not increment the SQL retry counter.
            attempt_id = uuid4().hex
            started = monotonic()
            try:
                record = repo.get_by_ark(ark)
                if (
                    record is None
                    or record.state not in (ARKState.DRAFT, ARKState.UPDATE)
                    or record.processing_stage != int(ProcessingStage.METADATA)
                    or not _ready_for_processing(record, _now())
                ):
                    return None
                metadata = repo.get_metadata_by_ark_id(record.id)
                if metadata is None:
                    raise ValueError("metadata record is missing")

                # Keep the lock connection but finish the read transaction before I/O.
                db.commit()
                level1_cid = metadata.level1_cid
                level2_cid = metadata.original_cid
                if level2_cid is None:
                    step = "L2"
                    started = monotonic()
                    if metadata.original_content is None or not metadata.original_media_type:
                        raise ValueError("Level 2 payload and media type are required")
                    level2_cid = self.service.store_level2(
                        metadata.original_content.encode("utf-8"),
                        metadata.original_media_type,
                        metadata.original_schema,
                    )
                    logger.info(
                        "metadata_store ark=%s attempt_id=%s step=%s result=accepted elapsed_ms=%.0f",
                        ark, attempt_id, step, (monotonic() - started) * 1000,
                    )
                    if level1_cid is None:
                        # Keep the advisory lock across this commit. If L1 already exists,
                        # commit L2 with the stage transition so the ARK stays runnable.
                        step = "checkpoint_l2"
                        metadata.original_cid = level2_cid
                        db.commit()
                if level1_cid is None:
                    step = "L1"
                    started = monotonic()
                    if metadata.level1_json is None:
                        raise ValueError("Level 1 metadata JSON is required")
                    _, level1_cid = self.service.store_level1_with_level2_reference(
                        metadata.level1_json, level2_cid
                    )
                    logger.info(
                        "metadata_store ark=%s attempt_id=%s step=%s result=accepted elapsed_ms=%.0f",
                        ark, attempt_id, step, (monotonic() - started) * 1000,
                    )
                step = "commit"
                started = monotonic()
                current = db.query(ARKRecord).filter_by(id=record.id).with_for_update().one()
                current_metadata = repo.get_metadata_by_ark_id(current.id)
                if current_metadata is None:
                    raise ValueError("metadata record disappeared")
                current_metadata.level1_cid = level1_cid
                current_metadata.original_cid = level2_cid
                current_metadata.level1_replica_count = None
                current_metadata.level2_replica_count = None
                current_metadata.replication_checked_at = None
                current_metadata.replication_observation_count = 0
                current_metadata.replication_error_code = None
                current_metadata.replication_last_error = None
                current.processing_stage = int(ProcessingStage.AVAILABILITY)
                current.processing_status = int(ProcessingStatus.READY)
                current.processing_attempt_count = 0
                current.next_action_at = None
                current.processing_wait_reason = int(ProcessingWaitReason.NONE)
                current.processing_error_code = None
                current.processing_error_detail = None
                db.commit()
                logger.info("metadata_ready ark=%s attempt_id=%s", ark, attempt_id)
                return ProcessingStatus.READY, None
            except Exception as exc:
                elapsed_ms = (monotonic() - started) * 1000
                db.rollback()
                if step == "checkpoint_l2":
                    # A database failure is not a Store rejection. On restart SQL
                    # determines whether the interrupted commit actually took effect.
                    raise
                message = f"metadata persistence failed at {step} (attempt_id={attempt_id}): {exc}"
                if _is_infrastructure_error(exc):
                    record = repo.defer_processing_retry(
                        ark, message, int(ProcessingErrorCode.STORAGE_UNAVAILABLE)
                    )
                else:
                    record = repo.mark_processing_failed(
                        ark,
                        message,
                        int(ProcessingErrorCode.STORAGE_INVALID_RESPONSE),
                        is_permanent=True,
                    )
                # The SQL error catalogue decides whether the attempt is retryable.
                status = ProcessingStatus(record.processing_status)
                next_action = record.next_action_at
                db.commit()
                logger.warning(
                    "metadata_attempt ark=%s attempt_id=%s step=%s result=%s elapsed_ms=%.0f "
                    "exception=%s cause=%s next_action_at_utc=%s",
                    ark, attempt_id, step, status.name, elapsed_ms, type(exc).__name__,
                    type(exc.__cause__).__name__ if exc.__cause__ else None, next_action,
                )
                return status, message

    def _record_attempt(self, ark: str, result: tuple[ProcessingStatus, str | None] | None) -> bool:
        if result is None:
            self.stats["total_skipped"] += 1
            return False
        status, message = result
        if message:
            self._error(ark, message)
        self.stats["total_processed"] += 1
        if status == ProcessingStatus.READY:
            self.stats["total_succeeded"] += 1
            return True
        if status == ProcessingStatus.WAITING:
            self.stats["total_deferred"] += 1
        elif status == ProcessingStatus.FAILED:
            self.stats["total_failed"] += 1
            self.stats["total_permanent_failures"] += 1
        return False

    def persist_single_ark(self, ark_id: str) -> bool:
        return self._record_attempt(ark_id, self._persist(ark_id))

    def run_publish_cycle(self, effective_concurrency: Optional[int] = None) -> None:
        started, before = self._start()
        db = SessionLocal()()
        try:
            arks = [
                record.ark
                for record in ARKRepository(db).get_metadata_pending_persist(
                    self.page_size, self.max_retries, self.backoff_base
                )
            ]
        finally:
            db.close()
        self.stats["last_run_page_size"] = self.page_size
        concurrency = max(1, min(int(effective_concurrency or self.concurrency), self.concurrency))
        self.stats["last_effective_concurrency"] = concurrency
        with ThreadPoolExecutor(max_workers=concurrency) as executor:
            attempts = {executor.submit(self._persist, ark): ark for ark in arks}
            for future in as_completed(attempts):
                self._record_attempt(attempts[future], future.result())
        self._finish(started, before)


@dataclass(frozen=True)
class ReplicationPage:
    """One read-only observation. Only the owning loop applies its results."""

    started: datetime
    cycle_start: float
    observed_at: float
    unique_cids: list[str]
    first: list[ReconciliationCandidate]
    durability: list[ReconciliationCandidate]
    full: bool
    promote: bool
    observed: dict[str, Any]
    batch_count: int
    latency_ms: int


class ReplicationReconciliationWorker(_Stats):
    """Observe global pin counts, repair missing CIDs, then purge safely."""

    def __init__(
        self,
        metadata_storage: MetadataStorage,
        page_size: int = 50,
        concurrency: int = 2,
        first_pin_recheck_seconds: int = 3,
        first_pin_second_recheck_seconds: int = 60,
        first_pin_max_recheck_seconds: int = 300,
        durability_recheck_seconds: int = 300,
        durability_second_recheck_seconds: int = 900,
        durability_max_recheck_seconds: int = 3600,
        repair_grace_seconds: int = 120,
        repair_cooldown_seconds: int = 900,
        publish_after_replicas: int = 1,
        target_replicas: int = 2,
        pin_everywhere: bool = False,
        status_batch_size: int = 200,
        promotion_batch_size: int = 100,
        promotion_pressure_high_percent: int = 80,
        promotion_pressure_medium_percent: int = 50,
        promotion_min_batch_size: int = 20,
        maintenance_cycle_seconds: int = 5,
        idle_sleep_seconds: int = 2,
    ):
        self.storage = metadata_storage
        self.service = MetadataService(metadata_storage)
        self.page_size = max(int(page_size), 1)
        self.concurrency = max(int(concurrency), 1)
        self.first_pin_recheck_seconds = max(int(first_pin_recheck_seconds), 1)
        self.first_pin_second_recheck_seconds = max(
            int(first_pin_second_recheck_seconds), self.first_pin_recheck_seconds
        )
        self.first_pin_max_recheck_seconds = max(
            int(first_pin_max_recheck_seconds), self.first_pin_second_recheck_seconds
        )
        self.durability_recheck_seconds = max(int(durability_recheck_seconds), 1)
        self.durability_second_recheck_seconds = max(
            int(durability_second_recheck_seconds), self.durability_recheck_seconds
        )
        self.durability_max_recheck_seconds = max(
            int(durability_max_recheck_seconds), self.durability_second_recheck_seconds
        )
        self.repair_grace_seconds = max(int(repair_grace_seconds), 0)
        self.repair_cooldown_seconds = max(int(repair_cooldown_seconds), 0)
        self.publish_after = max(int(publish_after_replicas), 1)
        self.pin_everywhere = pin_everywhere
        self.target_replicas = max(int(target_replicas), self.publish_after)
        self._sweep_interval = get_settings().replication_idle_sweep_interval_seconds
        self._sweep_cursor: tuple[datetime, int] | None = None
        self._next_sweep = 0.0
        self.status_batch_size = min(max(int(status_batch_size), 1), 200)
        self.promotion_batch_size = min(max(int(promotion_batch_size), 1), 200)
        self.promotion_pressure_high_percent = min(max(int(promotion_pressure_high_percent), 1), 100)
        self.promotion_pressure_medium_percent = min(max(int(promotion_pressure_medium_percent), 1), self.promotion_pressure_high_percent - 1)
        self.promotion_min_batch_size = min(max(int(promotion_min_batch_size), 1), self.promotion_batch_size)
        self._effective_promotion_batch_size = self.promotion_batch_size
        self._low_pressure_cycles = 0
        self.maintenance_cycle_seconds = max(int(maintenance_cycle_seconds), 1)
        self._next_maintenance_poll = 0.0
        self._first_pin_owed = False
        self.idle_sleep_seconds = max(int(idle_sleep_seconds), 1)
        self._recent_statuses: dict[str, tuple[datetime, Any]] = {}
        self._init_stats()
        self.stats.update(idle_sweep_batches=0, idle_sweep_cids=0, idle_sweep_completed=0)

        self._stage: ProcessingStage | None = None
        self.durability_worker: ReplicationReconciliationWorker | None = None
        self._completed_stats = self.stats.copy()

    @classmethod
    def for_worker(cls, metadata_storage: MetadataStorage, **options: Any) -> ReplicationReconciliationWorker:
        """Split the existing execution budget only for independent observations."""
        primary = cls(metadata_storage, **options)
        # Finite allocations and idle sweeps require a shared view of pending work.
        if (not primary.pin_everywhere or primary.publish_after != 1
                or primary.concurrency < 2 or primary._sweep_interval):
            return primary

        # Each cycle owns its timers, status cache and database sessions. In
        # particular, a scoped first-copy result cannot satisfy a durability check.
        primary.concurrency -= 1
        primary._stage = ProcessingStage.AVAILABILITY
        options["concurrency"] = 1
        secondary = cls(metadata_storage, **options)
        secondary._stage = ProcessingStage.REPLICATION
        primary.durability_worker = secondary
        return primary

    def runtime_stats(self) -> dict[str, Any]:
        """Report one completed cycle and cumulative counters across both loops."""
        if self.durability_worker is None:
            return self.stats.copy()
        first = self._completed_stats
        second = self.durability_worker._completed_stats
        latest = max((first, second), key=lambda s: s["last_run_at"] or datetime.min)
        result = latest.copy()
        for key in ("total_processed", "total_succeeded", "total_failed",
                    "total_deferred", "total_permanent_failures"):
            result[key] = first[key] + second[key]
        return result

    def _update_promotion_budget(self, pressure_percent: float) -> int:
        """Size the next durability promotion using only this cycle's sample."""
        if pressure_percent >= self.promotion_pressure_high_percent:
            self._effective_promotion_batch_size = self.promotion_min_batch_size
            self._low_pressure_cycles = 0
        elif pressure_percent >= self.promotion_pressure_medium_percent:
            self._effective_promotion_batch_size = max(
                self.promotion_min_batch_size, self.promotion_batch_size // 2
            )
            self._low_pressure_cycles = 0
        elif pressure_percent < 25:
            self._low_pressure_cycles += 1
            if self._low_pressure_cycles >= 3:
                self._effective_promotion_batch_size = self.promotion_batch_size
        else:
            self._low_pressure_cycles = 0
            self._effective_promotion_batch_size = self.promotion_batch_size
        return self._effective_promotion_batch_size

    def _promotion_candidates(self, cids: list[str], observed: dict[str, Any]) -> list[str]:
        """Return only CIDs whose observed Cluster allocation is below target."""
        if self.pin_everywhere:
            return []
        return [
            cid for cid in cids
            if (status := observed.get(cid)) is not None
            and int(getattr(status, "assigned_replicas", 0) or 0) < self.target_replicas
        ]

    @staticmethod
    def _scheduled_delay(observations: int, first: int, second: int, later: int) -> int:
        """Return a human-readable three-step audit cadence.

        Cluster already owns a pin once it has accepted its allocation.  More
        frequent polling cannot make it execute sooner, so both phases use a
        fixed progressive schedule rather than an opaque exponential curve.
        """
        if observations <= 1:
            return first
        if observations == 2:
            return second
        return later

    def _first_pin_wait_at(self, observations: int) -> datetime:
        return _now() + timedelta(seconds=self._scheduled_delay(
            observations,
            self.first_pin_recheck_seconds,
            self.first_pin_second_recheck_seconds,
            self.first_pin_max_recheck_seconds,
        ))

    def _durability_wait_at(self, observations: int) -> datetime:
        return _now() + timedelta(seconds=self._scheduled_delay(
            observations,
            self.durability_recheck_seconds,
            self.durability_second_recheck_seconds,
            self.durability_max_recheck_seconds,
        ))

    def _reconcile(
        self, ark: str, observed_statuses: Optional[dict[str, Any]] = None,
        expected_stage: ProcessingStage | None = None,
        candidate: ReconciliationCandidate | None = None,
    ) -> dict[str, int]:
        result = {"checked": 1, "advanced": 0, "waiting": 0, "repaired": 0, "purged": 0, "failed": 0}
        with acquire_ark_lock(ark) as db:
            if db is None:
                return {**result, "checked": 0}
            repo = ARKRepository(db)
            retry_delay = max(15, self.first_pin_recheck_seconds)
            try:
                record = repo.get_by_ark(ark)
                if (
                    record is None
                    or (expected_stage is not None and record.processing_stage != expected_stage)
                    or record.state not in (ARKState.DRAFT, ARKState.UPDATE, ARKState.PUBLISHED)
                    or record.processing_stage
                    not in (int(ProcessingStage.AVAILABILITY), int(ProcessingStage.REPLICATION))
                    or not _ready_for_processing(record, _now())
                ):
                    return {**result, "checked": 0}
                if not get_settings().authority_is_assigned(record.authority_id):
                    repo.mark_processing_failed(ark, 'Authority not assigned to this Minter', int(ProcessingErrorCode.AUTHORITY_NOT_FOUND), is_permanent=True)
                    db.commit()
                    return {**result, "failed": 1}
                metadata = repo.get_metadata_by_ark_id(record.id)
                if metadata is None or not metadata.level1_cid or not metadata.original_cid:
                    raise ValueError("metadata CIDs are required for reconciliation")
                level1_cid, level2_cid = metadata.level1_cid, metadata.original_cid
                # A queued observation must never repair or complete replacement metadata.
                if candidate and (record.id, level1_cid, level2_cid) != (
                    candidate.record_id, candidate.level1_cid, candidate.level2_cid
                ):
                    return {**result, "checked": 0}
                db.commit()

                now = _now()
                first_seen_at = metadata.created_at or metadata.updated_at or now
                last_repair_at = metadata.last_repair_at
                repair_allowed = (
                    (now - first_seen_at).total_seconds() >= self.repair_grace_seconds
                    and (last_repair_at is None or (now - last_repair_at).total_seconds() >= self.repair_cooldown_seconds)
                )
                statuses = observed_statuses
                if statuses is None:
                    statuses = self.storage.get_replication_statuses([level2_cid, level1_cid])
                level2_status = statuses.get(level2_cid)
                level1_status = statuses.get(level1_cid)
                if level2_status is None or level1_status is None:
                    raise ValueError("Store API batch status omitted a CID")
                incomplete = [
                    level for level, status in (("L1", level1_status), ("L2", level2_status))
                    if str(status.status).lower() == "unknown"
                ]
                if incomplete:
                    # A partial response says nothing about the previous replica
                    # counts. Keep the existing retry deadline and payload intact.
                    levels = ",".join(incomplete)
                    repo.defer_processing_retry(
                        ark,
                        f"Store observation incomplete for {levels}",
                        int(ProcessingErrorCode.REPLICATION_UNAVAILABLE),
                        delay_seconds=retry_delay,
                    )
                    db.commit()
                    logger.debug(
                        "replication_deferred ark=%s stage=%s levels=%s reason=unknown",
                        ark, expected_stage.name if expected_stage is not None else "direct", levels,
                    )
                    return {**result, "waiting": 1, "incomplete": 1}
                if (
                    level2_status.total_replicas == 0
                    and level2_status.status in {"unpinned", "error"}
                    and (level2_status.status == "error" or not _has_cluster_assignment(level2_status))
                    and repair_allowed
                ):
                    if metadata.original_content is None or not metadata.original_media_type:
                        raise ValueError("Level 2 payload is unavailable for repair")
                    repaired = self.service.store_level2(
                        metadata.original_content.encode("utf-8"),
                        metadata.original_media_type,
                        metadata.original_schema,
                    )
                    if repaired != level2_cid:
                        raise ValueError("Level 2 repair returned a different CID")
                    result["repaired"] += 1
                    metadata.last_repair_at = now
                if (
                    level1_status.total_replicas == 0
                    and level1_status.status in {"unpinned", "error"}
                    and (level1_status.status == "error" or not _has_cluster_assignment(level1_status))
                    and repair_allowed
                ):
                    if metadata.level1_json is None:
                        raise ValueError("Level 1 payload is unavailable for repair")
                    _, repaired = self.service.store_level1_with_level2_reference(
                        metadata.level1_json, level2_cid
                    )
                    if repaired != level1_cid:
                        raise ValueError("Level 1 repair returned a different CID")
                    result["repaired"] += 1
                    metadata.last_repair_at = now

                current = db.query(ARKRecord).filter_by(id=record.id).with_for_update().one()
                current_metadata = repo.get_metadata_by_ark_id(current.id)
                if (
                    current_metadata is None
                    or current_metadata.level1_cid != level1_cid
                    or current_metadata.original_cid != level2_cid
                ):
                    return {**result, "checked": 0}
                old_l1 = int(current_metadata.level1_replica_count or 0)
                old_l2 = int(current_metadata.level2_replica_count or 0)
                previous_reason = current.processing_wait_reason
                previous_replicas = min(old_l1, old_l2)
                current_metadata.level1_replica_count = max(int(level1_status.total_replicas), 0)
                current_metadata.level2_replica_count = max(int(level2_status.total_replicas), 0)
                current_metadata.replication_checked_at = now
                if result["repaired"]:
                    current_metadata.last_repair_at = now
                current_metadata.replication_error_code = None
                current_metadata.replication_last_error = None
                replicas = min(
                    current_metadata.level1_replica_count, current_metadata.level2_replica_count
                )
                if current.processing_stage == int(ProcessingStage.AVAILABILITY):
                    if replicas >= self.publish_after:
                        current.processing_stage = int(ProcessingStage.CHAIN)
                        current.processing_status = int(ProcessingStatus.READY)
                        current.next_action_at = None
                        current.processing_wait_reason = int(ProcessingWaitReason.NONE)
                        # Durability starts its own cadence after Chain.  Do
                        # not carry first-pin observations into that phase.
                        current_metadata.replication_observation_count = 0
                        result["advanced"] += 1
                    else:
                        statuses_seen = {str(level1_status.status).lower(), str(level2_status.status).lower()}
                        reason = (
                            ProcessingWaitReason.CLUSTER_QUEUED
                            if "queued" in statuses_seen
                            else ProcessingWaitReason.CLUSTER_PINNING
                            if "pinning" in statuses_seen
                            else ProcessingWaitReason.INITIAL_VISIBILITY
                        )
                        changed = (
                            int(previous_reason or 0) != int(reason)
                            or replicas > previous_replicas
                        )
                        observations = 1 if changed else int(
                            current_metadata.replication_observation_count or 0
                        ) + 1
                        current_metadata.replication_observation_count = observations
                        # Back off unless the pin changes state or makes progress.
                        current.processing_status = int(ProcessingStatus.WAITING)
                        current.next_action_at = self._first_pin_wait_at(observations)
                        current.processing_wait_reason = int(reason)
                        result["waiting"] += 1
                elif replicas >= self.target_replicas:
                    self._complete_durability(current, current_metadata)
                    result["purged"] = 1
                    result["advanced"] += 1
                else:
                    # The content is available, but the target replica count
                    # has not been reached yet.  Keep it in the normal
                    # replication queue and re-observe it later.
                    # Observe a repaired payload again promptly. With finite
                    # replication the next cycle can also promote its pin.
                    if result["repaired"]:
                        current.processing_status = int(ProcessingStatus.READY)
                        current.next_action_at = None
                        current.processing_wait_reason = int(ProcessingWaitReason.NONE)
                        current_metadata.replication_observation_count = 0
                    else:
                        # Cluster has already accepted the durability
                        # allocation.  Audit it at 5 min -> 15 min -> hourly;
                        # a status probe never re-submits the same pin.
                        observations = int(current_metadata.replication_observation_count or 0) + 1
                        current_metadata.replication_observation_count = observations
                        current.processing_status = int(ProcessingStatus.WAITING)
                        current.next_action_at = self._durability_wait_at(observations)
                        current.processing_wait_reason = int(ProcessingWaitReason.REPLICA_TARGET)
                    result["waiting"] += 1
                db.commit()
                return result
            except Exception as exc:
                db.rollback()
                # An unavailable Store is different from a healthy pin still propagating.
                # Preserve the previous backoff during outages, including durability reads.
                repo.defer_processing_retry(
                    ark,
                    f"replication reconciliation failed: {exc}",
                    int(ProcessingErrorCode.REPLICATION_UNAVAILABLE),
                    delay_seconds=retry_delay,
                )
                db.commit()
                self._error(ark, f"replication reconciliation failed: {exc}")
                return {**result, "failed": 1}

    @staticmethod
    def _complete_durability(current, current_metadata):
        current_metadata.level1_json = None
        current_metadata.original_content = None
        current_metadata.payload_purged_at = _now()
        current.processing_stage = int(ProcessingStage.COMPLETE)
        current.processing_status = int(ProcessingStatus.DONE)
        current.next_action_at = None
        current.processing_wait_reason = int(ProcessingWaitReason.NONE)

    def _idle_sweep(self, page) -> int:
        cids = list(dict.fromkeys(cid for row, _ in page for cid in (row.level1_cid, row.level2_cid)))
        self.stats["idle_sweep_batches"] += 1
        self.stats["idle_sweep_cids"] += len(cids)
        try:
            observed = self.storage.get_replication_statuses(cids)
        except Exception as exc:
            rate_limited_warning(logger, "idle_sweep_status", "Idle observation failed: %s", exc)
            return 0
        completed = 0
        for row, (scheduled, _) in page:
            pair = [observed.get(cid) for cid in (row.level1_cid, row.level2_cid)]
            if any(item is None or item.status == "unknown" or item.total_replicas < self.target_replicas
                   for item in pair):
                continue
            with acquire_ark_lock(row.ark) as db:
                if db is None:
                    continue
                # Store was queried outside the lock. Only finish the same pending check.
                record = db.query(ARKRecord).filter_by(
                    id=row.record_id, state=ARKState.PUBLISHED,
                    processing_stage=ProcessingStage.REPLICATION,
                    processing_status=ProcessingStatus.WAITING,
                    processing_wait_reason=ProcessingWaitReason.REPLICA_TARGET,
                    next_action_at=scheduled,
                ).with_for_update().one_or_none()
                if record is None or not get_settings().authority_is_assigned(record.authority_id):
                    continue
                meta = ARKRepository(db).get_metadata_by_ark_id(record.id)
                if meta is None or (meta.level1_cid, meta.original_cid) != (row.level1_cid, row.level2_cid):
                    continue
                meta.level1_replica_count, meta.level2_replica_count = (item.total_replicas for item in pair)
                meta.replication_checked_at = _now()
                meta.replication_error_code = None
                meta.replication_last_error = None
                self._complete_durability(record, meta)
                db.commit()
                completed += 1
                self.stats["idle_sweep_completed"] += 1

        return completed

    def _maintenance_delay(self) -> float:
        remaining = max(0.0, self._next_maintenance_poll - monotonic())
        # The independent loop waits directly on an Event. Rounding each
        # wait to whole seconds wastes a substantial part of a short cycle.
        return remaining if self._stage == ProcessingStage.REPLICATION else ceil(remaining)

    def _select_page(
        self, repo: ARKRepository, exclude_ids: tuple[int, ...] = (),
    ) -> tuple[list[ReconciliationCandidate], list[ReconciliationCandidate], bool]:
        first = []
        if self._stage != ProcessingStage.REPLICATION:
            first = repo.get_reconciliation_candidates(self.page_size, int(ProcessingStage.AVAILABILITY))
        if self._stage == ProcessingStage.AVAILABILITY:
            return first, [], False
        if self._first_pin_owed and first:
            # With a single slot, give a displaced first pin the next turn.
            self._first_pin_owed = False
            return first, [], False
        # A read ahead has already waited for the next start deadline.
        if not exclude_ids and self._maintenance_delay():
            return first, [], False

        # Fill spare slots first. A full page yields one slot per interval.
        slots = max(1, self.page_size - len(first))
        limit = min(slots, (self.promotion_batch_size + 1) // 2)
        durability = repo.get_reconciliation_candidates(
            limit, int(ProcessingStage.REPLICATION), exclude_ids=exclude_ids,
        )
        if not exclude_ids:
            self._next_maintenance_poll = monotonic() + self._maintenance_pause()
        self._first_pin_owed = self.page_size == 1 and bool(first and durability)
        full_maintenance_page = not first and len(durability) == limit
        return first[:self.page_size - len(durability)], durability, full_maintenance_page

    def _maintenance_pause(self) -> int:
        # A shorter productive interval must not increase idle or retry traffic.
        if self._stage == ProcessingStage.REPLICATION:
            return max(5, self.maintenance_cycle_seconds)
        return self.maintenance_cycle_seconds

    def observe_page(self, exclude_ids: tuple[int, ...] = ()) -> ReplicationPage:
        started = _now()
        cycle_start = monotonic()
        db = SessionLocal()()
        try:
            repo = ARKRepository(db)
            maintenance_due = not exclude_ids and self._maintenance_delay() == 0
            first, durability, full_maintenance_page = self._select_page(repo, exclude_ids)
            sweep = None
            if (maintenance_due and not first and not durability and self._sweep_interval
                    and monotonic() >= self._next_sweep and self.status_batch_size >= 2):
                limit = min(25, self.page_size, self.status_batch_size // 2)
                sweep = repo.upcoming_durability(limit, self._sweep_cursor)
                # Advance even on misses; the scheduled retry remains authoritative.
                self._sweep_cursor = sweep[-1][1] if len(sweep) == limit else None
            # Observations share a page. Finite-policy promotion writes keep
            # their existing restriction to periods without critical work.
            promote = (
                bool(durability) and not first and not self.pin_everywhere
                and not repo.has_critical_reconciliation_backlog()
            )
            ark_cids = {r.ark: (r.level1_cid, r.level2_cid) for r in first + durability}
        finally:
            db.close()
        if sweep is not None:
            completed = self._idle_sweep(sweep) if sweep else 0
            # A productive batch may continue at the next empty maintenance turn.
            self._next_sweep = monotonic() + (0 if completed else self._sweep_interval)
        unique_cids = sorted({cid for pair in ark_cids.values() for cid in pair})
        # A CID shared with durability must always get a full observation.
        scoped_status = getattr(type(self.storage), "get_scoped_statuses", None)
        first_copy = set()
        if self.publish_after == 1 and scoped_status is not None:
            full = {cid for row in durability for cid in ark_cids[row.ark]}
            first_copy = set(unique_cids) - full
        observed: dict[str, Any] = {}
        observed_at = _now()
        # A CID can be shared by records selected in adjacent cycles. Avoid a
        # duplicate remote probe inside the two-second observation window.
        for cid in unique_cids:
            cached = self._recent_statuses.get(cid)
            if (cached and (observed_at - cached[0]).total_seconds() < 2
                    and (cid not in first_copy or cached[1].total_replicas >= 1)):
                observed[cid] = cached[1]
        pending_cids = [cid for cid in unique_cids if cid not in observed]
        batch_count = 0
        batch_started = _now()
        for offset in range(0, len(pending_cids), self.status_batch_size):
            batch = pending_cids[offset:offset + self.status_batch_size]
            try:
                local = [cid for cid in batch if cid in first_copy]
                if local:
                    fresh = self.storage.get_scoped_statuses(batch, first_copy_cids=local)
                else:
                    fresh = self.storage.get_replication_statuses(batch)
                observed.update(fresh)
                # Never reuse a lower bound as a full durability observation.
                self._recent_statuses.update(
                    {cid: (_now(), status) for cid, status in fresh.items() if cid not in first_copy}
                )
                batch_count += 1
            except Exception as exc:
                # Leave this batch absent so each affected ARK is deferred by
                # its normal retry path; unrelated CID batches can proceed.
                rate_limited_warning(
                    logger,
                    f"replication-status-batch-{type(exc).__name__}",
                    "Replication status batch failed (%s CIDs): %s",
                    len(batch),
                    exc,
                )
        self._recent_statuses = {
            cid: value for cid, value in self._recent_statuses.items()
            if (_now() - value[0]).total_seconds() < 2
        }
        status_latency_ms = int(max((_now() - batch_started).total_seconds(), 0) * 1000)
        return ReplicationPage(
            started=started, cycle_start=cycle_start, observed_at=monotonic(),
            first=first, durability=durability, full=full_maintenance_page, promote=promote,
            unique_cids=unique_cids, observed=observed, batch_count=batch_count,
            latency_ms=status_latency_ms,
        )

    def run_publish_cycle(
        self, *, page: ReplicationPage | None = None,
        read_ahead: Callable[[float, tuple[int, ...]], Future[ReplicationPage | None]] | None = None,
    ) -> Future[ReplicationPage | None] | None:
        _, before = self._start()
        # A stalled SQL writer must not extend the observation cache window.
        if page is None or monotonic() - page.observed_at >= 2:
            page = self.observe_page()
        first, durability, promote = page.first, page.durability, page.promote
        observed = page.observed
        unique_cids = page.unique_cids
        status_latency_ms, batch_count = page.latency_ms, page.batch_count
        mode = "maintenance" if self._stage == ProcessingStage.REPLICATION else "first_pin"
        if durability:
            mode = "mixed" if first else "maintenance"
        self.stats["last_reconciliation_mode"] = mode
        self.stats["last_maintenance_block_reason"] = (
            "critical_backlog" if durability and not self.pin_everywhere and not promote else None
        )
        confirmed_cids = sum(
            int(getattr(status, "total_replicas", 0) or 0) >= self.target_replicas
            for status in observed.values()
        )
        assigned_target = sum(
            int(getattr(status, "assigned_replicas", 0) or 0) >= self.target_replicas
            for status in observed.values()
        )
        queued_cids = sum(int(getattr(status, "queued_replicas", 0) or 0) > 0 for status in observed.values())
        pinning_cids = sum(int(getattr(status, "pinning_replicas", 0) or 0) > 0 for status in observed.values())
        error_cids = sum(int(getattr(status, "error_replicas", 0) or 0) > 0 for status in observed.values())
        remote_cids = sum(
            max(
                int(getattr(status, "assigned_replicas", 0) or 0)
                - int(getattr(status, "total_replicas", 0) or 0)
                - int(getattr(status, "queued_replicas", 0) or 0)
                - int(getattr(status, "pinning_replicas", 0) or 0)
                - int(getattr(status, "error_replicas", 0) or 0),
                0,
            ) > 0
            for status in observed.values()
        )
        pressured_cids = sum(
            int(getattr(status, "queued_replicas", 0) or 0) > 0
            or int(getattr(status, "pinning_replicas", 0) or 0) > 0
            for status in observed.values()
        )
        pressure_percent = (100.0 * pressured_cids / len(observed)) if observed else 0.0
        self._update_promotion_budget(pressure_percent)
        promotion_failures = 0
        if promote:
            self.stats["last_replication_promotions"] = 0
            # Observe first.  Only CIDs whose actual Cluster allocation is
            # below the policy target need a promotion command.  A successful
            # 2/2 allocation is never re-submitted merely because it is being
            # checked again; a still-underallocated CID is retried on its
            # scheduled maintenance observation.
            promotion_candidates = self._promotion_candidates(unique_cids, observed)
            # A Cluster allocation is asynchronous.  Sending every
            # under-allocated CID from a 100-ARK page made the reconciler
            # create thousands of queued pins while Cluster was still working
            # on its previous requests.  Keep promotion bounded; the remaining
            # CIDs stay scheduled for a later maintenance pass.
            promotion_cids = promotion_candidates[:self._effective_promotion_batch_size]
            self.stats["last_replication_promotion_candidates"] = len(promotion_candidates)
            self.stats["last_replication_promotion_deferred"] = max(
                len(promotion_candidates) - len(promotion_cids), 0
            )
            self.stats["last_replication_promotion_requested"] = len(promotion_cids)
            promotion_started = _now()
            if promotion_cids:
                try:
                    promotion_results = self.storage.ensure_replication(
                        promotion_cids,
                        self.target_replicas,
                        assigned_replicas={
                            cid: int(getattr(observed[cid], "assigned_replicas", 0) or 0)
                            for cid in promotion_cids
                        },
                    )
                    self.stats["last_replication_promotions"] = sum(
                        value == "promotion_requested" for value in promotion_results.values()
                    )
                    promotion_failures = sum(
                        value == "promotion_failed" for value in promotion_results.values()
                    )
                except Exception as exc:
                    rate_limited_warning(
                        logger,
                        f"replication-promotion-{type(exc).__name__}",
                        "Durability promotion request failed: %s",
                        exc,
                    )
                    promotion_failures = len(promotion_cids)
            promotion_latency_ms = int(max((_now() - promotion_started).total_seconds(), 0) * 1000)
        else:
            promotion_latency_ms = 0
            self.stats["last_replication_promotions"] = 0
            self.stats["last_replication_promotion_candidates"] = 0
            self.stats["last_replication_promotion_deferred"] = 0
            self.stats["last_replication_promotion_requested"] = 0
        # Only the independent durability loop can look ahead. An incomplete
        # observation must back off before another Store request starts.
        pending = None
        deadline = page.cycle_start + self.maintenance_cycle_seconds
        if (read_ahead and self._stage == ProcessingStage.REPLICATION and page.full
                and not (error_cids or pressured_cids)
                and all(cid in observed and observed[cid].total_replicas >= self.target_replicas
                        and str(observed[cid].status).lower() == "pinned" for cid in unique_cids)):
            pending = read_ahead(deadline, tuple(row.record_id for row in durability))

        totals = {"checked": 0, "advanced": 0, "waiting": 0, "repaired": 0, "purged": 0,
                  "failed": 0, "incomplete": 0}
        with ThreadPoolExecutor(max_workers=self.concurrency) as executor:
            # A row may have changed stages while Store was being queried.
            tasks = [executor.submit(self._reconcile, row.ark, observed, stage, row)
                     for rows, stage in ((first, ProcessingStage.AVAILABILITY), (durability, ProcessingStage.REPLICATION))
                     for row in rows]
            for future in as_completed(tasks):
                for key, value in future.result().items():
                    totals[key] += value
        self.stats["total_processed"] += totals["checked"]
        self.stats["total_succeeded"] += totals["advanced"]
        self.stats["total_deferred"] += totals["waiting"]
        self.stats["total_failed"] += totals["failed"]
        if totals["incomplete"]:
            logger.info(
                "replication_incomplete mode=%s deferred_arks=%d checked_arks=%d",
                self.stats["last_reconciliation_mode"], totals["incomplete"], totals["checked"],
            )
        self.stats.update(
            {
                "last_run_page_size": self.page_size,
                "last_reconciliation_at": _now(),
                "last_reconciliation_checked": totals["checked"],
                "last_reconciliation_advanced": totals["advanced"],
                "last_reconciliation_waiting": totals["waiting"],
                "last_reconciliation_incomplete": totals["incomplete"],
                "last_reconciliation_repaired": totals["repaired"],
                "last_reconciliation_purged": totals["purged"],
                "last_reconciliation_failed": totals["failed"] + promotion_failures,
                "last_reconciliation_unique_cids": len(unique_cids),
                "last_reconciliation_batches": batch_count,
                "last_reconciliation_status_seconds": status_latency_ms / 1000,
                "last_replication_promotions_accepted": int(self.stats.get("last_replication_promotions", 0) or 0),
                "last_replication_confirmed_cids": confirmed_cids,
                "last_replication_pending_cids": max(len(observed) - confirmed_cids, 0),
                "last_replication_batch_latency_ms": status_latency_ms + promotion_latency_ms,
                "last_replication_assigned_target": assigned_target,
                "last_replication_queued_cids": queued_cids,
                "last_replication_pinning_cids": pinning_cids,
                "last_replication_remote_cids": remote_cids,
                "last_replication_error_cids": error_cids,
                "last_replication_pressure_percent": round(pressure_percent, 1),
                "last_replication_effective_promotion_batch_size": self._effective_promotion_batch_size,
            }
        )
        logger.debug(
            "Replication cycle mode=%s arks=%s observed_cids=%s assigned_target=%s pinned=%s remote=%s queued=%s pinning=%s batches=%s promotions_requested=%s promotions_accepted=%s durable_arks=%s waiting=%s transient_deferred=%s status_latency_ms=%s promotion_latency_ms=%s pressure=%.1f%% promotion_budget=%s",
            self.stats["last_reconciliation_mode"], len(first) + len(durability), len(unique_cids),
            assigned_target, confirmed_cids, remote_cids, queued_cids, pinning_cids,
            batch_count, self.stats.get("last_replication_promotion_requested", 0),
            self.stats.get("last_replication_promotions", 0), totals["purged"],
            totals["waiting"], totals["failed"] + promotion_failures, status_latency_ms, promotion_latency_ms,
            pressure_percent, self._effective_promotion_batch_size,
        )
        # A fully observed page that confirmed durability can keep its start deadline.
        # Incomplete observations or Store pressure need the full pause after work.
        productive_page = (
            page.full and totals["checked"] == len(durability)
            and totals["purged"] > 0
            and not (totals["failed"] or totals["incomplete"] or promotion_failures or error_cids)
        )
        if self._stage == ProcessingStage.REPLICATION and (durability or read_ahead):
            if productive_page and totals["purged"] == len(durability) and not pressured_cids:
                self._next_maintenance_poll = deadline
            else:
                # A lock miss or a concurrent edit invalidates speculative work.
                if pending is not None:
                    pending.result()
                    pending = None
                self._next_maintenance_poll = monotonic() + self._maintenance_pause()
        elif durability and not productive_page:
            self._next_maintenance_poll = monotonic() + self.maintenance_cycle_seconds
        self._finish(page.started, before)
        # Publish a single snapshot so the heartbeat never mixes partial cycles.
        if self._stage is not None:
            self._completed_stats = self.stats.copy()
        return pending

    def next_wake_plan(self, runtime: dict[str, Any]) -> tuple[float, str] | None:
        """Return a bounded, due-aware sleep decision for the worker loop."""
        if self._stage == ProcessingStage.REPLICATION:
            return self._maintenance_delay(), "maintenance_paced"
        db = SessionLocal()()
        try:
            repository = ARKRepository(db)
            due = repository.get_reconciliation_candidates(1, int(ProcessingStage.AVAILABILITY))
            if due:
                return 0, "continue_due_work"
            if self._stage == ProcessingStage.AVAILABILITY:
                # A due durability row must never wake this loop.
                return self.idle_sleep_seconds, "availability_idle"
            if repository.get_reconciliation_candidates(1, int(ProcessingStage.REPLICATION)):
                delay = self._maintenance_delay()
                return delay, "maintenance_paced"
            next_due = repository.get_next_reconciliation_action_at()
        finally:
            db.close()
        if next_due is None:
            return self.idle_sleep_seconds, "idle_no_work"
        delay = max(int((next_due - _now()).total_seconds()), 0)
        return min(delay, self.idle_sleep_seconds), "sleeping_until_due"


class ChainPublisherWorker(_Stats):
    """Publish only availability-qualified metadata to the blockchain."""

    def __init__(
        self,
        corelib_client: DARKCoreClient,
        page_size: int = 20,
        rpc_batch_size: int = 50,
        max_retries: int = 5,
        backoff_base: float = 2.0,
    ):
        self.corelib_client = corelib_client
        self.page_size = max(int(page_size), 1)
        self.rpc_batch_size = min(max(int(rpc_batch_size), 1), self.page_size)
        self.max_retries = max(int(max_retries), 1)
        self.backoff_base = float(backoff_base)
        self._init_stats()

    def _chain_matches(self, naan: str, name: str, target: str, cid: str) -> bool:
        try:
            current = self.corelib_client.get_ark(naan, name)
        except ARKNotFoundError:
            return False
        return bool(current and current.url == target and current.cid == cid)

    def _reconcile_failed_identity(self, repo: ARKRepository, ark: str) -> bool:
        """Check identity only after failure; retain the original job authority.

        A successful read proves ownership loss. RPC uncertainty never does.
        Permanent failures remain visible and cannot silently run as a successor.
        """
        record = repo.get_by_ark(ark)
        if record is None:
            return False
        try:
            authority = self.corelib_client.get_authority_by_uuid(record.authority_id)
            naan, name = parse_ark(ark)
            try:
                current = self.corelib_client.get_ark(naan, name)
            except ARKNotFoundError:
                current = None
            changed = current is not None and current.owner.lower() != authority.wallet_address.lower()
            if changed or not authority.active:
                reason = 'ownership changed; original job is obsolete' if changed else 'authority inactive; original job cannot publish'
                repo.mark_processing_failed(ark, reason, int(ProcessingErrorCode.CHAIN_STATE_CONFLICT), is_permanent=True)
                self.stats['total_permanent_failures'] += 1
                self._error(ark, reason)
                return True
            if not self.corelib_client.is_authorized_for_naan(record.authority_id, naan):
                repo.mark_processing_failed(ark, 'NAAN permission revoked; administrative authorization required',
                    int(ProcessingErrorCode.AUTHORIZATION_FAILED), is_permanent=True)
                self.stats['total_permanent_failures'] += 1
                return True
        except AuthorityNotFoundError:
            repo.mark_processing_failed(ark, 'Original authority no longer exists',
                int(ProcessingErrorCode.AUTHORITY_NOT_FOUND), is_permanent=True)
            self.stats['total_permanent_failures'] += 1
            return True
        except Exception:
            repo.defer_processing_retry(ark, 'Ownership reconciliation unavailable; outcome remains unknown',
                int(ProcessingErrorCode.CHAIN_RPC_UNAVAILABLE))
            self.stats['total_deferred'] += 1
            return True
        return False

    def _record_failure(self, repo: ARKRepository, ark: str, exc: Exception) -> None:
        if self._reconcile_failed_identity(repo, ark):
            return
        message = f"blockchain publish failed: {exc}"
        if isinstance(exc, (AuthorityNotFoundError, AuthorizationError)):
            code = (
                ProcessingErrorCode.AUTHORITY_NOT_FOUND
                if isinstance(exc, AuthorityNotFoundError)
                else ProcessingErrorCode.AUTHORIZATION_FAILED
            )
            repo.mark_processing_failed(ark, message, int(code), is_permanent=True)
            self.stats["total_permanent_failures"] += 1
        elif _is_infrastructure_error(exc):
            repo.defer_processing_retry(
                ark, message, int(ProcessingErrorCode.CHAIN_RPC_UNAVAILABLE)
            )
            self.stats["total_deferred"] += 1
        else:
            repo.mark_processing_failed(
                ark, message, int(ProcessingErrorCode.CHAIN_REVERTED), is_permanent=True
            )
            self.stats["total_permanent_failures"] += 1
        self._error(ark, message)

    def _pipeline_item_is_current(self, repo: ARKRepository, item: dict[str, Any]) -> bool:
        """Apply results only to the exact payload submitted by this pipeline."""
        current = repo.get_by_ark(item["ark"])
        metadata = repo.get_metadata_by_ark_id(current.id) if current is not None else None
        return bool(
            current is not None
            and current.authority_id == item["authority_id"]
            and current.state == item["state"]
            and current.target == item["target"]
            and current.processing_stage == int(ProcessingStage.CHAIN)
            and metadata is not None
            and metadata.level1_cid == item["cid"]
        )

    def _finalize_pipeline_confirmation(
        self, repo: ARKRepository, item: dict[str, Any]
    ) -> bool:
        """Persist confirmation only while the submitted payload remains current."""
        if not self._pipeline_item_is_current(repo, item):
            return False
        state = item["state"]
        expected_state = state.value if isinstance(state, ARKState) else state
        repo.update_to_published(item["ark"], expected_states=(expected_state,))
        return True

    def _handle_pipeline_result(
        self, repo: ARKRepository, item: dict[str, Any], result: ARKPublishResult
    ) -> bool:
        """Apply a pipeline result without mistaking an uncertain RPC result for a revert.

        A pipeline may intentionally skip later operations after a send or
        receipt uncertainty to preserve nonce order.  Such a result says
        nothing about the semantic state of its ARK: the previous submission
        can already be on chain.  First reconcile the exact on-chain value;
        otherwise defer it without consuming the retry budget.
        """
        if not self._pipeline_item_is_current(repo, item):
            return False
        if result.status == "confirmed":
            return self._finalize_pipeline_confirmation(repo, item)

        if self._reconcile_failed_identity(repo, item["ark"]):
            return False
        naan, name = parse_ark(item["ark"])
        try:
            if self._chain_matches(naan, name, item["target"], item["cid"]):
                logger.debug("reconciled successful pipeline write for %s", item["ark"])
                return self._finalize_pipeline_confirmation(repo, item)
        except Exception as exc:
            # We cannot safely classify a result while the chain is unreadable.
            message = f"blockchain publication reconciliation failed: {exc}"
            repo.defer_processing_retry(
                item["ark"], message, int(ProcessingErrorCode.CHAIN_RPC_UNAVAILABLE)
            )
            self.stats["total_deferred"] += 1
            self._error(item["ark"], message)
            return False

        message = result.error or f"blockchain pipeline result was {result.status}"
        if result.status == "reverted":
            self._record_failure(repo, item["ark"], RuntimeError(message))
            return False

        # ``not_sent``, ``send_failed``, ``ambiguous`` and an unexpected
        # pipeline failure are operational outcomes.  They must remain
        # retryable: marking them CHAIN_REVERTED loses otherwise valid ARKs.
        deferred_message = f"blockchain pipeline {result.status}: {message}"
        repo.defer_processing_retry(
            item["ark"], deferred_message, int(ProcessingErrorCode.CHAIN_RPC_UNAVAILABLE)
        )
        self.stats["total_deferred"] += 1
        self._error(item["ark"], deferred_message)
        return False

    def publish_single_ark(self, ark: str) -> bool:
        with acquire_ark_lock(ark) as db:
            if db is None:
                return False
            repo = ARKRepository(db)
            try:
                record = repo.get_by_ark(ark)
                if (
                    record is None
                    or record.state not in (ARKState.DRAFT, ARKState.UPDATE)
                    or record.processing_stage != int(ProcessingStage.CHAIN)
                    or not _ready_for_processing(record, _now())
                ):
                    return False
                if not get_settings().authority_is_assigned(record.authority_id):
                    repo.mark_processing_failed(ark, 'Authority not assigned to this Minter', int(ProcessingErrorCode.AUTHORITY_NOT_FOUND), is_permanent=True)
                    db.commit()
                    return False
                metadata = repo.get_metadata_by_ark_id(record.id)
                if metadata is None or not metadata.level1_cid or not metadata.original_cid:
                    raise ValueError("both metadata CIDs are required for chain publication")
                naan, name = parse_ark(ark)
                state, authority_id, target, level1_cid = (
                    record.state,
                    record.authority_id,
                    record.target,
                    metadata.level1_cid,
                )
                db.commit()
                try:
                    if state == ARKState.DRAFT:
                        self.corelib_client.create_ark(
                            uuid=authority_id,
                            naan=naan,
                            name=name,
                            url=target,
                            cid=level1_cid,
                            fetch_result=False,
                        )
                    else:
                        self.corelib_client.update_ark(
                            uuid=authority_id,
                            naan=naan,
                            name=name,
                            url=target,
                            cid=level1_cid,
                            fetch_result=False,
                        )
                except Exception as exc:
                    # Never reconcile a stale owner job as the successor.
                    if self._reconcile_failed_identity(repo, ark):
                        db.commit()
                        return False
                    # The chain operation can be accepted while its HTTP/RPC reply is lost.
                    if not self._chain_matches(naan, name, target, level1_cid):
                        raise exc
                    logger.debug("reconciled successful chain write for %s", ark)
                current = db.query(ARKRecord).filter_by(id=record.id).with_for_update().one()
                current_metadata = repo.get_metadata_by_ark_id(current.id)
                if (
                    current.state != state
                    or current.processing_stage != int(ProcessingStage.CHAIN)
                    or current_metadata is None
                    or current_metadata.level1_cid != level1_cid
                ):
                    return False
                expected_state = state.value if isinstance(state, ARKState) else state
                repo.update_to_published(ark, expected_states=(expected_state,))
                db.commit()
                return True
            except Exception as exc:
                db.rollback()
                self._record_failure(repo, ark, exc)
                db.commit()
                return False

    def run_publish_cycle(self, effective_page_size: Optional[int] = None) -> None:
        started, before = self._start()
        page_size = max(int(effective_page_size or self.page_size), 1)
        db = SessionLocal()()
        try:
            repo = ARKRepository(db)
            items = []
            for record in repo.get_chain_publication_inputs(page_size):
                ark = f"ark:{record.naan}/{record.name}"
                naan, name = parse_ark(ark)
                action = "create" if record.state == ARKState.DRAFT else "update"
                items.append(
                    {
                        "ark": ark,
                        "authority_id": record.authority_id,
                        "state": record.state,
                        "target": record.target,
                        "cid": record.level1_cid,
                        "action": action,
                        "operation": ARKPublishOperation(
                            ref=ark,
                            action=action,
                            naan=naan,
                            name=name,
                            url=record.target,
                            cid=record.level1_cid,
                        ),
                    }
                )
        finally:
            db.close()
        self.stats["last_run_page_size"] = page_size

        grouped = defaultdict(list)
        for item in items:
            grouped[item["authority_id"]].append(item)

        for authority_id, group in grouped.items():
            if not get_settings().authority_is_assigned(authority_id):
                for item in group:
                    with acquire_ark_lock(item['ark']) as result_db:
                        if result_db is not None:
                            result_repo = ARKRepository(result_db)
                            current = result_repo.get_by_ark(item['ark'])
                            if current and current.authority_id == authority_id:
                                result_repo.mark_processing_failed(item['ark'], 'Authority not assigned to this Minter',
                                    int(ProcessingErrorCode.AUTHORITY_NOT_FOUND), is_permanent=True)
                                result_db.commit()
                continue
            # A worker page can hold 100 ARKs, while each authority's nonce
            # pipeline is deliberately capped at 50.  For one authority that
            # produces two RPC pipelines of 50; multiple authorities retain
            # their required independent signer/nonces.
            for start in range(0, len(group), self.rpc_batch_size):
                rpc_group = group[start : start + self.rpc_batch_size]
                operations = [item["operation"] for item in rpc_group]
                logger.debug(
                    "Submitting chain RPC pipeline authority=%s records=%s page=%s rpc_batch=%s offset=%s",
                    authority_id,
                    len(rpc_group),
                    page_size,
                    self.rpc_batch_size,
                    start,
                )
                try:
                    results = self.corelib_client.publish_ark_operations(
                        uuid=authority_id,
                        operations=operations,
                        pipeline_size=self.rpc_batch_size,
                    )
                    results_by_ref = {result.ref: result for result in results}
                except Exception as exc:
                    logger.error("Pipeline publish failed for authority %s: %s", authority_id, exc)
                    results_by_ref = {
                        item["ark"]: ARKPublishResult(
                            ref=item["ark"],
                            action=item["action"],
                            status="failed",
                            error=str(exc),
                        )
                        for item in rpc_group
                    }

                for item in rpc_group:
                    self.stats["total_processed"] += 1
                    result = results_by_ref.get(item["ark"])
                    if result is None:
                        result = ARKPublishResult(
                            ref=item["ark"],
                            action=item["action"],
                            status="ambiguous",
                            error="Missing pipeline result from core-lib",
                        )
                    if result.status == "confirmed":
                        with acquire_ark_lock(item["ark"]) as result_db:
                            if result_db is None:
                                self.stats["total_failed"] += 1
                                continue
                            result_repo = ARKRepository(result_db)
                            if not self._finalize_pipeline_confirmation(result_repo, item):
                                self.stats["total_failed"] += 1
                                continue
                            result_db.commit()
                        self.stats["total_succeeded"] += 1
                    else:
                        with acquire_ark_lock(item["ark"]) as result_db:
                            if result_db is not None:
                                result_repo = ARKRepository(result_db)
                                if self._handle_pipeline_result(result_repo, item, result):
                                    result_db.commit()
                                    self.stats["total_succeeded"] += 1
                                    continue
                                result_db.commit()
                        self.stats["total_failed"] += 1
        self._finish(started, before)


class ARKPublisher(_Stats):
    """Single-process façade for local development; deployment runs three workers."""

    def __init__(
        self,
        corelib_client: DARKCoreClient,
        metadata_storage: MetadataStorage,
        page_size: int = 20,
        max_retries: int = 5,
        backoff_base: float = 2.0,
    ):
        self.metadata_worker = MetadataPersistenceWorker(
            metadata_storage, page_size, 1, max_retries, backoff_base
        )
        self.replication_worker = ReplicationReconciliationWorker(
            metadata_storage=metadata_storage,
            page_size=page_size,
            concurrency=1,
            first_pin_recheck_seconds=get_settings().replication_first_pin_recheck_seconds,
            first_pin_second_recheck_seconds=get_settings().replication_first_pin_second_recheck_seconds,
            first_pin_max_recheck_seconds=get_settings().replication_first_pin_max_recheck_seconds,
            durability_recheck_seconds=300,
            durability_second_recheck_seconds=900,
            durability_max_recheck_seconds=3600,
        )
        self.chain_worker = ChainPublisherWorker(
            corelib_client=corelib_client,
            page_size=page_size,
            rpc_batch_size=min(50, page_size),
            max_retries=max_retries,
            backoff_base=backoff_base,
        )
        self._init_stats()

    def publish_single_ark(self, ark_id: str) -> bool:
        self.metadata_worker.persist_single_ark(ark_id)
        self.replication_worker._reconcile(ark_id)
        return self.chain_worker.publish_single_ark(ark_id)

    def run_publish_cycle(self) -> None:
        self.metadata_worker.run_publish_cycle()
        self.replication_worker.run_publish_cycle()
        self.chain_worker.run_publish_cycle()
