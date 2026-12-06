"""Chain authorization for mutations and local ARK reservations."""

import logging
from collections.abc import Mapping
from functools import lru_cache
from time import monotonic
from uuid import uuid4

from dark_core_lib.exceptions import ARKNotFoundError, AuthorityNotFoundError
from dark_core_lib.services import AuthorityService
from fastapi import Depends, HTTPException, Request
from requests import exceptions as transport
from web3 import Web3
from web3.exceptions import Web3RPCError

from app.config import get_settings
from app.dependencies import get_corelib_client
from app.middleware.auth import require_authority_identity
from app.utils.auth_cache import get_auth_cache
from app.utils.error_headers import AUTHORIZATION_FAILED, dark_error_headers, dark_http_exception

logger = logging.getLogger(__name__)
RPC_TIMEOUT_SECONDS = 2
RETRY_WINDOW_SECONDS = 3

# Besu reuses these numeric codes for unrelated failures. Retry only exact
# code/message pairs that identify a temporary failure of this latest-state read.
_TRANSIENT_RPC_ERRORS = {
    (-32603, "Timeout expired"),
    (-32008, "Initial sync is still in progress"),
    (-32000, "World state unavailable"),
}
_SAFE_RPC_ERRORS = _TRANSIENT_RPC_ERRORS | {
    (-32603, "Internal error"),
    (-32602, "Invalid params"),
    (-32601, "Method not found"),
    (-32604, "Method not enabled"),
    (-32000, "Transaction processing could not be completed due to an exception"),
    (3, "Execution reverted"),
}
_RPC_MESSAGES = {(code, message.casefold()): message for code, message in _SAFE_RPC_ERRORS}


@lru_cache(maxsize=1)
def _authority_reader(client):
    # Cache the transport, never the decision. Isolate its short timeout and
    # explicit retry policy from the shared provider used for transactions.
    w3 = Web3(Web3.HTTPProvider(client.config.rpc_url, request_kwargs={"timeout": RPC_TIMEOUT_SECONDS},
                                exception_retry_configuration=None))
    contract = w3.eth.contract(address=client.authority_contract.address,
                               abi=client.authority_contract.abi)
    return AuthorityService(w3, contract, client.config).get


def get_authority_reader(client=Depends(get_corelib_client)):
    return lambda authority_id: _authority_reader(client)(authority_id)


def _rpc_diagnostic(cause):
    if not isinstance(cause, Web3RPCError):
        return None, None
    response = cause.rpc_response
    error = response.get("error") if isinstance(response, Mapping) else None
    if not isinstance(error, Mapping):
        return None, "RPC error response unavailable"
    code = error.get("code")
    if type(code) is not int or not -(2**31) <= code < 2**31:
        code = None
    message = error.get("message")
    normalized = message.strip().casefold() if isinstance(message, str) else ""
    # RPC error text and data can contain revert payloads or internal URLs.
    # Emit only canonical node messages and discard free-form diagnostics.
    if code == 3 and normalized.startswith("execution reverted:"):
        return code, "Execution reverted"
    return code, _RPC_MESSAGES.get((code, normalized), "Unrecognized RPC message (omitted)")


def _is_transient(cause, rpc_diagnostic, *, checking_reservation):
    if isinstance(cause, Web3RPCError):
        # This pre-reservation read cannot have allocated an identifier.
        if checking_reservation and rpc_diagnostic == (-32603, "Internal error"):
            return True
        return rpc_diagnostic in _TRANSIENT_RPC_ERRORS
    if isinstance(cause, transport.HTTPError):
        return cause.response is not None and cause.response.status_code in {429, 502, 503, 504}
    if isinstance(cause, transport.SSLError):
        return False
    return isinstance(cause, (TimeoutError, ConnectionError, transport.Timeout, transport.ConnectionError))


def _live_authority(lookup, authority_id, method, *, checking_reservation=False):
    started = monotonic()
    request_id = None
    for attempt in (1, 2):
        try:
            return lookup(authority_id)
        except AuthorityNotFoundError as exc:
            raise HTTPException(403, "AUTHORITY_NOT_FOUND") from exc
        except Exception as exc:
            cause = exc.__cause__ or exc
            diagnostic = _rpc_diagnostic(cause)
            transient = _is_transient(cause, diagnostic, checking_reservation=checking_reservation)
            elapsed = monotonic() - started
            retrying = transient and attempt == 1 and elapsed < RETRY_WINDOW_SECONDS
            request_id = request_id or uuid4().hex
            logger.warning(
                "Authority lookup failed request_id=%s method=%s exception_type=%s "
                "cause_type=%s elapsed_ms=%.1f attempts=%d rpc_code=%s rpc_message=%r retrying=%s",
                request_id, method, type(exc).__name__,
                type(exc.__cause__).__name__ if exc.__cause__ is not None else "-",
                elapsed * 1000, attempt, *diagnostic, retrying,
            )
            if retrying:
                continue
            headers = dark_error_headers("AUTHORITY_STATUS_UNAVAILABLE", transient)
            headers["X-Request-ID"] = request_id
            raise HTTPException(503, "AUTHORITY_STATUS_UNAVAILABLE", headers=headers) from exc


def require_assigned_identity(identity: dict = Depends(require_authority_identity)):
    if not get_settings().authority_is_assigned(identity['authority_id']):
        raise HTTPException(403, 'AUTHORITY_NOT_ASSIGNED_TO_MINTER')
    return identity


def require_reservation_permission(lookup, authority_id: str, naan: str) -> None:
    cache = get_auth_cache()
    _, authorized = cache.get(authority_id, naan)
    if authorized:
        return

    authority = _live_authority(lookup, authority_id, "POST", checking_reservation=True)
    if not authority.active:
        raise HTTPException(403, "AUTHORITY_INACTIVE")
    # get_authority returns the current NAAN list with the active flag.
    if naan not in authority.naans:
        raise dark_http_exception(
            status_code=403,
            detail=f"Authority {authority_id} not authorized for NAAN {naan}",
            error_code=AUTHORIZATION_FAILED,
            retryable=False,
        )

    # Only a successful chain read grants a new fixed TTL.
    cache.set(authority_id, naan, True)


def require_mutation_identity(request: Request, identity: dict = Depends(require_assigned_identity),
                              lookup=Depends(get_authority_reader)):
    # PUT payloads are published asynchronously: the contract checks their signer.
    # Local tombstones and administrative retry have no such check.
    if request.method in {'POST', 'DELETE'}:
        authority = _live_authority(lookup, identity['authority_id'], request.method)
        if not authority.active:
            raise HTTPException(403, 'AUTHORITY_INACTIVE')
    return identity


def require_current_owner(client, authority_id, naan, name, allow_missing=False):
    """Verify local-only actions. Never grant permissions or change job identity."""
    try:
        authority = client.get_authority_by_uuid(authority_id)
        if not authority.active:
            raise HTTPException(403, 'AUTHORITY_INACTIVE')
        try:
            current = client.get_ark(naan, name)
        except ARKNotFoundError:
            if allow_missing:
                return
            raise HTTPException(409, 'CHAIN_RECORD_MISSING')
        if current.owner.lower() != authority.wallet_address.lower():
            raise HTTPException(403, 'CHAIN_OWNER_CHANGED')
        if not client.is_authorized_for_naan(authority_id, naan):
            raise HTTPException(403, 'NAAN_PERMISSION_REVOKED')
        return current
    except HTTPException:
        raise
    except Exception:
        raise HTTPException(503, 'OWNERSHIP_CHECK_UNAVAILABLE')
