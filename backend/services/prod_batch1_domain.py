"""Layer 2 domain logic, real cryptography, resilience, and CloudEvents 1.0 for Batch 1 (R02-F01..F05)."""

from __future__ import annotations

import base64
from collections import deque
from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import hmac
import json
import os
import secrets
import time
from typing import Any

from cryptography.hazmat.primitives.ciphers.aead import AESGCM

from core.prod_auth_guard import derive_aes256_key, get_validated_signing_secret

# Strict per-tenant resilience state (never global cross-tenant degraded singletons)
_DEGRADED_TENANTS: set[str] = set()
_CIRCUIT_FAILURES: dict[str, deque[float]] = {}
_RATE_BUCKETS: dict[str, tuple[float, float]] = {}

CIRCUIT_FAILURE_THRESHOLD = 5
CIRCUIT_WINDOW_SECONDS = 30.0
RATE_BUCKET_CAPACITY = 60.0
RATE_BUCKET_REFILL_PER_SEC = 10.0


def reset_resilience_state() -> None:
    """Reset in-process resilience windows for deterministic testing."""
    _DEGRADED_TENANTS.clear()
    _CIRCUIT_FAILURES.clear()
    _RATE_BUCKETS.clear()


def set_tenant_degraded(tenant_id: str, degraded: bool) -> None:
    if degraded:
        _DEGRADED_TENANTS.add(tenant_id)
    else:
        _DEGRADED_TENANTS.discard(tenant_id)


def record_tenant_pool_failure(tenant_id: str, *, now: float | None = None) -> bool:
    """Record a downstream pool failure; returns True if circuit breaker is now open."""
    ts = now if now is not None else time.monotonic()
    bucket = _CIRCUIT_FAILURES.setdefault(tenant_id, deque())
    cutoff = ts - CIRCUIT_WINDOW_SECONDS
    while bucket and bucket[0] < cutoff:
        bucket.popleft()
    bucket.append(ts)
    if len(bucket) >= CIRCUIT_FAILURE_THRESHOLD:
        _DEGRADED_TENANTS.add(tenant_id)
        return True
    return False


def is_tenant_degraded(tenant_id: str) -> bool:
    return tenant_id in _DEGRADED_TENANTS


def consume_rate_token(
    tenant_id: str,
    feature_id: str,
    *,
    capacity: float = RATE_BUCKET_CAPACITY,
    refill_per_sec: float = RATE_BUCKET_REFILL_PER_SEC,
) -> tuple[bool, float]:
    """Per-tenant adaptive token-bucket rate limiter. Returns (allowed, retry_after_sec)."""
    key = f"{tenant_id}:{feature_id}"
    now = time.monotonic()
    tokens, last_ts = _RATE_BUCKETS.get(key, (capacity, now))
    elapsed = max(0.0, now - last_ts)
    tokens = min(capacity, tokens + elapsed * refill_per_sec)
    if tokens < 1.0:
        _RATE_BUCKETS[key] = (tokens, now)
        retry_after = max(0.1, (1.0 - tokens) / max(refill_per_sec, 0.001))
        return False, round(retry_after, 2)
    _RATE_BUCKETS[key] = (tokens - 1.0, now)
    return True, 0.0


def canonical_sha256(payload: Any) -> str:
    """Deterministic SHA-256 hex digest over canonical JSON."""
    raw = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def compute_audit_checksum(
    tenant_id: str,
    feature_id: str,
    record_id: str,
    version: int,
    payload: dict[str, Any],
    *,
    prev_checksum: str = "GENESIS",
) -> str:
    """Tamper-evident HMAC-SHA256 audit checksum bound to tenant, record, version, and previous link."""
    secret = get_validated_signing_secret()
    body = json.dumps(
        {
            "tenant_id": tenant_id,
            "feature_id": feature_id,
            "record_id": record_id,
            "version": version,
            "prev_checksum": prev_checksum,
            "payload_sha256": canonical_sha256(payload),
        },
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return hmac.new(secret, body, hashlib.sha256).hexdigest()


def encrypt_aes256_gcm(purpose: str, plaintext: bytes, aad: bytes) -> tuple[str, str]:
    """Encrypt bytes using real AES-256-GCM; returns (ciphertext_b64, nonce_b64)."""
    key = derive_aes256_key(purpose)
    nonce = os.urandom(12)
    ciphertext = AESGCM(key).encrypt(nonce, plaintext, aad)
    return (
        base64.b64encode(ciphertext).decode("ascii"),
        base64.b64encode(nonce).decode("ascii"),
    )


def decrypt_aes256_gcm(purpose: str, ciphertext_b64: str, nonce_b64: str, aad: bytes) -> bytes:
    """Decrypt AES-256-GCM ciphertext with authenticated associated data."""
    key = derive_aes256_key(purpose)
    ciphertext = base64.b64decode(ciphertext_b64.encode("ascii"))
    nonce = base64.b64decode(nonce_b64.encode("ascii"))
    return AESGCM(key).decrypt(nonce, ciphertext, aad)


def sign_webhook_payload(payload: dict[str, Any]) -> str:
    """Sign outbound webhook payload using HMAC-SHA256 from validated env secret."""
    secret = get_validated_signing_secret()
    raw = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hmac.new(secret, raw, hashlib.sha256).hexdigest()


def verify_webhook_signature(payload: dict[str, Any], signature: str) -> bool:
    """Constant-time verification of HMAC-SHA256 webhook signature."""
    expected = sign_webhook_payload(payload)
    return hmac.compare_digest(expected, signature)


def validate_dag_kahn(nodes: list[str], edges: list[tuple[str, str]]) -> list[str]:
    """Kahn's topological sort validating an acyclic DAG; raises ValueError on cycles or unknown nodes."""
    unique_nodes = list(dict.fromkeys(nodes))
    node_set = set(unique_nodes)
    indegree: dict[str, int] = {n: 0 for n in unique_nodes}
    adj: dict[str, list[str]] = {n: [] for n in unique_nodes}

    for src, dst in edges:
        if src not in node_set or dst not in node_set:
            raise ValueError(f"DAG edge ({src} -> {dst}) references undeclared node")
        adj[src].append(dst)
        indegree[dst] += 1

    queue = deque(sorted(n for n, deg in indegree.items() if deg == 0))
    order: list[str] = []
    while queue:
        cur = queue.popleft()
        order.append(cur)
        for nxt in sorted(adj[cur]):
            indegree[nxt] -= 1
            if indegree[nxt] == 0:
                queue.append(nxt)

    if len(order) != len(unique_nodes):
        raise ValueError("Cyclic DAG detected: topological ordering does not exist")
    return order


def build_cloudevent(
    event_type: str,
    source: str,
    tenant_id: str,
    subject: str,
    data: dict[str, Any],
) -> dict[str, Any]:
    """Build a CloudEvents 1.0 structured JSON envelope."""
    return {
        "specversion": "1.0",
        "id": f"evt_{secrets.token_hex(8)}",
        "type": event_type,
        "source": source,
        "subject": subject,
        "tenantid": tenant_id,
        "time": datetime.now(timezone.utc).isoformat(),
        "datacontenttype": "application/json",
        "data": data,
    }


def build_ses2_fallback_envelope(
    owner_code: str,
    correlation_id: str,
    detail: str,
) -> dict[str, Any]:
    """Build [SES-2] deterministic degraded-fallback envelope."""
    return {
        "code": f"{owner_code}_PROVIDER_UNAVAILABLE",
        "retryable": True,
        "degraded_fallback_used": True,
        "correlation_id": correlation_id,
        "detail": detail,
    }


@dataclass(frozen=True)
class ProsodyClockResult:
    lamport_clock: int
    vector_clock: dict[str, int]


def reconcile_prosody_clocks(
    current_lamport: int,
    current_vector: dict[str, int],
    actor_id: str,
    incoming_lamport: int = 0,
) -> ProsodyClockResult:
    """Conflict-free Lamport + vector-clock merge for R02-F03 prosody timelines."""
    next_lamport = max(current_lamport, incoming_lamport) + 1
    merged = dict(current_vector)
    merged[actor_id] = merged.get(actor_id, 0) + 1
    return ProsodyClockResult(lamport_clock=next_lamport, vector_clock=merged)
