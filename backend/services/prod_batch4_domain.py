"""Layer 2 domain logic and real AES-256-GCM / HMAC-SHA256 crypto for Batch 4 (R02-F16..R02-F20)."""

from __future__ import annotations

import base64
import hashlib
import hmac
import os
from typing import Any

from cryptography.hazmat.primitives.ciphers.aead import AESGCM

from core.prod_auth_guard import get_validated_signing_secret
from services.prod_batch1_domain import (
    build_cloudevent,
    build_ses2_fallback_envelope,
    canonical_sha256,
    compute_audit_checksum,
    consume_rate_token,
    is_tenant_degraded,
    record_tenant_pool_failure,
    reset_resilience_state,
    set_tenant_degraded,
)

__all__ = [
    "build_cloudevent",
    "build_ses2_fallback_envelope",
    "canonical_sha256",
    "compute_audit_checksum",
    "compute_billing_overage_cents",
    "compute_onboarding_pct",
    "compute_partition_bucket",
    "consume_rate_token",
    "decrypt_vault_aesgcm",
    "encrypt_vault_aesgcm",
    "is_tenant_degraded",
    "issue_sdk_grant_digest",
    "record_tenant_pool_failure",
    "reset_resilience_state",
    "set_tenant_degraded",
    "verify_stripe_hmac_sig",
]


def issue_sdk_grant_digest(tenant_id: str, contract_version: str, scope: str) -> str:
    """Compute HMAC-SHA256 digest for a frozen SDK API grant (never stores raw secret)."""
    secret = get_validated_signing_secret()
    msg = f"sdk:grant:v1:{tenant_id}:{contract_version}:{scope}".encode("utf-8")
    return hmac.new(secret, msg, hashlib.sha256).hexdigest()


def compute_partition_bucket(
    tenant_id: str, window_key: str, *, num_buckets: int = 64
) -> tuple[int, str]:
    """Deterministic SHA-256 tenant-hash + time-range partition key assignment."""
    if num_buckets < 1:
        raise ValueError("num_buckets must be >= 1")
    digest = hashlib.sha256(f"part:{tenant_id}".encode("utf-8")).digest()
    bucket = int.from_bytes(digest[:4], "big") % num_buckets
    return bucket, f"p{bucket:03d}_{window_key}"


def _derive_tenant_aes_key(tenant_id: str) -> bytes:
    """Derive 256-bit tenant-scoped AESGCM key via HMAC-SHA256 from validated env secret."""
    secret = get_validated_signing_secret()
    return hmac.new(
        secret, f"e2ee:aes256gcm:v1:{tenant_id}".encode("utf-8"), hashlib.sha256
    ).digest()


def encrypt_vault_aesgcm(
    tenant_id: str, record_id: str, plaintext: str
) -> dict[str, str]:
    """Encrypt secret payload with AES-256-GCM and AAD bound to tenant_id:record_id."""
    key = _derive_tenant_aes_key(tenant_id)
    nonce = os.urandom(12)
    aad = f"{tenant_id}:{record_id}".encode("utf-8")
    ct = AESGCM(key).encrypt(nonce, plaintext.encode("utf-8"), aad)
    return {
        "ciphertext_b64": base64.b64encode(ct).decode("ascii"),
        "nonce_b64": base64.b64encode(nonce).decode("ascii"),
        "aad_sha256": hashlib.sha256(aad).hexdigest(),
        "ciphertext_sha256": hashlib.sha256(ct).hexdigest(),
    }


def decrypt_vault_aesgcm(
    tenant_id: str, record_id: str, ciphertext_b64: str, nonce_b64: str
) -> str:
    """Decrypt AES-256-GCM vault payload verifying AAD bound to tenant_id:record_id."""
    key = _derive_tenant_aes_key(tenant_id)
    nonce = base64.b64decode(nonce_b64.encode("ascii"))
    ct = base64.b64decode(ciphertext_b64.encode("ascii"))
    aad = f"{tenant_id}:{record_id}".encode("utf-8")
    return AESGCM(key).decrypt(nonce, ct, aad).decode("utf-8")


_ALLOWED_TRANSITIONS: dict[str, frozenset[str]] = {
    "draft": frozenset({"imported", "archived"}),
    "imported": frozenset({"verified", "archived"}),
    "verified": frozenset({"completed", "archived"}),
    "completed": frozenset({"archived"}),
    "archived": frozenset(),
}


def compute_onboarding_pct(
    steps: list[dict[str, Any]], current_status: str, next_status: str | None = None
) -> int:
    """Validate optional progressive disclosure transition and return completion percentage."""
    if next_status is not None and next_status != current_status:
        allowed = _ALLOWED_TRANSITIONS.get(current_status, frozenset())
        if next_status not in allowed:
            raise ValueError(
                f"Invalid onboarding transition: {current_status} -> {next_status}"
            )
    if not steps:
        return 0
    done = sum(1 for s in steps if bool(s.get("completed", False)))
    return int(round((done / len(steps)) * 100))


_INCLUDED_UNITS: dict[str, int] = {
    "free": 1000,
    "pro": 50000,
    "team": 250000,
    "enterprise": 2000000,
}

_UNIT_PRICE_CENTS: dict[str, int] = {
    "free": 2,
    "pro": 1,
    "team": 1,
    "enterprise": 1,
}


def compute_billing_overage_cents(
    plan_tier: str, billable_units: int
) -> tuple[int, int]:
    """Integer-exact overage calculation returning (overage_units, overage_cents)."""
    tier = plan_tier.lower()
    if tier not in _INCLUDED_UNITS:
        raise ValueError(f"Unsupported plan tier: {plan_tier}")
    included = _INCLUDED_UNITS[tier]
    overage_units = max(0, billable_units - included)
    overage_cents = overage_units * _UNIT_PRICE_CENTS[tier]
    return overage_units, overage_cents


def verify_stripe_hmac_sig(
    payload_bytes: bytes, timestamp: str, signature_hex: str
) -> bool:
    """Verify HMAC-SHA256 webhook signature using constant-time digest comparison."""
    secret = get_validated_signing_secret()
    signed = f"{timestamp}.".encode("utf-8") + payload_bytes
    expected = hmac.new(secret, signed, hashlib.sha256).hexdigest()
    return hmac.compare_digest(expected, signature_hex)
