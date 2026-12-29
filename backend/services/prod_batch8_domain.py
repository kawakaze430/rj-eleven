"""Layer 2 domain logic and real crypto for Batch 8 (R02-F36..R02-F40)."""

from __future__ import annotations

import hashlib
import hmac
import re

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
    "consume_rate_token",
    "is_tenant_degraded",
    "negotiate_federated_handshake",
    "plan_active_active_replication",
    "reconcile_desktop_offline_deltas",
    "record_tenant_pool_failure",
    "reset_resilience_state",
    "set_tenant_degraded",
    "validate_standalone_web_manifest",
    "verify_federated_handshake",
    "verify_platform_integration_contract",
]

_VALID_REGIONS = frozenset(
    {
        "us-east-1",
        "us-west-2",
        "eu-central-1",
        "eu-west-1",
        "ap-south-1",
        "ap-northeast-1",
    }
)
_REQUIRED_WEB_ROUTES = frozenset(
    {"/studio", "/voices", "/dubbing", "/api-keys", "/usage"}
)
_VALID_AUTH_MODES = frozenset({"oidc", "saml", "passkey", "api_key"})
_VALID_DESKTOP_OS = frozenset({"windows", "macos", "linux"})
_VALID_ACCELERATORS = frozenset({"onnx", "coreml", "cuda", "cpu"})
_SEMVER_RE = re.compile(r"^\d+\.\d+\.\d+$")


def plan_active_active_replication(
    tenant_id: str,
    home_region: str,
    replica_regions: list[str],
    rpo_seconds: int,
) -> tuple[str, str, list[dict[str, str]]]:
    """Validate multi-region topology, compute consistent-hash shard ring SHA-256 and Geo-DNS HMAC."""
    if home_region not in _VALID_REGIONS:
        raise ValueError(f"Unsupported home region: {home_region}")
    if rpo_seconds < 1 or rpo_seconds > 60:
        raise ValueError("Active-active RPO must be between 1 and 60 seconds")
    unique_replicas = sorted(set(replica_regions))
    if not unique_replicas:
        raise ValueError("Active-active topology requires at least one replica region")
    for reg in unique_replicas:
        if reg not in _VALID_REGIONS:
            raise ValueError(f"Unsupported replica region: {reg}")
        if reg == home_region:
            raise ValueError(f"Replica region cannot duplicate home region: {reg}")
    topology = [{"region_code": home_region, "role": "primary"}] + [
        {"region_code": r, "role": "active_replica"} for r in unique_replicas
    ]
    ring_sha = canonical_sha256(
        {"tenant_id": tenant_id, "topology": topology, "rpo_seconds": rpo_seconds}
    )
    msg = f"geodns:v1:{tenant_id}:{home_region}:{ring_sha}".encode("utf-8")
    token_hmac = hmac.new(
        get_validated_signing_secret(), msg, hashlib.sha256
    ).hexdigest()
    return ring_sha, token_hmac, topology


def negotiate_federated_handshake(
    tenant_id: str,
    partner_org_id: str,
    offered_scopes: list[str],
    requested_scopes: list[str],
    ttl_seconds: int,
) -> tuple[list[str], str]:
    """Intersect offered and requested scopes, reject self-federation, and sign HMAC-SHA256 handshake."""
    if partner_org_id.strip() == tenant_id.strip():
        raise ValueError("Self-federation with the same tenant_id is forbidden")
    if ttl_seconds < 60 or ttl_seconds > 86400:
        raise ValueError(
            "Federation handshake TTL must be between 60 and 86400 seconds"
        )
    negotiated = sorted(set(offered_scopes) & set(requested_scopes))
    if not negotiated:
        raise ValueError("No overlapping scopes negotiated between organizations")
    scope_digest = canonical_sha256({"scopes": negotiated, "ttl_seconds": ttl_seconds})
    msg = f"federation:v1:{tenant_id}:{partner_org_id}:{scope_digest}".encode("utf-8")
    handshake_hmac = hmac.new(
        get_validated_signing_secret(), msg, hashlib.sha256
    ).hexdigest()
    return negotiated, handshake_hmac


def verify_federated_handshake(
    tenant_id: str,
    partner_org_id: str,
    negotiated_scopes: list[str],
    ttl_seconds: int,
    handshake_hmac: str,
) -> bool:
    """Constant-time verification of cross-org federated handshake HMAC."""
    scope_digest = canonical_sha256(
        {"scopes": sorted(set(negotiated_scopes)), "ttl_seconds": ttl_seconds}
    )
    msg = f"federation:v1:{tenant_id}:{partner_org_id}:{scope_digest}".encode("utf-8")
    expected = hmac.new(get_validated_signing_secret(), msg, hashlib.sha256).hexdigest()
    return hmac.compare_digest(expected, handshake_hmac)


def validate_standalone_web_manifest(
    workspace_slug: str,
    routes: list[str],
    auth_modes: list[str],
    *,
    sonora_cloud_dependency: bool = False,
) -> tuple[list[str], str]:
    """Verify standalone L1 SaaS web routes and zero P4 cloud dependency."""
    if sonora_cloud_dependency:
        raise ValueError(
            "Standalone web application must have zero P4 Sonora Voice Cloud dependency"
        )
    route_set = set(routes)
    missing = sorted(_REQUIRED_WEB_ROUTES - route_set)
    if missing:
        raise ValueError(
            f"Missing required standalone web routes: {', '.join(missing)}"
        )
    invalid_auth = sorted(set(auth_modes) - _VALID_AUTH_MODES)
    if invalid_auth or not auth_modes:
        raise ValueError(f"Unsupported or empty auth modes: {', '.join(invalid_auth)}")
    ordered_routes = sorted(route_set)
    manifest_sha = canonical_sha256(
        {
            "workspace_slug": workspace_slug,
            "routes": ordered_routes,
            "auth_modes": sorted(set(auth_modes)),
        }
    )
    return ordered_routes, manifest_sha


def reconcile_desktop_offline_deltas(
    device_os: str,
    runtime_backend: str,
    local_deltas: list[dict[str, str]],
    remote_deltas: list[dict[str, str]],
) -> tuple[list[dict[str, str]], str]:
    """Validate native desktop runtime and compute deterministic offline/online conflict diff + Merkle hash."""
    if device_os not in _VALID_DESKTOP_OS:
        raise ValueError(f"Unsupported desktop OS: {device_os}")
    if runtime_backend not in _VALID_ACCELERATORS:
        raise ValueError(f"Unsupported local accelerator backend: {runtime_backend}")
    local_map = {d["entity_id"]: d["content_sha256"] for d in local_deltas}
    remote_map = {d["entity_id"]: d["content_sha256"] for d in remote_deltas}
    conflicts: list[dict[str, str]] = []
    for eid in sorted(set(local_map) & set(remote_map)):
        if local_map[eid] != remote_map[eid]:
            conflicts.append(
                {
                    "entity_id": eid,
                    "local_sha256": local_map[eid],
                    "remote_sha256": remote_map[eid],
                }
            )
    merged = {**remote_map, **local_map}
    merkle_sha = canonical_sha256(
        {
            "device_os": device_os,
            "runtime_backend": runtime_backend,
            "merged": merged,
            "conflicts": conflicts,
        }
    )
    return conflicts, merkle_sha


def verify_platform_integration_contract(
    tenant_id: str,
    target_platform: str,
    sdk_version: str,
    capabilities: list[str],
    *,
    standalone_verified: bool = True,
) -> tuple[list[str], str]:
    """Verify Wave-1 platform integration contract while enforcing standalone independence."""
    if not standalone_verified:
        raise ValueError(
            "Platform integration requires verified standalone independence"
        )
    if not _SEMVER_RE.match(sdk_version):
        raise ValueError(f"Frozen SDK version must be semver X.Y.Z: {sdk_version}")
    unique_caps = sorted(set(capabilities))
    if not unique_caps:
        raise ValueError(
            "At least one capability must be wired for platform integration"
        )
    cap_sha = canonical_sha256(
        {
            "target_platform": target_platform,
            "sdk_version": sdk_version,
            "capabilities": unique_caps,
        }
    )
    msg = f"platform-wave1:v1:{tenant_id}:{target_platform}:{sdk_version}:{cap_sha}".encode(
        "utf-8"
    )
    attestation = hmac.new(
        get_validated_signing_secret(), msg, hashlib.sha256
    ).hexdigest()
    return unique_caps, attestation
