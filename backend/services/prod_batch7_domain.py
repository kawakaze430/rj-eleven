"""Layer 2 domain logic and real crypto for Batch 7 (R02-F31..R02-F35)."""

from __future__ import annotations

from collections import deque
import gzip
import hashlib
import hmac
import json
import re
from urllib.parse import urlsplit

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
    "compile_i18n_bundle",
    "compute_audit_checksum",
    "consume_rate_token",
    "is_tenant_degraded",
    "plan_bounded_agent_graph",
    "reconcile_pwa_mutation_queue",
    "record_tenant_pool_failure",
    "reset_resilience_state",
    "set_tenant_degraded",
    "validate_plugin_manifest",
    "verify_airgapped_helm_bundle",
    "verify_release_attestation",
]

_DIGEST_RE = re.compile(r"^sha256:[0-9a-f]{64}$")
_BCP47_RE = re.compile(r"^[a-z]{2,3}(?:-[A-Z][a-z]{3})?(?:-[A-Z]{2}|-[0-9]{3})?$")
_RTL_LANGS = frozenset({"ar", "he", "fa", "ur", "yi", "ps"})
_COMPLIANCE_PROFILES: dict[str, str] = {
    "EU": "gdpr-strict",
    "IN": "dpdp-2023",
    "US-CA": "ccpa-cpra",
    "GB": "uk-gdpr",
}
_FORBIDDEN_CAPABILITIES = frozenset(
    {"*", "host.fs.write", "host.shell.exec", "net.raw"}
)


def verify_airgapped_helm_bundle(
    tenant_id: str,
    release_tag: str,
    images: list[dict[str, str]],
    *,
    air_gapped: bool = True,
) -> tuple[str, str, list[dict[str, str]]]:
    """Validate digest-pinned sovereign images, compute SBOM SHA-256 and HMAC-SHA256 attestation."""
    if not images:
        raise ValueError("Sovereign bundle must include at least one container image")
    normalized: list[dict[str, str]] = []
    for img in images:
        ref = img["image_ref"].strip()
        digest = img["digest_sha256"].strip().lower()
        if ":latest" in ref:
            raise ValueError(
                f"Mutable :latest tag forbidden in sovereign bundle: {ref}"
            )
        if not _DIGEST_RE.match(digest):
            raise ValueError(f"Image digest must be sha256:<64hex>: {digest}")
        registry, _, image = ref.partition("/")
        if (
            not re.fullmatch(r"[a-zA-Z0-9.-]+(?::[0-9]+)?", registry)
            or not re.fullmatch(r"[a-z0-9_./-]+(?::[a-zA-Z0-9_.-]+)?", image)
            or any(part in {"", ".", ".."} for part in image.split("/"))
        ):
            raise ValueError("Expected an explicit registry and repository name")
        host = (urlsplit("//" + registry).hostname or "").rstrip(".")
        if air_gapped and (
            ("." not in host and ":" not in registry and host != "localhost")
            or host in {"docker.io", "ghcr.io", "quay.io", "gcr.io"}
            or host.endswith((".docker.io", ".ghcr.io", ".gcr.io"))
        ):
            raise ValueError(
                f"External public registry forbidden in air-gapped mode: {ref}"
            )
        normalized.append({"image_ref": ref, "digest_sha256": digest})
    normalized.sort(key=lambda x: x["image_ref"])
    sbom_sha = canonical_sha256(
        {"release_tag": release_tag, "air_gapped": air_gapped, "images": normalized}
    )
    msg = f"sovereign:v1:{tenant_id}:{release_tag}:{sbom_sha}".encode("utf-8")
    attestation = hmac.new(
        get_validated_signing_secret(), msg, hashlib.sha256
    ).hexdigest()
    return sbom_sha, attestation, normalized


def verify_release_attestation(
    tenant_id: str, release_tag: str, sbom_sha: str, attestation: str
) -> bool:
    """Constant-time verification of sovereign release HMAC-SHA256 attestation."""
    msg = f"sovereign:v1:{tenant_id}:{release_tag}:{sbom_sha}".encode("utf-8")
    expected = hmac.new(get_validated_signing_secret(), msg, hashlib.sha256).hexdigest()
    return hmac.compare_digest(expected, attestation)


def validate_plugin_manifest(
    tenant_id: str,
    plugin_id: str,
    plugin_version: str,
    requested_capabilities: list[str],
    allowed_capabilities: list[str],
) -> tuple[list[str], str]:
    """Enforce capability-manifest sandboxing and sign HMAC-SHA256 capability token."""
    allowed_set = set(allowed_capabilities)
    granted: list[str] = []
    for cap in sorted(set(requested_capabilities)):
        if cap in _FORBIDDEN_CAPABILITIES or "*" in cap:
            raise ValueError(f"Forbidden or wildcard sandbox capability: {cap}")
        if cap not in allowed_set:
            raise ValueError(f"Capability not granted by tenant policy: {cap}")
        granted.append(cap)
    policy_sha = canonical_sha256(
        {
            "tenant_id": tenant_id,
            "plugin_id": plugin_id,
            "version": plugin_version,
            "granted": granted,
        }
    )
    msg = f"plugin-cap:v1:{tenant_id}:{plugin_id}:{plugin_version}:{policy_sha}".encode(
        "utf-8"
    )
    token_hmac = hmac.new(
        get_validated_signing_secret(), msg, hashlib.sha256
    ).hexdigest()
    return granted, token_hmac


def _check_balanced_icu_braces(text: str) -> None:
    depth = 0
    for ch in text:
        if ch == "{":
            depth += 1
        elif ch == "}":
            depth -= 1
            if depth < 0:
                raise ValueError("Unbalanced closing ICU brace")
    if depth != 0:
        raise ValueError("Unbalanced opening ICU brace")


def compile_i18n_bundle(
    locale: str,
    region_code: str,
    messages: dict[str, str],
) -> tuple[str, str, int, bool]:
    """Validate BCP-47 locale & ICU messages, detect RTL, map compliance, and measure gzip SLA."""
    if not _BCP47_RE.match(locale):
        raise ValueError(f"Invalid BCP-47 locale: {locale}")
    if not messages:
        raise ValueError("i18n bundle must include at least one message")
    for key, val in messages.items():
        if not key.strip():
            raise ValueError("Message key cannot be empty")
        _check_balanced_icu_braces(val)
    base_lang = locale.split("-")[0].lower()
    direction = "rtl" if base_lang in _RTL_LANGS else "ltr"
    compliance_profile = _COMPLIANCE_PROFILES.get(region_code.upper(), "baseline")
    raw_bytes = json.dumps(messages, sort_keys=True, ensure_ascii=False).encode("utf-8")
    gzip_bytes = len(gzip.compress(raw_bytes, compresslevel=6, mtime=0))
    within_sla = gzip_bytes <= 15360
    return direction, compliance_profile, gzip_bytes, within_sla


def reconcile_pwa_mutation_queue(
    tenant_id: str,
    device_id: str,
    last_cursor: str,
    mutations: list[dict[str, str]],
    push_endpoint: str | None = None,
) -> tuple[list[dict[str, str]], str, str | None]:
    """Deduplicate offline PWA mutations, advance SHA-256 sync cursor, and sign push digest."""
    seen: set[str] = set()
    applied: list[dict[str, str]] = []
    for m in mutations:
        mid = m["mutation_id"]
        if mid in seen:
            continue
        seen.add(mid)
        applied.append(
            {
                "mutation_id": mid,
                "entity_type": m["entity_type"],
                "op_type": m["op_type"],
            }
        )
    next_cursor = canonical_sha256(
        {
            "tenant_id": tenant_id,
            "device_id": device_id,
            "prev": last_cursor,
            "applied": applied,
        }
    )
    push_digest: str | None = None
    if push_endpoint:
        ep_sha = hashlib.sha256(push_endpoint.encode("utf-8")).hexdigest()
        msg = f"pwa-push:v1:{tenant_id}:{device_id}:{ep_sha}:{next_cursor}".encode(
            "utf-8"
        )
        push_digest = hmac.new(
            get_validated_signing_secret(), msg, hashlib.sha256
        ).hexdigest()
    return applied, next_cursor, push_digest


def plan_bounded_agent_graph(
    goal: str,
    max_steps: int,
    steps: list[str],
    edges: list[dict[str, str]],
) -> tuple[list[str], str, str]:
    """Topologically sort bounded ReAct/plan-execute DAG via Kahn's algorithm; reject cycles."""
    unique_steps = list(dict.fromkeys(steps))
    if not unique_steps:
        raise ValueError("Agent plan must include at least one step")
    if len(unique_steps) > max_steps:
        raise ValueError(
            f"Agent plan exceeds bounded step budget ({len(unique_steps)} > {max_steps})"
        )
    step_set = set(unique_steps)
    in_degree: dict[str, int] = {s: 0 for s in unique_steps}
    adj: dict[str, list[str]] = {s: [] for s in unique_steps}
    for e in edges:
        src, dst = e["source_step"], e["target_step"]
        if src not in step_set or dst not in step_set:
            raise ValueError(f"Edge references unknown step: {src} -> {dst}")
        adj[src].append(dst)
        in_degree[dst] += 1
    queue: deque[str] = deque(sorted(s for s, deg in in_degree.items() if deg == 0))
    ordered: list[str] = []
    while queue:
        cur = queue.popleft()
        ordered.append(cur)
        for nxt in sorted(adj[cur]):
            in_degree[nxt] -= 1
            if in_degree[nxt] == 0:
                queue.append(nxt)
    if len(ordered) != len(unique_steps):
        raise ValueError("Cycle detected in agent plan graph")
    goal_sha = hashlib.sha256(goal.strip().encode("utf-8")).hexdigest()
    plan_sha = canonical_sha256(
        {"goal_sha256": goal_sha, "ordered_steps": ordered, "edges": edges}
    )
    return ordered, goal_sha, plan_sha
