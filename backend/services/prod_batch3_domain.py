"""Layer 2 domain logic, crypto, DAG validation, hybrid RRF search, and CI drift for Batch 3 (R02-F11..F15)."""

from __future__ import annotations

from collections import deque
import hashlib
import hmac
import json
import math
import re
from typing import Any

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
    "compute_capability_token",
    "consume_rate_token",
    "detect_schema_drift",
    "is_tenant_degraded",
    "kahn_topological_sort",
    "rank_hybrid_search_rrf",
    "record_tenant_pool_failure",
    "reset_resilience_state",
    "sample_telemetry_spans",
    "set_tenant_degraded",
    "validate_mcp_tool_args",
    "verify_capability_token",
]


def sample_telemetry_spans(
    spans: list[dict[str, Any]],
    *,
    latency_threshold_ms: float = 250.0,
    head_sample_rate: float = 0.1,
) -> tuple[list[dict[str, Any]], float]:
    """Adaptive head + tail sampling keeping 100% of error, high-latency, and cost-anomaly traces."""
    kept: list[dict[str, Any]] = []
    error_count = 0
    for span in spans:
        is_error = bool(span.get("is_error", False))
        lat = float(span.get("latency_ms", 0.0))
        cost_anomaly = bool(span.get("cost_anomaly", False))
        if is_error:
            error_count += 1
        reason: str | None = None
        if is_error:
            reason = "tail_error"
        elif lat >= latency_threshold_ms:
            reason = "tail_high_latency"
        elif cost_anomaly:
            reason = "tail_cost_anomaly"
        else:
            bucket_hex = hashlib.sha256(
                str(span.get("trace_id", "")).encode("utf-8")
            ).hexdigest()[:8]
            bucket = int(bucket_hex, 16) / 0xFFFFFFFF
            if bucket < head_sample_rate:
                reason = "head_sampled"
        if reason is not None:
            kept.append({**span, "sampled_reason": reason})
    burn_rate = round(error_count / max(len(spans), 1), 6)
    return kept, burn_rate


def compute_capability_token(tenant_id: str, tool_name: str, scope: str) -> str:
    """Compute HMAC-SHA256 capability token using validated environment signing secret."""
    secret = get_validated_signing_secret()
    msg = f"mcp:cap:v1:{tenant_id}:{tool_name}:{scope}".encode("utf-8")
    return hmac.new(secret, msg, hashlib.sha256).hexdigest()


def verify_capability_token(
    tenant_id: str, tool_name: str, scope: str, token: str
) -> bool:
    """Constant-time verification of MCP capability token."""
    expected = compute_capability_token(tenant_id, tool_name, scope)
    return hmac.compare_digest(expected, token)


_TYPE_MAP: dict[str, tuple[type[Any], ...]] = {
    "str": (str,),
    "int": (int,),
    "float": (int, float),
    "bool": (bool,),
    "dict": (dict,),
    "list": (list,),
}


def validate_mcp_tool_args(schema: dict[str, str], args: dict[str, Any]) -> None:
    """Strict parameter schema validation rejecting missing or unknown keys and type mismatches."""
    unknown = set(args.keys()) - set(schema.keys())
    if unknown:
        raise ValueError(f"Unknown MCP arguments: {sorted(unknown)}")
    for key, type_name in schema.items():
        if key not in args:
            raise ValueError(f"Missing required MCP argument: {key}")
        expected_types = _TYPE_MAP.get(type_name)
        if expected_types is None:
            raise ValueError(f"Unsupported schema type for '{key}': {type_name}")
        val = args[key]
        if type_name == "int" and isinstance(val, bool):
            raise ValueError(f"Argument '{key}' must be int, not bool")
        if not isinstance(val, expected_types):
            raise ValueError(f"Argument '{key}' must match type {type_name}")


def kahn_topological_sort(nodes: list[str], edges: list[tuple[str, str]]) -> list[str]:
    """Kahn's algorithm for DAG validation; raises ValueError if any cycle or unknown node exists."""
    unique_nodes = list(dict.fromkeys(nodes))
    node_set = set(unique_nodes)
    in_degree: dict[str, int] = {n: 0 for n in unique_nodes}
    adj: dict[str, list[str]] = {n: [] for n in unique_nodes}
    for src, dst in edges:
        if src not in node_set or dst not in node_set:
            raise ValueError(f"Edge ({src} -> {dst}) references unknown workflow node")
        adj[src].append(dst)
        in_degree[dst] += 1
    queue = deque(sorted(n for n, deg in in_degree.items() if deg == 0))
    order: list[str] = []
    while queue:
        cur = queue.popleft()
        order.append(cur)
        for nxt in sorted(adj[cur]):
            in_degree[nxt] -= 1
            if in_degree[nxt] == 0:
                queue.append(nxt)
    if len(order) != len(unique_nodes):
        raise ValueError("Workflow DAG cycle detected")
    return order


def _tokenize(text: str) -> list[str]:
    return re.findall(r"[a-z0-9]+", text.lower())


def _cosine_sim(a: list[float], b: list[float]) -> float:
    if not a or not b or len(a) != len(b):
        return 0.0
    dot = sum(x * y for x, y in zip(a, b))
    na = math.sqrt(sum(x * x for x in a))
    nb = math.sqrt(sum(y * y for y in b))
    if na == 0.0 or nb == 0.0:
        return 0.0
    return max(0.0, dot / (na * nb))


def rank_hybrid_search_rrf(
    query_text: str,
    query_vector: list[float],
    documents: list[dict[str, Any]],
    *,
    k: int = 60,
) -> list[dict[str, Any]]:
    """Fuse BM25-style lexical overlap with vector cosine similarity via Reciprocal Rank Fusion."""
    q_tokens = set(_tokenize(query_text))
    scored: list[dict[str, Any]] = []
    for doc in documents:
        d_tokens = _tokenize(str(doc.get("text", "")))
        tf_overlap = sum(1 for t in d_tokens if t in q_tokens)
        bm25 = tf_overlap / (tf_overlap + 1.2) if tf_overlap > 0 else 0.0
        vec_sim = _cosine_sim(query_vector, [float(v) for v in doc.get("vector", [])])
        scored.append(
            {
                "doc_id": str(doc["doc_id"]),
                "lexical_score": round(bm25, 6),
                "vector_score": round(vec_sim, 6),
            }
        )
    lex_order = {
        d["doc_id"]: r
        for r, d in enumerate(
            sorted(scored, key=lambda x: x["lexical_score"], reverse=True), 1
        )
    }
    vec_order = {
        d["doc_id"]: r
        for r, d in enumerate(
            sorted(scored, key=lambda x: x["vector_score"], reverse=True), 1
        )
    }
    for item in scored:
        did = item["doc_id"]
        item["rrf_score"] = round(
            1.0 / (k + lex_order[did]) + 1.0 / (k + vec_order[did]), 6
        )
    scored.sort(key=lambda x: x["rrf_score"], reverse=True)
    return scored


def detect_schema_drift(
    baseline_schema: dict[str, str],
    candidate_schema: dict[str, str],
) -> tuple[str, list[dict[str, str]]]:
    """Compare baseline and candidate contract schemas and emit deterministic SHA-256 digest + drift list."""
    raw = json.dumps(candidate_schema, sort_keys=True, separators=(",", ":")).encode(
        "utf-8"
    )
    digest = hashlib.sha256(raw).hexdigest()
    findings: list[dict[str, str]] = []
    for key in sorted(set(baseline_schema) | set(candidate_schema)):
        if key not in candidate_schema:
            findings.append(
                {
                    "field_path": key,
                    "severity": "breaking",
                    "detail": "Field removed from contract",
                }
            )
        elif key not in baseline_schema:
            findings.append(
                {
                    "field_path": key,
                    "severity": "info",
                    "detail": "New field added to contract",
                }
            )
        elif baseline_schema[key] != candidate_schema[key]:
            findings.append(
                {
                    "field_path": key,
                    "severity": "breaking",
                    "detail": f"Type changed from {baseline_schema[key]} to {candidate_schema[key]}",
                }
            )
    return digest, findings
