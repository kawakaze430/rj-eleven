"""Explicit, tenant-bound Studio worker contract. No implicit network or model downloads."""

from __future__ import annotations

import base64
import io
import os
import struct
import wave
from typing import Any, TypeVar

import httpx
from fastapi import HTTPException
from pydantic import BaseModel, ConfigDict
from services.prod_batch1_domain import canonical_sha256

from core.prod_auth_guard import NO_STORE_HEADERS


class WorkerResult(BaseModel):
    model_config = ConfigDict(
        extra="forbid", strict=True, allow_inf_nan=False, str_strip_whitespace=True
    )
    request_sha256: str


Result = TypeVar("Result", bound=WorkerResult)


def invoke(
    feature: str,
    tenant: str,
    key: str,
    inputs: dict[str, Any],
    schema: type[Result],
    *,
    fallback: bool = False,
) -> Result:
    """Bind responses to the full request. The worker must enforce tenant ownership of input assets."""
    prefix = "RJ_ELEVEN_" + feature.split("-")[-1]
    url = os.getenv(prefix + ("_FALLBACK_URL" if fallback else "_URL"), "")
    token = os.getenv(prefix + "_TOKEN", "").strip()
    request = {"feature": feature, "tenant": tenant, "inputs": inputs, "version": 1}
    digest = canonical_sha256(request)
    try:
        endpoint = httpx.URL(url)
        if (
            not endpoint.host
            or endpoint.userinfo
            or endpoint.fragment
            or endpoint.query
            or not token
            or not token.isascii()
            or not token.isprintable()
            or not (
                endpoint.scheme == "https"
                or (endpoint.scheme == "http" and endpoint.host in {"127.0.0.1", "::1"})
            )
        ):
            raise HTTPException(
                503, "Studio worker is not configured", headers=NO_STORE_HEADERS
            )
        headers = {
            "Authorization": "Bearer " + token,
            "Idempotency-Key": canonical_sha256([tenant, feature, key]),
            "X-Request-SHA256": digest,
            "Accept-Encoding": "identity",
        }
        with httpx.Client(
            trust_env=False,
            timeout=httpx.Timeout(45, connect=3),
            follow_redirects=False,
        ) as client:
            with client.stream(
                "POST", endpoint, json=request, headers=headers
            ) as response:
                response.raise_for_status()
                if response.headers.get("content-encoding", "identity") != "identity":
                    raise ValueError("Unexpected encoding")
                data = bytearray()
                for chunk in response.iter_raw(65536):
                    if len(data) + len(chunk) > 16_777_216:
                        raise ValueError("Oversized worker reply")
                    data.extend(chunk)
        result = schema.model_validate_json(bytes(data))
        if result.request_sha256 != digest:
            raise ValueError("Unrelated worker reply")
        return result
    except (httpx.HTTPError, httpx.InvalidURL, ValueError) as exc:
        raise HTTPException(
            502, "Studio worker request failed", headers=NO_STORE_HEADERS
        ) from exc


def decode_pcm(encoded: str, *, seconds: int, status: int = 422) -> tuple[int, bytes]:
    """Only admit bounded mono PCM16. Reject truncated frames, invalid containers and silence."""
    try:
        raw = base64.b64decode(encoded, validate=True)
        if int.from_bytes(raw[4:8], "little") + 8 != len(raw):
            raise ValueError("Invalid RIFF size")
        with wave.open(io.BytesIO(raw), "rb") as source:
            rate = source.getframerate()
            size = source.getnframes()
            if not (
                8000 <= rate <= 48000
                and 0 < size <= seconds * rate
                and source.getnchannels() == 1
                and source.getsampwidth() == 2
                and source.getcomptype() == "NONE"
            ):
                raise ValueError("Unsupported audio")
            samples = source.readframes(size)
            if len(samples) != size * 2 or not any(samples):
                raise ValueError("Missing audio")
            return rate, samples
    except (wave.Error, EOFError, struct.error, ValueError, OverflowError) as exc:
        raise HTTPException(
            status, "Expected non-silent mono PCM16 WAV", headers=NO_STORE_HEADERS
        ) from exc
