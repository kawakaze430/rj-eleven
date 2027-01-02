"""Render, mark and sign a Studio speech artifact before the record is committed."""

import base64
import hashlib
import io
import wave
from typing import Any

from fastapi import HTTPException
from pydantic import Field

from core.prod_auth_guard import NO_STORE_HEADERS
from core.studio_provider import WorkerResult, decode_pcm, invoke


class Speech(WorkerResult):
    audio_b64: str = Field(min_length=64, max_length=16_000_000)


def render(
    feature: str, tenant: str, key: str, settings: dict[str, Any], degraded: bool
) -> dict[str, Any]:
    output = invoke(feature, tenant, key, settings, Speech, fallback=degraded)
    rate, pcm = decode_pcm(output.audio_b64, seconds=120, status=502)
    if rate != settings["sample_rate_hz"]:
        raise HTTPException(502, "Unexpected sample rate", headers=NO_STORE_HEADERS)
    import torch
    from services.watermark import mark_synthetic

    signal = torch.frombuffer(bytearray(pcm), dtype=torch.int16).float() / 32768
    signal = mark_synthetic(signal, rate, context=feature)
    frames = (
        (signal * 32768).round().clamp(-32768, 32767).short().cpu().numpy().tobytes()
    )
    buffer = io.BytesIO()
    with wave.open(buffer, "wb") as stream:
        stream.setparams((1, 2, rate, 0, "NONE", "not compressed"))
        stream.writeframes(frames)
    data = buffer.getvalue()
    return {
        "audio_b64": base64.b64encode(data).decode("ascii"),
        "audio_sha256": hashlib.sha256(data).hexdigest(),
        "duration_ms": len(frames) * 500 // rate,
    }
