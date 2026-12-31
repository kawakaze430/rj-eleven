"""Measure the actual PCM master and compute WER locally against a blinded transcript."""

import base64
import hashlib
import io
import math
import re
import subprocess
import wave
from typing import Any

import numpy as np
from fastapi import HTTPException
from pydantic import Field
from services.prod_batch11_domain import evaluate_broadcast_mastering_qc

from core.prod_auth_guard import NO_STORE_HEADERS
from core.studio_provider import WorkerResult, decode_pcm, invoke


class Transcription(WorkerResult):
    transcript: str = Field(min_length=1, max_length=12000)


def wer(reference: str, transcript: str) -> float:
    expected, actual = (
        re.findall(r"\w+", text.casefold()) for text in (reference, transcript)
    )
    if not expected or not actual or max(len(expected), len(actual)) > 1500:
        raise ValueError("Expected 1–1500 words per transcript")
    previous = list(range(len(actual) + 1))
    for i, word in enumerate(expected, 1):
        current = [i]
        for j, hypothesis in enumerate(actual, 1):
            current.append(
                min(
                    previous[j] + 1,
                    current[-1] + 1,
                    previous[j - 1] + (word != hypothesis),
                )
            )
        previous = current
    return 100 * previous[-1] / len(expected)


def integrated_loudness(pcm: bytes, rate: int) -> float:
    try:
        result = subprocess.run(
            [
                "ffmpeg",
                "-hide_banner",
                "-nostdin",
                "-f",
                "s16le",
                "-ar",
                str(rate),
                "-ac",
                "1",
                "-i",
                "pipe:0",
                "-af",
                "ebur128=framelog=verbose",
                "-f",
                "null",
                "-",
            ],
            input=pcm,
            check=True,
            timeout=15,
            capture_output=True,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        raise HTTPException(
            503, "EBU R128 measurement unavailable", headers=NO_STORE_HEADERS
        ) from exc
    match = re.search(
        rb"I:\s+(-?\d+(?:\.\d+)?) LUFS", result.stderr.split(b"Summary:")[-1]
    )
    if not match or float(match[1]) <= -70:
        raise ValueError("No measurable integrated loudness")
    return float(match[1])


def _db(amplitude: float) -> float:
    return 20 * math.log10(max(amplitude, 1e-6))


def master(audio: str, standard: str, target: int) -> tuple[bytes, dict[str, float]]:
    rate, pcm = decode_pcm(audio, seconds=120)
    samples = np.frombuffer(pcm, dtype="<i2").astype(np.float64) / 32768
    if len(samples) < rate:
        raise ValueError("Provide at least one second of audio")
    gain_db = (
        -20.5 - _db(float(np.sqrt(np.mean(samples**2))))
        if standard == "ACX"
        else target - integrated_loudness(pcm, rate)
    )
    samples *= 10 ** (gain_db / 20)
    if np.max(np.abs(samples)) >= 1:
        raise ValueError("Mastering would clip the waveform")
    frames = np.rint(samples * 32768).clip(-32768, 32767).astype("<i2").tobytes()
    samples = np.frombuffer(frames, dtype="<i2").astype(np.float64) / 32768
    window = rate // 10
    blocks = samples[: len(samples) // window * window].reshape(-1, window)
    # Use a quiet-window percentile rather than a single silent sample.
    floor = float(np.percentile(np.sqrt(np.mean(blocks**2, axis=1)), 10))
    lufs = integrated_loudness(frames, rate) if standard == "EBU_R128" else 0.0
    if standard == "EBU_R128" and abs(lufs - target) > 0.5:
        raise ValueError("Master outside requested LUFS tolerance")
    stream = io.BytesIO()
    with wave.open(stream, "wb") as out:
        out.setparams((1, 2, rate, 0, "NONE", "not compressed"))
        out.writeframes(frames)
    return stream.getvalue(), dict(
        rms_db=_db(float(np.sqrt(np.mean(samples**2)))),
        peak_db=_db(float(np.max(np.abs(samples)))),
        noise_floor_db=_db(floor),
        lufs=lufs,
    )


def certify(
    tenant: str,
    key: str,
    audio: str,
    reference: str,
    standard: str,
    target: int,
    degraded: bool,
) -> tuple[dict[str, Any], str]:
    data, metrics = master(audio, standard, target)
    encoded = base64.b64encode(data).decode("ascii")
    result = invoke(
        "R02-F53", tenant, key, {"audio_b64": encoded}, Transcription, fallback=degraded
    )
    score = wer(reference, result.transcript)
    _, checks, _ = evaluate_broadcast_mastering_qc(
        standard, whisper_wer_pct=score, **metrics
    )
    return {
        "standard": standard,
        "checks": checks,
        "audio_b64": encoded,
    }, hashlib.sha256(data).hexdigest()
