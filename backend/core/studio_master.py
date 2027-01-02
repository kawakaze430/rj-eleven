"""Measure the actual PCM master and compute WER locally against a blinded transcript."""

import base64
import hashlib
import io
import math
import os
import re
import shutil
import subprocess
import wave
from typing import Any

import imageio_ffmpeg
import numpy as np
from fastapi import HTTPException
from pydantic import Field
from services.ffmpeg_utils import local_inputs_only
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
        binary = shutil.which("ffmpeg") or imageio_ffmpeg.get_ffmpeg_exe()
        result = subprocess.run(
            local_inputs_only(
                [
                    binary,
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
                tool="ffmpeg",
            ),
            input=pcm,
            check=True,
            timeout=15,
            capture_output=True,
        )
    except (OSError, RuntimeError, subprocess.SubprocessError) as exc:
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


class RepairRequired(ValueError):
    """A signal-quality failure that a fresh sentence render can address."""


class RepairedAudio(WorkerResult):
    audio_b64: str = Field(min_length=64, max_length=16_000_000)


def master(audio: str, standard: str, target: int) -> tuple[bytes, dict[str, float]]:
    rate, pcm = decode_pcm(audio, seconds=120)
    samples = np.frombuffer(pcm, dtype="<i2").astype(np.float64) / 32768
    if len(samples) < rate:
        raise ValueError("Provide at least one second of audio")
    if np.any((samples <= -1) | (samples >= 32767 / 32768)):
        raise RepairRequired("Clipped source audio")
    gain_db = (
        -20.5 - _db(float(np.sqrt(np.mean(samples**2))))
        if standard == "ACX"
        else target - integrated_loudness(pcm, rate)
    )
    samples *= 10 ** (gain_db / 20)
    # The positive rail is one code shorter than the negative rail. Check
    # quantized samples before narrowing, so saturation cannot hide a peak.
    quantized = np.rint(samples * 32768)
    if np.any((quantized <= -32768) | (quantized >= 32767)):
        raise RepairRequired("Mastering would clip the waveform")
    frames = quantized.astype("<i2").tobytes()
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
    if not 1 <= len(re.findall(r"\w+", reference)) <= 1500:
        raise ValueError("Expected 1–1500 reference words")
    for attempt in range(4):
        try:
            data, metrics = master(audio, standard, target)
        except RepairRequired as exc:
            reason = str(exc)
            transcript = ""
        else:
            encoded = base64.b64encode(data).decode("ascii")
            result = invoke(
                "R02-F53",
                tenant,
                f"{key}:qc:{attempt}",
                {"audio_b64": encoded},
                Transcription,
                fallback=degraded,
            )
            transcript = result.transcript
            score = wer(reference, transcript)
            if score < 2.5:
                _, checks, _ = evaluate_broadcast_mastering_qc(
                    standard, whisper_wer_pct=score, **metrics
                )
                return {
                    "standard": standard,
                    "checks": checks,
                    "audio_b64": encoded,
                    "repair_attempts": attempt,
                }, hashlib.sha256(data).hexdigest()
            reason = "Word error rate exceeds the mastering limit"
        if attempt == 3 or not os.getenv("RJ_ELEVEN_F53REPAIR_URL"):
            raise ValueError(reason)
        repaired = invoke(
            "R02-F53REPAIR",
            tenant,
            f"{key}:repair:{attempt + 1}",
            {
                "audio_b64": audio,
                "reference_text": reference,
                "transcript": transcript,
                "reason": reason,
                "attempt": attempt + 1,
            },
            RepairedAudio,
        )
        rate, pcm = decode_pcm(repaired.audio_b64, seconds=120, status=502)
        audio = _marked_wav(rate, pcm)
    raise RuntimeError("Invalid mastering attempt count")


def _marked_wav(rate: int, pcm: bytes) -> str:
    """Mark regenerated speech before measuring and transcribing the final bytes."""
    import torch
    from services.watermark import mark_synthetic

    samples = torch.frombuffer(bytearray(pcm), dtype=torch.int16).float() / 32768
    signal = mark_synthetic(samples, rate, context="R02-F53")
    data = (signal * 32768).round().clamp(-32768, 32767).short().cpu().numpy().tobytes()
    stream = io.BytesIO()
    with wave.open(stream, "wb") as output:
        output.setparams((1, 2, rate, 0, "NONE", "not compressed"))
        output.writeframes(data)
    return base64.b64encode(stream.getvalue()).decode("ascii")
