# F53 · Require real PCM masters and measure loudness and transcription error

## Operator configuration

External processing is disabled until an operator sets RJ_ELEVEN_F53_URL and RJ_ELEVEN_F53_TOKEN in the backend environment. Use a dedicated scoped token, HTTPS and an approved data processing region. Plain HTTP is restricted to literal loopback for local workers. The optional RJ_ELEVEN_F53_FALLBACK_URL must implement the same contract with that token. Degraded mode fails closed without this secondary worker. Never send worker credentials to the renderer.

## Worker API v1

Accept authenticated JSON POST with version 1, feature R02-F53, tenant and inputs. Bind every reference to that tenant. Deduplicate concurrent work on Idempotency-Key and reject changed requests under a reused key. Return HTTP 200 with uncompressed JSON containing request_sha256 equal to X-Request-SHA256 (the canonical request digest) and the fields below. Additional fields are rejected. Disable request and response body logging. Requests use a three-second connection timeout and a 45-second read timeout.

Submit a mono PCM16 WAV as audio_b64 (8–48 kHz, 1–120 seconds) and reference_text. ACX targets −20.5 dB RMS and measures the tenth percentile of 100 ms RMS windows for the noise floor. EBU_R128 requires FFmpeg with the ebur128 filter and targets −23 or −16 LUFS within 0.5 LU. Clipping fails validation. The Whisper worker receives only the normalized audio_b64 and returns transcript without access to the reference. The API computes word-level edit distance and checks the final audio. Download the exact master using GET /{record_id}/audio. Older metric-only records cannot transition to certified.

## Deployment and recovery

Use the existing Foundation schema through migration 0037. No table changes are required. Back up the database before deploying both the API and updated client. Test creation, alias replay, a rejected request, event resume and deletion using isolated credentials. On rollback disable new requests, stop workers and restore the previous client and API together. Preserve the database and encryption keys for existing records. Soft deletion is not physical erasure.

## Sentence repair

Set RJ_ELEVEN_F53REPAIR_URL and RJ_ELEVEN_F53REPAIR_TOKEN only for a worker authorized to regenerate the speaker. This endpoint receives the current WAV, reference_text, transcript (empty for clipped input), reason and one-based attempt. Return the full corrected WAV as audio_b64 and request_sha256. Replace only affected sentences. The service marks the replacement, normalizes it and rechecks the result through the separate blind transcription endpoint. At most three repairs are allowed. A missing repair endpoint, a bad response or failed final checks cannot produce a certification or a charge. FFmpeg resolves from the system path or the installed imageio-ffmpeg package.

Certification and distribution require a fresh check of the stored WAV against its certified digest. Corrupt audio prevents the transition without creating a usage entry. Restore the original bytes from the verified backup before retrying the same version.
