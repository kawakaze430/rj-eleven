# F03 · Render prosody changes under optimistic and multi-actor clocks

## Operator configuration

External processing is disabled until an operator sets RJ_ELEVEN_F03_URL and RJ_ELEVEN_F03_TOKEN in the backend environment. Use a dedicated scoped token, HTTPS and an approved data processing region. Plain HTTP is restricted to literal loopback for local workers. The optional RJ_ELEVEN_F03_FALLBACK_URL must implement the same contract with that token. Degraded mode fails closed without this secondary worker. Never send worker credentials to the renderer.

## Worker API v1

Accept authenticated JSON POST with version 1, feature R02-F03, tenant and inputs. Bind every reference to that tenant. Deduplicate concurrent work on Idempotency-Key and reject changed requests under a reused key. Return HTTP 200 with uncompressed JSON containing request_sha256 equal to X-Request-SHA256 (the canonical request digest) and the fields below. Additional fields are rejected. Disable request and response body logging. Requests use a three-second connection timeout and a 45-second read timeout.

The worker receives text, voice_profile_id, language_code, sample_rate_hz, session_name, emotion, pitch_semitones, speaking_rate and energy_db. Apply all controls to speech. Return audio_b64 as a mono PCM16 WAV at the requested rate, up to 120 seconds. GET /{record_id}/audio serves the marked result. Editors must send the observed expected_version and reconcile HTTP 409 using the latest vector clock before retrying.

## Deployment and recovery

Use the existing Foundation schema through migration 0037. No table changes are required. Back up the database before deploying both the API and updated client. Test creation, alias replay, a rejected request, event resume and deletion using isolated credentials. On rollback disable new requests, stop workers and restore the previous client and API together. Preserve the database and encryption keys for existing records. Soft deletion is not physical erasure.

## Pitch envelopes

Each pitch_curve point carries position (0–1 of the rendered utterance) and semitones (−12 to +12). Workers interpolate linearly between points, starting at 0 and ending at 1. An empty list uses the static pitch. PUT preserves the current curve when omitted. Send an empty list to clear it. Reload a conflicting version before applying edits.
