# F01 · Render and stream validated speech with idempotent billing

## Operator configuration

External processing is disabled until an operator sets RJ_ELEVEN_F01_URL and RJ_ELEVEN_F01_TOKEN in the backend environment. Use a dedicated scoped token, HTTPS and an approved data processing region. Plain HTTP is restricted to literal loopback for local workers. The optional RJ_ELEVEN_F01_FALLBACK_URL must implement the same contract with that token. Degraded mode fails closed without this secondary worker. Never send worker credentials to the renderer.

## Worker API v1

Accept authenticated JSON POST with version 1, feature R02-F01, tenant and inputs. Bind every reference to that tenant. Deduplicate concurrent work on Idempotency-Key and reject changed requests under a reused key. Return HTTP 200 with uncompressed JSON containing request_sha256 equal to X-Request-SHA256 (the canonical request digest) and the fields below. Additional fields are rejected. Disable request and response body logging. Requests use a three-second connection timeout and a 45-second read timeout.

The worker receives text, language_code, voice_profile_id, sample_rate_hz, char_count and execution_order. Execute the approved synthesis stages in that order. Return audio_b64 as a mono PCM16 WAV at the requested rate, up to 120 seconds. The API applies the existing synthetic provenance policy before serving audio from GET /{record_id}/audio. PUT regenerates the artifact before advancing the record version.

## Deployment and recovery

Use the existing Foundation schema through migration 0037. No table changes are required. Back up the database before deploying both the API and updated client. Test creation, alias replay, a rejected request, event resume and deletion using isolated credentials. On rollback disable new requests, stop workers and restore the previous client and API together. Preserve the database and encryption keys for existing records. Soft deletion is not physical erasure.

List requests read one tenant usage total for the entire page. Billing applies once on creation and once per accepted edit. An idempotent replay incurs no extra charge.
