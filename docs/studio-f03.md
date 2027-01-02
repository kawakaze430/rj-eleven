# F03 · Render prosody changes under optimistic and multi-actor clocks

## Operator configuration

External processing is disabled until an operator sets RJ_ELEVEN_F03_URL and RJ_ELEVEN_F03_TOKEN in the backend environment. Use a dedicated scoped token, HTTPS and an approved data processing region. Plain HTTP is restricted to literal loopback for local workers. The optional RJ_ELEVEN_F03_FALLBACK_URL must implement the same contract with that token. Degraded mode fails closed without this secondary worker. Never send worker credentials to the renderer.

## Worker API v1

Accept authenticated JSON POST with version 1, feature R02-F03, tenant and inputs. Bind every reference to that tenant. Deduplicate concurrent work on Idempotency-Key and reject changed requests under a reused key. Return HTTP 200 with uncompressed JSON containing request_sha256 equal to X-Request-SHA256 (the canonical request digest) and the fields below. Additional fields are rejected. Disable request and response body logging. Requests use a three-second connection timeout and a 45-second read timeout.

The worker receives text, voice_profile_id, language_code, sample_rate_hz, session_name, emotion, pitch_semitones, speaking_rate and energy_db. Apply all controls to speech. Return audio_b64 as a mono PCM16 WAV at the requested rate, up to 120 seconds. GET /{record_id}/audio serves the marked result. Editors must send the observed expected_version and reconcile HTTP 409 using the latest vector clock before retrying.

## Deployment and recovery

Use the existing Foundation schema through migration 0037. No table changes are required. Back up the database before deploying both the API and updated client. Test creation, alias replay, a rejected request, event resume and deletion using isolated credentials. On rollback disable new requests, stop workers and restore the previous client and API together. Preserve the database and encryption keys for existing records. Soft deletion is not physical erasure.

## Pitch envelopes

Each pitch_curve point carries position (0–1 of the rendered utterance) and semitones (−12 to +12). Workers interpolate linearly between points, starting at 0 and ending at 1. An empty list uses the static pitch. PUT preserves omitted pitch, speed, energy and curve values. Send explicit 0 for neutral pitch or energy and 1 for normal speed. Send an empty list to clear it. Reload a conflicting version before applying edits.

## Live editor protocol

Connect to `/{record_id}/ws?since=N` under either F03 prefix. Use WSS except for local loopback development. The first frame must be a text API key within five seconds. Keys never belong in a URL. The server checks any browser Origin against the same origin and configured desktop or web origins. It revalidates the credential and tenant before publishing each snapshot. Limit concurrent connections to 128 per tenant per process. The tenant rate bucket applies to handshakes too.

Use zero for a first snapshot. Subsequent connections supply the last applied record version. Frames are binary UTF-8 JSON with schema 1, record ID, version, status, Lamport and vector clocks, audit checksum, and editable controls. Text and audio stay on the authorized HTTP routes. The server compacts missed changes into the latest committed state. Submit changes via PUT with the observed expected_version. A newer remote revision disables stale submission and keeps the draft visible until the editor accepts the incoming controls or cancels.

A committed write wakes subscribers in the same API process. Other processes reconcile from SQLite at most every two seconds. For interactive editing, route collaborators on a record to the same worker. A connection ends after five minutes and the client reconnects with its last cursor. Code 1008 requires a fresh authorized snapshot or corrected credentials. Code 1013 indicates rate or connection exhaustion. The editor retries transient disconnects up to four times with exponential backoff. Use Refresh after an outage. Removing these routes on rollback also requires rolling back the client.

After a commit, the worker builds one versioned snapshot for all local subscribers and rechecks each credential against the same read transaction. A slow editor retains only the most recent pending revision. Revocation or deletion closes the connection with 1008. The list also reads one tenant usage total per page.
