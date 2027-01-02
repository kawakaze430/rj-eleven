# F02 · Bind voice enrollment to signed consent and encrypted speaker embeddings

## Operator configuration

External processing is disabled until an operator sets RJ_ELEVEN_F02_URL and RJ_ELEVEN_F02_TOKEN in the backend environment. Use a dedicated scoped token, HTTPS and an approved data processing region. Plain HTTP is restricted to literal loopback for local workers. The optional RJ_ELEVEN_F02_FALLBACK_URL must implement the same contract with that token. Degraded mode fails closed without this secondary worker. Never send worker credentials to the renderer.

## Worker API v1

Accept authenticated JSON POST with version 1, feature R02-F02, tenant and inputs. Bind every reference to that tenant. Deduplicate concurrent work on Idempotency-Key and reject changed requests under a reused key. Return HTTP 200 with uncompressed JSON containing request_sha256 equal to X-Request-SHA256 (the canonical request digest) and the fields below. Additional fields are rejected. Disable request and response body logging. Requests use a three-second connection timeout and a 45-second read timeout.

Provision RJ_ELEVEN_F02_KEY_ID and the corresponding RJ_ELEVEN_F02_AES_KEY (base64 32-byte data key) from the key manager. Keep older versions readable outside the process through the retention window. Provision a separate RJ_ELEVEN_F02_CONSENT_SECRET (at least 32 random bytes as printable text) only for the verifier and trusted consent issuer. After verifying speaker identity and permission, issue consent_token_sha256 as the hex HMAC-SHA256 over the ASCII canonical_sha256 of ["F02:v1",tenant,actor,sha256_of_raw_pcm_hex,sample_rate,trimmed_voice_name,lowercase_language,consent_expires_at,idempotency_key]. Expiry must be in Unix seconds within 15 minutes. The UI displays the key before submission. The worker receives only audio_b64 inside inputs and must return model_id plus vector (64–4096 finite floats). The API normalizes the vector, encrypts it with AES-GCM and binds tenant, record, key ID and model. Revocation erases ciphertext and nonce.

## Deployment and recovery

Use the existing Foundation schema through migration 0037. No table changes are required. Back up the database before deploying both the API and updated client. Test creation, alias replay, a rejected request, event resume and deletion using isolated credentials. On rollback disable new requests, stop workers and restore the previous client and API together. Preserve the database and encryption keys for existing records. Soft deletion is not physical erasure.

Capture a 1–30 second reference using Record in Studio or upload a mono PCM16 WAV. Recording stops after 30 seconds or on navigation. New recordings invalidate the previous consent fields. Obtain the signed receipt for the final audio before submitting.

List requests read a single tenant usage total for all returned voice profiles.

## Key rotation and revocation

Before changing the active key, provision RJ_ELEVEN_F02_PREVIOUS_KEYS from the secret manager as a JSON object mapping earlier key IDs to their base64-encoded 32-byte keys. Assign a new active ID and new key together. A versioned metadata edit verifies the existing ciphertext and re-encrypts it with fresh randomness under the active key in the same database transaction. Missing prior material returns 503. Failed envelope authentication returns 409. Neither changes the record or bills the tenant. Verify the stored key IDs across all active profiles before retiring prior material. Changing configuration alone does not migrate inactive profiles.

Revocation and deletion erase the nonce and ciphertext even during a key outage. Historical backups remain subject to the retention policy. An edit cannot un-revoke a profile.

The Studio form discards the old signature when the name, target language or expiry changes. Replacing or clearing a WAV also clears the previous expiry and duration. Supply the new duration and obtain fresh consent for the displayed operation before submitting. The API verifies the signature independently for all callers, including raw JSON submissions.
