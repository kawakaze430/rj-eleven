# Compile and render tenant pronunciation lexicons

The editor highlights SSML and accepts IPA rows. The API fuses occurrence count, first match and phrase length, then uses a longest-match transducer to emit IPA overrides. Explicit pronunciations are preserved. Updates rerank child entries and optionally replace audio in the same transaction.

Set synthesize to true to request 24 kHz mono PCM16 WAV using the compiled SSML and locale. Without synthesis, the endpoint indexes the lexicon locally. A missing configured worker fails before billing. GET /{id}/audio requires a viewer credential. Each request admits 100 entries and 20,000 markup characters. Aliases, blank markup, repeated normalized terms and archived writes have independent validation.

## Deployment

Use Foundation migrations 0022 and 0037. Back up SQLite and verify the restore before deployment. The server stores records and any audio in tenant-scoped SQLite. Deletion hides the record. Apply the deployment retention policy to both records and backups.

Set RJ_ELEVEN_F06_URL for the HTTPS worker and RJ_ELEVEN_F06_FALLBACK_URL for the degraded pool. Supply RJ_ELEVEN_F06_TOKEN and RJ_ELEVEN_SIGNING_SECRET from the secret store. Loopback HTTP is supported for testing. The worker receives version 1 JSON bound to the tenant, feature and inputs and must return request_sha256. Connection timeout is three seconds and the I/O timeout is 45 seconds. A missing worker returns 503 and invalid replies return 502. Retry with the original Idempotency-Key.

To roll back, stop admission, drain active requests and redeploy the previous app and client together. Preserve the database and key material. Restore from backup only after reconciling new usage and events.
