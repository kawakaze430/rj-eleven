# Apply DLP and budget gates before provider dispatch

Weighted candidate routing and local DLP preview feed typed LLM and speech worker contracts. The service redacts before dispatch and rejects overspending.

The model ID is a logical name resolved by the authenticated worker. Never use the ID as a URL or filesystem path. Text and audio replies must bind the request digest. Rejected requests do not create usage.

## Deployment

Use Foundation migrations 0022 and 0037. Back up SQLite and verify the restore before deployment. The server stores records and any audio in tenant-scoped SQLite. Deletion hides the record. Apply the deployment retention policy to both records and backups.

Set RJ_ELEVEN_F10_URL for the HTTPS worker and RJ_ELEVEN_F10_FALLBACK_URL for the degraded pool. Supply RJ_ELEVEN_F10_TOKEN and RJ_ELEVEN_SIGNING_SECRET from the secret store. Loopback HTTP is supported for testing. The worker receives version 1 JSON bound to the tenant, feature and inputs and must return request_sha256. Connection timeout is three seconds and the I/O timeout is 45 seconds. A missing worker returns 503 and invalid replies return 502. Retry with the original Idempotency-Key.

To roll back, stop admission, drain active requests and redeploy the previous app and client together. Preserve the database and key material. Restore from backup only after reconciling new usage and events.
