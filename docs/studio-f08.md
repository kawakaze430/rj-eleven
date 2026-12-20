# Render timed podcast turns and export aligned speaker stems

Each speaker turn uses a tenant-bound synthesis request. The master preserves measured sample lengths and exact pauses. The track editor exposes speaker IDs, text and pauses. Audio export verifies the master checksum before extracting stems.

The worker receives voice_profile_id, text and sample_rate_hz for each turn. It must enforce tenant access to the selected voice. GET /{id}/audio serves the master. Add ?speaker_id= to obtain a time-aligned isolated WAV. PCM is mono 24 kHz. The request budget reserves 64 MiB for synthesis and allows twelve times the mix size for serialization and copies. The hard duration limit is 600 seconds. A quota violation returns 413 before the record is committed.

## Deployment

Use Foundation migrations 0022 and 0037. Back up SQLite and verify the restore before deployment. The server stores records and any audio in tenant-scoped SQLite. Deletion hides the record. Apply the deployment retention policy to both records and backups.

Set RJ_ELEVEN_F08_URL for the HTTPS worker and RJ_ELEVEN_F08_FALLBACK_URL for the degraded pool. Supply RJ_ELEVEN_F08_TOKEN and RJ_ELEVEN_SIGNING_SECRET from the secret store. Loopback HTTP is supported for testing. The worker receives version 1 JSON bound to the tenant, feature and inputs and must return request_sha256. Connection timeout is three seconds and the I/O timeout is 45 seconds. A missing worker returns 503 and invalid replies return 502. Retry with the original Idempotency-Key.

To roll back, stop admission, drain active requests and redeploy the previous app and client together. Preserve the database and key material. Restore from backup only after reconciling new usage and events.
