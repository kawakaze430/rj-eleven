# F04 · Validate dubbed output and sign tenant-scoped delivery retries

## Operator configuration

External processing is disabled until an operator sets RJ_ELEVEN_F04_URL and RJ_ELEVEN_F04_TOKEN in the backend environment. Use a dedicated scoped token, HTTPS and an approved data processing region. Plain HTTP is restricted to literal loopback for local workers. The optional RJ_ELEVEN_F04_FALLBACK_URL must implement the same contract with that token. Degraded mode fails closed without this secondary worker. Never send worker credentials to the renderer.

## Worker API v1

Accept authenticated JSON POST with version 1, feature R02-F04, tenant and inputs. Bind every reference to that tenant. Deduplicate concurrent work on Idempotency-Key and reject changed requests under a reused key. Return HTTP 200 with uncompressed JSON containing request_sha256 equal to X-Request-SHA256 (the canonical request digest) and the fields below. Additional fields are rejected. Disable request and response body logging. Requests use a three-second connection timeout and a 45-second read timeout.

Resolve video_asset_id inside the specified tenant. Align source_spans in chronological order using source_language and target_language. Return a new output_asset_id, duration_ms covering all spans and span_confidences in order on a zero-to-one scale. For delivery configure RJ_ELEVEN_F04_WEBHOOK_TENANT, RJ_ELEVEN_F04_WEBHOOK_URL (HTTPS, no credentials, query or fragment) and RJ_ELEVEN_F04_WEBHOOK_SECRET (32+ random bytes as printable text). Only an exact registered destination can receive a post-commit event. Verify X-RJ-Signature as sha256= followed by hex HMAC-SHA256 over the exact body. Deduplicate on Idempotency-Key. Transport errors, 408, 429 and 5xx receive up to three total attempts. Monitor the delivery failure log. The event and destination digest are committed with the record. Replay the original POST and key to resume after a crash. A claim expires in 120 seconds. Successful deliveries are suppressed and downstream consumers must deduplicate by event ID.

## Deployment and recovery

Use the existing Foundation schema through migration 0038_dubbing_delivery. Drain pending callbacks before downgrading to 0037, which drops the outbox. Back up the database before deploying both the API and updated client. Test creation, alias replay, a rejected request, event resume and deletion using isolated credentials. On rollback disable new requests, stop workers and restore the previous client and API together. Preserve the database and encryption keys for existing records. Soft deletion is not physical erasure.

All records in a list response use the same tenant usage total.

## Manual recovery after an interruption

With the same application data directory and webhook tenant, URL and secret, run `PYTHONPATH=backend python -m api.routers.prod_f04_lip_sync --recover --limit 25` from the repository root. The one-shot command selects only undelivered events for active records whose 120-second lease has expired and whose destination digest still matches. The limit is 1–100. It returns counts for delivered, failed and unavailable records and exits nonzero on delivery failure. Reconcile failures at the receiver using the original event ID. Repeating this command cannot redeliver acknowledged events. If the receiver uses a private CA, configure RJ_ELEVEN_F04_WEBHOOK_CA_FILE with the trust bundle. TLS certificate and hostname verification remain enabled.

A failed delivery becomes eligible again after 30 seconds. This lets a bounded recovery pass reach other due records even when one destination keeps failing. A process that stops before recording the outcome leaves the original 120-second lease in place. Check the receiver by event ID before retrying.
