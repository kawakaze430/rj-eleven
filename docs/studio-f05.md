# Studio audio streaming

Use an active Studio API key and a unique Idempotency-Key to POST a stream_label, codec and source_wav_b64 to /api/v2/rj_eleven/streaming. Source audio must be non-silent mono PCM16 WAV at 8–48 kHz and at most 30 seconds. Choose pcm_16k, pcm_24k, ulaw_8000 or opus. The installed imageio-ffmpeg binary performs transcoding when required. This service transports an existing recording.

Open /{id}/ws under the same path or the sub-180ms-websocket-streaming alias. Use TLS outside development. Send only the API key in the first text frame within five seconds. Never place credentials in the URL. After authentication the server verifies the signed audio digest and sends JSON with codec, sha256, bytes and version. PCM and μ-law frames hold up to 20 ms. Opus uses chunks of an Ogg stream. Concatenate in order and verify the digest. HTTP clients can GET /{id}/audio with an API key and verify X-Audio-SHA256.

A paused session blocks new reads. Changing codec requires a new recording. The Studio player displays elapsed time to the first received audio frame. Opus decoding buffers the container. Measure time to audible playback separately before claiming the latency target. Back up SQLite before deploying the API and renderer together. No schema changes beyond migration 0037. A rollback must preserve the existing signing secret and tenant data.

All records on a list page use the same tenant usage total. Loading the list never fetches audio bytes into the response.

Playback revalidates the credential and stored version after each group of five PCM or μ-law frames, each Ogg chunk and each 16 KiB HTTP chunk. Pausing, deleting, editing or revoking access interrupts the next group. A WebSocket closes with code 1008. Reject incomplete HTTP bodies by verifying the complete SHA-256 digest before decoding, saving or replaying them. Resume with an authorized request for the current version.

The player rejects insecure remote HTTP origins, invalid metadata, repeated headers, missing SHA-256 and truncated media. The HTTP fallback verifies the complete body before playback. Low-latency PCM and μ-law playback over the authenticated WebSocket starts before the final digest check. A terminal mismatch stops playback and reports an error. Use the verified HTTP path when the entire recording must be checked before the first sample is played.

A WebSocket consumer has five seconds to accept each metadata or binary write. A blocked write is cancelled and the server requests close code 1013. Reconnect with current credentials and replay the existing record from its first frame without creating or billing another stream. Code 1008 means the request was rejected. Recheck access before retrying.
