export default {
  fields: [
    { name: 'voice_name', label: 'workflows.name' },
    { name: 'target_language', label: 'clone.language' },
    { name: 'reference_audio_b64', label: 'gallery.upload', kind: 'file', max: 3000000 },
    { name: 'reference_duration_ms', kind: 'number', min: 1000, max: 30000 },
    { name: 'consent_expires_at', kind: 'number' },
    { name: 'consent_token_sha256' },
  ],
  playback: false,
};
