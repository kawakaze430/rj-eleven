type Fields = Record<string, unknown>;

// Consent binds the recorded PCM, identity, language, expiry and operation.
// Never resubmit a signature from a previous version of those inputs.
export function editVoiceDraft(current: Fields, changes: Fields): Fields {
  const next = { ...current, ...changes };
  const replaced = 'reference_audio_b64' in changes;
  if (
    replaced ||
    ['voice_name', 'target_language', 'consent_expires_at'].some(
      (field) => field in changes && changes[field] !== current[field],
    )
  ) {
    delete next.consent_token_sha256;
  }
  if (replaced) {
    delete next.consent_expires_at;
    if (!('reference_duration_ms' in changes)) delete next.reference_duration_ms;
  }
  return next;
}

export default {
  edit: editVoiceDraft,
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
