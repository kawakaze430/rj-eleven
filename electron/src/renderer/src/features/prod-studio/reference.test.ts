import { editVoiceDraft } from './studio-panel-R02-F02';
import { it, expect } from 'vitest';
import { referenceWav } from './editor-R02-F02';

it('encodes mono capture with exact duration, sample rate and PCM bounds', () => {
  const samples = new Float32Array(24000);
  samples.set([-2, 1, 0.5]);
  const clip = referenceWav(samples, 24000);
  const bytes = Uint8Array.from(atob(clip.reference_audio_b64), (v) => v.charCodeAt(0));
  const header = new DataView(bytes.buffer);
  expect(clip.reference_duration_ms).toBe(1000);
  expect(header.getUint32(24, true)).toBe(24000);
  expect(header.getUint32(40, true)).toBe(48000);
  expect(header.getInt16(44, true)).toBe(-32768);
  expect(header.getInt16(46, true)).toBe(32767);
  expect(header.getInt16(48, true)).toBe(16384);
});
it('rejects silence, truncated and overlong captures', () => {
  for (const length of [8000, 7999, 240001])
    expect(() => referenceWav(new Float32Array(length), 8000)).toThrow();
});

const signed = {
  voice_name: 'Reader',
  target_language: 'en',
  reference_audio_b64: 'first',
  consent_expires_at: 1700,
  consent_token_sha256: 'a'.repeat(64),
  reference_duration_ms: 3000,
};

it('discards consent on bound edits without removing unrelated reference metadata', () => {
  for (const change of [
    { voice_name: 'Narrator' },
    { target_language: 'de' },
    { consent_expires_at: 1800 },
  ]) {
    const draft = editVoiceDraft(signed, change);
    expect(draft).not.toHaveProperty('consent_token_sha256');
    expect(draft.reference_duration_ms).toBe(3000);
  }
  expect(editVoiceDraft(signed, { voice_name: 'Reader' })).toEqual(signed);
});

it('clears the previous duration and signature on file replacement or cancellation', () => {
  for (const audio of ['second', undefined]) {
    const draft = editVoiceDraft(signed, { reference_audio_b64: audio });
    expect(draft).not.toHaveProperty('consent_token_sha256');
    expect(draft).not.toHaveProperty('consent_expires_at');
    expect(draft).not.toHaveProperty('reference_duration_ms');
  }
  expect(
    editVoiceDraft(signed, { reference_audio_b64: 'recorded', reference_duration_ms: 2100 })
      .reference_duration_ms,
  ).toBe(2100);
});
