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
