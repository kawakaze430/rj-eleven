import { describe, expect, it } from 'vitest';
import { decodeRevision, editableControls } from './prosody-sync';

const controls = {
  emotion: 'calm',
  pitch_semitones: 2,
  speaking_rate: 1.1,
  energy_db: -3,
  pitch_curve: [
    { position: 0, semitones: 1 },
    { position: 1, semitones: 0 },
  ],
};
const frame = (extra = {}) =>
  new TextEncoder().encode(
    JSON.stringify({
      schema: 1,
      id: 'edit',
      version: 3,
      lamport_clock: 7,
      controls,
      ...extra,
    }),
  ).buffer;

describe('prosody edit synchronization', () => {
  it('keeps only editable controls and carries the newer clock', () => {
    expect(
      editableControls({
        ...controls,
        text: 'private',
        expected_version: 99,
        voice_profile_id: 'v',
      }),
    ).toEqual(controls);
    expect(decodeRevision(frame(), 'edit', 2)).toEqual({ controls, version: 3, clock: 7 });
  });
  it('rejects replay, misrouting, missing or malformed controls and invalid encodings', () => {
    for (const patch of [
      { id: 'other' },
      { version: 2 },
      { schema: 2 },
      { controls: {} },
      { lamport_clock: -1 },
      { controls: { ...controls, pitch_curve: Array(129).fill(1) } },
    ]) {
      expect(() => decodeRevision(frame(patch), 'edit', 2)).toThrow();
    }
    expect(() => decodeRevision(new Uint8Array([255]).buffer, 'edit', 2)).toThrow();
  });
});
