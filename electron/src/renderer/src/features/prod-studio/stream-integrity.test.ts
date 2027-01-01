// @vitest-environment node
import { expect, it } from 'vitest';
import { validateClip, verifyClip } from './stream-integrity';

it('verifies a complete stream and rejects changed, short or invalid metadata', async () => {
  const source = new Uint8Array([0, 128, 0, 32]);
  const digest = Array.from(new Uint8Array(await crypto.subtle.digest('SHA-256', source)), (b) =>
    b.toString(16).padStart(2, '0'),
  ).join('');
  await expect(verifyClip(source.buffer, 'pcm_24k', 4, digest)).resolves.toBeUndefined();
  await expect(verifyClip(source.buffer, 'pcm_16k', 6, digest)).rejects.toThrow(/Incomplete/);
  source[1] = 64;
  await expect(verifyClip(source.buffer, 'ulaw_8000', 4, digest)).rejects.toThrow(/checksum/);
  expect(() => validateClip('pcm_24k', 3, digest)).toThrow();
  expect(() => validateClip('opus', 2000001, digest)).toThrow();
  expect(() => validateClip('opus', 0, digest)).toThrow();
  expect(() => validateClip('wav', 4, digest)).toThrow();
  expect(() => validateClip('opus', 4, '')).toThrow();
});
