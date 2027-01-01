const maxBytes = 2_000_000;

export function validateClip(codec: string, size: number, digest: string) {
  if (
    !['pcm_16k', 'pcm_24k', 'ulaw_8000', 'opus'].includes(codec) ||
    !Number.isSafeInteger(size) ||
    size < 1 ||
    size > maxBytes ||
    (codec.startsWith('pcm_') && size % 2 !== 0) ||
    typeof digest !== 'string' ||
    !/^[0-9a-f]{64}$/.test(digest)
  ) {
    throw new Error('Invalid audio metadata');
  }
}

export async function verifyClip(bytes: ArrayBuffer, codec: string, size: number, digest: string) {
  validateClip(codec, size, digest);
  if (bytes.byteLength !== size) throw new Error('Incomplete recording');
  const actual = new Uint8Array(await crypto.subtle.digest('SHA-256', bytes));
  const hex = Array.from(actual, (b) => b.toString(16).padStart(2, '0')).join('');
  if (hex !== digest) throw new Error('Audio checksum mismatch');
}
