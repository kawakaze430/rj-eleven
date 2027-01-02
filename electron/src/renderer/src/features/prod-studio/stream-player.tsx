import { useRef, useState, useEffect } from 'react';
import { useTranslation } from 'react-i18next';
import { validateClip, verifyClip } from './stream-integrity';
import { apiPath, apiFetch } from '@/lib/api/client';

export default function StreamPlayer({ path, apiKey }: { path: string; apiKey: string }) {
  const { t } = useTranslation();
  const [active, setActive] = useState(false);
  const [error, setError] = useState(false);
  const [latency, setLatency] = useState<number>();
  const cleanup = useRef<() => void>(() => {});
  useEffect(() => () => cleanup.current(), []);
  async function play() {
    const start = performance.now();
    const abort = new AbortController();
    let ctx: AudioContext | undefined;
    let socket: WebSocket | undefined;
    cleanup.current = () => {
      abort.abort();
      socket?.close();
      void ctx?.close();
    };
    setError(false);
    setActive(true);
    setLatency(undefined);
    try {
      const audio = new AudioContext();
      ctx = audio;
      await audio.resume();
      if (abort.signal.aborted) return;
      let at = 0;
      let codec = '';
      const chunks: ArrayBuffer[] = [];
      let expected = '';
      let expectedBytes = 0;
      let received = 0;
      let first = true;
      function queue(buffer: AudioBuffer) {
        const source = audio.createBufferSource();
        source.buffer = buffer;
        source.connect(audio.destination);
        at = Math.max(at, audio.currentTime);
        source.start(at);
        at += buffer.duration;
      }
      function frame(bytes: ArrayBuffer) {
        if (
          bytes.byteLength < 1 ||
          received + bytes.byteLength > expectedBytes ||
          (codec.startsWith('pcm_') && bytes.byteLength % 2)
        )
          throw new Error('Audio frame');
        received += bytes.byteLength;
        chunks.push(bytes);
        if (first) {
          setLatency(Math.round(performance.now() - start));
          first = false;
        }
        if (codec === 'opus') {
          return;
        }
        const mu = codec === 'ulaw_8000';
        const size = mu ? bytes.byteLength : bytes.byteLength / 2;
        const buffer = audio.createBuffer(1, size, mu ? 8000 : codec === 'pcm_16k' ? 16000 : 24000);
        const samples = buffer.getChannelData(0);
        const data = new DataView(bytes);
        for (let i = 0; i < size; i++) {
          if (mu) {
            const v = 255 - data.getUint8(i);
            const magnitude = (((v & 15) * 8 + 132) << ((v >> 4) & 7)) - 132;
            samples[i] = (v & 128 ? -magnitude : magnitude) / 32768;
          } else samples[i] = data.getInt16(i * 2, true) / 32768;
        }
        queue(buffer);
      }
      const url = new URL(apiPath(path + '/ws'), window.location.href);
      if (
        url.protocol === 'https:' ||
        (url.protocol === 'http:' && ['localhost', '127.0.0.1', '[::1]'].includes(url.hostname))
      ) {
        url.protocol = url.protocol === 'https:' ? 'wss:' : 'ws:';
        await new Promise<void>((resolve, reject) => {
          const ws = new WebSocket(url);
          socket = ws;
          ws.binaryType = 'arraybuffer';
          ws.onopen = () => ws.send(apiKey);
          ws.onmessage = (e) => {
            if (abort.signal.aborted) return;
            try {
              if (typeof e.data === 'string') {
                if (codec) throw new Error('Unexpected metadata');
                const metadata = JSON.parse(e.data);
                validateClip(metadata.codec, metadata.bytes, metadata.sha256);
                codec = metadata.codec;
                expectedBytes = metadata.bytes;
                expected = metadata.sha256;
              } else frame(e.data);
            } catch (err) {
              reject(err);
            }
          };
          ws.onerror = reject;
          ws.onclose = (e) => (e.code === 1000 ? resolve() : reject(new Error('WebSocket')));
        });
        if (abort.signal.aborted) return;
        await verifyClip(await new Blob(chunks).arrayBuffer(), codec, expectedBytes, expected);
      } else {
        if (url.protocol === 'http:') throw new Error('Insecure transport');
        const response = await apiFetch(path + '/audio', {
          headers: { 'X-API-Key': apiKey },
          redirect: 'error',
          cache: 'no-store',
          signal: abort.signal,
        });
        codec = response.headers.get('X-Audio-Codec') ?? '';
        expected = response.headers.get('X-Audio-SHA256') ?? '';
        const clip = await response.arrayBuffer();
        expectedBytes = clip.byteLength;
        await verifyClip(clip, codec, expectedBytes, expected);
        if (abort.signal.aborted) return;
        frame(clip);
      }
      if (abort.signal.aborted) return;
      if (codec === 'opus') {
        const decoded = await audio.decodeAudioData(await new Blob(chunks).arrayBuffer());
        if (abort.signal.aborted) return;
        queue(decoded);
      }
      const finish = audio.createBufferSource();
      finish.buffer = audio.createBuffer(1, 1, audio.sampleRate);
      finish.connect(audio.destination);
      finish.onended = () => {
        if (!abort.signal.aborted) {
          setActive(false);
          cleanup.current();
        }
      };
      finish.start(at);
    } catch {
      if (!abort.signal.aborted) {
        setError(true);
        setActive(false);
        cleanup.current();
      }
    }
  }
  return (
    <button
      type="button"
      onClick={() => {
        if (active) {
          cleanup.current();
          setActive(false);
        } else void play();
      }}
    >
      {error && t('common.error') + ' · '}
      {active ? t('common.stop') : t('player.play')}
      {latency !== undefined && ' · ' + latency + ' ms'}
    </button>
  );
}
