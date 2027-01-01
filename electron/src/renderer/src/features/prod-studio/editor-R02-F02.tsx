import { useEffect, useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import type { EditorProps } from './studio-inputs';

export function referenceWav(samples: Float32Array, rate: number) {
  if (rate < 8000 || rate > 48000 || samples.length < rate || samples.length > rate * 30)
    throw new Error('PCM16');
  const bytes = new Uint8Array(44 + samples.length * 2);
  const view = new DataView(bytes.buffer);
  const tag = (offset: number, text: string) => bytes.set(new TextEncoder().encode(text), offset);
  tag(0, 'RIFF');
  view.setUint32(4, bytes.length - 8, true);
  tag(8, 'WAVEfmt ');
  view.setUint32(16, 16, true);
  view.setUint16(20, 1, true);
  view.setUint16(22, 1, true);
  view.setUint32(24, rate, true);
  view.setUint32(28, rate * 2, true);
  view.setUint16(32, 2, true);
  view.setUint16(34, 16, true);
  tag(36, 'data');
  view.setUint32(40, bytes.length - 44, true);
  let voiced = false;
  samples.forEach((sample, i) => {
    const value = Math.max(-32768, Math.min(32767, Math.round(sample * 32768)));
    if (!Number.isFinite(value)) throw new Error('PCM16');
    if (value) voiced = true;
    view.setInt16(44 + 2 * i, value, true);
  });
  if (!voiced) throw new Error('PCM16');
  let raw = '';
  for (let i = 0; i < bytes.length; i += 8192)
    raw += String.fromCharCode(...bytes.subarray(i, i + 8192));
  return {
    reference_audio_b64: btoa(raw),
    reference_duration_ms: Math.round((samples.length * 1000) / rate),
  };
}

export default function ReferenceRecorder({ patch }: EditorProps) {
  const { t } = useTranslation();
  const [state, setState] = useState<'idle' | 'busy' | 'recording' | 'error'>('idle');
  const recorder = useRef<MediaRecorder | null>(null);
  const latest = useRef(patch);
  const epoch = useRef(0);
  const timer = useRef<ReturnType<typeof setTimeout> | null>(null);
  useEffect(() => {
    latest.current = patch;
  }, [patch]);
  useEffect(
    () => () => {
      epoch.current++;
      if (timer.current) clearTimeout(timer.current);
      const active = recorder.current;
      if (active?.state === 'recording') active.stop();
      active?.stream.getTracks().forEach((track) => track.stop());
    },
    [],
  );
  async function record() {
    if (recorder.current?.state === 'recording') {
      recorder.current.stop();
      return;
    }
    const id = ++epoch.current;
    setState('busy');
    let stream: MediaStream | undefined;
    try {
      stream = await navigator.mediaDevices.getUserMedia({ audio: { channelCount: 1 } });
      if (epoch.current !== id) {
        stream.getTracks().forEach((track) => track.stop());
        return;
      }
      const device = new MediaRecorder(stream);
      const chunks: Blob[] = [];
      recorder.current = device;
      device.ondataavailable = (event) => {
        if (event.data.size) chunks.push(event.data);
      };
      device.onerror = () => {
        device.stream.getTracks().forEach((track) => track.stop());
        if (epoch.current === id) {
          epoch.current++;
          setState('error');
        }
      };
      device.onstop = async () => {
        device.stream.getTracks().forEach((track) => track.stop());
        if (epoch.current !== id) return;
        if (timer.current) clearTimeout(timer.current);
        setState('busy');
        let context: AudioContext | undefined;
        try {
          context = new AudioContext({ sampleRate: 24000 });
          const buffer = await context.decodeAudioData(await new Blob(chunks).arrayBuffer());
          const audio = referenceWav(
            buffer.getChannelData(0).subarray(0, context.sampleRate * 30),
            context.sampleRate,
          );
          if (epoch.current !== id) return;
          latest.current({
            ...audio,
            consent_expires_at: undefined,
            consent_token_sha256: undefined,
          });
          setState('idle');
        } catch {
          if (epoch.current === id) setState('error');
        } finally {
          await context?.close();
        }
      };
      device.start();
      setState('recording');
      timer.current = setTimeout(() => {
        if (device.state === 'recording') device.stop();
      }, 30000);
    } catch {
      stream?.getTracks().forEach((track) => track.stop());
      if (epoch.current === id) setState('error');
    }
  }
  return (
    <div className="col-span-full flex items-center gap-3">
      <button
        type="button"
        className="rounded-md border px-3 py-2"
        disabled={state === 'busy'}
        onClick={record}
      >
        {state === 'recording' ? t('common.stop') : t('clone.record')}
      </button>
      <span>1–30 s · PCM16</span>
      {state === 'error' && <span role="alert">{t('common.error')}</span>}
    </div>
  );
}
