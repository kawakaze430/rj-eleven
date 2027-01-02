import { useEffect, useState } from 'react';
import { apiPath } from '@/lib/api/client';

const fields = ['emotion', 'pitch_semitones', 'speaking_rate', 'energy_db', 'pitch_curve'];

export function editableControls(payload: unknown): Record<string, unknown> {
  if (!payload || typeof payload !== 'object') throw new Error('R02-F03');
  return Object.fromEntries(Object.entries(payload).filter(([field]) => fields.includes(field)));
}

interface Revision {
  version: number;
  controls: Record<string, unknown>;
  clock: number;
}

export function decodeRevision(frame: ArrayBuffer, id: string, since: number): Revision {
  const data = JSON.parse(new TextDecoder('utf-8', { fatal: true }).decode(frame));
  const controls = editableControls(data?.controls);
  if (
    data?.schema !== 1 ||
    data.id !== id ||
    !Number.isSafeInteger(data.version) ||
    data.version <= since ||
    !Number.isSafeInteger(data.lamport_clock) ||
    data.lamport_clock < 1 ||
    typeof controls.emotion !== 'string' ||
    !['neutral', 'warm', 'urgent', 'calm', 'excited', 'whisper'].includes(controls.emotion) ||
    !Number.isFinite(controls.pitch_semitones) ||
    !Number.isFinite(controls.speaking_rate) ||
    !Number.isFinite(controls.energy_db) ||
    !Array.isArray(controls.pitch_curve) ||
    controls.pitch_curve.length > 128
  )
    throw new Error('R02-F03');
  return { version: data.version, controls, clock: data.lamport_clock };
}

export function useProsodySync(apiKey: string, path: string, id: string, version: number) {
  const [latest, setLatest] = useState<Revision | null>(null);
  const [offline, setOffline] = useState(false);
  useEffect(() => {
    setLatest(null);
    setOffline(false);
    if (!id) return;
    let closed = false;
    let cursor = version;
    let attempts = 0;
    let timer: ReturnType<typeof setTimeout> | undefined;
    let ws: WebSocket | undefined;
    function connect() {
      try {
        const url = new URL(apiPath(path + '/' + id + '/ws'), window.location.href);
        const local = ['localhost', '127.0.0.1', '[::1]'].includes(url.hostname);
        if (url.protocol !== 'https:' && !(url.protocol === 'http:' && local))
          throw new Error('TLS');
        url.protocol = url.protocol === 'https:' ? 'wss:' : 'ws:';
        url.searchParams.set('since', String(cursor));
        const socket = new WebSocket(url);
        ws = socket;
        socket.binaryType = 'arraybuffer';
        socket.onopen = () => {
          if (closed) return;
          socket.send(apiKey);
          setOffline(false);
        };
        socket.onmessage = (event) => {
          if (closed) return;
          try {
            const revision = decodeRevision(event.data, id, cursor);
            cursor = revision.version;
            attempts = 0;
            setLatest(revision);
          } catch {
            setOffline(true);
            socket.close(4000);
          }
        };
        socket.onclose = (event) => {
          if (closed) return;
          setOffline(true);
          if (event.code === 1008 || event.code === 4000) return;
          if (event.code === 1000) attempts = 0;
          if (attempts < 4) timer = setTimeout(connect, 500 * 2 ** attempts++);
        };
      } catch {
        setOffline(true);
      }
    }
    connect();
    return () => {
      closed = true;
      if (timer) clearTimeout(timer);
      ws?.close();
    };
  }, [apiKey, path, id, version]);
  return { latest, offline };
}
