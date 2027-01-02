import { useEffect, useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { createObjectUrl, revokeObjectUrl } from '@/lib/audio/object-url';
import { apiFetch } from '@/lib/api/client';

export interface EditorProps {
  values: Record<string, unknown>;
  patch: (fields: Record<string, unknown>) => void;
}
const editors = import.meta.glob<import('react').ComponentType<EditorProps>>('./editor-*.tsx', {
  eager: true,
  import: 'default',
});

interface Control {
  name: string;
  label?: string;
  kind?: 'number' | 'file' | 'timeline' | 'range';
  min?: number;
  max?: number;
  step?: number;
  initial?: number;
  choices?: string[];
}
interface Panel {
  fields: Control[];
  playback?: boolean;
  edit?: (
    current: Record<string, unknown>,
    data: Record<string, unknown>,
  ) => Record<string, unknown>;
}
const panels = import.meta.glob<Panel>('./studio-panel-*.ts', { eager: true, import: 'default' });
const panel = (feature: string) => panels['./studio-panel-' + feature + '.ts'];

export function StudioInputs({
  feature,
  draft,
  change,
  operation,
  recent,
}: {
  feature: string;
  draft: string;
  change: (value: string) => void;
  operation: string;
  recent: ReadonlyArray<{ payload: unknown }>;
}) {
  const { t } = useTranslation();
  const [badFile, setBadFile] = useState(false);
  const active = useRef<FileReader | null>(null);
  const latest = useRef(draft);
  useEffect(() => {
    latest.current = draft;
  }, [draft]);
  useEffect(() => () => active.current?.abort(), []);
  const config = panel(feature);
  const Extra = editors['./editor-' + feature + '.tsx'];
  if (!config) return null;
  let values: Record<string, unknown>;
  try {
    values = JSON.parse(draft);
    if (!values || Array.isArray(values) || typeof values !== 'object') return null;
  } catch {
    return null;
  }
  const patch = (data: Record<string, unknown>, current = values) => {
    const updated = config.edit ? config.edit(current, data) : { ...current, ...data };
    const next = JSON.stringify(updated, null, 2);
    latest.current = next;
    change(next);
  };
  const style = 'rounded-md border border-border bg-background px-2 py-1.5 text-sm w-full';
  return (
    <div className="grid gap-3 sm:grid-cols-2">
      {feature === 'R02-F02' && (
        <code className="col-span-full break-all">Idempotency-Key · {operation}</code>
      )}
      {Extra && <Extra values={values} patch={patch} />}
      {config.fields.map(({ name, label, kind, min, max, step, initial, choices }) => {
        const value = values[name] ?? initial ?? '';
        const caption = label ? t(label) : name;
        const suggestions = new Set<string>();
        if (name === 'voice_profile_id' || name === 'language_code') {
          for (const item of recent) {
            const payload = item.payload;
            if (payload && typeof payload === 'object' && name in payload) {
              const option = (payload as Record<string, unknown>)[name];
              if (typeof option === 'string' && option) suggestions.add(option);
            }
          }
        }
        if (kind === 'file')
          return (
            <label key={name} className="col-span-full">
              {caption} · PCM16 WAV
              <input
                type="file"
                className={style}
                accept="audio/wav,.wav"
                onChange={(event) => {
                  const file = event.currentTarget.files?.[0];
                  active.current?.abort();
                  if (config.edit) patch({ [name]: undefined });
                  if (!file) return;
                  if (file.size > (max ?? 12_000_000)) {
                    setBadFile(true);
                    patch({ [name]: undefined });
                    return;
                  }
                  const reader = new FileReader();
                  active.current = reader;
                  setBadFile(false);
                  reader.onerror = () => {
                    setBadFile(true);
                    if (!config.edit) patch({ [name]: undefined });
                  };
                  reader.onload = () => {
                    if (typeof reader.result !== 'string') return;
                    const encoded = reader.result.split(',')[1];
                    try {
                      const current = JSON.parse(latest.current);
                      if (!current || typeof current !== 'object' || Array.isArray(current))
                        throw new Error('JSON');
                      patch({ [name]: encoded }, current);
                    } catch {
                      setBadFile(true);
                    }
                  };
                  reader.readAsDataURL(file);
                }}
              />
              {badFile && <span role="alert">{t('common.error')} · WAV</span>}
            </label>
          );
        if (kind === 'timeline') {
          const spans = Array.isArray(value) ? value : [];
          return (
            <div key={name} className="col-span-full grid gap-2">
              {spans.map((span, i) => (
                <div key={i} className="flex gap-1">
                  {['start_ms', 'end_ms', 'transcript'].map((attr) => (
                    <label key={attr}>
                      {attr}
                      <input
                        className={style}
                        type={attr === 'transcript' ? 'text' : 'number'}
                        min={0}
                        value={String(span?.[attr] ?? '')}
                        onChange={(e) =>
                          patch({
                            [name]: spans.map((s, j) =>
                              i !== j
                                ? s
                                : {
                                    ...s,
                                    [attr]:
                                      attr === 'transcript'
                                        ? e.target.value
                                        : e.target.valueAsNumber,
                                  },
                            ),
                          })
                        }
                      />
                    </label>
                  ))}
                  <button
                    type="button"
                    onClick={() => patch({ [name]: spans.filter((_, j) => i !== j) })}
                  >
                    {t('common.delete')}
                  </button>
                </div>
              ))}
              <button
                type="button"
                className={style}
                disabled={spans.length >= 50}
                onClick={() => {
                  const start = Number(spans.at(-1)?.end_ms ?? 0);
                  patch({
                    [name]: [...spans, { start_ms: start, end_ms: start + 1000, transcript: '' }],
                  });
                }}
              >
                {t('pronunciation.add')}
              </button>
            </div>
          );
        }
        return (
          <label key={name} className="grid gap-1 text-sm">
            {caption}
            {kind === 'range' ? ' · ' + String(value) : ''}
            {choices ? (
              <select
                className={style}
                value={String(value)}
                onChange={(e) => patch({ [name]: e.target.value })}
              >
                <option value="">—</option>
                {choices.map((item) => (
                  <option key={item}>{item}</option>
                ))}
              </select>
            ) : (
              <input
                className={style}
                list={suggestions.size ? operation + '-' + name : undefined}
                type={kind ?? 'text'}
                value={String(value)}
                min={min}
                max={max}
                step={step}
                onChange={(e) => patch({ [name]: kind ? e.target.valueAsNumber : e.target.value })}
              />
            )}
            {suggestions.size > 0 && (
              <datalist id={operation + '-' + name}>
                {[...suggestions].map((option) => (
                  <option key={option} value={option} />
                ))}
              </datalist>
            )}
          </label>
        );
      })}
    </div>
  );
}

export function StudioAudio({
  feature,
  path,
  apiKey,
}: {
  feature: string;
  path: string;
  apiKey: string;
}) {
  const { t } = useTranslation();
  const [url, setUrl] = useState('');
  const [error, setError] = useState(false);
  const [loading, setLoading] = useState(false);
  const controller = useRef<AbortController | null>(null);
  const player = useRef<HTMLAudioElement>(null);
  useEffect(
    () => () => {
      controller.current?.abort();
      revokeObjectUrl(url);
    },
    [url],
  );
  if (!panel(feature)?.playback) return null;
  if (url)
    return (
      <div className="flex items-center gap-2">
        <audio
          ref={player}
          controls
          src={url}
          className="w-full"
          onError={() => {
            setUrl('');
            setError(true);
          }}
        />
        <button
          type="button"
          onClick={() => {
            player.current?.pause();
            setUrl('');
          }}
        >
          {t('common.stop')}
        </button>
      </div>
    );
  return (
    <button
      type="button"
      className="rounded-md border border-border px-3 py-1.5"
      onClick={async () => {
        if (loading) {
          controller.current?.abort();
          setLoading(false);
          return;
        }
        const abort = new AbortController();
        controller.current = abort;
        setLoading(true);
        setError(false);
        try {
          const response = await apiFetch(path + '/audio', {
            headers: { 'X-API-Key': apiKey },
            cache: 'no-store',
            redirect: 'error',
            signal: abort.signal,
          });
          const blob = await response.blob();
          if (!response.ok || blob.type !== 'audio/wav') throw new Error('WAV');
          if (abort.signal.aborted) return;
          const playback = createObjectUrl(blob);
          if (!playback) throw new Error('WAV');
          setUrl(playback);
        } catch {
          if (!abort.signal.aborted) setError(true);
        } finally {
          if (!abort.signal.aborted) setLoading(false);
        }
      }}
    >
      {error && t('common.error') + ' · '}
      {loading ? t('common.stop') : t('player.play')}
    </button>
  );
}
