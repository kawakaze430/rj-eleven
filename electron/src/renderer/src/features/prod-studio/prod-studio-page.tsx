import { useProsodySync, editableControls } from './prosody-sync';
import PitchCurve from './editor-R02-F03';
import { StudioInputs, StudioAudio } from './studio-inputs';
import { useCallback, useEffect, useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { ApiError, apiFetch } from '@/lib/api/client';

const prefix = '/api/v2/rj_eleven/';
const slugs = [
  ['tts', '646-language-neural-tts'],
  ['voice-cloning', '3-second-zero-shot-voice-cloning'],
  ['prosody', 'expressive-emotion-prosody-control'],
  ['lip-sync', 'lip-sync-video-dubbing'],
  ['streaming', 'sub-180ms-websocket-streaming'],
  ['ssml', 'ssml-pronunciation-lexicons'],
  ['watermarking', 'voice-watermarking-c2pa'],
  ['podcast', 'multi-speaker-podcast-synthesis'],
  ['rebac', 'r22-authzed-rebac-tenant-isolation'],
  ['ai-router', 'r38-unified-ai-router-dlp-guardrails'],
  ['telemetry', 'r07-telemetry-error-usage-metering-hook'],
  ['mcp-contract', 'typed-mcp-server-tool-schema-contract'],
  ['cloudevents-bridge', 'r03-cloudevents-durable-workflow-bridge'],
  ['hybrid-search', 'r24-hybrid-lexical-vector-search-adapter'],
  ['ci-suite', 'automated-contract-load-regression-ci-suite'],
  ['sdk-v1', 'frozen-v1-0-openapi-grpc-typed-client-sdks'],
  ['storage-partitions', 'postgres-object-store-partitioning-backup'],
  ['e2ee-vault', 'r08-zero-knowledge-e2ee-sensitive-vault-mode'],
  ['onboarding', 'zero-friction-importer-interactive-templates'],
  ['billing', 'stripe-usage-metering-self-serve-billing'],
  ['edge-cache', 'edge-caching-streaming-latency-optimization'],
  ['crdt-collab', 'r11-crdt-multiplayer-co-editing-presence'],
  ['embedded-analytics', 'r37-embedded-analytics-executive-dashboards'],
  ['pdf-export', 'r01-deterministic-pdf-branded-report-export'],
  ['feature-flags', 'r16-feature-flags-controlled-rollout-sdk'],
  ['email-edge', 'r25-branded-email-edge-inbound-reply-pipe'],
  ['enterprise-sso', 'sso-saml-oidc-scim-immutable-audit-log'],
  ['lightrag-graph', 'r42-lightrag-multi-hop-context-enrichment'],
  ['voice-commands', 'r02-multilingual-tts-r10-voice-command-mode'],
  ['neural-ocr', 'r34-neural-ocr-r43-attachment-ingestion'],
  ['sovereign-bundle', 'air-gapped-sovereign-docker-helm-bundle'],
  ['plugin-runtime', 'sandboxed-plugin-marketplace-hook-runtime'],
  ['i18n-pack', 'full-i18n-rtl-regional-compliance-pack'],
  ['pwa-sync', 'offline-first-responsive-pwa-push-alerts'],
  ['autonomous-agent', 'self-optimizing-autonomous-domain-agent-v2'],
  ['geo-replication', 'active-active-multi-region-geo-replication'],
  ['federated-sharing', 'cross-org-federated-sharing-data-marketplace'],
  ['standalone-web', 'standalone-web-application'],
  ['standalone-desktop', 'standalone-desktop-application'],
  ['platform-integration', 'final-platform-integration'],
  ['grpc-synth', 'sub-90ms-grpc-bi-directional-streaming-synthesizer'],
  ['barge-in-cut', 'instant-turn-epoch-barge-in-exact-billing-cut'],
  ['code-switch-prosody', 'code-switched-multilingual-indic-prosody-engine'],
  ['text-normalizer', 'deterministic-text-normalization-domain-ipa-lexicons'],
  ['voice-consent-ledger', 'live-challenge-biometric-voice-consent-ledger'],
  ['c2pa-watermark', 'c2pa-cryptographic-provenance-invisible-audio-watermark'],
  ['dialogue-studio', 'multi-speaker-conversational-dialogue-studio'],
  ['viseme-cues', 'word-level-viseme-millisecond-cue-point-emitter'],
  ['prosody-sliders', 'continuous-prosody-emotion-cadence-timeline-sliders'],
  ['edge-tts-runtime', 'hybrid-local-first-desktop-cpu-edge-tts-runtime'],
  ['iso-dubbing', 'iso-duration-lip-sync-video-dubbing-pipeline'],
  ['speech-restoration', 'studio-speech-restoration-pre-clone-cleaner'],
  ['broadcast-mastering', 'acx-audible-broadcast-mastering-qc-gate'],
  ['bgm-composer', 'brand-sonic-logo-royalty-free-bgm-composer'],
  ['telephony-codec', 'telephony-codec-native-emitter'],
  ['anti-drift-chunker', 'long-form-acoustic-continuity-anti-drift-chunker'],
  ['brand-lora-studio', 'enterprise-brand-voice-lora-fine-tuning-studio'],
  ['sovereign-voice-vault', 'zero-retention-sovereign-voice-vault'],
  ['speech-to-speech', 'voice-to-voice-expressive-speech-to-speech-transfer'],
  ['meeting-recap-dubber', 'real-time-multilingual-meeting-recap-dubber'],
  ['ssml-autotagger', 'automated-ssml-script-to-emotion-auto-tagger'],
  ['tiered-audio-router', 'dynamic-gpu-cpu-cost-aware-tiered-audio-router'],
  ['spatial-stem-mixer', 'multi-track-stem-spatial-audio-binaural-dolby-ready-mixer'],
  ['dialect-advisory-pack', 'public-health-low-resource-dialect-advisory-pack'],
  ['interpreter-relay', 'live-websocket-speech-to-speech-interpreter-relay'],
  ['accent-regression-harness', 'pronunciation-accent-a-b-regression-harness'],
  ['embed-widget', 'interactive-podcast-narrated-deck-embed-widget'],
  ['airgapped-appliance', 'air-gapped-on-premises-docker-helm-voice-appliance'],
  ['royalty-ledger', 'voice-actor-royalty-marketplace-settlement-ledger'],
  ['edge-phrase-cache', 'multi-region-edge-audio-cdn-phrase-cache-deduplicator'],
  ['subtitle-sync', 'automated-subtitles-karaoke-burn-in-srt-webvtt-sync'],
  ['room-tone-matcher', 'context-aware-acoustic-noise-room-tone-matcher'],
  ['emotion-deescalation', 'live-agent-emotion-mirroring-de-escalation-prosody'],
  ['ownguard-firewall', 'commercial-license-own-guard-model-weight-firewall'],
  ['audiobook-queue', 'batch-audiobook-course-production-queue'],
  ['accent-toggle', 'cross-lingual-accent-retention-vs-accent-neutralization-toggle'],
  ['voicestudio-mcp', 'production-voicestudio-mcp-server'],
  ['singing-harmony', 'zero-shot-singing-vocal-harmony-musical-narration-engine'],
  ['model-strategy', 'open-weight-ai-model-research-gpu-fine-tuning-strategy'],
  ['autonomous-nl-execution', 'autonomous-natural-language-ai-execution'],
] as const;

export const PROD_STUDIO_FEATURES = slugs.map(([slug, alias], index) => ({
  id: 'R02-F' + String(index + 1).padStart(2, '0'),
  endpoint: prefix + slug,
  roadmapAlias: prefix + alias,
}));

interface Feature {
  id: string;
  endpoint: string;
  alias: string;
  update: 'PUT' | 'PATCH';
}

interface StudioRecord {
  id: string;
  version: number;
  status: string;
  payload: unknown;
}

const button =
  'rounded-md border border-border px-3 py-1.5 text-sm hover:bg-muted disabled:opacity-50';
const field = 'rounded-md border border-border bg-background px-3 py-2 text-sm';

async function request(
  key: string,
  path: string,
  signal: AbortSignal,
  method = 'GET',
  data?: string,
  operation?: string,
) {
  const headers = new Headers({ 'X-API-Key': key });
  if (data) headers.set('Content-Type', 'application/json');
  if (operation) headers.set('Idempotency-Key', operation);
  try {
    const res = await apiFetch(path, {
      headers,
      method,
      signal,
      body: data,
      redirect: 'error',
      cache: 'no-store',
    });
    if (res.status === 204) return;
    return res.json();
  } catch (e) {
    if (!(e instanceof ApiError) || !e.status) throw e;
    const detail = e.payload?.detail;
    const message = Array.isArray(detail)
      ? detail.map((d) => [d.loc?.join('.'), d.msg].join(' ')).join(', ')
      : e.detail;
    throw new Error(['HTTP', e.status, message].join(' ').trim(), { cause: e });
  }
}

function useOperation() {
  const current = useRef<AbortController | null>(null);
  const [busy, setBusy] = useState(true);
  const [error, setError] = useState('');
  useEffect(() => () => current.current?.abort(), []);
  const run = useCallback(async (action: (signal: AbortSignal) => Promise<void>) => {
    current.current?.abort();
    const controller = new AbortController();
    current.current = controller;
    setBusy(true);
    setError('');
    try {
      await action(controller.signal);
    } catch (e) {
      if (!controller.signal.aborted) setError(e instanceof Error ? e.message : String(e));
    } finally {
      if (!controller.signal.aborted) setBusy(false);
    }
  }, []);
  return { run, busy, error };
}

function Records({ feature, apiKey }: { feature: Feature; apiKey: string }) {
  const { t } = useTranslation();
  const { run, busy, error } = useOperation();
  const [items, setItems] = useState<StudioRecord[]>([]);
  const [editing, setEditing] = useState<StudioRecord | null>(null);
  const [deleting, setDeleting] = useState<string | null>(null);
  const [operation, renew] = useState(() => crypto.randomUUID());
  const [draft, setDraft] = useState('{}');
  const [notice, setNotice] = useState('');
  const prosody = feature.id === 'R02-F03' ? editing : null;
  const { latest, offline } = useProsodySync(
    apiKey,
    feature.endpoint,
    prosody?.id ?? '',
    prosody?.version ?? 0,
  );
  let controls: Record<string, unknown> | undefined;
  if (prosody) {
    try {
      controls = editableControls(JSON.parse(draft));
    } catch {
      // The JSON editor can temporarily contain an incomplete value.
      controls = undefined;
    }
  }
  const pending = useRef<{ body: string; id: string } | null>(null);
  const reload = useCallback(
    async (signal: AbortSignal) => {
      const result = await request(apiKey, feature.endpoint, signal);
      if (
        !Array.isArray(result?.items) ||
        !result.items.every(
          (r: StudioRecord) =>
            typeof r?.id === 'string' &&
            /^[a-z0-9_-]+$/i.test(r.id) &&
            Number.isSafeInteger(r.version) &&
            r.version > 0 &&
            typeof r.status === 'string',
        )
      )
        throw new Error('JSON · ' + feature.id);
      if (!signal.aborted) setItems(result.items);
    },
    [apiKey, feature],
  );
  useEffect(() => {
    void run(reload);
  }, [run, reload]);

  function reset(record: StudioRecord | null) {
    renew(crypto.randomUUID());
    setEditing(record);
    setDeleting(null);
    setDraft(
      record && feature.id === 'R02-F03'
        ? JSON.stringify(editableControls(record.payload), null, 2)
        : '{}',
    );
    setNotice('');
  }
  const method = editing ? feature.update : 'POST';
  return (
    <section className="grid gap-4" aria-busy={busy}>
      <form
        className="grid gap-2"
        onSubmit={(event) => {
          event.preventDefault();
          if (busy || (prosody && latest)) return;
          void run(async (signal) => {
            setNotice('');
            const input = JSON.parse(draft);
            if (!input || typeof input !== 'object' || Array.isArray(input))
              throw new Error('JSON · {}');
            const body = JSON.stringify(
              editing ? { ...input, expected_version: editing.version } : input,
            );
            if (!editing && pending.current?.body !== body)
              pending.current = {
                body,
                id: feature.id === 'R02-F02' ? operation : crypto.randomUUID(),
              };
            const path = feature.endpoint + (editing ? '/' + editing.id : '');
            const result = await request(
              apiKey,
              path,
              signal,
              method,
              body,
              editing ? undefined : pending.current?.id,
            );
            if (signal.aborted) return;
            if (!editing) pending.current = null;
            reset(null);
            setNotice(method + ' · ' + result.id + ' · v' + result.version);
            await reload(signal);
          });
        }}
      >
        {prosody && controls && (
          <fieldset disabled={busy}>
            <PitchCurve
              values={controls}
              patch={(change) =>
                setDraft(JSON.stringify({ ...JSON.parse(draft), ...change }, null, 2))
              }
            />
          </fieldset>
        )}
        {prosody && offline && <p role="alert">WebSocket · {t('common.error')}</p>}
        {prosody && latest && (
          <div role="alert" className="grid gap-2">
            <span>
              v{prosody.version} → v{latest.version}
            </span>
            <pre className="overflow-auto text-xs">{JSON.stringify(latest.controls, null, 2)}</pre>
            <button
              type="button"
              disabled={busy}
              className={button}
              onClick={() => {
                const next = { ...prosody, version: latest.version, payload: latest.controls };
                setEditing(next);
                setDraft(
                  JSON.stringify(
                    { ...latest.controls, incoming_lamport_clock: latest.clock },
                    null,
                    2,
                  ),
                );
                void run(reload);
              }}
            >
              {t('common.refresh')} · v{latest.version}
            </button>
          </div>
        )}
        {!editing && (
          <fieldset disabled={busy}>
            <StudioInputs
              key={operation}
              recent={items}
              operation={operation}
              draft={draft}
              change={setDraft}
              feature={feature.id}
            />
          </fieldset>
        )}
        <label className="grid gap-2 text-sm">
          <span>
            {t('api_activity.request')} · {method} {feature.endpoint}
            {editing && '/' + editing.id + ' · v' + editing.version}
          </span>
          <textarea
            className={field + ' min-h-36 font-mono'}
            aria-label="JSON"
            value={draft}
            spellCheck={false}
            disabled={busy}
            onChange={(e) => setDraft(e.target.value)}
          />
        </label>
        <div className="flex flex-wrap gap-2">
          <button className={button} disabled={busy || Boolean(prosody && latest)} type="submit">
            {t('common.save')} · {method}
          </button>
          {editing && (
            <button className={button} disabled={busy} type="button" onClick={() => reset(null)}>
              {t('common.cancel')}
            </button>
          )}
          <button
            className={button}
            disabled={busy}
            type="button"
            onClick={() => {
              reset(null);
              void run(reload);
            }}
          >
            {t('common.refresh')}
          </button>
        </div>
      </form>
      {notice && <p role="status">{notice}</p>}
      {error && (
        <p role="alert">
          {t('common.error')} · {error}
        </p>
      )}
      {busy && <p role="status">{t('common.loading')}</p>}
      {!busy && !error && !items.length && <p>{t('common.empty')}</p>}
      <ul className="grid gap-2">
        {items.map((item) => (
          <li key={item.id} className="space-y-2 rounded-lg border border-border p-3">
            <StudioAudio
              key={item.version}
              feature={feature.id}
              path={feature.endpoint + '/' + item.id}
              apiKey={apiKey}
            />
            <details>
              <summary className="cursor-pointer break-all">
                {item.id} · v{item.version} · {item.status}
              </summary>
              <pre className="overflow-auto text-xs">{JSON.stringify(item.payload, null, 2)}</pre>
            </details>
            <div className="flex gap-2">
              {deleting === item.id ? (
                <>
                  <button
                    className={button}
                    disabled={busy}
                    onClick={() =>
                      void run(async (signal) => {
                        await request(apiKey, feature.endpoint + '/' + item.id, signal, 'DELETE');
                        if (signal.aborted) return;
                        reset(null);
                        setItems((old) => old.filter((r) => r.id !== item.id));
                        setNotice('DELETE · ' + item.id);
                        await reload(signal);
                      })
                    }
                  >
                    {t('common.confirm')} · {t('common.delete')}
                  </button>
                  <button className={button} disabled={busy} onClick={() => setDeleting(null)}>
                    {t('common.cancel')}
                  </button>
                </>
              ) : (
                <>
                  <button className={button} disabled={busy} onClick={() => reset(item)}>
                    {t('clone.edit')}
                  </button>
                  <button className={button} disabled={busy} onClick={() => setDeleting(item.id)}>
                    {t('common.delete')}
                  </button>
                </>
              )}
            </div>
          </li>
        ))}
      </ul>
    </section>
  );
}

function Catalog({ apiKey }: { apiKey: string }) {
  const { t } = useTranslation();
  const [features, setFeatures] = useState<Feature[]>([]);
  const [selected, select] = useState('');
  const { run, busy, error } = useOperation();
  const load = useCallback(
    () =>
      run(async (signal) => {
        const result = await request(apiKey, prefix + 'catalog', signal);
        const entries: Feature[] = result?.features;
        const ids = new Set<string>();
        if (
          !Array.isArray(entries) ||
          !entries.every((f) => {
            const known = PROD_STUDIO_FEATURES.find((r) => r.id === f?.id);
            if (!known || ids.has(f.id)) return false;
            ids.add(f.id);
            return (
              f.endpoint === known.endpoint &&
              f.alias === known.roadmapAlias &&
              ['PATCH', 'PUT'].includes(f.update)
            );
          })
        )
          throw new Error('JSON · ' + prefix + 'catalog');
        if (!signal.aborted) {
          setFeatures(entries);
          select(entries[0]?.id ?? '');
        }
      }),
    [apiKey, run],
  );
  useEffect(() => {
    void load();
  }, [load]);
  const feature = features.find((f) => f.id === selected);
  if (busy) return <p role="status">{t('common.loading')}</p>;
  if (!feature)
    return (
      <div className="space-y-3">
        {error ? (
          <p role="alert">
            {t('common.error')} · {error}
          </p>
        ) : (
          <p>
            {t('repairAgent.notInstalled')} · 0 / {PROD_STUDIO_FEATURES.length}
          </p>
        )}
        <button className={button} onClick={() => void load()}>
          {t('common.refresh')}
        </button>
      </div>
    );
  return (
    <div className="grid gap-5">
      <select
        className={field}
        aria-label="RJ Eleven"
        value={selected}
        onChange={(e) => select(e.target.value)}
      >
        {features.map((f) => (
          <option key={f.id} value={f.id}>
            {f.id} · {f.alias.slice(prefix.length).replaceAll('-', ' ')}
          </option>
        ))}
      </select>
      <Records key={feature.id} feature={feature} apiKey={apiKey} />
    </div>
  );
}

export function ProdStudioPage() {
  const { t } = useTranslation();
  const [apiKey, connect] = useState('');
  return (
    <main className="h-full overflow-auto p-6">
      <div className="mx-auto grid max-w-4xl gap-6">
        <header className="flex flex-wrap items-center justify-between gap-3">
          <h1 className="text-xl font-semibold">RJ Eleven · R02-F01 – R02-F80</h1>
          {apiKey && (
            <button className={button} onClick={() => connect('')}>
              {t('common.clear')} · {t('settings.remote_backend_key')}
            </button>
          )}
        </header>
        {apiKey ? (
          <Catalog apiKey={apiKey} />
        ) : (
          <form
            className="flex flex-wrap items-end gap-3"
            onSubmit={(e) => {
              e.preventDefault();
              connect(String(new FormData(e.currentTarget).get('key') ?? '').trim());
            }}
          >
            <label className="grid flex-1 gap-1 text-sm">
              {t('settings.remote_backend_key')}
              <input
                className={field}
                name="key"
                type="password"
                autoComplete="off"
                required
                maxLength={512}
              />
            </label>
            <button type="submit" className={button}>
              {t('network.connect')}
            </button>
          </form>
        )}
      </div>
    </main>
  );
}
