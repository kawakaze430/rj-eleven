import { useTranslation } from 'react-i18next';
import type { EditorProps } from './studio-inputs';
export default function Editor({ values, patch }: EditorProps) {
  const { t } = useTranslation();
  const text = String(values.prompt ?? '');
  const weights = Array.isArray(values.weights) ? values.weights : [0.6, 0.2, 0.2];
  const candidates = Array.isArray(values.candidates) ? values.candidates : [];
  const preview = text.replace(
    /\S+@\S+|(?:bearer|password|secret|access_token|api[_-]?key)[\s:=]+\S+|(?:\d[ -]?){9,}|(?:gh[pousr]_|github_pat_|sk-|hf_|sk_|rje_)\S+/gi,
    '[DLP]',
  );
  return (
    <div className="col-span-full grid gap-2">
      <label>
        {t('segment.text')}
        <textarea
          className="w-full rounded border bg-background p-2"
          value={text}
          onChange={(e) => patch({ prompt: e.target.value })}
        />
      </label>
      <output className="break-all">DLP · {preview}</output>
      <div className="flex gap-2">
        {['quality', 'cost', 'latency'].map((name, i) => (
          <label key={name}>
            {name}
            <input
              className="w-full"
              type="number"
              min={0}
              max={1}
              step={0.01}
              value={Number(weights[i] ?? 0)}
              onChange={(e) =>
                patch({ weights: weights.map((v, j) => (j === i ? e.target.valueAsNumber : v)) })
              }
            />
          </label>
        ))}
      </div>
      {candidates.map((row, i) => (
        <div key={i} className="grid grid-cols-5">
          {['model_id', 'cost_usd', 'latency_ms', 'quality_score'].map((key) => (
            <label key={key}>
              {key}
              <input
                className="w-full rounded border bg-background p-1"
                type={key === 'model_id' ? 'text' : 'number'}
                step="any"
                value={String(row?.[key] ?? '')}
                onChange={(e) =>
                  patch({
                    candidates: candidates.map((v, j) =>
                      j === i
                        ? {
                            ...v,
                            [key]: key === 'model_id' ? e.target.value : e.target.valueAsNumber,
                          }
                        : v,
                    ),
                  })
                }
              />
            </label>
          ))}
          <button
            type="button"
            onClick={() => patch({ candidates: candidates.filter((_, j) => i !== j) })}
          >
            {t('common.delete')}
          </button>
        </div>
      ))}
      <button
        type="button"
        disabled={candidates.length >= 20}
        onClick={() => patch({ candidates: [...candidates, {}] })}
      >
        {t('pronunciation.add')}
      </button>
    </div>
  );
}
