import { useTranslation } from 'react-i18next';
import type { EditorProps } from './studio-inputs';
export default function Editor({ values, patch }: EditorProps) {
  const { t } = useTranslation();
  const markup = typeof values.ssml_markup === 'string' ? values.ssml_markup : '';
  const rows = Array.isArray(values.entries) ? values.entries : [];
  return (
    <div className="col-span-full grid gap-2">
      <label>
        SSML
        <textarea
          aria-label="SSML"
          className="w-full rounded-md border bg-background p-2 font-mono"
          maxLength={20000}
          value={markup}
          onChange={(e) => patch({ ssml_markup: e.target.value })}
        />
      </label>
      <pre className="whitespace-pre-wrap break-all rounded-md bg-muted p-2">
        {markup.split(/(<[^<>]*>)/g).map((part, index) => (
          <span
            key={index}
            className={part.startsWith('<') ? 'font-semibold text-primary' : undefined}
          >
            {part}
          </span>
        ))}
      </pre>
      {rows.map((row, i) => (
        <div className="flex gap-2" key={i}>
          {['grapheme', 'ipa_phoneme'].map((key) => (
            <label key={key}>
              {key}
              <input
                className="w-full rounded-md border bg-background p-2"
                maxLength={120}
                value={String(row?.[key] ?? '')}
                onChange={(e) =>
                  patch({
                    entries: rows.map((r, j) => (j === i ? { ...r, [key]: e.target.value } : r)),
                  })
                }
              />
            </label>
          ))}
          <button type="button" onClick={() => patch({ entries: rows.filter((_, j) => j !== i) })}>
            {t('common.delete')}
          </button>
        </div>
      ))}
      <button
        type="button"
        disabled={rows.length >= 100}
        onClick={() => patch({ entries: [...rows, { grapheme: '', ipa_phoneme: '' }] })}
      >
        {t('pronunciation.add')} · IPA
      </button>
      <label>
        <input
          type="checkbox"
          checked={values.synthesize === true}
          onChange={(e) => patch({ synthesize: e.target.checked })}
        />{' '}
        WAV · 24 kHz
      </label>
    </div>
  );
}
