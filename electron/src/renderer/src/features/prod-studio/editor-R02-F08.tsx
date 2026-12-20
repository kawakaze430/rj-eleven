import { useTranslation } from 'react-i18next';
import type { EditorProps } from './studio-inputs';
export default function Editor({ values, patch }: EditorProps) {
  const { t } = useTranslation();
  const turns = Array.isArray(values.turns) ? values.turns : [];
  return (
    <div className="col-span-full grid gap-2">
      {turns.map((turn, i) => (
        <div className="grid grid-cols-4 gap-2" key={i}>
          {['speaker_id', 'text', 'pause_before_ms'].map((key) => (
            <label key={key}>
              {key}
              <input
                className="w-full rounded-md border bg-background p-2"
                type={key === 'pause_before_ms' ? 'number' : 'text'}
                value={String(turn?.[key] ?? '')}
                onChange={(e) =>
                  patch({
                    turns: turns.map((r, j) =>
                      j === i
                        ? {
                            ...r,
                            [key]:
                              key === 'pause_before_ms' ? e.target.valueAsNumber : e.target.value,
                          }
                        : r,
                    ),
                  })
                }
              />
            </label>
          ))}
          <button type="button" onClick={() => patch({ turns: turns.filter((_, j) => j !== i) })}>
            {t('common.delete')}
          </button>
        </div>
      ))}
      <button
        type="button"
        disabled={turns.length >= 100}
        onClick={() =>
          patch({ turns: [...turns, { speaker_id: '', text: '', pause_before_ms: 150 }] })
        }
      >
        {t('pronunciation.add')}
      </button>
      <div className="grid gap-1">
        {Array.from(new Set(turns.map((row) => String(row?.speaker_id ?? '')))).map((speaker) => (
          <div key={speaker} className="flex gap-1">
            <span>{speaker}</span>
            {turns.map((turn, i) => (
              <span
                key={i}
                className={
                  turn?.speaker_id === speaker ? 'flex-1 rounded bg-primary' : 'flex-1 bg-muted'
                }
                title={String(turn?.text ?? '')}
              />
            ))}
          </div>
        ))}
      </div>
    </div>
  );
}
