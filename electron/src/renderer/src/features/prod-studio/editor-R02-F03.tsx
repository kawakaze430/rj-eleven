import { useTranslation } from 'react-i18next';
import type { EditorProps } from './studio-inputs';

export default function PitchCurve({ values, patch }: EditorProps) {
  const { t } = useTranslation();
  const points = Array.isArray(values.pitch_curve) ? values.pitch_curve : [];
  const curve = points.length
    ? points.map((p) => ({ position: Number(p?.position), semitones: Number(p?.semitones) }))
    : Array.from({ length: 5 }, (_, i) => ({
        position: i / 4,
        semitones: Number(values.pitch_semitones ?? 0),
      }));
  if (
    curve.length > 128 ||
    curve.some((p) => !Number.isFinite(p.position) || !Number.isFinite(p.semitones))
  )
    return null;
  return (
    <fieldset className="col-span-full grid gap-2">
      <legend>pitch_curve · ±12</legend>
      <svg viewBox="0 0 100 26" aria-hidden="true" className="h-24 w-full text-primary">
        <line x1="0" x2="100" y1="13" y2="13" stroke="currentColor" opacity=".25" />
        <polyline
          fill="none"
          stroke="currentColor"
          strokeWidth=".8"
          points={curve.map((p) => [100 * p.position, 13 - p.semitones].join(',')).join(' ')}
        />
      </svg>
      <div className="flex flex-wrap gap-2">
        {curve.map((p, i) => (
          <label key={i} className="grid flex-1 text-sm">
            {Math.round(p.position * 100)}% · {p.semitones}
            <input
              className="min-w-20 w-full"
              type="range"
              min="-12"
              max="12"
              step=".25"
              value={p.semitones}
              onChange={(e) =>
                patch({
                  pitch_curve: curve.map((point, index) =>
                    index === i ? { ...point, semitones: e.target.valueAsNumber } : point,
                  ),
                })
              }
            />
          </label>
        ))}
      </div>
      <button type="button" disabled={!points.length} onClick={() => patch({ pitch_curve: [] })}>
        {t('common.clear')} · pitch_curve
      </button>
    </fieldset>
  );
}
