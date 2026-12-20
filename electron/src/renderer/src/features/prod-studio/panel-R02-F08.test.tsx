import '@/i18n';
import { fireEvent, render, screen } from '@testing-library/react';
import { it, expect, vi } from 'vitest';
import Editor from './editor-R02-F08';
const patch = vi.fn();
it('edits pauses without replacing other speakers', () => {
  render(<Editor values={{ turns: [{ speaker_id: 'A' }, { speaker_id: 'B' }] }} patch={patch} />);
  fireEvent.change(screen.getAllByLabelText('pause_before_ms')[1], { target: { value: '120' } });
  expect(patch).toHaveBeenCalledWith({
    turns: [{ speaker_id: 'A' }, { speaker_id: 'B', pause_before_ms: 120 }],
  });
});
