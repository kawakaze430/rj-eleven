import '@/i18n';
import { fireEvent, render, screen } from '@testing-library/react';
import { it, expect, vi } from 'vitest';
import Editor from './editor-R02-F10';
it('redacts a preview and preserves untouched weights', () => {
  const patch = vi.fn();
  render(<Editor values={{ prompt: 'user@example.org' }} patch={patch} />);
  expect(screen.getByRole('status').textContent).toContain('[DLP]');
  fireEvent.change(screen.getByLabelText('quality'), { target: { value: '0.5' } });
  expect(patch).toHaveBeenCalledWith({ weights: [0.5, 0.2, 0.2] });
});
