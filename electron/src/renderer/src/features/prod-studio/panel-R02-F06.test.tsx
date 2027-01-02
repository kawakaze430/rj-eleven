import '@/i18n';
import { fireEvent, render, screen } from '@testing-library/react';
import { it, expect, vi } from 'vitest';
import Editor from './editor-R02-F06';
const patch = vi.fn();
it('escapes authored XML and preserves IPA entries when synthesis is enabled', () => {
  const view = render(
    <Editor
      values={{
        ssml_markup: '<speak><script>hello</script></speak>',
        entries: [{ grapheme: 'York', ipa_phoneme: 'x' }],
      }}
      patch={patch}
    />,
  );
  expect(view.container.querySelector('script')).toBeNull();
  expect(view.container.querySelector('pre')?.textContent).toContain('<script>');
  fireEvent.change(screen.getByLabelText('ipa_phoneme'), { target: { value: 'jɔrk' } });
  expect(patch).toHaveBeenCalledWith({ entries: [{ grapheme: 'York', ipa_phoneme: 'jɔrk' }] });
  fireEvent.click(screen.getByRole('checkbox'));
  expect(patch).toHaveBeenCalledWith({ synthesize: true });
});
