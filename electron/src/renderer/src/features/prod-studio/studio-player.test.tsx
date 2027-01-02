import '@/i18n';
import { act, render, screen, fireEvent, waitFor } from '@testing-library/react';
import { it, expect, vi, afterEach } from 'vitest';
import { StudioAudio, StudioInputs } from './studio-inputs';

afterEach(() => {
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
});

it('keeps existing tenant choices editable without offering foreign values', () => {
  const change = vi.fn();
  const view = render(
    <StudioInputs
      feature="R02-F01"
      draft="{}"
      operation="one"
      change={change}
      recent={[
        { payload: { language_code: 'de', voice_profile_id: 'speaker-A' } },
        { payload: null },
      ]}
    />,
  );
  const voice = screen.getByLabelText('Voice') as HTMLInputElement;
  expect(voice.list?.options[0]?.value).toBe('speaker-A');
  fireEvent.change(voice, { target: { value: 'speaker-B' } });
  expect(JSON.parse(change.mock.calls[0][0]).voice_profile_id).toBe('speaker-B');
  view.rerender(
    <StudioInputs feature="R02-F01" draft="{}" operation="two" change={change} recent={[]} />,
  );
  expect(voice.list).toBeNull();
});

it('recovers from invalid media and releases the authenticated clip on unmount', async () => {
  const fetchMedia = vi
    .fn()
    .mockResolvedValueOnce(new Response('bad'))
    .mockResolvedValueOnce(new Response('RIFF', { headers: { 'Content-Type': 'audio/wav' } }));
  vi.stubGlobal('fetch', fetchMedia);
  vi.spyOn(URL, 'createObjectURL').mockReturnValue('blob:studio');
  const release = vi.spyOn(URL, 'revokeObjectURL').mockImplementation(() => {});
  const view = render(
    <StudioAudio feature="R02-F01" path="/api/v2/rj_eleven/tts/one" apiKey="session-credential" />,
  );
  fireEvent.click(screen.getByRole('button'));
  await screen.findByRole('button', { name: /something went wrong/i });
  fireEvent.click(screen.getByRole('button'));
  await waitFor(() =>
    expect(view.container.querySelector('audio')?.getAttribute('src')).toBe('blob:studio'),
  );
  expect(fetchMedia.mock.calls[1][0]).toMatch(/\/one\/audio$/);
  const init = fetchMedia.mock.calls[1][1];
  expect(new Headers(init.headers).get('X-API-Key')).toBe('session-credential');
  expect(init.redirect).toBe('error');
  view.unmount();
  expect(release).toHaveBeenCalledWith('blob:studio');
});

it('aborts in-flight media and prevents a late response replacing a restarted clip', async () => {
  const wav = () => new Response('RIFF', { headers: { 'Content-Type': 'audio/wav' } });
  let resolve!: (response: Response) => void;
  const pending = new Promise<Response>((done) => {
    resolve = done;
  });
  const fetchMedia = vi.fn().mockReturnValueOnce(pending).mockResolvedValueOnce(wav());
  vi.stubGlobal('fetch', fetchMedia);
  const create = vi.spyOn(URL, 'createObjectURL').mockReturnValue('blob:second');
  const release = vi.spyOn(URL, 'revokeObjectURL').mockImplementation(() => {});
  const pause = vi.spyOn(HTMLMediaElement.prototype, 'pause').mockImplementation(() => {});
  const view = render(
    <StudioAudio feature="R02-F01" path="/api/v2/rj_eleven/tts/one" apiKey="session-credential" />,
  );
  fireEvent.click(screen.getByRole('button'));
  fireEvent.click(screen.getByRole('button', { name: /stop/i }));
  expect(fetchMedia.mock.calls[0][1].signal.aborted).toBe(true);
  fireEvent.click(screen.getByRole('button'));
  await waitFor(() =>
    expect(view.container.querySelector('audio')?.getAttribute('src')).toBe('blob:second'),
  );
  await act(async () => {
    resolve(wav());
    await pending;
  });
  expect(create).toHaveBeenCalledTimes(1);
  fireEvent.click(screen.getByRole('button', { name: /stop/i }));
  expect(pause).toHaveBeenCalledTimes(1);
  expect(view.container.querySelector('audio')).toBeNull();
  expect(release).toHaveBeenCalledWith('blob:second');
  view.unmount();
});
