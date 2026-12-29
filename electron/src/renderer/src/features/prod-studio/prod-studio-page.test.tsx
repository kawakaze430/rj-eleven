import '@/i18n';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { fireEvent, render, screen, waitFor } from '@testing-library/react';
import { PROD_STUDIO_FEATURES, ProdStudioPage } from './prod-studio-page';

const features = PROD_STUDIO_FEATURES.map((item, index) => ({
  id: item.id,
  endpoint: item.endpoint,
  alias: item.roadmapAlias,
  update: index === 0 ? 'PUT' : 'PATCH',
}));
const record = { id: 'speech_1', version: 3, payload: { text: 'hello' }, status: 'active' };
const reply = (data: unknown, status = 200) =>
  new Response(JSON.stringify(data), { status, headers: { 'Content-Type': 'application/json' } });
const click = (name: RegExp) => fireEvent.click(screen.getByRole('button', { name }));
function connect(fetchMock: ReturnType<typeof vi.fn>) {
  vi.stubGlobal('fetch', fetchMock);
  render(<ProdStudioPage />);
  fireEvent.change(screen.getByLabelText(/API key/i), { target: { value: 'session-credential' } });
  expect(fetchMock).not.toHaveBeenCalled();
  click(/Connect/i);
}
afterEach(() => {
  vi.unstubAllGlobals();
});

describe('Studio contracts', () => {
  it('offers the 80 distinct canonical routes and aliases only after discovery', async () => {
    const fetchMock = vi
      .fn()
      .mockResolvedValueOnce(reply({ features }))
      .mockResolvedValueOnce(reply({ items: [] }))
      .mockResolvedValueOnce(reply({ items: [record] }));
    connect(fetchMock);
    await screen.findByText(/Nothing here yet/i);
    const choices = screen.getAllByRole('option');
    expect(choices).toHaveLength(80);
    expect(new Set(features.flatMap((f) => [f.endpoint, f.alias])).size).toBe(160);
    for (const [index, choice] of choices.entries()) {
      expect(choice.textContent).toContain('R02-F' + String(index + 1).padStart(2, '0'));
    }
    fireEvent.change(screen.getByRole('combobox'), { target: { value: 'R02-F80' } });
    await screen.findByText(/speech_1/);
    expect(fetchMock.mock.calls[2][0]).toMatch(/\/autonomous-nl-execution$/);
    click(/Clear/i);
    expect(screen.queryByText(/speech_1/)).toBeNull();
  });
  it('handles an installation without feature branches', async () => {
    const request = vi.fn().mockResolvedValueOnce(reply({ features: [] }));
    connect(request);
    await screen.findByText(/0 \/ 80/);
    expect(request).toHaveBeenCalledTimes(1);
  });
  it('rejects catalog redirects and displays server errors', async () => {
    const request = vi
      .fn()
      .mockResolvedValueOnce(reply({ detail: { message: 'Revoked' } }, 401))
      .mockResolvedValueOnce(
        reply({ features: [{ ...features[0], endpoint: 'https://example.org' }] }),
      );
    connect(request);
    expect((await screen.findByRole('alert')).textContent).toContain('401 Revoked');
    click(/Refresh/i);
    await waitFor(() => expect(screen.getByRole('alert').textContent).toContain('JSON'));
    expect(request).toHaveBeenCalledTimes(2);
  });
  it('reuses the creation key after a lost response and requires delete confirmation', async () => {
    const request = vi
      .fn()
      .mockResolvedValueOnce(reply({ features: [features[0]] }))
      .mockResolvedValueOnce(reply({ items: [] }))
      .mockRejectedValueOnce(new Error('disconnected'))
      .mockResolvedValueOnce(reply(record))
      .mockResolvedValueOnce(reply({ items: [record] }))
      .mockResolvedValueOnce(new Response(null, { status: 204 }))
      .mockResolvedValueOnce(reply({ items: [] }));
    connect(request);
    await screen.findByText(/Nothing here yet/i);
    fireEvent.change(screen.getByLabelText('JSON'), { target: { value: '{"text":"hello"}' } });
    click(/POST/);
    await screen.findByRole('alert');
    click(/POST/);
    await screen.findByRole('button', { name: /Edit/i });
    const first = request.mock.calls[2][1];
    expect(first.headers.get('X-API-Key')).toBe('session-credential');
    expect(first.headers.get('Idempotency-Key')).toBeTruthy();
    expect(request.mock.calls[3][1].headers.get('Idempotency-Key')).toBe(
      first.headers.get('Idempotency-Key'),
    );
    click(/Delete/i);
    expect(request).toHaveBeenCalledTimes(5);
    click(/Confirm/i);
    await screen.findByText(/Nothing here yet/i);
    expect(request.mock.calls[5][1].method).toBe('DELETE');
  });
  it.each([0, 1])('enforces record versions on update for route %i', async (index) => {
    const f = features[index];
    const request = vi
      .fn()
      .mockResolvedValueOnce(reply({ features: [f] }))
      .mockResolvedValueOnce(reply({ items: [record] }))
      .mockResolvedValueOnce(reply({ detail: 'stale version' }, 409));
    connect(request);
    await screen.findByRole('button', { name: /Edit/i });
    click(/Edit/i);
    const draft = screen.getByLabelText('JSON');
    fireEvent.change(draft, { target: { value: '[]' } });
    click(new RegExp(f.update));
    await screen.findByRole('alert');
    expect(request).toHaveBeenCalledTimes(2);
    fireEvent.change(draft, { target: { value: '{"expected_version":22,"text":"changed"}' } });
    click(new RegExp(f.update));
    await waitFor(() =>
      expect(screen.getByRole('alert').textContent).toContain('409 stale version'),
    );
    const init = request.mock.calls[2][1];
    expect(init.method).toBe(f.update);
    expect(JSON.parse(init.body)).toEqual({ text: 'changed', expected_version: 3 });
  });
});
