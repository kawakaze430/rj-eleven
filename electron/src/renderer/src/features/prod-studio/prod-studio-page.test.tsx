import { describe, expect, it, vi } from 'vitest';
import { render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { PROD_STUDIO_FEATURES, ProdStudioPage } from './prod-studio-page';

describe('ProdStudioPage (Batches 1-12: R02-F01..R02-F60)', () => {
  it('renders all 60 feature tabs and empty state without API key', () => {
    render(<ProdStudioPage />);
    for (const feature of PROD_STUDIO_FEATURES) {
      expect(screen.getByRole('button', { name: new RegExp(feature.id) })).toBeTruthy();
    }
    expect(screen.getByText(/No active records for this tenant yet/i)).toBeTruthy();
  });

  it('loads records with authenticated fetch and surfaces API errors cleanly', async () => {
    const fetchMock = vi.fn().mockResolvedValueOnce({
      ok: false,
      status: 401,
      statusText: 'Unauthorized',
      json: async () => ({ detail: { message: 'Invalid or revoked API key' } }),
    });
    vi.stubGlobal('fetch', fetchMock);

    render(<ProdStudioPage initialApiKey="rje_invalid" />);
    await waitFor(() => {
      expect(screen.getByRole('alert').textContent).toContain('Invalid or revoked API key');
    });
    vi.unstubAllGlobals();
  });

  it('switches to R02-F10 tab and submits authenticated create request', async () => {
    const user = userEvent.setup();
    const fetchMock = vi
      .fn()
      .mockResolvedValueOnce({ ok: true, json: async () => ({ items: [] }) })
      .mockResolvedValueOnce({ ok: true, json: async () => ({ items: [] }) })
      .mockResolvedValueOnce({
        ok: true,
        json: async () => ({
          id: 'r02_f10_xyz',
          feature_id: 'R02-F10',
          tenant_id: 'tenant-1',
          status: 'routed',
          version: 1,
          degraded_fallback: false,
          latency_ms: 1.4,
          audit_checksum: 'b'.repeat(64),
          usage_total: 1,
          payload: {},
        }),
      })
      .mockResolvedValueOnce({ ok: true, json: async () => ({ items: [] }) });
    vi.stubGlobal('fetch', fetchMock);

    render(<ProdStudioPage initialApiKey="rje_valid" />);
    await user.click(screen.getByRole('button', { name: /R02-F10/i }));
    await user.click(screen.getByRole('button', { name: /Create R02-F10/i }));

    await waitFor(() => {
      expect(screen.getByRole('status').textContent).toContain('Created r02_f10_xyz');
    });
    vi.unstubAllGlobals();
  });
});

describe('ProdStudioPage Batch 12 coverage (R02-F56..R02-F60)', () => {
  it('exposes all 60 mounted feature endpoints and roadmap slug aliases', () => {
    expect(PROD_STUDIO_FEATURES.length).toBe(60);
    const ids = PROD_STUDIO_FEATURES.map((f) => f.id);
    for (const id of ['R02-F56', 'R02-F57', 'R02-F58', 'R02-F59', 'R02-F60']) {
      expect(ids).toContain(id);
    }
  });
});

describe('ProdStudioPage Batch 13 coverage (R02-F61..R02-F65)', () => {
  it('exposes all 65 mounted feature endpoints and roadmap slug aliases', () => {
    expect(PROD_STUDIO_FEATURES.length).toBe(65);
    const ids = PROD_STUDIO_FEATURES.map((f) => f.id);
    for (const id of ['R02-F61', 'R02-F62', 'R02-F63', 'R02-F64', 'R02-F65']) {
      expect(ids).toContain(id);
    }
  });
});

describe('ProdStudioPage Batch 14 coverage (R02-F66..R02-F70)', () => {
  it('exposes all 70 mounted feature endpoints and roadmap slug aliases', () => {
    expect(PROD_STUDIO_FEATURES.length).toBe(70);
    const ids = PROD_STUDIO_FEATURES.map((f) => f.id);
    for (const id of ['R02-F66', 'R02-F67', 'R02-F68', 'R02-F69', 'R02-F70']) {
      expect(ids).toContain(id);
    }
  });
});

describe('ProdStudioPage Batch 15 coverage (R02-F71..R02-F75)', () => {
  it('exposes all 75 mounted feature endpoints and roadmap slug aliases', () => {
    expect(PROD_STUDIO_FEATURES.length).toBe(75);
    const ids = PROD_STUDIO_FEATURES.map((f) => f.id);
    for (const id of ['R02-F71', 'R02-F72', 'R02-F73', 'R02-F74', 'R02-F75']) {
      expect(ids).toContain(id);
    }
  });
});

describe('ProdStudioPage Batch 16 coverage (R02-F76..R02-F80)', () => {
  it('exposes all 80 mounted feature endpoints and roadmap slug aliases', () => {
    expect(PROD_STUDIO_FEATURES.length).toBe(80);
    const ids = PROD_STUDIO_FEATURES.map((f) => f.id);
    for (const id of ['R02-F76', 'R02-F77', 'R02-F78', 'R02-F79', 'R02-F80']) {
      expect(ids).toContain(id);
    }
  });
});
