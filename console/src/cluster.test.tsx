import { renderToStaticMarkup } from 'react-dom/server';
import { MemoryRouter } from 'react-router';
import { describe, expect, it } from 'vitest';
import type { Snapshot } from './api';
import { OverviewPage, TopologyPage } from './cluster';

const master = { NodeID: 'a-1', Region: 'region-a', Address: 'a-1:28091' };
const snapshot: Snapshot = {
  at: '2026-11-30T00:00:00Z',
  topology_at: '2026-11-30T00:00:00Z',
  control: 'connected',
  docker: 'connected',
  monitoring: 'connected',
  grafana: 'connected',
  config: {
    regions: [{ region_id: 'region-b', role: 'REGION_ROLE_SLAVE' }],
    partitions: [{ region: 'region-b', readable: true, writable: false }],
    nodes: [{ region: 'region-b', node_id: 'b-1', state: 'ready' }],
  },
  routes: {
    'region-b': { revision: 1, local_region: 'region-b', master_region: 'region-a', partition_count: 1,
      read_routes: {}, write_routes: { 0: master } },
  },
  metrics: [],
  containers: [],
  events: [],
};

describe('cluster pages', () => {
  it('shows Gateway route coverage and its write destination on the overview', () => {
    const markup = renderToStaticMarkup(<MemoryRouter><OverviewPage snapshot={snapshot} config={undefined} /></MemoryRouter>);
    expect(markup).toContain('Regional availability');
    expect(markup).toContain('0 / 1');
    expect(markup).toContain('Write to region-a');
    expect(markup).toContain('Recent Events');
    expect(markup).not.toContain('Geographic Map');
  });

  it('distinguishes an unobserved Gateway from unavailable partition routes', () => {
    const markup = renderToStaticMarkup(<MemoryRouter>
      <OverviewPage snapshot={{ ...snapshot, routes: null }} config={undefined} />
    </MemoryRouter>);
    expect(markup).toContain('Unobserved');
    expect(markup).not.toContain('0 / 1');
  });

  it('keeps the interactive map on the topology route', () => {
    const markup = renderToStaticMarkup(<MemoryRouter><TopologyPage snapshot={snapshot} config={undefined} /></MemoryRouter>);
    expect(markup).toContain('Geographic Map');
    expect(markup).not.toContain('Recent Events');
    expect(markup).not.toContain('Gateway p95');
  });
});
