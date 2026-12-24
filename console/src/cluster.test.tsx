import { renderToStaticMarkup } from 'react-dom/server';
import { MemoryRouter } from 'react-router';
import { describe, expect, it } from 'vitest';
import type { Snapshot } from './api';
import { OverviewPage, TopologyPage, RegionsPage } from './cluster';
import { NodesPage, OperationsPage } from './nodes';
import { I18nProvider } from './i18n';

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

describe('Russian cluster pages', () => {
  it('localizes overview and route status while preserving the region identifier', () => {
    const markup = renderToStaticMarkup(<I18nProvider initialLang="ru"><MemoryRouter><OverviewPage snapshot={snapshot} config={undefined} /></MemoryRouter></I18nProvider>);
    expect(markup).toContain('Обзор кластера');
    expect(markup).toContain('Доступность регионов');
    expect(markup).toContain('Запись в region-a');
    expect(markup).not.toContain('Regional availability');
  });
  it('localizes map controls and regional table labels', () => {
    const map = renderToStaticMarkup(<I18nProvider initialLang="ru"><MemoryRouter><TopologyPage snapshot={snapshot} config={undefined} /></MemoryRouter></I18nProvider>);
    const regions = renderToStaticMarkup(<I18nProvider initialLang="ru"><MemoryRouter><RegionsPage snapshot={snapshot} config={undefined} /></MemoryRouter></I18nProvider>);
    expect(map).toContain('Карта мира');
    expect(map).toContain('Логическая схема');
    expect(map).toContain('Увеличить');
    expect(regions).toContain('Регион записи шлюза');
    expect(regions).toContain('Партиция / группа');
    expect(regions).toContain('region-b');
  });
  it('localizes node administration and lifecycle journal', () => {
    const nodes = renderToStaticMarkup(<I18nProvider initialLang="ru"><MemoryRouter><NodesPage snapshot={snapshot} config={undefined} /></MemoryRouter></I18nProvider>);
    const ops = renderToStaticMarkup(<I18nProvider initialLang="ru"><MemoryRouter><OperationsPage snapshot={snapshot} config={undefined} /></MemoryRouter></I18nProvider>);
    expect(nodes).toContain('Узлы хранения');
    expect(nodes).toContain('Управление составом групп отключено.');
    expect(ops).toContain('Операции и события');
    expect(ops).toContain('Журнал операций');
  });
});

describe('cluster health', () => {
  it('does not report healthy when any master partition cannot accept writes', async () => {
    const { health } = await import('./ui');
    const masterRegion = { region_id: 'a', role: 'REGION_ROLE_MASTER' };
    const slaveRegion = { region_id: 'b', role: 'REGION_ROLE_SLAVE' };
    const healthy: Snapshot = {...snapshot, config: {
      regions: [masterRegion, slaveRegion], partition_count:2,
      partitions: [
        { region:'a', partition_id:0, readable:true, writable:true },
        { region:'a', partition_id:1, readable:true, writable:true },
        { region:'b', partition_id:0, readable:true, writable:false },
        { region:'b', partition_id:1, readable:true, writable:false }
      ]
    }};
    expect(health(healthy)).toBe('Healthy');
    const partitions = healthy.config?.partitions ?? [];
    expect(health({...healthy,config:{...healthy.config,partitions:partitions.map(group=>group.region==='a'&&group.partition_id===1?{...group,writable:false}:group)}})).toBe('Degraded');
    expect(health({...healthy,config:{...healthy.config,partitions:partitions.slice(0,3)}})).toBe('Degraded');
    expect(health({...healthy,control:'unavailable'})).toBe('Stale');
  });
});
