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
    expect(markup).toContain('Regional route maps');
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
    expect(markup).toContain('Карты маршрутов регионов');
    expect(markup).toContain('Запись в region-a');
    expect(markup).not.toContain('Regional route maps');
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

describe('partition and membership navigation',()=>{
  it('classifies only observed route states, including absent, stale, and remote',async()=>{
    const {routeState,groupMatches,readGroupQuery,changeGroupQuery}=await import('./cluster-navigation');
    const group={region:'region-b',partition_id:0,group_id:'region-b/shard-0',leader_node_id:'b-1',readable:true,writable:false,replica_node_ids:['b-1']};
    const local={NodeID:'b-1',Region:'region-b',Address:'b-1:28091'};
    const route={revision:1,local_region:'region-b',master_region:'region-a',partition_count:1,read_routes:{0:local},write_routes:{0:master}};
    const regionSnapshot={...snapshot,config:{...snapshot.config,revision:'1',partitions:[group],memberships:[{region:'region-b',partition_id:0,group_id:group.group_id,confirmed:true,members:[{peer_id:'7',node_id:'b-1',address:'b-1:28091',raft_address:'http://b-1/raft',voter:true}]}]},routes:{'region-b':route}};
    expect(routeState(regionSnapshot,group)).toBe('local');
    expect(routeState({...regionSnapshot,routes:{'region-b':{...route,read_routes:{0:master}}}},group)).toBe('forwarded');
    expect(routeState({...regionSnapshot,routes:{'region-b':{...route,write_routes:{}}}},group)).toBe('read_only');
    expect(routeState({...regionSnapshot,routes:{'region-b':{...route,read_routes:{}}}},group)).toBe('missing');
    expect(routeState({...regionSnapshot,routes:null},group)).toBe('unobserved');
    expect(routeState({...regionSnapshot,control:'unavailable'},group)).toBe('stale');
    expect(routeState({...regionSnapshot,routes:{'region-b':{...route,revision:0}}},group)).toBe('stale');
    expect(routeState(regionSnapshot,{...group,readable:false})).toBe('stale');
    const params=new URLSearchParams('region=region-b&partition=000&q=b-1%3A28091&state=local');
    const query=readGroupQuery(params,'route');
    expect(query).toMatchObject({region:'region-b',partition:'0',query:'b-1:28091',state:'local'});
    expect(groupMatches(regionSnapshot,group,query,'route')).toBe(true);
    expect(groupMatches(regionSnapshot,group,{...query,state:'forwarded'},'route')).toBe(false);
    expect(groupMatches(regionSnapshot,group,{...query,state:'confirmed'},'membership')).toBe(true);
    expect(groupMatches(regionSnapshot,group,{...query,state:'learner'},'membership')).toBe(false);
    expect(changeGroupQuery(params,{query:'',partition:'1'}).toString()).toBe('region=region-b&partition=1&state=local');
  });
  it('bounds tables and node panels for 128 partitions without omitting the route atlas',async()=>{
    const {pageWindow}=await import('./cluster-navigation');
    const regions=[{region_id:'a',role:'REGION_ROLE_MASTER'},{region_id:'b',role:'REGION_ROLE_SLAVE'},{region_id:'c',role:'REGION_ROLE_SLAVE'}];
    const partitions=regions.flatMap(r=>Array.from({length:128},(_,partition_id)=>({region:r.region_id,partition_id,group_id:`${r.region_id}/shard-${partition_id}`,readable:true,writable:r.region_id==='a',leader_node_id:`${r.region_id}-s${partition_id}`})));
    const big:Snapshot={...snapshot,config:{regions,partitions,partition_count:128,revision:'1'},routes:null};
    const regionsHTML=renderToStaticMarkup(<MemoryRouter><RegionsPage snapshot={big} config={undefined} shards/></MemoryRouter>);
    expect((regionsHTML.match(/class="atlas-cell"/g)??[]).length).toBe(384);
    expect((regionsHTML.match(/\/nodes\?region=/g)??[]).length).toBe(63); // 20 exact assignments per region + regional links
    expect(regionsHTML).toContain('1–20 / 128');
    const nodesHTML=renderToStaticMarkup(<MemoryRouter><NodesPage snapshot={big} config={undefined}/></MemoryRouter>);
    expect((nodesHTML.match(/class="node-group-title"/g)??[]).length).toBe(10);
    expect(nodesHTML).toContain('1–10 / 384');
    const selectedHTML=renderToStaticMarkup(<MemoryRouter initialEntries={['/nodes?region=c&partition=127']}><NodesPage snapshot={big} config={undefined}/></MemoryRouter>);
    expect((selectedHTML.match(/class="node-group-title"/g)??[]).length).toBe(1);
    expect(selectedHTML).toContain('c/shard-127');
    expect(pageWindow(partitions,100,20)).toMatchObject({page:20,pages:20,first:381,last:384});
  });
});

describe('observational source correctness',()=>{
  it('does not present obsolete or inconsistent leader maps as current coverage',async()=>{
    const {routeMapStatus,routeMapInconsistent,routeState}=await import('./cluster-navigation');
    const {health}=await import('./ui');
    const group={region:'region-b',partition_id:0,group_id:'b0',leader_node_id:'b-1',readable:true};
    const read={NodeID:'b-1',Region:'region-b',Address:'b-1:80'};
    const route={revision:1,local_region:'region-b',master_region:'region-a',partition_count:1,read_routes:{0:read},write_routes:{0:master}};
    const actual={...snapshot,config:{...snapshot.config,revision:'1',partition_count:1,partitions:[group]},routes:{'region-b':route}};
    expect(routeMapStatus(actual,'region-b')).toBe('current');
    const obsolete={...actual,routes:{'region-b':{...route,revision:0}}};
    expect(routeMapStatus(obsolete,'region-b')).toBe('stale');
    const markup=renderToStaticMarkup(<MemoryRouter><OverviewPage snapshot={obsolete} config={undefined}/></MemoryRouter>);
    expect(markup).toContain('CP topology readiness');
    expect(markup).toContain('Stale / inconsistent');
    expect(markup).not.toContain('route-coverage" data-tone="good"');
    const wrong={...route,read_routes:{0:{...read,NodeID:'wrong'}}};
    expect(routeMapInconsistent(actual,wrong,false)).toBe(true);
    expect(routeState({...actual,routes:{'region-b':wrong}},group)).toBe('stale');
    expect(routeState({...actual,observation_stale:true},group)).toBe('stale');
    expect(health({...actual,observation_stale:true})).toBe('Stale');
    expect(routeState({...actual,config:{...actual.config,partitions:[{...group,readable:undefined}]}},{...group,readable:undefined})).toBe('stale');
  });
  it('does not invent a partition for a registered node and distinguishes exact group scope',async()=>{
    const {nodeContexts}=await import('./cluster');
    const {partitionMetric}=await import('./api');
    const group={region:'region-b',partition_id:0,group_id:'b0',leader_node_id:'b-1',observed_term:'7',readable:true,replica_node_ids:['b-1']};
    const other={...group,partition_id:1,group_id:'b1',observed_term:'9'};
    const makeMetric=(partition:string,value:string)=>({metric:{console_metric:'oracache_raft_commit_index',node_id:'b-1',region:'region-b',partition},value:[1,value] as const});
    const actual={...snapshot,config:{...snapshot.config,partitions:[group,other],nodes:[...snapshot.config!.nodes!,{node_id:'registered-only',region:'region-b',state:'ready'}]},
      metrics:[makeMetric('0','17'),makeMetric('1','91')]};
    expect(nodeContexts(actual,'registered-only')).toEqual([]);
    expect(nodeContexts(actual,'b-1').map(c=>c.partition)).toEqual([0,1]);
    expect(partitionMetric(actual,'oracache_raft_commit_index','b-1','region-b',undefined)).toBeUndefined();
    expect(partitionMetric(actual,'oracache_raft_commit_index','b-1','region-b',1)?.value[1]).toBe('91');
    expect(partitionMetric({...actual,metrics:[...actual.metrics,makeMetric('1','92')]},'oracache_raft_commit_index','b-1','region-b',1)).toBeUndefined();
    const unassigned=renderToStaticMarkup(<MemoryRouter initialEntries={['/topology?node=registered-only&region=region-b']}><TopologyPage snapshot={actual} config={undefined}/></MemoryRouter>);
    expect(unassigned).toContain('No assignment or membership observed for this node');
    expect(unassigned).toContain('<dt>Partition</dt><dd>—</dd>');
    expect(unassigned).toContain('<dt>Raft term</dt><dd>—</dd>');
    const scoped=renderToStaticMarkup(<MemoryRouter initialEntries={['/topology?node=b-1&region=region-b&nodePartition=1']}><TopologyPage snapshot={actual} config={undefined}/></MemoryRouter>);
    expect(scoped).toContain('Observed group');
    expect(scoped).toContain('<dt>Partition</dt><dd>1</dd>');
    expect(scoped).toContain('<dt>Raft term</dt><dd>9</dd>');
    expect(scoped).toContain('91 / —');
  });
});
