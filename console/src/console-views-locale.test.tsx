import { renderToStaticMarkup } from 'react-dom/server';
import type { ReactNode } from 'react';
import { MemoryRouter } from 'react-router';
import { describe, expect, it } from 'vitest';
import { DataPage } from './data';
import { InfrastructurePage, LogsPage, ServicesPage } from './infrastructure';
import { I18nProvider } from './i18n';
import type { Language } from './i18n';
import { GRPCPage, ReplicationPage, SettingsPage } from './system';

const empty = { config: undefined, snapshot: undefined };
const view = (node: ReactNode, lang: Language = 'ru', path = '/') =>
  renderToStaticMarkup(<I18nProvider initialLang={lang}><MemoryRouter initialEntries={[path]}>{node}</MemoryRouter></I18nProvider>);

describe('localized console tools', () => {
  it('renders the Russian Data Explorer without translating protocol actions', () => {
    const html = view(<DataPage {...empty} />);
    for (const text of ['Данные кэша', 'Ключ кэша', 'Создать ключ', 'Ключи сеанса', 'Ревизия', 'Метаданные', 'Только чтение', '>GET<', '>PUT<', '>DELETE<']) expect(html).toContain(text);
    expect(html).not.toContain('Compare Regions');
    expect(view(<DataPage {...empty} />, 'en')).toContain('Compare Regions');
  });

  it('keeps protocols and service IDs readable in Russian API documentation', () => {
    const html = view(<GRPCPage {...empty} documentation />);
    for (const text of ['Гарантии', 'Документация API', 'gateway.v1.CacheGateway', 'Get, Put, Delete, BatchGet, BatchPut']) expect(html).toContain(text);
  });

  it('localizes monitoring, Docker views and their empty and connection states', () => {
    expect(view(<ReplicationPage {...empty} />)).toContain('Пока нет метрик репликации.');
    const inventory = view(<InfrastructurePage {...empty} />);
    for (const text of ['Контейнеры', 'Сети', 'Тома', 'Контейнеры проекта не обнаружены.']) expect(inventory).toContain(text);
    expect(view(<InfrastructurePage {...empty} />, 'ru', '/containers?tab=networks')).toContain('Подсети');
    expect(view(<LogsPage {...empty} />)).toContain('Подходящих строк не найдено.');
    expect(view(<ServicesPage {...empty} />)).toContain('Обмен сообщениями и состав группы Raft');
  });

  it('exposes accessible language and theme settings in either language', () => {
    const page = <SettingsPage {...empty} theme="dark" changeTheme={() => undefined} />;
    const ru = view(page), en = view(page, 'en');
    expect(ru).toContain('aria-label="Язык интерфейса"');
    expect(ru).toContain('lang="ru" aria-pressed="true"');
    expect(en).toContain('lang="en" aria-pressed="true"');
    expect(ru).toContain('Тёмная');
    expect(en).toContain('Settings');
    expect(view(<SettingsPage {...empty} theme="dark" changeTheme={() => undefined} profiles />)).not.toContain('aria-label="Язык интерфейса"');
  });
});

it('matches outbox measurements to the exact source leader, destination and partition', async () => {
  const { metric } = await import('./api');
  const makeMetric = (target: string, partition: string, value: string) => ({
    metric: { console_metric: 'oracache_replication_outbox_pending', region: 'a', node_id:'a-1', target_region:target, partition },
    value: [0,value] as const
  });
  const snapshot = { at:'2026-12-24T00:00:00Z',topology_at:'2026-12-24T00:00:00Z',control:'connected',docker:'disabled',monitoring:'connected',grafana:'unmonitored',
    config:null,routes:null,containers:null,events:[],metrics:[makeMetric('b','0','7'),makeMetric('c','0','13'),makeMetric('c','1','23')] };
  expect(metric(snapshot,'oracache_replication_outbox_pending','a-1','a',{target_region:'c',partition:'0'})?.value[1]).toBe('13');
  expect(metric(snapshot,'oracache_replication_outbox_pending','a-1','a',{target_region:'c',partition:'1'})?.value[1]).toBe('23');
  expect(metric(snapshot,'oracache_replication_outbox_pending','a-1','a',{target_region:'d',partition:'0'})).toBeUndefined();
});

it('distinguishes disabled observational integrations from failed connections', async () => {
  const { SourceNotice } = await import('./ui');
  const disabled = view(<SourceNotice source="Docker" state="disabled" />,'en');
  expect(disabled).toContain('Not configured');
  expect(disabled).not.toContain('role="alert"');
  expect(view(<SourceNotice source="Docker" state="unavailable" />,'en')).toContain('role="alert"');
});

it('separates observed regional facts from architecture and recognizes real demo container names', async () => {
  const { observedRegions } = await import('./service-architecture');
  const { category } = await import('./infrastructure');
  const snapshot = { at:'2026-12-24T00:00:00Z',topology_at:'2026-12-24T00:00:00Z',control:'connected',docker:'disabled',monitoring:'disabled',grafana:'disabled',metrics:null,containers:null,events:[],
    routes:{'region-a':{revision:3,local_region:'region-a',master_region:'region-a',partition_count:1,read_routes:{'0':{NodeID:'a-1',Address:'a:80',Region:'region-a'}},write_routes:{'0':{NodeID:'a-1',Address:'a:80',Region:'region-a'}}}},
    config:{revision:'3',partition_count:1,regions:[{region_id:'region-a',role:'REGION_ROLE_MASTER'},{region_id:'region-b',role:'REGION_ROLE_SLAVE'}],nodes:[{node_id:'a-1',region:'region-a',state:'ready'},{node_id:'b-1',region:'region-b',state:'dead'}],partitions:[{region:'region-a',partition_id:0,readable:true,writable:true},{region:'region-b',partition_id:0,readable:false,writable:false}]}};
  expect(observedRegions(snapshot)).toMatchObject([{id:'region-a',role:'Master',localRoutes:1,readyNodes:1,groups:1},{id:'region-b',role:'Replica',localRoutes:0,readyNodes:0,groups:1,hasRoute:false}]);
  expect(observedRegions({...snapshot,control:'unavailable'})[0]?.localRoutes).toBe(0);
  expect(observedRegions(undefined)).toEqual([]);
  const html=view(<ServicesPage snapshot={snapshot} config={undefined}/>);
  expect(html).toContain('Логический путь, не трасса запросов.');
  expect(html).toContain('/shards?region=region-a');
  expect(html).toContain('Карта Gateway не наблюдается');
  const container=(service:string)=>({id:service,name:service,service,image:'local',state:'running',status:'running',created:0,networks:null,ports:null,managed:false});
  for(const name of ['node-1','a-3','region-b-s0-n1'])expect(category(container(name))).toBe('Storage Node');
  expect(category(container('gw-region-b-1'))).toBe('API Gateway');
  expect(category(container('oracache-load'))).toBe('Load Generator');
  expect(category(container('custom-service'))).toBe('custom-service');
});

it('keeps queue values and missing/ambiguous observations distinct and tied to the exact source leader', async()=>{
  const { queueObservations,latestReplicationRun }=await import('./replication-overview');
  const { OutboxOverview,ReplicationProbeOverview }=await import('./replication-overview');
  const sample=(kind:string,target:string,partition:string,node:string,value:string,at=10)=>({metric:{console_metric:`oracache_replication_outbox_${kind}`,region:'a',target_region:target,partition,node_id:node},value:[at,value] as const});
  const snapshot={at:'2026-12-24T00:00:00Z',topology_at:'2026-12-24T00:00:00Z',control:'connected',docker:'disabled',monitoring:'connected',grafana:'disabled',routes:null,containers:null,events:[],
    config:{partitions:[{region:'a',partition_id:0,leader_node_id:'a-1',readable:true},{region:'b',partition_id:0,leader_node_id:'b-1',readable:true},{region:'c',partition_id:0,leader_node_id:'c-1',readable:false}]},
    metrics:[sample('pending','b','0','a-2','99'),sample('pending','b','0','a-1','0'),sample('limit','b','0','a-1','10'),sample('pending','c','0','a-1','11'),sample('limit','c','0','a-1','10'),sample('limit','d','0','a-1','10'),sample('pending','e','0','a-1','7'),sample('pending','e','0','a-1','8'),sample('limit','e','0','a-1','10'),sample('pending','f','0','a-2','2'),sample('limit','f','0','a-2','10'),sample('pending','g','0','a-1','4',11),sample('limit','g','0','a-1','10',12)]};
  const rows=queueObservations(snapshot);
  expect(rows).toMatchObject([{target:'b',pending:0,limit:10,state:'measured',targetReadable:true},{target:'c',pending:11,limit:10,state:'measured',targetReadable:false,reportedTargetLeader:'c-1'},{target:'d',limit:10,state:'partial'},{target:'e',limit:10,state:'partial'},{target:'f',state:'unobserved'},{target:'g',pending:4,limit:10,state:'partial'}]);
  expect(rows[3]?.pending).toBeUndefined();
  expect(rows[4]?.pending).toBeUndefined();
  expect(queueObservations({...snapshot,control:'unavailable'}).every(r=>r.pending===undefined&&r.state==='unobserved')).toBe(true);
  expect(queueObservations({...snapshot,monitoring:'disabled'})).toEqual([]);
  const html=view(<OutboxOverview snapshot={snapshot}/>);
  expect(html).toContain('110%');expect(html).toContain('0 / 10');expect(html).toContain('Заполнение неизвестно');expect(html).toContain('Последний известный');
  const base={state:'done',phase:'done',completed:4,total:4,settings:{scenario:'replication',requests:4,concurrency:1,rps:0,seed:1,view:'basic'},results:null,id:'1'.repeat(32)} as const;
  const history=[{...base,state:'running' as const},{...base,settings:{...base.settings,scenario:'read' as const}},{...base,state:'cancelled' as const},base];
  expect(latestReplicationRun(history)?.state).toBe('cancelled');
  expect(view(<ReplicationProbeOverview loading={false} regionCount={1}/>)).toContain('минимум с двумя регионами');
  expect(view(<ReplicationProbeOverview loading={false} run={base}/>)).toContain(`archive=${base.id}`);
});

it('prefills only a synthetic manual profile key and distinguishes verified local region agreement', async()=>{
  const { isManualProfileKey,manualKeyLink }=await import('./demo-key');
  const {comparisonSummary}=await import('./data');
  expect(isManualProfileKey('profile-demo:manual:overview:10000')).toBe(true);
  expect(isManualProfileKey('profile-demo:manual:42')).toBe(true);
  for(const key of ['profile-demo:manual:10001','profile-demo:run-a:42','profile-demo:manual:0','profile-demo:manual:01','private:user:key','profile-demo:manual:1\n'])expect(isManualProfileKey(key)).toBe(false);
  expect(manualKeyLink('profile-demo:manual:42','region-a')).toBe('/data?demoKey=profile-demo%3Amanual%3A42&region=region-a');
  expect(manualKeyLink('private:user:key')).toBeUndefined();
  const keyPage=view(<DataPage {...empty}/>,'ru','/data?demoKey=profile-demo%3Amanual%3Aoverview%3A42');
  expect(keyPage).toContain('Тестовый ключ профиля');expect(keyPage).toContain('value="profile-demo:manual:overview:42"');
  expect(view(<DataPage {...empty}/>,'ru','/data?demoKey=private%3Auser%3Akey')).not.toContain('private:user:key');
  const observed=(region:string,rev='18446744073709551615',sha256='a'.repeat(64))=>({region,rev,sha256,status:'GET_STATUS_HIT',served_by:{region},observed:'2026-12-24T00:00:00Z'});
  expect(comparisonSummary([observed('a'),observed('b')])).toMatchObject({state:'same',observed:2,hits:2,revision:'18446744073709551615'});
  expect(comparisonSummary([observed('a'),observed('b','2')])).toMatchObject({state:'different'});
  expect(comparisonSummary([observed('a'),observed('b',undefined,'b'.repeat(64))])).toMatchObject({state:'different'});
  expect(comparisonSummary([observed('a'),{...observed('b'),served_by:{region:'a',failover:true}}])).toMatchObject({state:'incomplete',observed:1});
  expect(comparisonSummary([observed('a'),{...observed('b'),status:'GET_STATUS_MISS'}])).toMatchObject({state:'different',misses:1});
  expect(comparisonSummary([observed('a')])).toMatchObject({state:'single'});
});


it('never treats latest CAS revision metadata as a retained value',async()=>{
  const {retainedVersions}=await import('./data');
  expect(retainedVersions({status:'GET_STATUS_HIT',rev:'4',latest_rev:'5'})).toEqual(['4']);
  expect(retainedVersions({status:'GET_STATUS_HIT',rev:'4',latest_rev:'5',retained_revs:['4','3']})).toEqual(['4','3']);
  expect(retainedVersions({status:'GET_STATUS_MISS',rev:'0',latest_rev:'5',retained_revs:['4','3']})).toEqual(['4','3']);
  expect(retainedVersions({status:'GET_STATUS_MISS',rev:'0',latest_rev:'5'})).toEqual([]);
  expect(retainedVersions({status:'GET_STATUS_VERSION_NOT_FOUND',rev:'0',latest_rev:'5'})).toEqual([]);
  expect(retainedVersions({status:'GET_STATUS_HIT',rev:'4',latest_rev:'5',retained_revs:[]})).toEqual([]);
});
