import {expect,test} from '@playwright/test';
import {fileURLToPath} from 'node:url';
import {readFileSync} from 'node:fs';
import {defaultFixtureProjection,deriveExpectedTopology,expectFixtureMap,expectFixtureOutbox,inspectMap,readCP,storageAnchorFlags,topologyProblems,type MapObservation,type ExpectedTopology} from './console-topology-fixture';

const projection=defaultFixtureProjection();
const cp=readCP(projection.configPath);
const expected=deriveExpectedTopology(cp,projection);

function observedFixture(e:ExpectedTopology):MapObservation{
  const cards=[...e.mapped,...e.unmapped].map(id=>({id,role:e.cp.regions.find(r=>r.id===id)!.role,area:e.mapped.includes(id)?'mapped' as const:'unmapped' as const,groups:e.cp.partitions.filter(p=>p.region===id).map(p=>({partition:`P${p.partition_id}`,nodes:[...p.replica_node_ids]}))}));
  const paths=e.mapEdges.map(edge=>{
    const [x1,y1]=e.points[edge.source]!,[x2,y2]=e.points[edge.target]!;
    return {d:`M ${x1} ${y1} Q ${(x1+x2)/2} ${Math.min(y1,y2)-14} ${x2} ${y2}`,marker:'url(#replica-arrow)'};
  });
  return {pins:[...e.mapped],cards,paths};
}

test('stock Compose fixture distinguishes CP regions, map pins and directed outbox edges',()=>{
  expect(expected.cp.regions.map(r=>r.id)).toEqual(['region-a','region-b','region-c']);
  expect(expected.mapped).toEqual(['region-a','region-b']);
  expect(expected.unmapped).toEqual(['region-c']);
  expect(expected.edges).toEqual([{source:'region-a',target:'region-b'},{source:'region-a',target:'region-c'}]);
  expect(expected.mapEdges).toEqual([{source:'region-a',target:'region-b'}]);
  expect(expected.outboxPaths).toEqual(['region-a → region-b · P0','region-a → region-c · P0']);
  const healthy=observedFixture(expected);
  expect(topologyProblems(healthy,expected)).toEqual([]);
  expect(topologyProblems({...healthy,paths:[]},expected,false)).toEqual([]);
  expect(topologyProblems({...healthy,paths:[]},expected,true)).toContainEqual(expect.stringContaining('geographic replication edges'));
  expect(topologyProblems(healthy,expected,false)).toContainEqual(expect.stringContaining('geographic replication edges'));
});

test('independent expectation rejects missing/extra/duplicate regions, duplicate nodes and wrong directed paths',()=>{
  const healthy=observedFixture(expected);
  expect(topologyProblems({...healthy,cards:healthy.cards.filter(c=>c.id!=='region-c')},expected)).toContainEqual(expect.stringContaining('unmapped region cards'));
  expect(topologyProblems({...healthy,cards:[...healthy.cards,{id:'region-surprise',role:'slave',area:'unmapped',groups:[]}]},expected)).toContainEqual('unexpected region region-surprise');
  expect(topologyProblems({...healthy,cards:[...healthy.cards,healthy.cards[0]!]},expected)).toContainEqual('duplicate region card');
  expect(topologyProblems({...healthy,pins:['region-a','region-a']},expected)).toContainEqual(expect.stringContaining('geographic pins'));
  const dup=structuredClone(healthy);dup.cards[0]!.groups[0]!.nodes.push(dup.cards[0]!.groups[0]!.nodes[0]!);
  expect(topologyProblems(dup,expected)).toContainEqual(expect.stringContaining('storage nodes'));
  const extra=structuredClone(healthy);extra.cards[0]!.groups[0]!.nodes[0]='unexpected-node';
  expect(topologyProblems(extra,expected)).toContainEqual(expect.stringContaining('unexpected-node'));
  const [a,b]=[expected.points['region-a']!,expected.points['region-b']!];
  expect(topologyProblems({...healthy,paths:[{d:`M ${b[0]} ${b[1]} Q 50 30 ${a[0]} ${a[1]}`,marker:'url(#replica-arrow)'}]},expected)).toContainEqual(expect.stringContaining('region-b → region-a'));
  expect(topologyProblems({...healthy,paths:[...healthy.paths,...healthy.paths]},expected)).toContainEqual(expect.stringContaining('geographic replication edges'));
  expect(()=>deriveExpectedTopology(cp,{...projection,storageFlags:projection.storageFlags.map(f=>f.filter(flag=>flag!=='--replication-target-region=region-c'))})).toThrow('storage sender targets differ');
});

test('variant expectations support two-region sharding and three mapped regions without changing region identities',()=>{
  const sharding=readCP(fileURLToPath(new URL('../../configs/cp-sharding-compose.json',import.meta.url)));
  // The actual sharding overlay replaces the A senders, adds shard-1 B
  // receivers, keeps the shard-0 B receiver and disables the C services.
  const overlay=readFileSync(new URL('../../compose.sharding.yaml',import.meta.url),'utf8');
  for(const service of ['api-gateway-c','c-1','c-2','c-3'])expect(overlay).toContain(`${service}: {profiles: [unused]}`);
  const shardingProjection={endpoints:projection.endpoints,storageFlags:[...storageAnchorFlags(overlay),...projection.storageFlags.filter(f=>f.includes('--region=region-b'))]};
  const two=deriveExpectedTopology(sharding,shardingProjection);
  expect(two.mapped).toEqual(['region-a','region-b']);expect(two.unmapped).toEqual([]);
  expect(two.outboxPaths).toEqual(['region-a → region-b · P0','region-a → region-b · P1']);
  expect(topologyProblems(observedFixture(two),two)).toEqual([]);
  const three=deriveExpectedTopology(cp,{...projection,endpoints:[...projection.endpoints,{id:'region-c',point:[110,35]}]});
  expect(three.mapped).toEqual(['region-a','region-b','region-c']);expect(three.unmapped).toEqual([]);expect(three.mapEdges).toEqual(expected.edges);expect(three.showAllCards).toBe(false);
  const rendered=observedFixture(three);rendered.cards=rendered.cards.slice(0,1);
  expect(topologyProblems(rendered,three)).toEqual([]);
});

test('actual frontend renders both CP-only regions and observed geographic/outbox links from offline fixture',async({page})=>{
  const origin='http://oracache-topology-fixture.test';const errors:string[]=[];page.on('pageerror',error=>errors.push(error.message));
  const config={profile:'fixture',version:'fixture',grafana:'',write_enabled:false,docker_writes:false,image:'',network:'',regions:projection.endpoints.map(e=>({...e,gateway:'fixture:28080'}))};
  const topology={regions:cp.regions.map(r=>({region_id:r.id,role:r.role==='master'?'REGION_ROLE_MASTER':'REGION_ROLE_SLAVE'})),partition_count:new Set(cp.partitions.map(p=>p.partition_id)).size,
    partitions:cp.partitions.map(p=>({...p,group_id:`${p.region}/shard-${p.partition_id}/replication-1`,leader_node_id:p.replica_node_ids[0],readable:true,writable:p.region==='region-a'})),
    nodes:cp.partitions.flatMap(p=>p.replica_node_ids.map(node_id=>({node_id,region:p.region,state:'ready'})))};
  const metrics=expected.edges.flatMap(edge=>cp.partitions.filter(p=>p.region===edge.source).flatMap(p=>['limit','pending'].map(name=>({metric:{console_metric:`oracache_replication_outbox_${name}`,region:edge.source,target_region:edge.target,partition:String(p.partition_id),node_id:p.replica_node_ids[0]},value:[10,name==='limit'?'10000':'0']}))));
  let snapshot={at:new Date().toISOString(),topology_at:new Date().toISOString(),control:'connected',monitoring:'connected',docker:'connected',grafana:'connected',config:topology,routes:{},metrics,containers:[],events:[]};
  await page.route('**/*',async route=>{
    const url=new URL(route.request().url());if(url.origin!==origin||route.request().method()!=='GET')return route.abort();
    if(url.pathname==='/api/v1/config')return route.fulfill({json:config});
    if(url.pathname==='/api/v1/snapshot')return route.fulfill({json:snapshot});
    if(url.pathname.startsWith('/api/'))return route.fulfill({status:404,json:{error:'No fixture data'}});
    const asset=/^\/(?:assets\/[A-Za-z0-9._-]+|world\.svg|logo\.svg|favicon\.ico)$/.test(url.pathname)?url.pathname:'/index.html';
    try{return await route.fulfill({path:fileURLToPath(new URL('../dist'+asset,import.meta.url))});}catch{return route.fulfill({status:404,body:'Fixture resource not found'});}
  });
  await page.goto(origin+'/topology');
  await expectFixtureMap(page,expected);
  await page.goto(origin+'/replication');await expectFixtureOutbox(page,expected);
  // Model exactly the outage contract: retain last CP catalog but no live metrics.
  snapshot={...snapshot,control:'unavailable',monitoring:'unavailable',metrics:[]};
  await page.goto(origin+'/topology');await expectFixtureMap(page,expected,false);
  await expect(page.getByRole('alert')).toContainText('Last topology at');
  snapshot={...snapshot,control:'connected',monitoring:'connected',metrics};
  await page.goto(origin+'/topology');await expectFixtureMap(page,expected);
  // Negative browser-only projection: omit C from CP while keeping A/B and metrics.
  snapshot={...snapshot,config:{...topology,regions:topology.regions.filter(r=>r.region_id!=='region-c')}};
  await page.goto(origin+'/topology');await expect(page.locator('.map-pin')).toHaveCount(2);
  expect(topologyProblems(await inspectMap(page),expected)).toContainEqual(expect.stringContaining('unmapped region cards'));
  expect(errors).toEqual([]);
});
