import {readFileSync} from 'node:fs';
import type {Page} from '@playwright/test';
import {expect} from '@playwright/test';
import {fileURLToPath} from 'node:url';

// Expected values come from the Compose configuration used to create the
// disposable fixture, not from its live snapshot, metrics or DOM.
export interface FixtureCP {regions:{id:string;role:string}[];partitions:{partition_id:number;region:string;replica_node_ids:string[]}[]}
export interface FixtureProjection {configPath:string;endpoints:{id:string;point?:[number,number]}[];storageFlags:string[][]}
type Edge={source:string;target:string};
export interface ExpectedTopology {cp:FixtureCP;mapped:string[];unmapped:string[];points:Record<string,[number,number]>;edges:Edge[];mapEdges:Edge[];outboxPaths:string[];showAllCards:boolean}
interface Card {id:string;role:string;area:'mapped'|'unmapped';groups:{partition:string;nodes:string[]}[]}
export interface MapObservation {pins:string[];cards:Card[];paths:{d:string;marker:string}[]}
const sorted=(items:readonly string[])=>[...items].sort();
const equal=(a:readonly string[],b:readonly string[])=>JSON.stringify(sorted(a))===JSON.stringify(sorted(b));
const assert=(condition:unknown,message:string)=>{if(!condition)throw Error(`Invalid console fixture: ${message}`);};
const edgeID=(e:Edge)=>`${e.source} → ${e.target}`;
const flags=(line:string[],prefix:string)=>line.filter(s=>s.startsWith(prefix)).map(s=>s.slice(prefix.length));

export function deriveExpectedTopology(cp:FixtureCP,projection:Pick<FixtureProjection,'endpoints'|'storageFlags'>):ExpectedTopology {
  const regions=cp.regions.map(r=>r.id),master=cp.regions.filter(r=>r.role==='master');
  assert(regions.length>0&&new Set(regions).size===regions.length,'unique CP region identities required');
  assert(master.length===1&&cp.regions.every(r=>r.role==='master'||r.role==='slave'),'one master and valid region roles required');
  const source=master[0]!.id;
  const edges=cp.regions.filter(r=>r.role==='slave').map(r=>({source,target:r.id}));
  const outgoing=new Set<string>(),incoming=new Set<string>();
  const storageRegions=new Set<string>();
  for(const service of projection.storageFlags){
    const region=flags(service,'--region=');
    assert(region.length===1&&regions.includes(region[0]!),'storage entrypoint must refer to a configured CP region');
    const id=region[0]!;storageRegions.add(id);
    for(const target of flags(service,'--replication-target-region='))outgoing.add(edgeID({source:id,target}));
    for(const origin of flags(service,'--replication-source-region='))incoming.add(edgeID({source:origin,target:id}));
  }
  assert(equal([...storageRegions],regions),'storage regions differ from CP fixture');
  assert(equal([...outgoing],edges.map(edgeID)),'storage sender targets differ from CP fixture');
  assert(equal([...incoming],edges.map(edgeID)),'storage receivers differ from CP fixture');
  const endpoints=projection.endpoints.map(e=>e.id);
  assert(new Set(endpoints).size===endpoints.length&&endpoints.every(id=>regions.includes(id)),'console endpoint identities differ from CP fixture');
  const points:ExpectedTopology['points']={};
  for(const endpoint of projection.endpoints){
    if(endpoint.point===undefined)continue;
    const [lon,lat]=endpoint.point;
    assert(Number.isFinite(lon)&&Number.isFinite(lat)&&Math.abs(lon)<=180&&Math.abs(lat)<=90,`invalid illustrative coordinates for ${endpoint.id}`);
    points[endpoint.id]=[(lon+180)/360*100,(90-lat)/180*100];
  }
  const mapped=regions.filter(id=>points[id]!==undefined),unmapped=regions.filter(id=>points[id]===undefined);
  const mapEdges=edges.filter(e=>points[e.source]&&points[e.target]);
  const outboxPaths=edges.flatMap(e=>cp.partitions.filter(p=>p.region===e.source).map(p=>{
    assert(cp.partitions.some(q=>q.region===e.target&&q.partition_id===p.partition_id),`missing receiving partition ${e.target}/${p.partition_id}`);
    return `${edgeID(e)} · P${p.partition_id}`;
  }));
  return {cp,mapped,unmapped,points,edges,mapEdges,outboxPaths,showAllCards:mapped.length<=2&&mapped.every(id=>cp.partitions.filter(p=>p.region===id).length<3)};
}

export function readCP(configPath:string):FixtureCP{return JSON.parse(readFileSync(configPath,'utf8')) as FixtureCP;}
export function expectedConsoleFixture():ExpectedTopology {
  const raw=process.env.CONSOLE_TEST_TOPOLOGY;
  if(!raw)throw Error('Missing fixture projection. Run the destructive console E2E via make console-e2e (disposable Compose only).');
  const projection=JSON.parse(raw) as FixtureProjection;
  return deriveExpectedTopology(readCP(projection.configPath),projection);
}

// Local offline fixtures read the same checked-in default sources. The live
// suite instead uses docker compose config's resolved environment projection.
export function storageAnchorFlags(compose:string):string[][] {
  const storage=(compose.split(/^services:/m)[0]??'').split(/(?=^x-[\w-]+:)/m).filter(block=>/^[ \t]+- \/storage-node[ \t]*$/m.test(block));
  return storage.map(block=>[...block.matchAll(/^[ \t]+- (--(?:region|replication-target-region|replication-source-region)=[\w.-]+)[ \t]*$/gm)].map(m=>m[1]!));
}
export function defaultFixtureProjection():FixtureProjection {
  const overlay=readFileSync(new URL('../../compose.console.yaml',import.meta.url),'utf8');
  const endpointsText=overlay.match(/^\s+CONSOLE_REGIONS:\s*'\$\{ORACACHE_CONSOLE_REGIONS:-(\[.*\])\}'\s*$/m)?.[1];
  assert(endpointsText,'default console endpoint list could not be located');
  const compose=readFileSync(new URL('../../compose.replication.yaml',import.meta.url),'utf8');
  const storageFlags=storageAnchorFlags(compose);
  return {configPath:fileURLToPath(new URL('../../configs/cp-replication-compose.json',import.meta.url)),endpoints:JSON.parse(endpointsText!),storageFlags};
}

function pathEdge(path:MapObservation['paths'][number],expected:ExpectedTopology):string {
  const numbers=path.d.match(/-?(?:\d+\.?\d*|\.\d+)(?:e[+-]?\d+)?/gi)?.map(Number)??[];
  if(!/^M\s.*\bQ\s/.test(path.d)||numbers.length!==6||path.marker!=='url(#replica-arrow)')return `invalid path ${path.d}`;
  const find=(x:number,y:number)=>{
    const ids=Object.entries(expected.points).filter(([,p])=>Math.abs(p[0]-x)<1e-6&&Math.abs(p[1]-y)<1e-6).map(([id])=>id);
    return ids.length===1?ids[0]!:`unknown(${x},${y})`;
  };
  return edgeID({source:find(numbers[0]!,numbers[1]!),target:find(numbers[4]!,numbers[5]!)});
}
export function topologyProblems(actual:MapObservation,expected:ExpectedTopology,monitoring=true):string[]{
  const problems:string[]=[];
  const check=(name:string,a:readonly string[],b:readonly string[])=>{if(!equal(a,b))problems.push(`${name}: got [${sorted(a).join(', ')}], expected [${sorted(b).join(', ')}]`);};
  check('geographic pins',actual.pins,expected.mapped);
  check('unmapped region cards',actual.cards.filter(c=>c.area==='unmapped').map(c=>c.id),expected.unmapped);
  const mappedCards=actual.cards.filter(c=>c.area==='mapped');
  if(expected.showAllCards)check('geographic region cards',mappedCards.map(c=>c.id),expected.mapped);
  else if(mappedCards.length!==Math.min(1,expected.mapped.length)||mappedCards.some(c=>!expected.mapped.includes(c.id)))problems.push('expanded geographic region card is missing, duplicated or unexpected');
  if(new Set(actual.cards.map(c=>c.id)).size!==actual.cards.length)problems.push('duplicate region card');
  for(const card of actual.cards){
    const region=expected.cp.regions.find(r=>r.id===card.id);
    if(!region){problems.push(`unexpected region ${card.id}`);continue;}
    if(card.role!==region.role)problems.push(`incorrect role for ${card.id}`);
    const groups=expected.cp.partitions.filter(p=>p.region===card.id);
    // The map intentionally caps rendering to 4 groups and 6 members/group.
    if(groups.length<=4)check(`${card.id} groups`,card.groups.map(g=>g.partition),groups.map(g=>`P${g.partition_id}`));
    else if(card.groups.length!==4||new Set(card.groups.map(g=>g.partition)).size!==4)problems.push(`missing/duplicate groups in ${card.id}`);
    for(const group of card.groups){
      const assignment=groups.find(g=>`P${g.partition_id}`===group.partition);
      if(!assignment){problems.push(`unexpected group ${card.id}/${group.partition}`);continue;}
      if(assignment.replica_node_ids.length<=6)check(`${card.id}/${group.partition} storage nodes`,group.nodes,assignment.replica_node_ids);
      else if(group.nodes.length!==6||new Set(group.nodes).size!==6||group.nodes.some(n=>!assignment.replica_node_ids.includes(n)))problems.push(`missing/duplicate/unexpected storage nodes in ${card.id}/${group.partition}`);
    }
  }
  check('geographic replication edges',actual.paths.map(p=>pathEdge(p,expected)),monitoring?expected.mapEdges.map(edgeID):[]);
  return problems;
}
export async function inspectMap(page:Page):Promise<MapObservation>{
  return {pins:await page.locator('.map-pin .map-pin-label').allTextContents(),
    cards:await page.locator('.map-region').evaluateAll(cards=>cards.map(card=>({id:card.querySelector('header strong')?.textContent?.trim()??'',role:card.classList.contains('master')?'master':card.classList.contains('replica')?'slave':'unknown',area:card.closest('.map-viewport')?'mapped' as const:'unmapped' as const,groups:[...card.querySelectorAll('.map-group')].map(g=>({partition:g.querySelector('.partition-chip')?.textContent?.trim()??'',nodes:[...g.querySelectorAll('.node-chip')].map(n=>n.textContent?.trim()??'')}))}))),
    paths:await page.locator('.map-links path').evaluateAll(paths=>paths.map(p=>({d:p.getAttribute('d')??'',marker:p.getAttribute('marker-end')??''})))};
}
export async function expectFixtureMap(page:Page,expected:ExpectedTopology,monitoring=true){
  await expect.poll(async()=>topologyProblems(await inspectMap(page),expected,monitoring),{timeout:25000,message:'Map reflects independent CP/Compose fixture'}).toEqual([]);
}
export async function expectFixtureOutbox(page:Page,expected:ExpectedTopology){
  await expect.poll(async()=>sorted(await page.locator('.outbox-overview tbody th').evaluateAll(cells=>cells.map(c=>`${c.querySelector('a')?.textContent?.trim()??''} · ${c.querySelector('small')?.textContent?.trim()??''}`))),{timeout:25000,message:'Observed replication paths reflect independent sender/receiver fixture'}).toEqual(sorted(expected.outboxPaths));
}
