import {expect,test} from '@playwright/test';
import {mkdir} from 'node:fs/promises';
import {join} from 'node:path';
import type { Snapshot } from '../src/api';

test.skip(process.env.CONSOLE_TEST_REGIONAL_BENCHMARK!=='1','Regional live demo and browser-only fault fixtures');
test.use({viewport:{width:1480,height:1000},reducedMotion:'reduce'});
test('distinguishes real observed routes, browser-only stale maps and unassigned nodes',async({page})=>{
  const capture=process.env.CONSOLE_SCREENSHOTS;
  if(capture)await mkdir(capture,{recursive:true});
  const real=await(await page.request.get('/api/v1/snapshot')).json() as Snapshot;
  expect(real.control).toBe('connected');
  expect(real.config?.regions?.length).toBeGreaterThanOrEqual(2);
  expect(Object.keys(real.routes??{}).length).toBeGreaterThanOrEqual(2);
  const region=real.config!.regions![0]!.region_id;
  const assignment=real.config!.partitions!.find(g=>g.region===region)!;
  let injected:Snapshot|undefined;
  let pollError=false;
  await page.route('**/api/v1/snapshot',async route=>{
    if(pollError){await route.fulfill({status:503,contentType:'application/json',body:JSON.stringify({error:'Synthetic browser-only polling fault'})});return;}
    if(injected){await route.fulfill({json:injected});return;}
    await route.continue();
  });
  await page.goto('/settings');
  await page.getByRole('button',{name:'Русский',exact:true}).click();
  await page.goto('/overview');
  await expect(page.getByText('Готовность топологии CP',{exact:true})).toBeVisible();
  await expect(page.getByRole('heading',{name:'Карты маршрутов регионов'})).toBeVisible();
  if(capture)await page.screenshot({path:join(capture,'observation-actual.png')});
  injected={...real,routes:Object.fromEntries(Object.entries(real.routes??{}).map(([id,route])=>[id,{...route,revision:0}]))};
  await page.reload();
  await expect(page.locator('.route-coverage[data-tone=warn]')).toHaveCount(Object.keys(real.routes!).length*2);
  await expect(page.locator('.route-coverage[data-tone=good]')).toHaveCount(0);
  await expect(page.getByText('Устарело / не согласовано',{exact:true})).toHaveCount(Object.keys(real.routes!).length*2);
  if(capture)await page.screenshot({path:join(capture,'observation-synthetic-stale-routes.png')});
  injected={...real,routes:{}};
  await page.reload();
  await expect(page.locator('.route-coverage')).toHaveCount(0);
  injected={...real,control:'unavailable'};
  await page.goto(`/topology?view=logical&node=${encodeURIComponent(assignment.leader_node_id!)}&region=${encodeURIComponent(region)}`);
  await expect(page.locator('.map-region-meta').first()).toContainText('последний снимок');
  await expect(page.locator('.topology-inspector')).toContainText('текущий состав не подтверждён');
  await expect(page.locator('.topology-inspector .inspector-content>.row').first().locator('.badge.good')).toHaveCount(0);
  if(capture)await page.screenshot({path:join(capture,'observation-synthetic-stale-cp.png')});
  const registered='synthetic-registered-only';
  injected={...real,config:{...real.config,nodes:[...(real.config?.nodes??[]),{node_id:registered,region,state:'ready'}]}};
  await page.goto(`/topology?view=logical&node=${registered}&region=${encodeURIComponent(region)}`);
  const inspector=page.locator('.topology-inspector');
  await expect(inspector).toContainText('не наблюдается назначение или состав группы');
  await expect(inspector.locator('dl>div').filter({has:page.getByText('Партиция',{exact:true})}).locator('dd')).toHaveText('—');
  await expect(inspector.locator('dl>div').filter({has:page.getByText('Терм Raft',{exact:true})}).locator('dd')).toHaveText('—');
  if(capture)await page.screenshot({path:join(capture,'observation-synthetic-unassigned.png')});
  // Failed browser polling retains the last successfully received snapshot,
  // but must not present its route map as current.
  injected=real;
  await page.goto('/overview');
  await expect(page.locator('.route-coverage[data-tone=good]').first()).toBeVisible();
  pollError=true;
  await expect(page.getByText(/Показан последний полученный снимок/)).toBeVisible({timeout:15000});
  await expect(page.locator('.route-coverage[data-tone=good]')).toHaveCount(0);
  if(capture)await page.screenshot({path:join(capture,'observation-synthetic-poll-error.png')});
  pollError=false;injected=undefined;
  await page.goto('/overview');
  await expect(page.getByText(/Показан последний полученный снимок/)).toHaveCount(0);
  await page.setViewportSize({width:320,height:780});
  expect(await page.locator('body').evaluate(el=>el.scrollWidth)).toBeLessThanOrEqual(320);
});
