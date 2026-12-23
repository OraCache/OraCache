import { expect,test } from '@playwright/test';
import { mkdir } from 'node:fs/promises';
import { join } from 'node:path';
import type { Run } from '../src/benchmark';
import type { BenchmarkTopology } from '../src/benchmark-topology';

test.skip(process.env.CONSOLE_TEST_REGIONAL_BENCHMARK!=='1','Run on dedicated regional topology demo');
test.use({viewport:{width:1680,height:1050},video:{mode:'on',size:{width:1680,height:1050}},reducedMotion:'no-preference'});
test('renders actual topology and measures real replication with independent RTT values',async({page})=>{
  const capture=process.env.CONSOLE_SCREENSHOTS;
  if(capture)await mkdir(capture,{recursive:true});
  await page.goto('/settings');
  await page.getByRole('button',{name:'Русский',exact:true}).click();
  await page.getByRole('link',{name:'Тест кэша',exact:true}).click();
  const response=await page.request.get('/api/v1/benchmark/topology');
  expect(response.ok()).toBe(true);
  const topology=await response.json() as BenchmarkTopology;
  expect(topology.ready).toBe(true);
  expect(topology.regions.length).toBe(3);
  expect(topology.partition_count).toBe(2);
  expect(topology.replication_targets).toEqual(['region-b','region-c']);
  for(const region of topology.regions){
    expect(region.gateways.length).toBe(2);
    expect(region.gateways.every(g=>g.ready)).toBe(true);
    expect(region.partitions.length).toBe(2);
    expect(region.partitions.every(p=>p.replicas.length===1&&p.leader)).toBe(true);
  }
  await expect(page.locator('.topology-region')).toHaveCount(3);
  await expect(page.locator('.topology-shard')).toHaveCount(6);
  await expect(page.locator('.topology-gateways>span')).toHaveCount(6);
  const startRead=page.getByRole('button',{name:'Сравнить режимы'});
  await expect(startRead).toBeEnabled();
  await page.getByLabel('Запросов за этап').fill('100');
  await startRead.click();
  const fetchRun=async()=>(await (await page.request.get('/api/v1/benchmark/runs/current')).json()) as Run;
  await expect.poll(async()=>{const r=await fetchRun();return r.state==='done'&&r.settings.scenario==='read';},{timeout:25000}).toBe(true);
  await expect(page.locator('.rps-gauge-phases li[data-state="measured"]')).toHaveCount(3);
  const read=await fetchRun();
  expect(read.topology?.regions.length).toBe(3);
  expect(read.results?.length).toBe(3);
  expect(read.results?.every(r=>r.success===100&&r.errors===0)).toBe(true);
  if(capture)await page.screenshot({path:join(capture,'regional-reads.png'),fullPage:true});
  await page.getByRole('button',{name:'Записи и репликация',exact:true}).click();
  await page.getByLabel('Последовательных записей').fill('8');
  const recorded:Run[]=[];
  for(const profile of [{b:0,c:0},{b:40,c:160}]){
    await page.getByLabel('RTT репликации в region-b',{exact:true}).fill(String(profile.b));
    await page.getByLabel('RTT репликации в region-c',{exact:true}).fill(String(profile.c));
    const launched=page.waitForResponse(r=>r.request().method()==='POST'&&r.url().endsWith('/api/v1/benchmark/runs'));
    await page.getByRole('button',{name:'Проверить репликацию',exact:true}).click();
    expect((await launched).status()).toBe(202);
    if(profile.c>0&&capture){
      await expect(page.locator('.replication-dot').first()).toBeVisible({timeout:15000});
      await page.screenshot({path:join(capture,'regional-replication-live.png'),fullPage:true});
    }
    await expect.poll(async()=>{const r=await fetchRun();return r.settings.scenario==='replication'&&(r.settings.network?.replication_rtt_ms?.['region-c']??0)===profile.c&&r.state!=='running';},{timeout:45000}).toBe(true);
    const run=await fetchRun();
    expect(run.state,run.error).toBe('done');
    expect(run.topology?.regions.length).toBe(3);
    expect(run.settings.network?.replication_rtt_ms).toEqual({'region-b':profile.b,'region-c':profile.c});
    expect(run.write_ack).toMatchObject({attempted:8,success:8,errors:0});
    expect(run.replication_results?.map(r=>r.region)).toEqual(['region-b','region-c']);
    for(const result of run.replication_results??[]){
      expect(result).toMatchObject({attempted:8,delivered:8,mismatches:0,timeouts:0});
      expect(result.p99_ms).toBeGreaterThanOrEqual(result.p50_ms);
    }
    await expect(page.getByRole('status').filter({hasText:'Сравнение завершено'})).toBeVisible();
    await expect(page.locator('.replication-chart-row')).toHaveCount(2);
    await expect(page.locator('.replication-chart-row').first()).toContainText('8/8');
    await page.getByText('Точные измерения репликации',{exact:true}).click();
    const href=await page.getByRole('link',{name:'Скачать JSON прогона'}).getAttribute('href');
    expect(JSON.parse(decodeURIComponent(href!.slice(href!.indexOf(',')+1)))).toEqual(run);
    if(capture)await page.screenshot({path:join(capture,`regional-replication-${profile.c}.png`),fullPage:true});
    await page.getByText('Точные измерения репликации',{exact:true}).click();
    recorded.push(run);
  }
  console.log(JSON.stringify({topology,read:read.results,replication:recorded.map(r=>({network:r.settings.network,write_ack:r.write_ack,regions:r.replication_results}))}));
  await page.setViewportSize({width:390,height:844});
  expect(await page.locator('body').evaluate(body=>body.scrollWidth)).toBeLessThanOrEqual(390);
  await page.getByRole('button',{name:'Переключить на английский'}).click();
  await expect(page.getByRole('button',{name:'Write & replicate'})).toBeVisible();
});
