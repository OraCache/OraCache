import {openAdvanced,openNetwork,openTechnicalReport,selectBenchmarkMode} from './benchmark-controls';
import {networkEvidence} from '../src/benchmark-network-evidence';
import {downloadRawRecord} from './download-record';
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
  // A previous native run may be retained by the shared validation journal.
  await selectBenchmarkMode(page,'read');
  const response=await page.request.get('/api/v1/benchmark/topology');
  expect(response.ok()).toBe(true);
  const topology=await response.json() as BenchmarkTopology;
  expect(topology.ready).toBe(true);
  expect(topology.regions.length).toBe(3);
  expect(topology.partition_count).toBe(2);
  expect(topology.routing_mode).toBe('fixed');
  expect(topology.replication_targets).toEqual(['region-b','region-c']);
  for(const region of topology.regions){
    expect(region.gateways.length).toBe(2);
    expect(region.gateways.every(g=>g.ready)).toBe(true);
    expect(region.partitions.length).toBe(2);
    expect(region.partitions.every(p=>p.replicas.length===1&&p.leader)).toBe(true);
  }
  await openNetwork(page);
  const cache=page.locator('.cache-node-button');
  const dialog=page.getByRole('dialog',{name:'OraCache Топология'});
  await expect(cache.locator('.cache-node-region')).toHaveCount(3);
  await expect(cache).toContainText('6 GW');
  await cache.focus();
  await page.keyboard.press('Enter');
  await expect(dialog).toBeVisible();
  await expect(dialog.locator('.topology-region')).toHaveCount(3);
  await expect(dialog.locator('.topology-shard')).toHaveCount(6);
  await expect(dialog.locator('.topology-gateways>span')).toHaveCount(6);
  const region=dialog.locator('[data-region="region-b"]');
  await region.locator('.topology-region-toggle').click();
  await expect(region.locator('.topology-shard')).toHaveCount(0);
  await region.locator('.topology-region-toggle').click();
  await expect(region.locator('.topology-shard')).toHaveCount(2);
  const setup=dialog.locator('.topology-setup');
  await setup.getByLabel('Регионы',{exact:true}).selectOption('3');
  await setup.getByLabel('Шарды / регион',{exact:true}).selectOption('2');
  await setup.getByLabel('Реплики / шард',{exact:true}).selectOption('1');
  await setup.getByLabel('Gateway / регион',{exact:true}).selectOption('2');
  await setup.getByLabel('Контекст Docker',{exact:true}).selectOption('colima');
  await expect(setup.locator('.topology-command code')).toContainText('--regions 3 --partitions 2 --replicas 1 --gateways 2 --context colima');
  await expect(dialog.locator('.topology-region')).toHaveCount(3);
  await dialog.getByLabel('Профиль репликации',{exact:true}).selectOption('40');
  await expect(dialog.getByLabel('RTT репликации в region-b',{exact:true})).toHaveValue('40');
  await expect(dialog.getByLabel('RTT репликации в region-c',{exact:true})).toHaveValue('40');
  await dialog.getByLabel('Профиль репликации',{exact:true}).selectOption('0');
  if(capture)await page.screenshot({path:join(capture,'cache-topology-dialog.png')});
  await page.keyboard.press('Escape');
  await expect(dialog).not.toBeVisible();
  await expect(cache).toBeFocused();
  await selectBenchmarkMode(page,'read');
  const startRead=page.getByRole('button',{name:'Запустить сравнение'});
  await expect(startRead).toBeEnabled();
  await openAdvanced(page);
  await page.getByLabel('Запросов на каждый этап').fill('120');
  await page.getByLabel('Режим нагрузки').selectOption('fixed');
  await page.getByLabel('Чтение, запр./с').fill('30');
  const details=page.locator('.cockpit-details-drawer');
  await openTechnicalReport(page);
  await startRead.click();
  const timeline=details.locator('.phase-timeline');
  await expect(timeline).toBeVisible();
  await expect(timeline.locator('.timeline-line').first()).toBeVisible();
  if(capture){
    await timeline.scrollIntoViewIfNeeded();
    await page.screenshot({path:join(capture,'regional-timeline-live.png')});
  }
  const fetchRun=async()=>(await (await page.request.get('/api/v1/benchmark/runs/current')).json()) as Run;
  await expect.poll(async()=>{const r=await fetchRun();return r.state==='done'&&r.settings.scenario==='read';},{timeout:25000}).toBe(true);
  for(const phase of ['direct','cold','warm'])await expect(page.locator('.cockpit-stages li[data-stage="'+phase+'"]')).toHaveAttribute('data-state','done');
  const read=await fetchRun();
  expect(read.topology?.regions.length).toBe(3);
  expect(read.topology_status).toBe('matched');
  expect(networkEvidence(read)).toBe('verified');
  expect(read.results?.length).toBe(3);
  expect(read.results?.every(r=>r.success===120&&r.errors===0)).toBe(true);
  expect(read.id).toBeTruthy();
  expect(read.started_at).toBeTruthy();
  expect(read.finished_at).toBeTruthy();
  expect(read.series).toHaveLength(3);
  for(const series of read.series??[]){
    expect(series.partial).toBe(false);
    expect(series.windows.length).toBeGreaterThan(1);
    expect(series.windows.reduce((sum,w)=>sum+w.completed,0)).toBe(120);
    expect(series.windows.every(w=>w.end_ms>w.start_ms&&w.rps>=0)).toBe(true);
    expect(series.windows.every(w=>w.success>0?w.p95_ms!==undefined:w.p95_ms===undefined)).toBe(true);
  }
  await expect(timeline.locator('.timeline-line')).toHaveCount(3);
  await details.getByRole('button',{name:'HTTP RPS',exact:true}).click();
  await expect(timeline.locator('.timeline-line')).toHaveCount(3);
  await timeline.getByRole('slider').fill('1');
  await expect(timeline.getByRole('slider')).toHaveAttribute('aria-valuetext',/1–2/);
  await details.getByRole('button',{name:'PG QPS',exact:true}).click();
  await expect(timeline).toContainText('границах этапов');
  await details.getByRole('button',{name:'Задержка',exact:true}).click();
  if(capture)await page.screenshot({path:join(capture,'regional-reads.png'),fullPage:true});
  await selectBenchmarkMode(page,'replication');
  await page.getByLabel('Последовательных записей').fill('8');
  const recorded:Run[]=[];
  for(const profile of [{b:0,c:0},{b:40,c:160}]){
    await cache.click();
    await expect(dialog).toBeVisible();
    await dialog.getByLabel('RTT репликации в region-b',{exact:true}).fill(String(profile.b));
    await dialog.getByLabel('RTT репликации в region-c',{exact:true}).fill(String(profile.c));
    await dialog.getByRole('button',{name:'Закрыть топологию'}).click();
    await expect(dialog).not.toBeVisible();
    const launched=page.waitForResponse(r=>r.request().method()==='POST'&&r.url().endsWith('/api/v1/benchmark/runs'));
    await page.getByRole('button',{name:'Проверить репликацию',exact:true}).click();
    expect((await launched).status()).toBe(202);
    if(profile.c>0&&capture){
      await cache.click();
      await expect(dialog.locator('.replication-dot').first()).toBeVisible({timeout:15000});
      await expect(dialog.getByLabel('RTT репликации в region-b',{exact:true})).toBeDisabled();
      await page.screenshot({path:join(capture,'regional-replication-live.png')});
      await dialog.getByRole('button',{name:'Закрыть топологию'}).click();
    }
    await expect.poll(async()=>{const r=await fetchRun();return r.settings.scenario==='replication'&&(r.settings.network?.replication_rtt_ms?.['region-c']??0)===profile.c&&r.state!=='running';},{timeout:45000}).toBe(true);
    const run=await fetchRun();
    expect(run.state,run.error).toBe('done');
    expect(run.topology_status).toBe('matched');
    expect(networkEvidence(run)).toBe('verified');
    expect(run.topology?.regions.length).toBe(3);
    expect(run.settings.network?.replication_rtt_ms).toEqual({'region-b':profile.b,'region-c':profile.c});
    expect(run.write_ack).toMatchObject({attempted:8,success:8,errors:0});
    expect(run.replication_results?.map(r=>r.region)).toEqual(['region-b','region-c']);
    for(const result of run.replication_results??[]){
      expect(result).toMatchObject({attempted:8,delivered:8,mismatches:0,timeouts:0});
      expect(result.p99_ms).toBeGreaterThanOrEqual(result.p50_ms);
    }
    expect(run.write_observations).toHaveLength(8);
    expect(run.replication_plan).toMatchObject({protocol:'route-observation-v2',shard_strategy:'fixed_round_robin',poll_interval_ms:20,slave_deadline_ms:5000});
    expect(run.replication_plan?.connect_ms).toBeGreaterThan(0);
    for(const write of run.write_observations??[]){
      const shard=(write.number-1)%2;
      expect(write.partition_id).toBe(shard);
      expect(write.ack_instance).toBe(`region-a-s${shard}-n1`);
      expect(write.ack_revision).toBeTruthy();
      for(const d of write.deliveries){
        expect(d.instance).toBe(`${d.region}-s${shard}-n1`);
        expect(d.revision).toBe(write.ack_revision);
        expect(d.probe_attempts).toBeGreaterThan(0);
      }
    }
    expect(run.write_observations?.every(w=>w.ack_ok&&w.ack_ms!==undefined&&w.deliveries.length===2&&w.deliveries.every(d=>d.state==='delivered'&&d.observed_ms!==undefined))).toBe(true);
    await expect(page.locator('.cockpit-stages li[data-stage="finish"]')).toHaveAttribute('data-state','done');
    await expect(page.locator('.cockpit-stages li[data-stage="ack"]')).toHaveAttribute('data-state','done');
    await expect(page.locator('.cockpit-stages li[data-stage="delivery"]')).toHaveAttribute('data-state','done');
    await expect(page.locator('.cockpit-face[data-accent="teal"] .cockpit-dial-numbers strong')).toHaveAttribute('data-value','8');
    await expect(page.locator('.cockpit-face[data-accent="amber"] .cockpit-dial-numbers strong')).toHaveAttribute('data-value','16');
    if(await details.getAttribute('open')===null)await openTechnicalReport(page);
    const trace=details.locator('.replication-trace');
    await expect(trace.locator('.trace-cell[data-state="delivered"]')).toHaveCount(24);
    await expect(trace.locator('.coverage-shard')).toHaveCount(2);
    await expect(trace.locator('.coverage-shard').first()).toContainText('4/4');
    await trace.getByRole('button',{name:/Шард 0: 4\/4/}).click();
    await expect(trace.getByRole('slider')).toHaveValue('7');
    await expect(trace.locator('.trace-readout')).toContainText('region-a-s0-n1');
    await expect(trace.locator('.trace-readout')).toContainText('region-c-s0-n1');
    await trace.getByRole('button',{name:'Просмотреть запись 1',exact:true}).click();
    await expect(trace.getByRole('slider')).toHaveValue('1');
    await expect(page.locator('.replication-chart-row')).toHaveCount(2);
    await expect(page.locator('.replication-chart-row').first()).toContainText('8/8');
    await page.getByText('Точные измерения репликации',{exact:true}).click();
    const raw=await downloadRawRecord(page);
    expect(JSON.parse(raw)).toEqual(run);
    if(capture)await page.screenshot({path:join(capture,`regional-replication-${profile.c}.png`),fullPage:true});
    await page.getByText('Точные измерения репликации',{exact:true}).click();
    recorded.push(run);
  }
  console.log(JSON.stringify({topology,read:read.results,replication:recorded.map(r=>({network:r.settings.network,write_ack:r.write_ack,regions:r.replication_results}))}));
  await page.setViewportSize({width:390,height:844});
  expect(await page.locator('body').evaluate(body=>body.scrollWidth)).toBeLessThanOrEqual(390);
  await page.getByRole('button',{name:'Переключить на английский'}).click();
  await expect(page.getByRole('combobox',{name:'Test target'})).toHaveValue('replication');
  await cache.click();
  const enDialog=page.getByRole('dialog',{name:'OraCache Topology'});
  await expect(enDialog).toBeVisible();
  expect(await enDialog.evaluate(el=>el.scrollWidth)).toBeLessThanOrEqual(await enDialog.evaluate(el=>el.clientWidth));
  await page.keyboard.press('Escape');
});
