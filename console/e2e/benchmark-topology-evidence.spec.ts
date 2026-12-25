import {openAdvanced,openNetwork,openTechnicalReport,selectBenchmarkMode} from './benchmark-controls';
import {expect,test} from '@playwright/test';
import {mkdir,readFile,writeFile} from 'node:fs/promises';
import {join} from 'node:path';
import type {Run} from '../src/benchmark';
import type {BenchmarkTopology} from '../src/benchmark-topology';
import {downloadRawRecord} from './download-record';

test.skip(process.env.CONSOLE_TEST_PROFILE_BENCHMARK!=='1'&&process.env.CONSOLE_TEST_REGIONAL_BENCHMARK!=='1','Dedicated demo only');
test.use({viewport:{width:1480,height:940}});
test('proves complete boundary topology and exports the exact observed membership',async({page})=>{
  const regional=process.env.CONSOLE_TEST_REGIONAL_BENCHMARK==='1';
  const port=regional?'4089':'4088';
  const capture=process.env.CONSOLE_SCREENSHOTS;
  if(capture)await mkdir(capture,{recursive:true});
  await page.goto('/settings');
  await page.getByRole('button',{name:'Русский',exact:true}).click();
  await page.goto('/benchmark?scenario='+(regional?'replication':'read'));
  const check=(topology:BenchmarkTopology)=>{
    expect(topology.ready).toBe(true);
    expect(topology.regions).toHaveLength(regional?3:1);
    expect(topology.partition_count).toBe(regional?2:1);
    for(const r of topology.regions){
      for(const g of r.gateways){
        expect(g.ready).toBe(true);
        expect(g.address).toBeTruthy();
        expect(g.route_revision).toBe(topology.revision);
        expect(g.read_routes).toBe(topology.partition_count);
        expect(g.write_routes).toBe(topology.partition_count);
        expect(g.issue).toBeFalsy();
      }
      for(const p of r.partitions){
        expect(p.membership_confirmed).toBe(true);
        expect(p.membership_joint).toBe(false);
        expect(p.membership_matches).toBe(true);
        expect(p.observed_term).toBe(p.membership_term);
        expect(p.membership_config_index).toBeTruthy();
        expect(p.replicas.every(r=>r.ready&&r.address&&r.peer_id)).toBe(true);
      }
    }
  };
  check(await(await page.request.get('/api/v1/benchmark/topology')).json());
  await openNetwork(page);
  await page.locator('.cache-node-button').click();
  const dialog=page.getByRole('dialog',{name:'OraCache Топология'});
  await dialog.locator('.topology-region-evidence').first().locator('summary').click();
  await expect(dialog.locator('.topology-gateway-evidence').first()).toContainText('CP rev');
  await expect(dialog.locator('.topology-group-evidence').first()).toContainText('подтверждён');
  if(regional){
    await dialog.getByLabel('RTT репликации в region-b',{exact:true}).fill('40');
    await dialog.getByLabel('RTT репликации в region-c',{exact:true}).fill('160');
  }
  if(capture)await page.screenshot({path:join(capture,'topology-live-'+port+'.png')});
  await dialog.getByRole('button',{name:'Закрыть топологию'}).click();
  if(regional){
    await selectBenchmarkMode(page,'replication');
    await page.getByLabel('Последовательных записей').fill('4');
  }else{
    await selectBenchmarkMode(page,'read');
    await openAdvanced(page);
    await page.getByLabel('Запросов на каждый этап').fill('100');
    await openNetwork(page);
    await page.getByLabel('Сетевой сценарий').selectOption('local');
    await page.getByLabel('Режим нагрузки').selectOption('unlimited');
  }
  let run:Run;
  if(process.env.CONSOLE_REUSE_TOPOLOGY_EVIDENCE==='1'){
    run=await(await page.request.get('/api/v1/benchmark/runs/current')).json() as Run;
  }else{
    const launched=page.waitForResponse(r=>r.request().method()==='POST'&&r.url().endsWith('/api/v1/benchmark/runs'));
    await page.getByRole('button',{name:regional?'Проверить репликацию':'Запустить сравнение',exact:true}).click();
    const started=await launched;
    expect(started.status()).toBe(202);
    const startedRun=await started.json() as Run;
    await expect.poll(async()=>{const r=await(await page.request.get('/api/v1/benchmark/runs/current')).json() as Run;return r.id===startedRun.id&&r.state!=='running';},{timeout:35000}).toBe(true);
    run=await(await page.request.get('/api/v1/benchmark/runs/current')).json() as Run;
    expect(run.id).toBe(startedRun.id);
  }
  expect(run.state,run.error).toBe('done');
  expect(run.topology_status).toBe('matched');
  expect(run.topology_end).toEqual(run.topology);
  expect(Date.parse(run.topology_end_at!)).toBeGreaterThan(Date.parse(run.topology_start_at!));
  check(run.topology!);
  if(regional){
    expect(run.write_ack?.success).toBe(4);
    expect(run.replication_results?.every(r=>r.delivered===4)).toBe(true);
  }else expect(run.results?.every(r=>r.success===100&&r.errors===0)).toBe(true);
  await openTechnicalReport(page);
  await expect(page.locator(regional?'.replication-topology-snapshot':'.instrument-config').getByText('Снимки до/после совпали',{exact:true})).toBeVisible();
  await page.getByText('Методика прогона',{exact:true}).click();
  const observation=page.locator('.bench-method .topology-observation');
  await observation.locator('summary').click();
  await expect(observation.getByRole('rowheader',{name:'После',exact:true})).not.toHaveCount(0);
  await observation.scrollIntoViewIfNeeded();
  if(capture){await page.screenshot({path:join(capture,'topology-boundaries-'+port+'.png')});await writeFile(join(capture,'topology-record-'+port+'.json'),JSON.stringify(run,null,2));}
  await observation.locator('summary').click();
  await page.getByText(regional?'Точные измерения репликации':'Результаты измерений',{exact:true}).click();
  const raw=await downloadRawRecord(page);
  expect(JSON.parse(raw).topology_end).toEqual(run.topology);
  const report=page.waitForEvent('download');
  await page.getByRole('button',{name:'Скачать HTML-отчёт'}).click();
  const reportText=await readFile((await(await report).path())!,'utf8');
  expect(reportText).toContain('Снимки до/после совпали');
  expect(reportText).toContain('membership_config_index');
  await page.setViewportSize({width:320,height:780});
  await page.getByRole('button',{name:'Сменить тему'}).click();
  expect(await page.locator('body').evaluate(el=>el.scrollWidth)).toBeLessThanOrEqual(320);
  await page.getByRole('button',{name:'Переключить на английский'}).click();
  await expect(page.locator(regional?'.replication-topology-snapshot':'.instrument-config').getByText('Start/end snapshots match',{exact:true})).toBeVisible();
});
