import {openNetwork} from './benchmark-controls';
import {expect,test} from '@playwright/test';
import {mkdir,writeFile} from 'node:fs/promises';
import {join} from 'node:path';

test.skip(process.env.CONSOLE_TEST_PROFILE_BENCHMARK!=='1'&&process.env.CONSOLE_TEST_REGIONAL_BENCHMARK!=='1','Dedicated real demos; read-only audit');
test.setTimeout(240_000);
const routes=[
  ['/overview','Cluster Overview','Обзор кластера'],['/topology','Cluster Topology','Топология кластера'],
  ['/regions','Regions','Регионы'],['/nodes','Storage Nodes','Узлы хранения'],['/shards','Raft Groups','Raft-группы'],
  ['/replication','Cross-region Replication','Межрегиональная репликация'],['/containers','Infrastructure Explorer','Инфраструктура'],
  ['/services','Services & Components','Сервисы и компоненты'],['/operations','Operations & Activity','Операции и события'],
  ['/data','Data Explorer','Данные кэша'],['/benchmark?scenario=read','Cache Benchmark','Демонстрация OraCache'],
  ['/grpc','gRPC API Explorer','Обозреватель gRPC API'],['/api-docs','API Documentation','Документация API'],
  ['/grafana','Grafana','Grafana'],['/logs','Container Logs','Журналы контейнеров'],['/profiles','Connection Profiles','Профили подключения'],
  ['/settings','Settings','Настройки'],
] as const;
const variants=[
  {name:'desktop-ru-dark',lang:'ru',theme:'dark',width:1480,height:940},
  {name:'mobile-en-light',lang:'en',theme:'light',width:320,height:780},
  {name:'mobile-ru-dark',lang:'ru',theme:'dark',width:390,height:844},
] as const;

test('all real console routes render in both languages and mobile reflow without unnamed controls',async({browser},info)=>{
  const regional=process.env.CONSOLE_TEST_REGIONAL_BENCHMARK==='1',port=regional?'4089':'4088';
  const baseURL=process.env.CONSOLE_TEST_URL!;
  const capture=process.env.CONSOLE_SCREENSHOTS??info.outputPath('audit');
  await mkdir(capture,{recursive:true});
  const paths=regional?[...routes,['/benchmark?scenario=replication','Cache Benchmark','Демонстрация OraCache'] as const]:routes;
  const report:unknown[]=[];
  for(const variant of variants){
    const context=await browser.newContext({baseURL,viewport:{width:variant.width,height:variant.height},reducedMotion:'reduce'});
    await context.addInitScript(({lang,theme})=>{
      localStorage.setItem('oracache-language',lang);
      localStorage.setItem('oracache-theme',theme);
    },variant);
    const page=await context.newPage();
    const errors:string[]=[];
    page.on('pageerror',error=>errors.push(error.message));
    for(const [path,en,ru] of paths){
      const snapshotPending=page.waitForResponse(r=>r.url().endsWith('/api/v1/snapshot')&&r.status()===200,{timeout:15000});
      const benchmarkPending=path.startsWith('/benchmark')?page.waitForResponse(r=>r.url().endsWith('/api/v1/benchmark/runs/current')&&r.status()===200,{timeout:15000}):undefined;
      const response=await page.goto(path);
      expect(response?.ok(),path).toBe(true);
      const snapshot=await(await snapshotPending).json();
      expect(snapshot.control,path).toBe('connected');
      expect(snapshot.config?.regions?.length,path).toBe(regional?3:1);
      expect(snapshot.config?.partition_count,path).toBe(regional?2:1);
      const benchmarkRun=benchmarkPending?await(await benchmarkPending).json():undefined;
      const heading=variant.lang==='ru'?ru:en;
      await expect(page.getByRole('heading',{name:heading,level:1,exact:true})).toBeVisible();
      await expect(page.locator('html')).toHaveAttribute('lang',variant.lang);
      await expect(page.locator('html')).toHaveAttribute('data-theme',variant.theme);
      if(path.startsWith('/benchmark')){
        await openNetwork(page);
        await expect(page.locator('.cache-node-button')).toBeVisible();
        await expect(page.locator('.cache-node-region')).toHaveCount(regional?3:1);
        await expect(page.locator('.bench-instrument')).toBeVisible();
        if(benchmarkRun?.state==='idle')await expect(page.locator('.benchmark-retained')).toBeVisible();
      }
      if(path==='/overview'){
        await expect(page.locator('.overview-evidence-card[data-scenario="read"]')).toBeVisible();
        if(regional)await expect(page.locator('.overview-evidence-card[data-scenario="replication"]')).toBeVisible();
      }
      if(path==='/replication'&&regional)await expect(page.locator('.probe-actions a[href*="archive="]')).toBeVisible();
      // Use Chromium's accessible role/name computation rather than DOM
      // rectangles (closed <details> can retain layout boxes).
      const roles=['button','link','textbox','combobox','spinbutton','slider','checkbox','radio','switch'] as const;
      const unnamed:string[]=[];
      let controls=0;
      for(const role of roles){
        controls+=await page.getByRole(role).count();
        const nodes=page.getByRole(role,{name:'',exact:true});
        for(const node of await nodes.all())unnamed.push(await node.evaluate(el=>el.outerHTML.slice(0,350)));
      }
      const result=await page.evaluate(()=>({width:document.body.scrollWidth,navigation:(performance.getEntriesByType('navigation')[0] as PerformanceNavigationTiming|undefined)?.domContentLoadedEventEnd}));
      expect(result.width,variant.name+' '+path).toBeLessThanOrEqual(variant.width);
      expect(unnamed,variant.name+' '+path).toEqual([]);
      const filename=port+'-'+variant.name+'-'+path.replace(/^\//,'').replace(/[^a-z0-9]+/g,'-')+'.png';
      if(variant.name==='desktop-ru-dark'||['/overview','/topology','/services','/shards','/replication','/benchmark?scenario=read','/benchmark?scenario=replication'].includes(path)){
        await page.screenshot({path:join(capture,filename)});
      }
      report.push({port,variant:variant.name,path,heading,...result,controls,unnamed,revision:snapshot.config?.revision,regions:snapshot.config?.regions?.length});
    }
    expect(errors).toEqual([]);
    await context.close();
  }
  await writeFile(join(capture,'route-audit-'+port+'.json'),JSON.stringify(report,null,2));
});
