import { MemoryRouter } from 'react-router';
import { renderToStaticMarkup } from 'react-dom/server';
import { expect, it } from 'vitest';
import { I18nProvider } from './i18n';
import { ReplicationTrace } from './benchmark-replication-trace';
import type { Run } from './benchmark';

it('renders one hundred columns at a time for a thousand writes and keeps the last write evidence',()=>{
  const topology={ready:true,revision:1,partition_count:1,regions:[
    {id:'a',role:'master',gateways:[],partitions:[]},
    ...['b','c','d'].map(id=>({id,role:'slave',gateways:[],partitions:[]})),
  ]};
  const run:Run={state:'done',phase:'done',completed:1000,total:1000,
    settings:{scenario:'replication',requests:1000,view:'basic',concurrency:1,rps:0,seed:42},
    topology,results:[],write_observations:Array.from({length:1000},(_,i)=>({
      number:i+1,ack_ok:true,ack_ms:1,ack_instance:'master-'+(i+1),
      deliveries:['b','c','d'].map(region=>({region,state:'delivered',observed_ms:2,instance:region+'-'+(i+1)} as const)),
    }))};
  const html=renderToStaticMarkup(<MemoryRouter><I18nProvider initialLang="en"><ReplicationTrace run={run}/></I18nProvider></MemoryRouter>);
  expect((html.match(/data-write="/g)??[])).toHaveLength(100);
  expect((html.match(/class="trace-cell"/g)??[])).toHaveLength(400);
  expect(html).toContain('901–1000 / 1000');
  expect(html).toContain('data-write="1000"');
  expect(html).toContain('master-1000');
  expect(html).toContain('d-1000');
  expect(html).not.toContain('data-write="900"');
  expect(html).toContain('max="1000"');
});
