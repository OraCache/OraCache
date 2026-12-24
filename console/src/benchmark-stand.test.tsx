import {describe,expect,it} from 'vitest';
import {renderToStaticMarkup} from 'react-dom/server';
import {DatabaseFacts,StandManager,configAllowed,nodeCount,standActionBody} from './benchmark-stand';
import {I18nProvider} from './i18n';
const base={regions:3,partitions:2,replicas:1,gateways:2,profile_count:10000,shared_buffers_mb:128};
const limits={regions:[1,2,3,4],partitions:[1,2,4],replicas:[1,3],gateways:[1,2],profile_count:[10000,100000,1000000],shared_buffers_mb:[16,32,64,128,256],max_nodes:12};
describe('Demo stand manager',()=>{
 it('bounds region × shard × replication and accepts only advertised values',()=>{expect(nodeCount(base)).toBe(6);expect(configAllowed(base,limits)).toBe(true);expect(configAllowed({...base,replicas:3},limits)).toBe(false);expect(configAllowed({...base,profile_count:42},limits)).toBe(false);expect(configAllowed({...base,shared_buffers_mb:64},limits)).toBe(true);});
 it('requires an explicit HTTP payload for auto-run, leaving normal apply manual',()=>{const bench={scenario:'read' as const,requests:500,rps:200,pulse:{write_rps:50,auto_concurrency:true},view:'overview'};expect(standActionBody('apply',base,bench)).toEqual(base);expect(standActionBody('apply-and-run',base,bench)).toEqual({config:base,benchmark:bench});expect(()=>standActionBody('apply-and-run',base)).toThrow('HTTP benchmark settings required');});
 it('does not present destructive actions until controller availability is confirmed',()=>{const html=renderToStaticMarkup(<I18nProvider initialLang="en"><StandManager/></I18nProvider>);expect(html).toContain('Connecting');expect(html).not.toContain('Apply &amp; start');});
 it('uses only measured DB bytes and explicitly distinguishes OS cache',()=>{const html=renderToStaticMarkup(<I18nProvider initialLang="en"><DatabaseFacts recorded data={{profile_count:100000,database_bytes:256*1048576,shared_buffers_bytes:64*1048576,buffers_to_database_ratio:.25}}/></I18nProvider>);expect(html).toContain('Recorded database');expect(html).toContain('100,000');expect(html).toContain('256 MiB');expect(html).toContain('64 MiB');expect(html).toContain('25%');expect(html).toContain('OS page cache is separate');});
});
