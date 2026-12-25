import {describe,expect,it} from 'vitest';
import {currentDemoPreset,demoPresetSettings,demoPresets} from './benchmark-demo-presets';

describe('defense benchmark presets',()=>{
  it('recognizes each complete preset, including after topology discovery',()=>{
    for (const id of demoPresets) {
      const draft=demoPresetSettings(id,['b','c']);
      expect(currentDemoPreset(draft)).toBe(id);
      expect(draft.network?.replication_rtt_ms).toEqual({b:0,c:0});
      expect(draft.pulse?.auto_concurrency).toBe(true);
    }
  });
  it('does not silently inherit network or operation settings',()=>{
    const mixed=demoPresetSettings('mixed',[]);
    const intense=demoPresetSettings('intense',[]);
    expect(mixed).toMatchObject({rps:200,requests:300,view:'overview',pulse:{write_rps:20,auto_concurrency:true,duration_sec:15},network:{db_rtt_ms:0}});
    expect(intense).toMatchObject({rps:10000,requests:300,view:'overview',pulse:{write_rps:500,auto_concurrency:true,duration_sec:15},network:{db_rtt_ms:0}});
    expect(demoPresetSettings('database_wan',[])).toMatchObject({pulse:{write_rps:0},network:{db_rtt_ms:60}});
  });
  it('marks a manually changed draft as custom rather than promising a mismatched preset',()=>{
    const draft=demoPresetSettings('mixed',[]);
    expect(currentDemoPreset({...draft,requests:3300})).toBe('mixed'); // server normalization, not another workload
    for(const change of [
      {...draft,rps:201},{...draft,pulse:{...draft.pulse!,duration_sec:30}},{...draft,seed:43},{...draft,view:'basic' as const},
      {...draft,access_pattern:'uniform' as const},{...draft,rate_mode:'unlimited' as const},
      {...draft,pulse:{auto_concurrency:true,write_rps:21}}, {...draft,pulse:{auto_concurrency:false,write_rps:20}},
      {...draft,network:{...draft.network!,db_rtt_ms:60}}, {...draft,network:{...draft.network!,replication_rtt_ms:{b:40}}},
    ]) expect(currentDemoPreset(change)).toBe('');
  });
});
