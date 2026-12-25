import {describe,expect,it} from 'vitest';
import {profileIssue,replicationIssue,networkIssue} from './benchmark-validation';
import {demoPresetSettings} from './benchmark-demo-presets';
import {stressIssue,stressPreset,validStressSettings} from './benchmark-stress-types';

const draft=demoPresetSettings('mixed',[]);
const pulse=(write_rps:number)=>({auto_concurrency:true,write_rps});
const network={client_rtt_ms:0,cache_rtt_ms:0,db_rtt_ms:0};
describe('actionable benchmark admission rules',()=>{
  it('distinguishes an empty target, bad read/write targets and generator window limit',()=>{
    expect(profileIssue(draft)).toBeUndefined();
    expect(profileIssue({...draft,rps:0,pulse:pulse(0)})?.fields).toEqual(['rps','write_rps']);
    expect(profileIssue({...draft,rps:10001})?.en).toContain('generator limit, not cache capacity');
    expect(profileIssue({...draft,pulse:pulse(2001)})?.fields).toEqual(['write_rps']);
    expect(profileIssue({...draft,rps:1,pulse:pulse(0),requests:300})).toBeUndefined();
    expect(profileIssue({...draft,rps:1,pulse:pulse(0),requests:301})?.ru).toContain('300 с');
  });
  it('keeps strict bounds for request count, concurrency, seed and RTT',()=>{
    for(const [key,value] of [['requests',99],['concurrency',0],['seed',0],['seed',NaN]] as const)expect(profileIssue({...draft,[key]:value})?.fields).toEqual([key]);
    expect(profileIssue({...draft,rate_mode:'unlimited',rps:NaN})).toBeUndefined();
    expect(networkIssue({...network,db_rtt_ms:201})?.fields).toEqual(['network']);
    expect(profileIssue({...draft,network:{...network,replication_rtt_ms:{b:-1}}})?.fields).toEqual(['network']);
  });
  it('requires ready topology and multiple regions before replication; validates count and regional delays',()=>{
    expect(replicationIssue(10,network,false,2)?.ru).toContain('готовности');
    expect(replicationIssue(10,network,true,1)?.ru).toContain('двух регионов');
    expect(replicationIssue(101,network,true,2)?.fields).toEqual(['writes']);
    expect(replicationIssue(10,{...network,replication_rtt_ms:{b:200.1}},true,2)?.fields).toEqual(['network']);
    expect(replicationIssue(10,{...network,db_rtt_ms:201},true,2)).toBeUndefined();
  });
  it('reports the exact stress field or combined generator limit, retaining existing boolean gating',()=>{
    const base=stressPreset('mixed','a');const regions=['a','b'];
    const changes=[{read_rps:20001},{write_rps:2001},{read_rps:0,write_rps:0},{duration_sec:31},{read_rps:20000,duration_sec:30},{payload_bytes:63},{read_concurrency:257},{read_regions:[]}];
    const fields=[['read_rps'],['write_rps'],['read_rps','write_rps'],['duration_sec'],['read_rps','write_rps','duration_sec'],['payload_bytes'],['read_concurrency'],['read_regions']];
    changes.forEach((change,i)=>{
      const s={...base,...change};
      expect(stressIssue(s,regions)?.fields).toEqual(fields[i]);
      expect(validStressSettings(s,regions)).toBe(false);
    });
    expect(stressIssue(base,regions)).toBeUndefined();
    expect(validStressSettings(base,regions)).toBe(true);
  });
});
