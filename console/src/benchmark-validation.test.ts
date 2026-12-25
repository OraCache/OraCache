import {describe,expect,it} from 'vitest';
import {profileIssue,replicationIssue,networkIssue} from './benchmark-validation';
import {demoPresetSettings} from './benchmark-demo-presets';
import {durationDraft,expectedOffers,maximumDraft,profileRequest} from './benchmark-duration';
import {stressIssue,stressPreset,validStressSettings} from './benchmark-stress-types';

const draft=demoPresetSettings('mixed',[]);
const pulse=(write_rps:number)=>({auto_concurrency:true,write_rps,duration_sec:15});
const network={client_rtt_ms:0,cache_rtt_ms:0,db_rtt_ms:0};
describe('actionable benchmark admission rules',()=>{
  it('distinguishes an empty target, bad read/write targets and generator window limit',()=>{
    expect(profileIssue(draft)).toBeUndefined();
    expect(profileIssue({...draft,rps:0,pulse:pulse(0)})?.fields).toEqual(['rps','write_rps']);
    expect(profileIssue({...draft,rps:10001})?.en).toContain('generator limit, not cache capacity');
    expect(profileIssue({...draft,pulse:pulse(2001)})?.fields).toEqual(['write_rps']);
    expect(profileIssue(durationDraft({...draft,rps:1,pulse:pulse(0)},1))).toBeUndefined();
    expect(expectedOffers(durationDraft({...draft,rps:1,pulse:pulse(0)},1))).toBe(1);
    expect(profileIssue(durationDraft(draft,61))?.fields).toEqual(['duration_sec']);
    const legacy={...draft,rps:1,pulse:{auto_concurrency:true,write_rps:0},requests:301};
    expect(profileIssue(legacy)?.ru).toContain('300 с');
  });
  it('keeps strict bounds for request count, concurrency, seed and RTT',()=>{
    for(const [key,value] of [['concurrency',0],['seed',0],['seed',NaN]] as const)expect(profileIssue({...draft,[key]:value})?.fields).toEqual([key]);
    expect(profileIssue({...draft,requests:999999})).toBeUndefined();
    expect(profileIssue({...draft,pulse:{auto_concurrency:true,write_rps:0},requests:99})?.fields).toEqual(['requests']);
    expect(profileIssue({...draft,pulse:undefined,rate_mode:'unlimited',rps:NaN})).toBeUndefined();
    expect(profileIssue({...draft,rate_mode:'unlimited',rps:NaN})?.fields).toEqual(['duration_sec']);
    expect(networkIssue({...network,db_rtt_ms:201})?.fields).toEqual(['network']);
    expect(profileIssue({...draft,network:{...network,replication_rtt_ms:{b:-1}}})?.fields).toEqual(['network']);
  });
  it('permits timed manual concurrency up to 256, keeps legacy 32, and reserves two slots for dual maximum',()=>{
    const manual={...draft,pulse:{...draft.pulse!,auto_concurrency:false}};
    expect(profileIssue({...manual,concurrency:256})).toBeUndefined();expect(profileIssue({...manual,concurrency:257})?.fields).toEqual(['concurrency']);
    const legacy={...manual,pulse:{...manual.pulse,duration_sec:undefined}};
    expect(profileIssue({...legacy,concurrency:32})).toBeUndefined();expect(profileIssue({...legacy,concurrency:33})?.fields).toEqual(['concurrency']);
    const max=maximumDraft(manual,true,true);expect(profileIssue({...max,concurrency:1})?.fields).toEqual(['concurrency']);expect(profileIssue({...max,concurrency:2})).toBeUndefined();
  });
  it('validates maximum operation selection and distinct dataset without fake counts',()=>{
    const max=maximumDraft(draft,true,true);
    expect(profileIssue(max)).toBeUndefined();expect(expectedOffers(max)).toBeUndefined();expect(profileRequest(max)).toMatchObject({requests:0,rps:0,pulse:{write_rps:0,duration_sec:15,saturate_read:true,saturate_write:true}});
    expect(profileIssue(maximumDraft(draft,false,false))?.fields).toEqual(['saturate_read','saturate_write']);
    expect(profileIssue({...max,access_pattern:'distinct'})?.fields).toEqual(['access_pattern']);
    const distinct={...draft,access_pattern:'distinct' as const};expect(profileIssue(distinct,1000)?.fields).toContain('duration_sec');expect(profileIssue(distinct,10000)).toBeUndefined();expect(profileIssue(distinct)).toBeUndefined();
    expect(profileRequest({...draft,pulse:undefined,requests:400}).pulse).toBeUndefined();
    expect(profileRequest({...draft,requests:3300}).requests).toBe(300);
  });
  it('requires ready topology and multiple regions before replication; validates count and regional delays',()=>{
    expect(replicationIssue(10,network,false,2)?.ru).toContain('готовности');
    expect(replicationIssue(10,network,true,1)?.ru).toContain('двух регионов');
    expect(replicationIssue(1000,network,true,2)).toBeUndefined();
    expect(replicationIssue(1001,network,true,2)?.fields).toEqual(['writes']);
    expect(replicationIssue(10,{...network,replication_rtt_ms:{b:200.1}},true,2)?.fields).toEqual(['network']);
    expect(replicationIssue(10,{...network,db_rtt_ms:201},true,2)).toBeUndefined();
  });
  it('reports the exact stress field or combined generator limit, retaining existing boolean gating',()=>{
    const base=stressPreset('mixed','a');const regions=['a','b'];
    const changes=[{read_rps:20001},{write_rps:10001},{read_rps:0,write_rps:0},{duration_sec:31},{payload_bytes:63},{read_concurrency:257},{read_regions:[]}];
    const fields=[['read_rps'],['write_rps'],['read_rps','write_rps'],['duration_sec'],['payload_bytes'],['read_concurrency'],['read_regions']];
    changes.forEach((change,i)=>{
      const s={...base,...change};
      expect(stressIssue(s,regions)?.fields).toEqual(fields[i]);
      expect(validStressSettings(s,regions)).toBe(false);
    });
    expect(stressIssue(base,regions)).toBeUndefined();
    expect(stressIssue({...base,read_rps:20000,write_rps:10000,duration_sec:30},regions)).toBeUndefined();
    expect(validStressSettings(base,regions)).toBe(true);
  });
});
