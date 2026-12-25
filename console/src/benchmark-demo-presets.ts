import {experimentSettings,type ExperimentPreset} from './benchmark-experiments';
import type {Run} from './benchmark';

export const demoPresets=['local_overview','database_wan','indexed_local','mixed','intense'] as const;
export type DemoPreset=typeof demoPresets[number];
type Settings=Run['settings'];

/** Each preset is a complete, repeatable draft, never an executed run. */
export function demoPresetSettings(id:DemoPreset,targets:readonly string[]):Settings {
  const mixed=id==='mixed'||id==='intense';
  const base=experimentSettings(mixed?'local_overview':id as ExperimentPreset,targets);
  return {...base,rps:id==='mixed'?200:id==='intense'?10000:base.rps,
    // High offered rates require a substantial sample, not the 300-request quick demo.
    requests:id==='intense'?5000:id==='mixed'?1000:base.requests,
    pulse:{auto_concurrency:true,write_rps:id==='mixed'?20:id==='intense'?500:0}};
}

/** Read the actual draft: any changed workload, rate, window or delay becomes custom. */
export function currentDemoPreset(settings:Settings):DemoPreset|'' {
  return demoPresets.find(id=>{
    const expected=demoPresetSettings(id,[]);
    const network=settings.network;
    return settings.view===expected.view&&settings.requests===expected.requests&&settings.concurrency===expected.concurrency&&
      settings.rps===expected.rps&&settings.seed===expected.seed&&(settings.rate_mode??'fixed')==='fixed'&&
      (settings.access_pattern??'hot')==='hot'&&(settings.pulse?.write_rps??0)===expected.pulse?.write_rps&&
      (settings.pulse?.auto_concurrency??true)===true&&!!network&&network.client_rtt_ms===0&&network.cache_rtt_ms===0&&
      network.db_rtt_ms===expected.network?.db_rtt_ms&&Object.values(network.replication_rtt_ms??{}).every(rtt=>rtt===0);
  })??'';
}
