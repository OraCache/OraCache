import type {Run} from './benchmark';

type Settings=Run['settings'];
export const durationBounds={min:1,max:60,default:15} as const;
export const durationPresets=[5,15,30,60] as const;
export const legacyRequestPlaceholder=300;
export const isTimed=(s:Settings)=>s.pulse?.duration_sec!==undefined;
export const isMaximum=(s:Settings)=>!!(s.pulse?.saturate_read||s.pulse?.saturate_write)||!!s.pulse&&s.rps===0&&s.pulse.write_rps===0&&(s.pulse.saturate_read!==undefined||s.pulse.saturate_write!==undefined);
/** The offered workload is derived from the recorded schedule, never from the
 * legacy compatibility placeholder. Absent duration preserves old evidence. */
export function expectedOffers(s:Settings):number|undefined {
  if(isMaximum(s))return undefined;
  return isTimed(s)?(s.pulse!.duration_sec!*(s.rps+s.pulse!.write_rps)):s.requests;
}
export function durationDraft(s:Settings,seconds:number=durationBounds.default):Settings {
  return {...s,scenario:'read',requests:legacyRequestPlaceholder,rate_mode:'fixed',
    rps:s.rate_mode==='unlimited'?100:s.rps,pulse:{...s.pulse,auto_concurrency:s.pulse?.auto_concurrency??true,write_rps:s.rate_mode==='unlimited'?0:s.pulse?.write_rps??0,duration_sec:seconds}};
}
export function maximumDraft(s:Settings,read:boolean,write:boolean):Settings {
  const timed=durationDraft(s,s.pulse?.duration_sec??durationBounds.default);
  return {...timed,rps:0,pulse:{...timed.pulse!,write_rps:0,saturate_read:read,saturate_write:write}};
}
export function fixedDurationDraft(s:Settings,read:number,write:number):Settings {
  const timed=durationDraft(s,s.pulse?.duration_sec??durationBounds.default);
  return {...timed,rps:read,pulse:{auto_concurrency:timed.pulse!.auto_concurrency,write_rps:write,duration_sec:timed.pulse!.duration_sec}};
}
/** An explicit replay of legacy settings preserves the original pulse absence
 * and count protocol. Initial/idle draft can adopt duration independently. */
export function profileRequest(s:Settings) {
  const network=s.network??{client_rtt_ms:0,cache_rtt_ms:0,db_rtt_ms:0};
  return {...s,scenario:'read' as const,profile_count:undefined,requests:isMaximum(s)?0:isTimed(s)?legacyRequestPlaceholder:s.requests,
    rps:s.rate_mode==='unlimited'?0:s.rps,network:{...network,replication_rtt_ms:undefined},
    pulse:s.rate_mode==='unlimited'?(s.pulse?{auto_concurrency:false,write_rps:0}:undefined):s.pulse};
}
