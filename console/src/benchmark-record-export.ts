import type { Run } from './benchmark';

export interface RawRunRecord {readonly run:Run;readonly raw:string;}
export type RecordKind='comparison'|'repeatability';
export const validRecordID=(id:string|undefined):id is string=>!!id&&/^[a-f0-9]{32}$/.test(id);
export const terminalRecord=(run:Run)=>run.state==='done'||run.state==='cancelled'||run.state==='error';
export class RecordExportError extends Error {
  constructor(readonly id:string,readonly reason:'evicted'|'unavailable'|'invalid'|'changed'){
    super(`Run #${id.slice(0,8)}: ${reason}`);
  }
}

/** Keep original JSON text, including uint64 decimal tokens which JS numbers
 * cannot always represent. Parsing is for display/identity checks, not export. */
export function parseRawRecord(raw:string,id:string,terminalOnly=true):RawRunRecord {
  let run:Run;
  try {run=JSON.parse(raw) as Run;}catch{throw new RecordExportError(id,'invalid');}
  if(!run||typeof run!=='object'||!validRecordID(id)||!run.settings||!['done','cancelled','error','running','idle'].includes(run.state))throw new RecordExportError(id,'invalid');
  if(run.id!==id||(terminalOnly&&!terminalRecord(run)))throw new RecordExportError(id,'changed');
  if(run.state==='idle')throw new RecordExportError(id,'changed');
  return {run,raw};
}
function waitForLimit(ms:number,signal:AbortSignal):Promise<void> {
  return new Promise((resolve,reject)=>{
    if(signal.aborted){reject(signal.reason);return;}
    const cancel=()=>{clearTimeout(timer);reject(signal.reason);};
    const timer=setTimeout(()=>{signal.removeEventListener('abort',cancel);resolve();},ms);
    signal.addEventListener('abort',cancel,{once:true});
  });
}
export async function fetchRawRecord(id:string,signal:AbortSignal,current=false):Promise<RawRunRecord> {
  if(!validRecordID(id))throw new RecordExportError(id,'invalid');
  const url=current?'/api/v1/benchmark/runs/current':`/api/v1/benchmark/runs/${encodeURIComponent(id)}`;
  // The Console intentionally bounds requests. Only retry a rate-limited,
  // idempotent GET, honoring its Retry-After (bounded), never a missing record.
  for(let attempt=0;attempt<3;attempt++){
    let response:Response;
    try{response=await fetch(url,{signal,cache:'no-store'});}catch(e){if(signal.aborted)throw e;throw new RecordExportError(id,'unavailable');}
    if(response.status===429&&attempt<2){
      const seconds=Number(response.headers.get('Retry-After')??'1');
      await waitForLimit(Math.min(3000,Math.max(1000,Number.isFinite(seconds)?1000*seconds:1000)),signal);
      continue;
    }
    if(!response.ok)throw new RecordExportError(id,response.status===404?'evicted':'unavailable');
    return parseRawRecord(await response.text(),id,!current);
  }
  throw new RecordExportError(id,'unavailable');
}
export async function fetchRecordSet(ids:readonly string[],signal:AbortSignal,onProgress?:(count:number)=>void):Promise<RawRunRecord[]> {
  if(!ids.length||ids.length>8||new Set(ids).size!==ids.length)throw new Error('Expected 1–8 distinct recorded runs');
  const records:RawRunRecord[]=[];
  // Bounded sequential fetch; abort rather than silently omit a run evicted
  // since selection. A fetched immutable record stays exact after later eviction.
  for(const id of ids){
    records.push(await fetchRawRecord(id,signal));
    onProgress?.(records.length);
  }
  return records;
}
export function recordBundle(kind:RecordKind,records:readonly RawRunRecord[]):string {
  // Each object has already been parsed and identity-checked; insert the exact
  // original JSON numeric/string tokens, never stringify parsed Run objects.
  return `{"schema":"oracache-record-set-v1","kind":"${kind}","records":[${records.map(r=>r.raw.trim()).join(',\n')}]}\n`;
}

export function downloadText(filename:string,mime:string,content:string) {
  const url=URL.createObjectURL(new Blob([content],{type:mime}));
  const anchor=document.createElement('a');anchor.href=url;anchor.download=filename;document.body.appendChild(anchor);anchor.click();anchor.remove();
  setTimeout(()=>URL.revokeObjectURL(url),2000);
}
