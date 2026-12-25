import {useEffect,useId,useRef,useState} from 'react';
import {ArrowRight,Database,Layers3,Play,RefreshCw,Square,Server,ShieldCheck,Undo2} from 'lucide-react';
import {useI18n,type Translate} from './i18n';
import './benchmark-stand.css';

export interface StandConfig {regions:number;partitions:number;replicas:number;gateways:number;profile_count:number;shared_buffers_mb:number}
export interface DatabaseMetrics {profile_count:number;database_bytes:number;shared_buffers_bytes:number;buffers_to_database_ratio:number}
type Stage='idle'|'checking'|'stopping'|'rendering'|'starting'|'verifying'|'ready'|'failed'|'launching';
interface Limits {regions:number[];partitions:number[];replicas:number[];gateways:number[];profile_count:number[];shared_buffers_mb:number[];max_nodes:number}
interface StandStatus {available:true;state:'stopped'|'changing'|'running'|'error';stage:Stage;requested:StandConfig|null;actual:StandConfig|null;limits:Limits;revision:number;busy:boolean;error?:string;database?:DatabaseMetrics;run_id?:string;run_active?:boolean}
type Action='apply'|'restart'|'stop'|'apply-and-run';
export interface HTTPBenchmarkRequest {scenario:'read';requests:number;rps:number;rate_mode?:'fixed'|'unlimited';pulse?:{write_rps:number;auto_concurrency:boolean;duration_sec?:number;saturate_read?:boolean;saturate_write?:boolean}}
export function standActionBody(action:Action,config:StandConfig,benchmark?:HTTPBenchmarkRequest){if(action==='apply-and-run'){if(!benchmark||benchmark.scenario!=='read')throw Error('HTTP benchmark settings required');return {config,benchmark};}return action==='apply'?config:{};}
const initial:StandConfig={regions:1,partitions:1,replicas:3,gateways:1,profile_count:10000,shared_buffers_mb:128};
const path='/api/v1/demo-stand/';
const steps:Stage[]=['checking','stopping','rendering','starting','verifying','launching','ready'];
const configKeys=['regions','partitions','replicas','gateways','profile_count','shared_buffers_mb'] as const;
type ConfigKey=typeof configKeys[number];
/** The actual deployment also returns measured database facts. Never post
 *  those readonly server fields back as form values. */
export function editableStandConfig(c:StandConfig):StandConfig {
 return {regions:c.regions,partitions:c.partitions,replicas:c.replicas,gateways:c.gateways,profile_count:c.profile_count,shared_buffers_mb:c.shared_buffers_mb};
}
export function standConfigDiff(from:StandConfig,to:StandConfig){
 return configKeys.filter(key=>from[key]!==to[key]).map(key=>({key,from:from[key],to:to[key]}));
}
const configLabels=(t:Translate):Record<ConfigKey,string>=>({
 regions:t('Regions','Регионы'),partitions:t('Shards / region','Шарды / регион'),replicas:t('Copies / shard (RF)','Копии / шард (RF)'),
 gateways:t('Gateways / region','Gateway / регион'),profile_count:t('Profiles','Профили'),shared_buffers_mb:'shared_buffers'
});
export function ConfigChanges({from,to}:{from:StandConfig;to:StandConfig}){
 const {t,locale}=useI18n();
 const changes=standConfigDiff(from,to);const names=configLabels(t);
 if(!changes.length)return <span className="stand-no-changes">{t('Configuration unchanged','Конфигурация без изменений')}</span>;
 return <ul className="stand-diff-list" aria-label={t('Configuration changes','Изменения конфигурации')}>{changes.map(change=><li key={change.key}><b>{names[change.key]}</b><span>{change.from.toLocaleString(locale)} <ArrowRight size={12} aria-hidden="true"/><span className="sr-only">{t("to","до")}</span> <strong>{change.to.toLocaleString(locale)}{change.key==='shared_buffers_mb'?' MiB':''}</strong></span></li>)}</ul>;
}
export const nodeCount=(c:StandConfig)=>c.regions*c.partitions*c.replicas;
export const configAllowed=(c:StandConfig,limits:Limits)=>nodeCount(c)<=limits.max_nodes&&configKeys.every(k=>limits[k].includes(c[k]));
function isStatus(value:unknown):value is StandStatus{return !!value&&typeof value==='object'&&'available' in value&&value.available===true&&'limits' in value&&'state' in value;}
// Keep benchmark admission disabled while the dedicated host manager is not ready,
// including when the Pulse panel is collapsed or another experiment mode is selected.
export function useManagedStandGate(){
 const managed=typeof window!=='undefined'&&window.location.port==='4090';
 const [snapshot,setSnapshot]=useState<StandStatus>();
 useEffect(()=>{if(!managed)return;let disposed=false;let timer:ReturnType<typeof setTimeout>;const controller=new AbortController();async function poll(){try{const r=await fetch(path+'status',{signal:controller.signal,cache:'no-store'});const d:unknown=await r.json();if(!disposed)setSnapshot(r.ok&&isStatus(d)?d:undefined);}catch{if(!disposed)setSnapshot(undefined);}finally{if(!disposed)timer=setTimeout(()=>void poll(),1200);}}void poll();return()=>{disposed=true;controller.abort();clearTimeout(timer);};},[managed]);
 return {blocked:managed&&(snapshot?.state!=='running'||snapshot.busy||!!snapshot.run_active),profileCount:snapshot?.actual?.profile_count??10000,knownProfileCount:snapshot?.actual?.profile_count};
}
export function DatasetSizeEstimate({data,profileCount}:{data?:DatabaseMetrics;profileCount:number}){
 const {locale,t}=useI18n();
 if(!data||!Number.isFinite(data.database_bytes)||data.database_bytes<=0||!Number.isFinite(data.profile_count)||data.profile_count<=0||profileCount===data.profile_count)return null;
 const mib=data.database_bytes/1048576*profileCount/data.profile_count;
 if(!Number.isFinite(mib)||mib<=0)return null;
 const size=mib>=1024?`${(mib/1024).toLocaleString(locale,{maximumFractionDigits:1})} GiB`:`${mib.toLocaleString(locale,{maximumFractionDigits:1})} MiB`;
 return <small className="stand-count" role="status" title={t('Scaled from the measured database size per profile; actual disk size can vary.','Оценка по фактическому размеру БД на профиль; размер на диске может отличаться.')}>{t('Estimated database size','Размер БД')} ~{size}</small>;
}
export function DatabaseFacts({data,recorded=false}:{data?:DatabaseMetrics;recorded?:boolean}){
 const {locale,t}=useI18n();if(!data)return null;
 const fmt=(v:number)=>Number.isFinite(v)?(v/1048576).toLocaleString(locale,{maximumFractionDigits:1})+' MiB':'—';
 return <div className="stand-db-facts"><span><Database size={15}/><strong>{recorded?t('Recorded database','БД на момент теста'):'PostgreSQL'}</strong></span><div><small>{t('Profiles','Профили')}</small><b>{data.profile_count.toLocaleString(locale)}</b></div><div><small>{t('Database size','Размер БД')}</small><b>{fmt(data.database_bytes)}</b></div><div><small>shared_buffers</small><b>{fmt(data.shared_buffers_bytes)}</b></div><div><small>{t('Buffers / DB','Буфер / БД')}</small><b>{Number.isFinite(data.buffers_to_database_ratio)?(data.buffers_to_database_ratio*100).toLocaleString(locale,{maximumFractionDigits:1})+'%':'—'}</b></div><small className="stand-db-note">{t('PostgreSQL buffers only; OS page cache is separate. Not a latency prediction.','Только буферы PostgreSQL; файловый кэш ОС отдельно. Это не прогноз задержки.')}</small></div>
}
export function StandManager({locked=false,benchmarkRequest,focus,visible=true}:{visible?:boolean;locked?:boolean;benchmarkRequest?:HTTPBenchmarkRequest;focus?:'cache'|'db'}){
 const {t,locale}=useI18n();
 const confirmTitle=useId();
 const [status,setStatus]=useState<StandStatus>();
 const [draft,setDraft]=useState(initial);
 const [reach,setReach]=useState<'loading'|'online'|'offline'>('loading');
 const [pending,setPending]=useState(false);
 const [confirm,setConfirm]=useState<{action:Action;config:StandConfig;baseline:StandConfig;revision:number;benchmark?:HTTPBenchmarkRequest}>();
 const [error,setError]=useState('');
 const dirty=useRef(false);
 const revision=useRef(-1);
 const cancelButton=useRef<HTMLButtonElement>(null);
 const trigger=useRef<HTMLButtonElement|null>(null);
 const statusRef=useRef<HTMLSpanElement>(null);
 const restoreFocus=useRef(false);
 useEffect(()=>{if(!visible)return;const abort=new AbortController();let timer:ReturnType<typeof setTimeout>;let mounted=true;
  async function poll(){try{const r=await fetch(path+'status',{signal:abort.signal,cache:'no-store'});if(!r.ok||!r.headers.get('content-type')?.includes('application/json'))throw Error('unavailable');const data:unknown=await r.json();if(!isStatus(data))throw Error('unavailable');if(!mounted)return;setReach('online');if(data.revision>=revision.current){revision.current=data.revision;setStatus(data);if(!dirty.current){setDraft(editableStandConfig(data.actual??data.requested??initial));}}}catch{if(mounted)setReach('offline');}finally{if(mounted)timer=setTimeout(()=>void poll(),1200);}}void poll();return()=>{mounted=false;abort.abort();clearTimeout(timer);};},[visible]);
 useEffect(()=>{if(!visible)return;if(confirm){cancelButton.current?.focus();}else if(restoreFocus.current){restoreFocus.current=false;if(trigger.current&&!trigger.current.disabled)trigger.current.focus();else statusRef.current?.focus();}},[confirm,visible]);
 const busy=locked||pending||reach!=='online'||!!status?.busy||!!status?.run_active||status?.state==='changing';
 const baseline=editableStandConfig(status?.actual??status?.requested??initial);
 const changed=standConfigDiff(baseline,draft).length>0;
 const valid=!!status&&configAllowed(draft,status.limits);
 const blockedConfirmation=!!confirm&&(!status||status.revision!==confirm.revision||standConfigDiff(baseline,confirm.baseline).length>0);
 const names=configLabels(t);
 const actionLabels:Record<Action,string>={apply:t('Apply configuration','Применить конфигурацию'),'apply-and-run':t('Start stand & benchmark','Запустить стенд и тест'),restart:t('Restart','Перезапустить'),stop:t('Stop','Остановить')};
 function update(key:ConfigKey,n:number){dirty.current=true;setDraft(d=>({...d,[key]:n}));}
 function discard(){dirty.current=false;setDraft(editableStandConfig(status?.actual??status?.requested??initial));setError('');}
 function dismiss(){restoreFocus.current=true;setConfirm(undefined);}
 function prepare(action:Action,button:HTMLButtonElement){
  if(!status||busy||confirm)return;
  trigger.current=button;
  const config=action==='apply'||action==='apply-and-run'?draft:status.requested??baseline;
  setConfirm({action,config:editableStandConfig(config),baseline,revision:status.revision,benchmark:action==='apply-and-run'?benchmarkRequest:undefined});
 }
 async function act(choice:NonNullable<typeof confirm>){const {action,config,benchmark}=choice;if(busy||blockedConfirmation||((action==='apply'||action==='apply-and-run')&&(!status||!configAllowed(config,status.limits)))||(action==='apply-and-run'&&!benchmark))return;setPending(true);setError('');dismiss();try{const r=await fetch(path+action,{method:'POST',headers:{'Content-Type':'application/json','X-Stand-Action':'1'},body:JSON.stringify(standActionBody(action,config,benchmark))});const data=await r.json();if(!r.ok||!isStatus(data))throw Error(typeof data?.error==='string'?data.error:r.statusText);revision.current=Math.max(revision.current,data.revision);setStatus(data);dirty.current=false;setDraft(editableStandConfig(data.requested??draft));}catch(e){setError(e instanceof Error?e.message:String(e));}finally{setPending(false);}}
 const labels:Record<Stage,string>={idle:t('Idle','Ожидание'),checking:t('Checking resources','Проверка ресурсов'),stopping:t('Stopping demo','Остановка стенда'),rendering:t('Preparing topology','Подготовка топологии'),starting:t('Starting containers','Запуск контейнеров'),verifying:t('Checking health','Проверка готовности'),launching:t('Starting benchmark','Запуск теста'),ready:t('Ready','Готов'),failed:t('Failed','Ошибка')};
 return <section className="stand-manager" aria-label={t('Demo stand manager','Управление демостендом')}><header><span><Layers3 size={20}/><b>{t('Demo stand','Демостенд')}</b></span><span ref={statusRef} role="status" tabIndex={-1} className={'stand-state '+(reach==='online'&&status?.state==='running'?'ready':'')}><i/>{pending?t('Sending…','Отправка…'):reach==='loading'?t('Connecting…','Подключение…'):reach==='offline'?t('Manager offline','Менеджер недоступен'):labels[status?.stage??'idle']}</span></header>
 {reach!=='online'||!status?<p className="stand-hint">{reach==='loading'?t('Checking local manager…','Проверяем локальный менеджер…'):t('This console does not control Docker. Open the isolated local stand manager.','Эта консоль не управляет Docker. Откройте отдельный локальный менеджер стенда.')} {reach==='offline'&&<a href="http://127.0.0.1:4090/benchmark">127.0.0.1:4090 <span aria-hidden="true">↗</span></a>}</p>:<>
 <div hidden={!status.busy} className="stand-stepper" aria-label={t('Deployment progress','Ход развёртывания')}>{steps.map((s,i)=>(s!=='launching'||status.stage==='launching'||status.run_id)&&<div key={s} aria-current={status.stage===s?'step':undefined} data-current={status.stage===s} data-finished={steps.indexOf(status.stage)>i}><i/>{labels[s]}</div>)}</div>
 <div className="stand-settings"><fieldset hidden={focus==='db'} disabled={busy||!!confirm}><legend><Server size={15}/>{t('Cache topology','Топология кэша')}</legend><div className="stand-selects">{(['regions','partitions','replicas','gateways'] as const).map(key=><label key={key}>{names[key]}<select value={draft[key]} onChange={e=>update(key,Number(e.target.value))}>{status.limits[key].map(n=><option key={n}>{n}</option>)}</select></label>)}</div><div className="stand-topology" aria-label={t('Requested topology preview','Предпросмотр конфигурации')}>{Array.from({length:draft.regions},(_,r)=><div key={r} className="stand-region"><small>{t('Region','Регион')} {r+1} · {draft.gateways} GW</small><div className="stand-shards">{Array.from({length:draft.partitions},(_,s)=><div key={s} title={'Shard '+(s+1)}>{Array.from({length:draft.replicas},(_,n)=><i key={n}/>)}</div>)}</div></div>)}</div><small className={valid?'stand-count':'stand-count warn'}>{nodeCount(draft)} / {status.limits.max_nodes} {t('storage nodes','узлов хранения')}</small></fieldset>
 <fieldset hidden={focus==='cache'} disabled={busy||!!confirm}><legend><Database size={15}/> PostgreSQL</legend><div className="stand-selects"><label>{t('Number of profiles','Количество профилей')}<select value={draft.profile_count} onChange={e=>update('profile_count',Number(e.target.value))}>{status.limits.profile_count.map(n=><option value={n} key={n}>{n.toLocaleString(locale)}</option>)}</select></label><label>shared_buffers<select value={draft.shared_buffers_mb} onChange={e=>update('shared_buffers_mb',Number(e.target.value))}>{status.limits.shared_buffers_mb.map(n=><option value={n} key={n}>{n} MiB</option>)}</select></label></div><DatasetSizeEstimate data={status.database} profileCount={draft.profile_count}/>{draft.profile_count>=100000&&<p className="stand-hint warn">{t('Large fixtures require extra disk, memory and initialization time. Resource checks may refuse deployment.','Крупный датасет требует дополнительного диска, памяти и времени. Проверка ресурсов может отклонить запуск.')}</p>}</fieldset></div>
 {focus!=='cache'&&<DatabaseFacts data={status.database}/>}
 <div className="stand-current">
  <small>{status.actual?t('Running configuration','Запущенная конфигурация'):t('Saved configuration','Сохранённая конфигурация')}</small>
  <span>{baseline.regions} {t('regions','рег.')} · {baseline.partitions} {t('shards / region','шарда / рег.')} · RF {baseline.replicas} · {baseline.gateways} GW/R · {baseline.profile_count.toLocaleString(locale)} {t('profiles','профилей')} · {baseline.shared_buffers_mb} MiB</span>
 </div>
 {changed&&!confirm&&<div className="stand-pending">
 <div><b>{t('Pending changes','Несохранённые изменения')}</b><ConfigChanges from={baseline} to={draft}/></div>
 <button className="button" type="button" disabled={busy} onClick={discard}><Undo2 size={15}/>{t('Discard changes','Отменить изменения')}</button>
 </div>}
 <div className="stand-actions">
   <button className="button primary" type="button" disabled={busy||!valid||!!confirm} onClick={e=>prepare('apply',e.currentTarget)}><Play size={15}/>{actionLabels.apply}</button>
   {benchmarkRequest&&<button className="button" type="button" disabled={busy||!valid||!!confirm} onClick={e=>prepare('apply-and-run',e.currentTarget)}><Play size={15}/>{actionLabels['apply-and-run']}</button>}
   <button className="button" type="button" disabled={busy||changed||!!confirm||status.state!=='running'} title={changed?t('Apply or discard pending changes first','Сначала примените или отмените изменения'):undefined} onClick={e=>prepare('restart',e.currentTarget)}><RefreshCw size={15}/>{actionLabels.restart}</button>
   <button className="button" type="button" disabled={busy||changed||!!confirm||status.state==='stopped'} title={changed?t('Apply or discard pending changes first','Сначала примените или отмените изменения'):undefined} onClick={e=>prepare('stop',e.currentTarget)}><Square size={14}/>{actionLabels.stop}</button>
 </div>
 {confirm&&<section className="stand-confirm" aria-labelledby={confirmTitle} onKeyDown={e=>{if(e.key==='Escape'){e.preventDefault();dismiss();}}}>
  <header><ShieldCheck size={18}/><b id={confirmTitle}>{actionLabels[confirm.action]}</b></header>
  {confirm.action!=='stop'&&<ConfigChanges from={confirm.baseline} to={confirm.config}/>}
  <p>{t('Only this demo restarts or stops. Database volumes and run history are retained.','Будет перезапущен или остановлен только демостенд. Данные и журнал сохраняются.')}</p>
  {confirm.benchmark&&<p>{t('After readiness:','После готовности:')} {confirm.benchmark.pulse?.duration_sec!==undefined?`${confirm.benchmark.pulse.duration_sec} ${t('s offered / stage','с подачи / этап')}`:`${confirm.benchmark.requests.toLocaleString(locale)} ${t('requests / stage','запросов / этап')}`} · {confirm.benchmark.pulse?.saturate_read||confirm.benchmark.pulse?.saturate_write?t('Maximum','Максимум')+' · '+[confirm.benchmark.pulse.saturate_read?'GET':null,confirm.benchmark.pulse.saturate_write?'PUT':null].filter(Boolean).join(' / '):confirm.benchmark.rate_mode==='unlimited'?t('Unlimited read','Чтение без лимита'):`GET ${confirm.benchmark.rps.toLocaleString(locale)} / PUT ${(confirm.benchmark.pulse?.write_rps??0).toLocaleString(locale)} RPS`}</p>}
  {blockedConfirmation&&<p role="alert">{t('The stand changed. Cancel and review the new configuration.','Стенд изменился. Отмените подтверждение и проверьте настройки.')}</p>}
  <div className="stand-confirm-actions"><button ref={cancelButton} type="button" className="button" onClick={dismiss}>{t('Cancel','Отмена')}</button><button type="button" className="button primary" disabled={busy||blockedConfirmation} onClick={()=>void act(confirm)}>{t('Confirm','Подтвердить')}</button></div>
 </section>}

 {status.run_id&&<p role="status" className="stand-hint">{t('Automatic benchmark started','Автоматический тест запущен')} · #{status.run_id.slice(0,8)}</p>}{locked&&<p className="stand-hint">{t('Stop or finish the benchmark first.','Сначала завершите или остановите тест.')}</p>}{status.error||error?<p role="alert" className="stand-hint warn">{error||status.error}</p>:null}</>}
 </section>
}
