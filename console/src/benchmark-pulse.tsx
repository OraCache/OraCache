import {useId,useMemo,useState} from 'react';
import {Activity,ArrowRight,Database,Layers3,Network,Pause,Play,SlidersHorizontal,Zap} from 'lucide-react';
import type {ReactNode} from 'react';
import type {Run,Result,PhaseWindow,PhaseSeries,NetworkSettings} from './benchmark';
import {axisLimit,modes,phaseLabel} from './benchmark-chart-utils';
import {useI18n} from './i18n';
import {PhaseEvidence} from './benchmark-phase-evidence';
import {isMaximum,isTimed} from './benchmark-duration';
import {phaseOps,adaptiveRange,dependencyErrorRows,type PulseAccounting,type PulseAdaptive} from './benchmark-accounting';
import {warmPreparationLabel,warmPreparationCaveat} from './benchmark-warm-preparation';
import './benchmark-pulse.css';
import {StandManager,DatabaseFacts,type HTTPBenchmarkRequest} from './benchmark-stand';

export interface PulseOp{sent:number;success:number;errors:number;late:number;capacity:number;planned?:number;scheduled?:number;completed?:number;p50_ms?:number;p95_ms?:number;p99_ms?:number}
export interface PulseCounts{select:number;update:number;get:number;fill:number;invalidate:number}
export interface PulseWindow{read:PulseOp;write:PulseOp;ops:PulseCounts;missing:number}
export interface PulseResult extends PulseWindow{peak_in_flight:number;limit:number;verified_writes:number;pg_updates?:number;offered_ms?:number;duration_ms?:number;latency_method?:string;accounting?:PulseAccounting;adaptive?:PulseAdaptive}
type Phase='direct'|'cold'|'warm';type Filter=Phase|'all';type Quant='p50_ms'|'p95_ms'|'p99_ms';type Source='sql'|'gen'|'cache';
const seconds=(w:PhaseWindow)=>(w.end_ms-w.start_ms)/1000;
const rate=(n:number|undefined,s:number)=>n!==undefined&&s>0?n/s:undefined;
// Do not extrapolate the first 10–100ms polling slice into a per-second dial.
export function latestFullWindow(series?:PhaseSeries){
 if(!series||series.interval_ms<=0)return undefined;
 for(let i=series.windows.length-1;i>=0;i--){const w=series.windows[i]!;if(w.end_ms-w.start_ms>=series.interval_ms-1e-6)return w;}
 return undefined;
}
function Dial({label,n,unit,limit,target,maximum=false,write=false}:{label:string;n?:number;unit:string;limit:number;target?:number;maximum?:boolean;write?:boolean}){
 const {locale,t}=useI18n();const id=useId();const ceiling=limit.toLocaleString(locale,{notation:limit>=10000?'compact':'standard',maximumFractionDigits:1});const value=n===undefined?'—':n.toLocaleString(locale,{maximumFractionDigits:n>=100?0:1});const fill=n===undefined?0:Math.min(1,n/Math.max(1,limit));
 // The printed target is a pacing goal, not the end of the instrument.
 const angle=(150.4+239.2*(target??0)/Math.max(1,limit))*Math.PI/180;
 const goalTick=target!==undefined&&target>0&&target<=limit?<line className="goal-tick" x1={62+39*Math.cos(angle)} y1={59.3+39*Math.sin(angle)} x2={62+53*Math.cos(angle)} y2={59.3+53*Math.sin(angle)}/>:null;
 return <div className={'pulse-dial'+(write?' write':'')} role="img" aria-label={label+': '+value+' '+unit+', '+t('scale','шкала')+' 0–'+limit+(maximum?', '+t('maximum','максимум'):target===undefined?'':', '+t('target','цель')+' '+target)} title={t('Scale','Шкала')+': 0–'+limit.toLocaleString(locale)+' '+unit} data-limit={limit} data-value={n} data-op={write?'write':'read'}>
 <svg viewBox="0 0 124 98" aria-hidden="true"><defs><linearGradient id={id} x1="0" x2="1" y1="0" y2="1"><stop stopColor="var(--dial-ink)"/><stop offset="1" stopColor="var(--dial-edge)"/></linearGradient></defs>
 <path className="track" d="M22 82 A46 46 0 1 1 102 82"/><path className="arc" d="M22 82 A46 46 0 1 1 102 82" pathLength="100" stroke={'url(#'+id+')'} strokeDasharray={fill*100+' 101'} opacity={fill>0?1:0}/>{goalTick}<text x="20" y="95" textAnchor="middle">0</text><text x="105" y="95" textAnchor="middle">{ceiling}</text></svg>
 <div className="pulse-reading"><b>{value}</b><small>{unit}</small></div><strong>{label}</strong>{maximum?<span className="pulse-target">{t('Maximum','Максимум')}</span>:target!==undefined&&<span className="pulse-target">{t('target','цель')} {target.toLocaleString(locale)}</span>}</div>
}
function Node({kind,title,icon,children,action}:{kind:string;title:string;icon:ReactNode;children:ReactNode;action?:ReactNode}){return <article className={'pulse-node '+kind}><h3>{icon}{title}{action}</h3><div className="pulse-pair">{children}</div></article>}
function dataset(w:PhaseWindow,key:'read'|'write',q:Quant,source?:Source):number|undefined{
 const p=w.pulse;if(!source)return p?(p[key].success>0?p[key][q]:undefined):key==='read'&&w.success>0?w[q]:undefined;
 if(source==='gen')return p?rate(p[key].sent,seconds(w)):undefined;
 if(p?.missing)return undefined;
 if(source==='sql')return rate(p?(key==='read'?p.ops.select:p.ops.update):key==='read'?w.response_selects:undefined,seconds(w));
 return p?rate(key==='read'?p.ops.get:p.ops.fill+p.ops.invalidate,seconds(w)):undefined;
}
interface IntervalSample {start:number;end:number;value:number|undefined;short:boolean}
function intervalSample(w:PhaseWindow,expected:number,value:number|undefined):IntervalSample|undefined {
 if(!Number.isFinite(w.start_ms)||!Number.isFinite(w.end_ms)||w.start_ms<0||w.end_ms<=w.start_ms)return undefined;
 return {start:w.start_ms,end:w.end_ms,value:value!==undefined&&Number.isFinite(value)&&value>=0?value:undefined,short:expected>0&&w.end_ms-w.start_ms<expected-0.000001};
}
function Chart({run,filter,op,q,source,title,unit}:{run?:Run;filter:Filter;op:'read'|'write';q:Quant;source?:Source;title:string;unit:string}){
 const {locale,t}=useI18n();const [selected,setSelected]=useState<string>();const feedbackId=useId();
 const all=(run?.series??[]).flatMap(s=>(source?['read','write'] as const:[op]).map(k=>({mode:s.mode,key:k,points:s.windows.flatMap(w=>{const p=intervalSample(w,s.interval_ms,dataset(w,k,q,source));return p?[p]:[];})})));
 // Both axes come from all recorded phases, regardless of filter. Missing
 // windows contribute their elapsed extent but never a fabricated value.
 const mx=Math.max(1000,...all.flatMap(l=>l.points.map(p=>p.end)));const my=Math.max(1,...all.flatMap(l=>l.points.map(p=>p.value??0)));
 const lines=all.filter(l=>filter==='all'||filter===l.mode);
 // A long run can contain thousands of actual intervals. Reuse the locale's
 // formatters across render/poll cycles rather than create Intl instances for
 // every label; titles still retain the observed value and exact interval.
 const formats=useMemo(()=>({axisSmall:new Intl.NumberFormat(locale,{maximumFractionDigits:2}),axisLarge:new Intl.NumberFormat(locale,{maximumFractionDigits:0}),time:new Intl.NumberFormat(locale,{maximumFractionDigits:9}),value:new Intl.NumberFormat(locale,{maximumFractionDigits:6})}),[locale]);
 const fmt=(n:number)=>(n<10?formats.axisSmall:formats.axisLarge).format(n);
 const time=(ms:number)=>formats.time.format(ms/1000);
 const exact=(n:number)=>formats.value.format(n);
 const id=(mode:Phase,key:'read'|'write',p:IntervalSample)=>`${mode}-${key}-${p.start}`;
 const describe=(mode:Phase,key:'read'|'write',p:IntervalSample)=>phaseLabel(mode,t)+' · '+(key==='read'?t('Read','Чтение'):t('Write','Запись'))+' · '+time(p.start)+'–'+time(p.end)+' '+t('s','с')+' · '+title+' '+(run&&isMaximum(run.settings)&&!source?'≈':'')+exact(p.value!)+' '+unit+(p.short?' · '+t('short interval','короткий интервал'):'');
 const samples=lines.flatMap(l=>l.points.flatMap(p=>p.value===undefined?[]:[{...p,mode:l.mode,key:l.key,id:id(l.mode,l.key,p)}])).sort((a,b)=>a.start-b.start||a.end-b.end||modes.indexOf(a.mode)-modes.indexOf(b.mode)||(a.key===b.key?0:a.key==='read'?-1:1));
 const has=samples.length>0,selectedSample=samples.find(p=>p.id===selected);
 const x=(ms:number)=>2+ms/mx*316,y=(value:number)=>94-value/my*92;
 return <section className="pulse-chart"><h4>{title}<small>{unit}</small></h4><div className="pulse-chart-inner"><div className="pulse-values"><span>{fmt(my)}</span><span>{fmt(my/2)}</span><span>0</span></div><svg viewBox="0 0 320 96" preserveAspectRatio="none" role="img" tabIndex={has?0:undefined} aria-label={title} aria-description={has?t('Each horizontal segment measures one time interval. Tap it or use arrow keys to inspect intervals; Escape clears selection.','Каждый горизонтальный отрезок — замер за интервал. Нажмите на него или используйте стрелки; Escape снимает выбор.'):undefined} aria-describedby={selected?feedbackId:undefined} className={has?'':'empty'}
 onFocus={()=>{if(has&&!selected)setSelected(samples[0]?.id);}} onBlur={()=>setSelected(undefined)}
 onKeyDown={e=>{if(!has)return;if(e.key==='Escape'){setSelected(undefined);return;}const i=samples.findIndex(p=>p.id===selected);const next=e.key==='Home'?0:e.key==='End'?samples.length-1:e.key==='ArrowRight'||e.key==='ArrowDown'?Math.min(samples.length-1,i+1):e.key==='ArrowLeft'||e.key==='ArrowUp'?Math.max(0,i-1):undefined;if(next!==undefined){e.preventDefault();setSelected(samples[next]?.id);}}}
 onClick={e=>{if(!has)return;const rect=e.currentTarget.getBoundingClientRect();const at=(320*(e.clientX-rect.left)/rect.width-2)/316*mx,vertical=96*(e.clientY-rect.top)/rect.height;let nearest:typeof samples[number]|undefined,distance=Infinity;for(const p of samples){if(at<p.start||at>p.end||Math.abs(y(p.value!)-vertical)>=distance)continue;nearest=p;distance=Math.abs(y(p.value!)-vertical);}e.currentTarget.focus({preventScroll:true});setSelected(nearest?.id??'gap');}}>
 <path className="grid" d="M1 1H319M1 48H319M1 95H319M80 1V95M160 1V95M240 1V95"/>
 {lines.map(l=><g className={'phase-'+l.mode} data-series={l.mode} key={l.mode+l.key}>{l.points.map(p=>{if(p.value===undefined)return null;const sid=id(l.mode,l.key,p),end=x(p.end),height=y(p.value),r=l.points.length<3?2.7:1.6;
 // A disconnected horizontal segment is the interval aggregate. Never
 // interpolate p95, fill an absent interval, or extend a partial window.
 return <g key={sid} data-window-start-ms={p.start} data-window-end-ms={p.end} data-window-value={p.value} data-short-window={p.short}><title>{describe(l.mode,l.key,p)}</title><path d={'M'+x(p.start)+' '+height+' H'+end} strokeDasharray={source&&l.key==='write'?'5 3':undefined} style={selected===sid?{strokeWidth:3}:undefined}/>{l.mode==='cold'?<rect x={end-r} y={height-r} width={2*r} height={2*r}/>:l.mode==='warm'?<polygon points={end+','+(height-r*1.35)+' '+(end+r*1.25)+','+(height+r)+' '+(end-r*1.25)+','+(height+r)}/>:<circle cx={end} cy={height} r={r}/>}</g>})}</g>)}
 </svg>{!has&&<span className="pulse-blank">{t('No samples','Нет замеров')}</span>}</div><div className="pulse-x"><span>0</span><span>{fmt(mx/1000)} {t('s','с')}</span></div>
 <div id={feedbackId} role="status" aria-live="polite" className={selectedSample||selected==='gap'?'pulse-notes':'sr-only'}>{selectedSample?describe(selectedSample.mode,selectedSample.key,selectedSample):selected==='gap'?t('No measured interval here','Здесь нет измеренного интервала'):null}</div></section>
}
function AdaptiveTelemetry({data}:{data:PulseAdaptive}){
 const {t,locale}=useI18n();const fmt=(n:number)=>n.toLocaleString(locale);
 const lanes=(['read','write'] as const).flatMap(op=>{const range=adaptiveRange(data[op]);return range?[{op,...range}]:[]});
 if(!lanes.length)return null;
 return <span className="pulse-adaptive" title={t('Measured range of admission limits and observed peak simultaneous requests, not a rate limit.','Измеренный диапазон лимита одновременных запросов и фактический пик. Не лимит RPS.')}>{t('Auto concurrency','Авто-параллельность')}: {lanes.map(({op,min,max,peak})=>`${op==='read'?'GET':'PUT'} ${fmt(min)}–${fmt(max)} (${t('peak','пик')} ${fmt(peak)})`).join(' · ')}</span>;
}
function AccountingDetails({data}:{data:PulseAccounting}){
 const {t,locale}=useI18n();const fmt=(n:number|undefined)=>n===undefined?'—':n.toLocaleString(locale,{maximumFractionDigits:2});
 const errors=(op:'read'|'write')=>[data[`${op}_timeouts`],data[`${op}_transport_errors`],data[`${op}_http_errors`]];
 return <>{(['read','write'] as const).map(op=>errors(op).some(n=>n!==undefined)&&<p key={op}>{op==='read'?'GET':'PUT'} · {t('Timeouts','Тайм-ауты')}: {fmt(errors(op)[0])} · {t('Transport','Транспорт')}: {fmt(errors(op)[1])} · {t('HTTP errors','Ошибки HTTP')}: {fmt(errors(op)[2])}</p>)}{data.pool&&<p>{t('PostgreSQL connection pool','Пул подключений PostgreSQL')} · {fmt(data.pool.in_use)} / {fmt(data.pool.max_open_connections)} {t('in use / cap','занято / лимит')} · {t('Waits','Ожиданий')}: {fmt(data.pool.wait_count)} · {fmt(data.pool.wait_ms)} {t('ms','мс')}</p>}</>;
}
function DependencyDetails({results}:{results:readonly Result[]}){
 const {t,locale}=useI18n();const groups=results.flatMap(r=>{const rows=dependencyErrorRows(r.pulse?.accounting,t);return rows.length?[{mode:r.mode,rows}]:[]});
 if(!groups.length)return null;
 return <div className="pulse-dependency-errors"><b>{t('Failed server handlers','Ошибки обработки на сервисе')}</b>{groups.map(({mode,rows})=><div key={mode}><small>{phaseLabel(mode,t)}</small><ul>{rows.map(row=><li key={JSON.stringify([row.operation,row.stage,row.cause])}>{row.operation} · {row.stage} · {row.cause}: <b>{row.count.toLocaleString(locale)}</b></li>)}</ul></div>)}<small>{t('Server-handler failures and HTTP errors are separate observations.','Ошибки обработчика сервиса и HTTP — отдельные наблюдения.')}</small></div>;
}
export function PulseDashboard({run,draft,settingsLink,standLocked=false,benchmarkRequest,network,changeNetwork,networkLocked=false}:{run?:Run;draft?:Run;settingsLink?:()=>void;standLocked?:boolean;benchmarkRequest?:HTTPBenchmarkRequest;network?:NetworkSettings;changeNetwork?:(network:NetworkSettings)=>void;networkLocked?:boolean}){
 const {t,locale}=useI18n();const [filter,setFilter]=useState<Filter>('all');const [q,setQ]=useState<Quant>('p95_ms');const [source,setSource]=useState<Source>('sql');const [standOpen,setStandOpen]=useState<'cache'|'db'|null>(null);const [standVisited,setStandVisited]=useState(false);const [moving,setMoving]=useState(true);
 const shown=filter==='all'?(run?.series?.at(-1)?.mode??run?.results?.at(-1)?.mode):filter;const result=run?.results?.find(r=>r.mode===shown);const series=run?.series?.find(s=>s.mode===shown);const live=!!series?.partial&&run?.state==='running'&&run.phase===shown;
 // Keep rate dials grounded in a complete measured interval.
 const last=live?latestFullWindow(series):series?.windows.at(-1);
 const agg=live?last?.pulse:result?.pulse;const sec=live&&last?seconds(last):(result?.duration_ms??0)/1000;
 const settings=(run??draft)?.settings;const net=settings?.network;const maximum=!!settings&&isMaximum(settings);const readTarget=settings?.rate_mode==='unlimited'||maximum?undefined:settings?.rps;const writeTarget=settings?.rate_mode==='unlimited'||maximum?undefined:settings?.pulse?.write_rps??0;
 const editLink=(key:'client_rtt_ms'|'cache_rtt_ms'|'db_rtt_ms', label:string)=>{
 const value=networkLocked?net?.[key]:network?.[key]??net?.[key];
 return network&&changeNetwork?<label className="pulse-rtt" title={label}>{label}<input aria-label={label} aria-invalid={!networkLocked&&(value===undefined||!Number.isInteger(value)||value<0||value>200)} type="number" min={0} max={200} step={1} value={value===undefined||Number.isNaN(value)?'':value} disabled={networkLocked} onChange={e=>changeNetwork({...network,[key]:e.target.valueAsNumber})}/><span>{t('ms','мс')}</span></label>:<>+{value??'—'} {t('ms','мс')}</>;
 };
 const toggleStand=(key:'cache'|'db')=>{setStandVisited(true);setStandOpen(old=>old===key?null:key);};
 const configure=(key:'cache'|'db')=>settingsLink&&<button className="stand-open" type="button" aria-label={key==='cache'?t('Manage demo stand','Настройка OraCache'):t('Configure PostgreSQL','Настройка PostgreSQL')} aria-expanded={standOpen===key} onClick={()=>toggleStand(key)}><SlidersHorizontal/><span className="stand-open-label">{t('Configure','Настроить')}</span></button>;
 const m=live?(agg?.missing===0?agg.ops:undefined):phaseOps(result?.pulse);const complete=m!==undefined;const getRate=rate(agg?.read.sent,sec),putRate=rate(agg?.write.sent,sec);
 const dbRead=rate(live?complete?m?.select:undefined:result?.pg_selects,sec);const dbWrite=rate(live?complete?m?.update:undefined:result?.pulse?.pg_updates,sec);
 const cacheRead=rate(complete?m?.get:shown==='direct'&&result&&!result.pulse?.accounting?0:undefined,sec),cacheWrite=rate(complete&&m?m.fill+m.invalidate:shown==='direct'&&result&&!result.pulse?.accounting?0:undefined,sec);
 // Scales follow like operations only, and use the whole recorded run so
 // switching the phase filter never changes its scale. A write target of 20
 // should not look like ~0% merely because the read target is 10,000.
 const scale=(source:Source,op:'read'|'write',current:number|undefined)=>{
   const history=(run?.series??[]).flatMap(s=>s.windows.map(w=>dataset(w,op,'p95_ms',source)??0));
   return axisLimit(Math.max(1,op==='read'?readTarget??0:writeTarget??0,current??0,...history));
 };
 const readEnabled=maximum?!!settings?.pulse?.saturate_read:settings?.rate_mode==='unlimited'||(settings?.rps??1)>0;
 const writeEnabled=maximum?!!settings?.pulse?.saturate_write:settings?.rate_mode!=='unlimited'&&(settings?.pulse?.write_rps??0)>0;

 const stat=result?.pulse??(run?.live?.mode===shown?run?.live?.pulse:undefined);const preparing=run?.state==='running'&&run.phase==='warming_db';const finishing=run?.state==='running'&&run.results?.length===3;const observed=preparing?t('Preparing / warming outside timing','Подготовка / прогрев вне замера'):finishing?t('Final verification','Завершающая проверка'):live?(last?t('Last measured interval (full)','Последний полный интервал'):t('Awaiting a full interval','Ожидаем полный интервал')):shown&&result?t('Recorded phase average','Среднее за этап'):t('Awaiting measurements','Ожидает замера');
 return <section className="pulse-board" aria-label="Pulse Flow"><header className="pulse-bar"><span className="pulse-mark"><Network size={20}/>{t('Topology & load','Топология и нагрузка')}</span><span className="pulse-caption">{observed}{shown&&!preparing&&!finishing?' · '+phaseLabel(shown,t):''}{settings&&isTimed(settings)?` · ${settings.pulse!.duration_sec} ${t('s offered/stage','с подачи/этап')}`:''}</span>{settingsLink&&<button type="button" className="button" onClick={settingsLink}><SlidersHorizontal size={14}/>{t('Network details','Подробности сети')}</button>}</header>

 <div className="pulse-map" data-live={live&&moving}><svg className="pulse-wires" viewBox="0 0 1000 300" preserveAspectRatio="none" aria-hidden="true"><path data-traffic={!!agg&&agg.read.sent+agg.write.sent>0} d="M264 150H405"/><path data-traffic={!!complete&&!!m&&m.select+m.update>0} d="M547 150C601 150 596 77 675 77"/><path data-traffic={!!complete&&!!m&&m.get+m.fill+m.invalidate>0} d="M547 150C601 150 596 222 675 222"/></svg>
 <Node kind="generator" title={t('Generator · sent','Генератор · отправлено')} icon={<Zap/>}><Dial label={t('Read','Чтение')} n={getRate} target={readTarget} maximum={maximum&&readEnabled} unit="RPS" limit={scale('gen','read',getRate)}/><Dial label={t('Write','Запись')} n={putRate} target={writeTarget} maximum={maximum&&writeEnabled} unit="RPS" limit={scale('gen','write',putRate)} write/></Node>
 <div className="pulse-link client">{editLink('client_rtt_ms',t('Client delay','Задержка клиента'))} <ArrowRight/></div><div className="pulse-service"><Database/><b>{t('Profile service','Сервис профилей')}</b></div>
 <div className="pulse-link db">{editLink('db_rtt_ms',t('Database delay','Задержка БД'))} <ArrowRight/></div><div className="pulse-link cache">{editLink('cache_rtt_ms',t('Cache delay','Задержка кэша'))} <ArrowRight/></div>
 <Node kind="pg" title="PostgreSQL" icon={<Database/>} action={configure('db')}><Dial label={t("Read","Чтение")} n={dbRead} unit={t('QPS','SQL/с')} limit={scale('sql','read',dbRead)}/><Dial label={t("Write","Запись")} n={dbWrite} unit={t('QPS','SQL/с')} limit={scale('sql','write',dbWrite)} write/></Node>
 <Node kind="cache-node" title="OraCache" icon={<Layers3/>} action={configure('cache')}><Dial label={t("Read","Чтение")} n={cacheRead} unit={t('RPC/s','RPC/с')} limit={scale('cache','read',cacheRead)}/><Dial label={t("Write & invalidate","Запись / сброс")} n={cacheWrite} unit={t('RPC/s','RPC/с')} limit={scale('cache','write',cacheWrite)} write/></Node></div>
 {settingsLink&&standVisited&&<div hidden={!standOpen}><StandManager visible={standOpen!==null} locked={standLocked} benchmarkRequest={benchmarkRequest} focus={standOpen??undefined}/></div>}{run?.database&&<details className="pulse-notes"><summary>{t('Database configuration','Конфигурация БД')}</summary><DatabaseFacts data={run.database} recorded/></details>}
 <div className="pulse-foot"><span>{t('Emulated network delay (RTT)','Эмуляция задержки сети (RTT)')}</span>{live&&<button type="button" className="pulse-motion" aria-pressed={!moving} aria-label={moving?t('Pause path animation','Приостановить анимацию путей'):t('Resume path animation','Включить анимацию путей')} onClick={()=>setMoving(v=>!v)}>{moving?<Pause size={13}/>:<Play size={13}/>}</button>}{maximum&&settings?.pulse?.auto_concurrency!==false&&stat?.adaptive&&<AdaptiveTelemetry data={stat.adaptive}/>}{stat&&<span>{t('Skipped','Пропущено')}: {stat.read.late+stat.read.capacity+stat.write.late+stat.write.capacity} · {t('Errors','Ошибки')}: {stat.read.errors+stat.write.errors}</span>}</div>
 <section className="pulse-results"><header><h3><Activity/>{t('Measured results','Результаты замера')}</h3></header>
 {run?.warm_preparation&&run.warm_preparation.status!=='settled'&&<p className="phase-basis note" role="status">{warmPreparationLabel(run.warm_preparation.status,t)}.</p>}
 <PhaseEvidence run={run} showRead={readEnabled} showWrite={writeEnabled} filter={filter} setFilter={setFilter}/>

 <div className="pulse-chart-tools"><label>{t('Latency','Задержка')} <select value={q} onChange={e=>setQ(e.target.value as Quant)}>{(['p50_ms','p95_ms','p99_ms'] as const).map(k=><option key={k} value={k}>{k.slice(0,3)}</option>)}</select></label><label>{t('Throughput','Нагрузка')} <select value={source} onChange={e=>setSource(e.target.value as Source)}><option value="sql">PostgreSQL · {t('QPS','SQL/с')}</option><option value="gen">{t('Generator','Генератор')} · RPS</option><option value="cache">OraCache · {t('RPC/s','RPC/с')}</option></select></label><small>{writeEnabled&&readEnabled?t('Solid: read · dashed: write','Сплошная: чтение · пунктир: запись'):null}</small></div>
 <div className="pulse-charts" data-dual={readEnabled&&writeEnabled}>{readEnabled&&<Chart run={run} filter={filter} op="read" q={q} title={t('Read latency','Задержка чтения')+' · '+(maximum?'≈':'')+q.slice(0,3)} unit={t('ms','мс')}/>} {writeEnabled&&<Chart run={run} filter={filter} op="write" q={q} title={t('Write latency','Задержка записи')+' · '+(maximum?'≈':'')+q.slice(0,3)} unit={t('ms','мс')}/>}<Chart run={run} filter={filter} op="read" q={q} source={source} title={source==='sql'?t('Database load','Нагрузка на БД'):source==='gen'?t('Requests sent','Отправлено генератором'):t('Cache operations','Операции кэша')} unit={source==='sql'?t('QPS','SQL/с'):source==='gen'?'RPS':t('RPC/s','RPC/с')}/></div>
 {run?.warm_preparation&&<details className="pulse-notes"><summary>{t('Warm preparation','Подготовка прогретого этапа')}</summary><p>{warmPreparationLabel(run.warm_preparation.status,t)} · {run.warm_preparation.wait_ms.toLocaleString(locale,{maximumFractionDigits:0})} {t('ms','мс')} · {run.warm_preparation.samples.toLocaleString(locale)} {t('observations','наблюдений')} · {run.warm_preparation.expected_queues.toLocaleString(locale)} {t('queues expected','ожидаемых очередей')}{run.warm_preparation.last_pending===undefined?'':` · ${t('Last pending','Осталось')}: ${run.warm_preparation.last_pending.toLocaleString(locale)}`}. {warmPreparationCaveat(t)}</p></details>}
 {!stat&&(run?.results??[]).some(r=>(filter==='all'||r.mode===filter)&&dependencyErrorRows(r.pulse?.accounting,t).length>0)&&<details className="pulse-notes"><summary>{t('Counter details','Как читать счётчики')}</summary><DependencyDetails results={(run?.results??[]).filter(r=>filter==='all'||r.mode===filter)}/></details>}
 {stat&&<details className="pulse-notes"><summary>{t('Counter details','Как читать счётчики')}</summary><p>{t('Generator: HTTP attempts dispatched before waiting for a response. Interval SQL/RPC counts are confirmed by received responses; final SQL counts are completed statements observed by PostgreSQL. Cold starts with an empty namespace; warm uses its own namespace prefilled before timing. Cache writes include fills and invalidations, not user PUTs.','Генератор: попытки HTTP, зарегистрированные до ожидания ответа. SQL/RPC интервала — по полученным ответам; итог SQL — завершённые запросы PostgreSQL. Cold начинает с пустого пространства ключей; Warm прогревается отдельно до замера. Запись кэша включает заполнения и инвалидации, не только PUT.')} {stat.accounting? <>{t('Phase totals come from the drained server ledger; interval graphs retain response observations only.','Итоги этапа — из учёта сервиса; графики показывают только наблюдения по ответам.')} {t('Responses without counters','Ответов без счётчиков')}: {stat.missing.toLocaleString(locale)} · {t('Server failures','Ошибки сервиса')}: {(stat.accounting.failed_read+stat.accounting.failed_write).toLocaleString(locale)} · {t('Response write errors','Ошибки отправки ответа')}: {stat.accounting.response_write_errors.toLocaleString(locale)} · {stat.accounting.verified?t('Ledger verified','Учёт подтверждён'):t('Ledger not verified','Учёт не подтверждён')}.</>:<>PUT {stat.ops.fill.toLocaleString(locale)} · DELETE {stat.ops.invalidate.toLocaleString(locale)}.</>}</p>{stat.accounting&&<AccountingDetails data={stat.accounting}/>}<DependencyDetails results={(run?.results??[]).filter(r=>filter==='all'||r.mode===filter)}/></details>}</section></section>
}
