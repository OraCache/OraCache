import {useId,useState} from 'react';
import {Activity,ArrowRight,Database,Layers3,Network,SlidersHorizontal,Zap} from 'lucide-react';
import type {ReactNode} from 'react';
import type {Run,PhaseWindow} from './benchmark';
import {phaseLabel} from './benchmark-chart-utils';
import {useI18n} from './i18n';
import './benchmark-pulse.css';
import {StandManager,DatabaseFacts,type HTTPBenchmarkRequest} from './benchmark-stand';

export interface PulseOp{sent:number;success:number;errors:number;late:number;capacity:number;p50_ms?:number;p95_ms?:number;p99_ms?:number}
export interface PulseCounts{select:number;update:number;get:number;fill:number;invalidate:number}
export interface PulseWindow{read:PulseOp;write:PulseOp;ops:PulseCounts;missing:number}
export interface PulseResult extends PulseWindow{peak_in_flight:number;limit:number;verified_writes:number;pg_updates?:number}
type Phase='direct'|'cold'|'warm';type Filter=Phase|'all';type Quant='p50_ms'|'p95_ms'|'p99_ms';type Source='sql'|'gen'|'cache';
const phases:Phase[]=['direct','cold','warm'];const seconds=(w:PhaseWindow)=>(w.end_ms-w.start_ms)/1000;
const rate=(n:number|undefined,s:number)=>n!==undefined&&s>0?n/s:undefined;
function Dial({label,n,unit,limit,target,write=false}:{label:string;n?:number;unit:string;limit:number;target?:number;write?:boolean}){
 const {locale,t}=useI18n();const id=useId();const value=n===undefined?'—':n.toLocaleString(locale,{maximumFractionDigits:n>=100?0:1});const fill=n===undefined?0:Math.min(1,n/Math.max(1,limit));
 return <div className={'pulse-dial'+(write?' write':'')} aria-label={label+': '+value+' '+unit} data-value={n} data-op={write?'write':'read'}>
 <svg viewBox="0 0 124 98" aria-hidden="true"><defs><linearGradient id={id} x1="0" x2="1" y1="0" y2="1"><stop stopColor="var(--dial-ink)"/><stop offset="1" stopColor="var(--dial-edge)"/></linearGradient></defs>
 <path className="track" d="M22 82 A46 46 0 1 1 102 82"/><path className="arc" d="M22 82 A46 46 0 1 1 102 82" pathLength="100" stroke={'url(#'+id+')'} strokeDasharray={fill*100+' 101'} opacity={fill>0?1:0}/></svg>
 <div className="pulse-reading"><b>{value}</b><small>{unit}</small></div><strong>{label}</strong>{target!==undefined&&<span className="pulse-target">{t('target','цель')} {target.toLocaleString(locale)}</span>}</div>
}
function Node({kind,title,icon,children,action}:{kind:string;title:string;icon:ReactNode;children:ReactNode;action?:ReactNode}){return <article className={'pulse-node '+kind}><h3>{icon}{title}{action}</h3><div className="pulse-pair">{children}</div></article>}
function dataset(w:PhaseWindow,key:'read'|'write',q:Quant,source?:Source):number|undefined{
 const p=w.pulse;if(!source)return p?p[key][q]:key==='read'?w[q]:undefined;
 if(source==='gen')return p?rate(p[key].sent,seconds(w)):undefined;
 if(p?.missing)return undefined;
 if(source==='sql')return rate(p?(key==='read'?p.ops.select:p.ops.update):key==='read'?w.response_selects:undefined,seconds(w));
 return p?rate(key==='read'?p.ops.get:p.ops.fill+p.ops.invalidate,seconds(w)):undefined;
}
function Chart({run,filter,op,q,source,title,unit}:{run?:Run;filter:Filter;op:'read'|'write';q:Quant;source?:Source;title:string;unit:string}){
 const {locale,t}=useI18n();const all=(run?.series??[]).flatMap(s=>(source?['read','write'] as const:[op]).map(k=>({mode:s.mode,key:k,points:s.windows.map(w=>({x:w.end_ms/1000,y:dataset(w,k,q,source)}))})));
 const mx=Math.max(1,...all.flatMap(l=>l.points.map(p=>p.x)));const my=Math.max(1,...all.flatMap(l=>l.points.map(p=>p.y??0)));
 const lines=all.filter(l=>filter==='all'||filter===l.mode);const has=lines.some(l=>l.points.some(p=>p.y!==undefined));const fmt=(n:number)=>n.toLocaleString(locale,{maximumFractionDigits:n<10?2:0});
 return <section className="pulse-chart"><h4>{title}<small>{unit}</small></h4><div className="pulse-chart-inner"><div className="pulse-values"><span>{fmt(my)}</span><span>{fmt(my/2)}</span><span>0</span></div><svg viewBox="0 0 320 96" preserveAspectRatio="none" role="img" aria-label={title} className={has?'':'empty'}>
 <path className="grid" d="M1 1H319M1 48H319M1 95H319M80 1V95M160 1V95M240 1V95"/>
 {lines.map(l=>{let broken=true;const d=l.points.map(p=>{if(p.y===undefined){broken=true;return ''}const cmd=broken?'M':'L';broken=false;return cmd+(2+p.x/mx*316)+' '+(94-p.y/my*92)}).join(' ');return <g className={'phase-'+l.mode} data-series={l.mode} key={l.mode+l.key}><path d={d} strokeDasharray={source&&l.key==='write'?'5 3':undefined}/>{l.points.map((p,i)=>p.y===undefined?null:<circle key={i} cx={2+p.x/mx*316} cy={94-p.y/my*92} r={l.points.length<3?2.7:1.5}><title>{phaseLabel(l.mode,t)+' · '+l.key+' · '+fmt(p.x)+' s · '+fmt(p.y)+' '+unit}</title></circle>)}</g>})}</svg>{!has&&<span className="pulse-blank">{t('No samples','Нет замеров')}</span>}</div><div className="pulse-x"><span>0</span><span>{fmt(mx)} {t('s','с')}</span></div></section>
}
export function PulseDashboard({run,draft,settingsLink,standLocked=false,benchmarkRequest}:{run?:Run;draft?:Run;settingsLink?:()=>void;standLocked?:boolean;benchmarkRequest?:HTTPBenchmarkRequest}){
 const {t,locale}=useI18n();const [filter,setFilter]=useState<Filter>('all');const [q,setQ]=useState<Quant>('p95_ms');const [source,setSource]=useState<Source>('sql');const [standOpen,setStandOpen]=useState(false);
 const shown=filter==='all'?run?.series?.at(-1)?.mode:filter;const result=run?.results?.find(r=>r.mode===shown);const series=run?.series?.find(s=>s.mode===shown);const live=!!series?.partial&&run?.state==='running'&&run.phase===shown;
 // Prefer the last sealed interval over a 1 ms polling sliver.
 const last=series?.windows.at(live&&series.windows.length>1?-2:-1);
 const agg=live?last?.pulse:result?.pulse;const sec=live&&last?seconds(last):(result?.duration_ms??0)/1000;
 const settings=(run??draft)?.settings;const net=settings?.network;const readTarget=settings?.rate_mode==='unlimited'?undefined:settings?.rps;const writeTarget=settings?.rate_mode==='unlimited'?undefined:settings?.pulse?.write_rps??0;
 const m=agg?.ops;const complete=agg&&agg.missing===0;const getRate=rate(agg?.read.sent,sec),putRate=rate(agg?.write.sent,sec);
 const dbRead=rate(live?complete?m?.select:undefined:result?.pg_selects,sec);const dbWrite=rate(live?complete?m?.update:undefined:result?.pulse?.pg_updates,sec);
 const cacheRead=rate(complete?m?.get:shown==='direct'&&result?0:undefined,sec),cacheWrite=rate(complete&&m?m.fill+m.invalidate:shown==='direct'&&result?0:undefined,sec);
 const max=Math.max(1,readTarget??0,writeTarget??0,...[getRate,putRate,dbRead,dbWrite,cacheRead,cacheWrite].map(n=>n??0));
 const stat=result?.pulse??run?.live?.pulse;const observed=live?t('Last measured interval','Последний интервал'):shown&&result?t('Recorded phase average','Среднее за этап'):t('Awaiting measurements','Ожидает замера');
 return <section className="pulse-board" aria-label="Pulse Flow"><header className="pulse-bar"><span className="pulse-mark"><Network size={20}/>{t('Topology & load','Топология и нагрузка')}</span><span className="pulse-caption">{observed}{shown?' · '+phaseLabel(shown,t):''}</span>{settingsLink&&<button type="button" className="button" onClick={settingsLink}><SlidersHorizontal size={14}/>{t('Topology settings','Настройки топологии')}</button>}</header>
 <div className="pulse-map" data-live={live}><svg className="pulse-wires" viewBox="0 0 1000 300" preserveAspectRatio="none" aria-hidden="true"><path data-traffic={!!agg&&agg.read.sent+agg.write.sent>0} d="M264 150H405"/><path data-traffic={!!complete&&!!m&&m.select+m.update>0} d="M547 150C601 150 596 77 675 77"/><path data-traffic={!!complete&&!!m&&m.get+m.fill+m.invalidate>0} d="M547 150C601 150 596 222 675 222"/></svg>
 <Node kind="generator" title={t('Generator','Генератор')} icon={<Zap/>}><Dial label={t('Read','Чтение')} n={getRate} target={readTarget} unit="RPS" limit={max}/><Dial label={t('Write','Запись')} n={putRate} target={writeTarget} unit="RPS" limit={max} write/></Node>
 <div className="pulse-link client">+{net?.client_rtt_ms??'—'} {t('ms','мс')} RTT <ArrowRight/></div><div className="pulse-service"><Database/><b>{t('Profile service','Сервис профилей')}</b></div>
 <div className="pulse-link db">+{net?.db_rtt_ms??'—'} {t('ms','мс')} RTT <ArrowRight/></div><div className="pulse-link cache">+{net?.cache_rtt_ms??'—'} {t('ms','мс')} RTT <ArrowRight/></div>
 <Node kind="pg" title="PostgreSQL" icon={<Database/>}><Dial label="SELECT" n={dbRead} unit="QPS" limit={max}/><Dial label="UPDATE" n={dbWrite} unit="QPS" limit={max} write/></Node>
 <Node kind="cache-node" title="OraCache" icon={<Layers3/>} action={settingsLink&&<button className="stand-open" type="button" aria-label={t("Manage demo stand","Управление демостендом")} aria-expanded={standOpen} onClick={()=>setStandOpen(v=>!v)}><SlidersHorizontal/><span className="stand-open-label">{t("Stand","Стенд")}</span></button>}><Dial label="GET" n={cacheRead} unit="RPC/s" limit={max}/><Dial label="PUT + DELETE" n={cacheWrite} unit="RPC/s" limit={max} write/></Node></div>
 {standOpen&&<StandManager locked={standLocked} benchmarkRequest={benchmarkRequest}/>}{run?.database&&<DatabaseFacts data={run.database} recorded/>}
 <div className="pulse-foot"><span>{t('Configured RTT · not ping','Заданная RTT · не пинг')}</span>{stat&&<span>{t('Peak in flight','Пик в работе')}: {stat.peak_in_flight}/{stat.limit} · {t('Skipped','Пропущено')}: {stat.read.late+stat.read.capacity+stat.write.late+stat.write.capacity} · {t('Errors','Ошибки')}: {stat.read.errors+stat.write.errors}</span>}</div>
 <section className="pulse-results"><header><h3><Activity/>{t('Benchmark results','Результаты бенчмарка')}</h3><div className="pulse-filters" role="group" aria-label={t('Chart phase','Этап графиков')}>{(['all',...phases] as const).map(f=><button type="button" aria-pressed={filter===f} onClick={()=>setFilter(f)} className={'phase-'+f} key={f}>{f==='all'?t('All stages','Все этапы'):phaseLabel(f,t)}</button>)}</div></header>
 <div className="pulse-chart-tools"><label>{t('Latency','Задержка')} <select value={q} onChange={e=>setQ(e.target.value as Quant)}>{(['p50_ms','p95_ms','p99_ms'] as const).map(k=><option key={k} value={k}>{k.slice(0,3)}</option>)}</select></label><label>{t('Throughput','Нагрузка')} <select value={source} onChange={e=>setSource(e.target.value as Source)}><option value="sql">PostgreSQL · QPS</option><option value="gen">{t('Generator','Генератор')} · RPS</option><option value="cache">OraCache · RPC/s</option></select></label><small>{t('Solid: read · dashed: write','Сплошная: чтение · пунктир: запись')}</small></div>
 <div className="pulse-charts"><Chart run={run} filter={filter} op="read" q={q} title={t('Read latency','Задержка чтения')+' · '+q.slice(0,3)} unit={t('ms','мс')}/><Chart run={run} filter={filter} op="write" q={q} title={t('Write latency','Задержка записи')+' · '+q.slice(0,3)} unit={t('ms','мс')}/><Chart run={run} filter={filter} op="read" q={q} source={source} title={source==='sql'?t('Database load','Нагрузка на БД'):source==='gen'?t('Requests sent','Отправлено генератором'):t('Cache operations','Операции кэша')} unit={source==='sql'?'QPS':source==='gen'?'RPS':'RPC/s'}/></div>
 {stat&&<details className="pulse-notes"><summary>{t('Counter details','Как читать счётчики')}</summary><p>{t('Generator: sent HTTP attempts. SQL and cache operations: confirmed operations attributed to the HTTP response interval. SQL phase totals are checked against pg_stat_statements. Cache writes include fills and invalidations, not user PUTs.','Генератор: отправленные HTTP-запросы. Операции SQL и кэша отнесены к интервалу получения HTTP-ответа; итоги SQL сверены с pg_stat_statements. Запись кэша включает заполнения и инвалидации, а не только пользовательские PUT.')} PUT {stat.ops.fill.toLocaleString(locale)} · DELETE {stat.ops.invalidate.toLocaleString(locale)}.</p></details>}</section></section>
}
