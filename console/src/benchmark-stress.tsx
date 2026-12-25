import { useId, useState } from 'react';
import { ArrowRight, Activity, Gauge, Play, Square, Server, MapPin, Layers3, ChevronDown, SlidersHorizontal } from 'lucide-react';
import { useI18n, type Translate } from './i18n';
import type { Run } from './benchmark';
import { CacheTopologyBlock, type BenchmarkTopology } from './benchmark-topology';
import { RawRunDownload } from './benchmark-export-controls';
import { TopologyObservationBadge } from './benchmark-topology-observation';
import { NetworkObservationBadge } from './benchmark-network-observations';
import type {ValidationIssue} from './benchmark-validation';
import { maxStressRequests, stressPlanned, stressPreset, stressBounds, stressEnabled, stressSaturated, anyStressSaturated, type StressSettings, type StressStats, type StressWindow, type StressPreset } from './benchmark-stress-types';
import './benchmark-stress.css';

type Operation='read'|'write';
const ops=['read','write'] as const;
const integer=(locale:string,n:number)=>n.toLocaleString(locale,{maximumFractionDigits:0});
const dec=(locale:string,n:number|undefined,precision=2)=>n===undefined||!Number.isFinite(n)?'—':n.toLocaleString(locale,{maximumFractionDigits:precision});
const opName=(op:Operation,t:Translate)=>op==='read'?t('GET · Read','GET · Чтение'):t('PUT · Write','PUT · Запись');
const noChange=()=>undefined;
const defaultMaxFallback={read:10_000,write:500};

/** A bounded native load is configured, not promised. Region choices are from live CP. */
export function StressControls({settings,onChange,topology,locked,valid,validation,hintId,active,stopping,start,stop}:{settings:StressSettings;onChange:(s:StressSettings)=>void;topology?:BenchmarkTopology;locked:boolean;valid:boolean;validation?:ValidationIssue;hintId?:string;active:boolean;stopping:boolean;start:()=>void;stop:()=>void}) {
  const {t,locale}=useI18n();
  const regions=topology?.regions??[];
  const master=regions.find(r=>r.role==='master')?.id;
  const total=stressPlanned(settings);
  const hasMax=anyStressSaturated(settings);
  const choose=(preset:StressPreset)=>onChange(stressPreset(preset,master));
  const update=(key:keyof typeof stressBounds,value:number)=>{
    const next={...settings,[key]:value};
    if(key==='read_rps'){
      if(value===0){next.read_regions=[];next.read_concurrency=0;}
      else if(value>0&&settings.read_rps===0){next.read_regions=master?[master]:[];next.read_concurrency=128;}
    }else if(key==='write_rps'){
      if(value===0)next.write_concurrency=0;
      else if(value>0&&settings.write_rps===0)next.write_concurrency=16;
    }
    onChange(next);
  };
  const toggleMax=(op:Operation)=>{
    const saturated=stressSaturated(settings,op),next={...settings};
    if(op==='read'){
      next.saturate_read=!saturated; next.read_rps=saturated?defaultMaxFallback.read:0;
      if(!next.read_regions.length)next.read_regions=master?[master]:[];
      next.read_concurrency=stressBounds.read_concurrency.max;
    }else{
      next.saturate_write=!saturated; next.write_rps=saturated?defaultMaxFallback.write:0;
      next.write_concurrency=stressBounds.write_concurrency.max;
    }
    onChange(next);
  };
  const invalid=(field:string)=>validation?.fields.includes(field)||undefined;
  const advancedInvalid=!!validation?.fields.some(key=>['read_concurrency','write_concurrency','read_regions','payload_bytes'].includes(key));
  const field=(key:keyof typeof stressBounds,name:string,disabled=false)=><label className={`stress-input ${key}`} key={key}>{name}<input name={`stress_${key}`} type="number" aria-invalid={invalid(key)} aria-describedby={invalid(key)?hintId:undefined} min={key.endsWith('_concurrency')&&!disabled&&stressEnabled(settings,key==='read_concurrency'?'read':'write')?1:stressBounds[key].min} max={stressBounds[key].max} step={1} required={!disabled} value={disabled&&(key==='read_rps'||key==='write_rps')?'':Number.isNaN(settings[key])?'':settings[key]} placeholder={disabled&&(key==='read_rps'||key==='write_rps')?t('Maximum','Максимум'):undefined} disabled={locked||disabled} onChange={e=>update(key,e.target.valueAsNumber)}/></label>;
  const selectedPreset=(id:StressPreset)=>{
    const preset=stressPreset(id,master);
    return !hasMax&&!!settings.auto_concurrency&&settings.read_rps===preset.read_rps&&settings.write_rps===preset.write_rps&&settings.duration_sec===preset.duration_sec&&settings.payload_bytes===preset.payload_bytes&&settings.read_regions.length===preset.read_regions.length&&settings.read_regions.every(region=>preset.read_regions.includes(region));
  };
  const presets: Array<{id:StressPreset;label:string}>=[{id:'mixed',label:'10 000 / 500'},{id:'read',label:t('Read only','Только чтение')},{id:'write',label:t('Write only','Только запись')},{id:'smoke',label:t('Short smoke test','Короткая проверка')}];
  return <form className="stress-launch-form" onSubmit={e=>{e.preventDefault();if(valid&&!locked&&!active)start();}}>
    <p className="stress-scope">{t('OraCache only · no PostgreSQL','Только OraCache · без PostgreSQL')}</p>
    <div className="stress-presets" role="group" aria-label={t('Stress presets','Пресеты стресс-теста')}>
      {presets.map(({id,label})=><button key={id} type="button" className="button" aria-pressed={selectedPreset(id)} disabled={locked} onClick={()=>choose(id)}>{id==='mixed'&&<Activity size={14} aria-hidden="true"/>}{label}</button>)}
    </div>
    <div className="stress-quick-fields">
      {ops.map(op=><div className="stress-rate-choice" key={op}>{field(op==='read'?'read_rps':'write_rps',op==='read'?t('Read (GET), req/s','Чтение (GET), запр./с'):t('Write (PUT), req/s','Запись (PUT), запр./с'),stressSaturated(settings,op))}<button type="button" className="button stress-max-toggle" aria-pressed={stressSaturated(settings,op)} aria-label={op==='read'?t('Maximum GET','Максимум GET'):t('Maximum PUT','Максимум PUT')} disabled={locked} onClick={()=>toggleMax(op)}>{t('Maximum','Максимум')}</button></div>)}
      {field('duration_sec',t('Duration, s','Длительность, с'))}
    </div>
    {active?<button type="button" className="bench-stop stress-action" onClick={stop} disabled={stopping}><Square size={15} aria-hidden="true"/>{stopping?t('Stopping…','Остановка…'):t('Stop run','Остановить прогон')}</button>:<button type="submit" className="primary stress-action" aria-describedby={validation?hintId:undefined} disabled={!valid||locked}><Play size={16} aria-hidden="true"/>{t('Start stress test','Запустить стресс-тест')}</button>}
    <details className="stress-advanced" data-invalid={advancedInvalid||undefined}>
      <summary aria-describedby={advancedInvalid?hintId:undefined}><SlidersHorizontal size={14} aria-hidden="true"/><span>{t('Advanced','Дополнительно')}</span>{advancedInvalid&&<small>{t('Needs attention','Проверьте')}</small>}<ChevronDown size={15} aria-hidden="true" className="stress-advanced-chevron"/></summary>
      <div className="stress-advanced-body">
        <div className="stress-advanced-fields">
          <label className="stress-input stress-concurrency-mode">{t('Concurrency','Параллельность')}<select aria-label={t('Stress concurrency','Параллельность RPC')} disabled={locked} value={settings.auto_concurrency?'auto':'manual'} onChange={e=>onChange({...settings,auto_concurrency:e.target.value==='auto',...(e.target.value==='auto'?{read_concurrency:stressEnabled(settings,'read')?stressBounds.read_concurrency.max:0,write_concurrency:stressEnabled(settings,'write')?stressBounds.write_concurrency.max:0}:{})})}><option value="auto">{t('Automatic · up to 256 GET and 64 PUT','Авто · до 256 GET и 64 PUT')}</option><option value="manual">{t('Manual limits','Ручные лимиты')}</option></select></label>
          {(!settings.auto_concurrency||invalid('read_concurrency'))&&field('read_concurrency',t('GET in flight','Чтений одновременно (GET)'),!stressEnabled(settings,'read')&&!invalid('read_concurrency'))}
          {(!settings.auto_concurrency||invalid('write_concurrency'))&&field('write_concurrency',t('PUT in flight','Записей одновременно (PUT)'),!stressEnabled(settings,'write')&&!invalid('write_concurrency'))}
          {field('payload_bytes',t('Value bytes','Байт в значении'))}
        </div>
        <fieldset className="stress-region-picker" aria-invalid={invalid('read_regions')} aria-describedby={invalid('read_regions')?hintId:undefined} disabled={locked||(!stressEnabled(settings,'read')&&!invalid('read_regions'))}><legend>{t('Read regions','Регионы чтения')}</legend>{regions.length?regions.map(region=><label key={region.id} className="stress-region-choice"><input type="checkbox" checked={settings.read_regions.includes(region.id)} onChange={e=>onChange({...settings,read_regions:e.target.checked?[...settings.read_regions,region.id]:settings.read_regions.filter(id=>id!==region.id)})}/><span><b>{region.id}</b><small>{region.role==='master'?t('Master','Мастер'):t('Replica','Реплика')} · {region.gateways.length} GW</small></span></label>):<small>{t('Waiting for topology','Ожидаем топологию')}</small>}</fieldset>
        <div className="stress-master"><MapPin size={16} aria-hidden="true"/><span>{t('Write region','Регион записи')}<b>{master??'—'}</b></span><small>{t('Master only','Только мастер')}</small></div>
        <div className="stress-planned"><small>{t('Planned RPC attempts','Запланировано RPC')}</small><strong>{hasMax?t('No fixed count','Без заданного числа'):Number.isFinite(total)&&total>=0?integer(locale,total):'—'}</strong>{!hasMax&&<span>{t('Limit','Лимит')} {integer(locale,maxStressRequests)}</span>}</div>
        <p className="stress-launch-note">{t('GET reads locally in selected regions (LocalOnly); PUT goes to master. 128 synthetic keys per stream.','GET читает локально в выбранных регионах (LocalOnly), PUT идёт в мастер. По 128 синтетических ключей на поток.')}</p>
        <p className="stress-launch-note">{t('In fixed mode, 0 disables the stream. Maximum has no target RPS.','В заданном режиме 0 отключает поток. Максимум — без цели RPS.')}</p>
      </div>
    </details>
  </form>;
}

export function StressPath({run,settings,topology,active}:{run?:Run;settings:StressSettings;topology?:BenchmarkTopology;active:boolean}) {
  const {t,locale}=useI18n();
  const [motion,setMotion]=useState(true);
  const data=run?.stress;
  const master=topology?.regions.find(r=>r.role==='master')?.id;
  const actual=run?.state==='running'&&data;
  const readRegions=active?run?.settings.stress?.read_regions??settings.read_regions:settings.read_regions;
  const activeSettings=active?run?.settings.stress??settings:settings;
  return <section className="stress-network" aria-label={t('Native stress request paths','Пути нативной нагрузки')}>
    <header><div><h3>{t('Request paths','Пути запросов')}</h3><small>{active?t('Actual Gateway topology; no added RTT','Фактическая топология Gateway; без добавленной RTT'):t('Next-run paths · no added RTT','Пути следующего прогона · без добавленной RTT')}</small></div><button type="button" className="button subtle" aria-pressed={!motion} onClick={()=>setMotion(v=>!v)}>{motion?t('Pause motion','Пауза анимации'):t('Resume motion','Возобновить анимацию')}</button></header>
    <div className="stress-path-grid"><div className="stress-generator"><Server size={25} aria-hidden="true"/><b>Go load generator</b><small>{t('Independent paced RPC','Независимые RPC-потоки')}</small></div><div className="stress-links">{ops.map(op=>{
      const target=op==='read'?activeSettings.read_rps:activeSettings.write_rps;
      const count=actual?data[op].started:undefined;
      const enabled=stressEnabled(activeSettings,op),saturated=stressSaturated(activeSettings,op);
      return <div key={op} className={`stress-link ${op}`} data-used={!!actual&&!!count&&enabled}><div><b>{op.toUpperCase()==='READ'?'GET':'PUT'}</b><span>{saturated?t('Maximum','Максимум'):`${Number.isFinite(target)?integer(locale,target):'—'} RPS`}</span></div><div className="stress-link-rail" aria-hidden="true"><i/><ArrowRight size={17}/>{!enabled?null:actual&&count&&motion?<span className="stress-flow-marker"/>:null}</div><small>{op==='read'?(!enabled?t('Disabled','Отключено'):readRegions.join(', ')||'—'):(!enabled?t('Disabled','Отключено'):master??'—')}{count!==undefined&&` · ${integer(locale,count)} RPC`}</small></div>;
    })}</div><div className="stress-cache"><CacheTopologyBlock topology={topology} delays={{}} change={noChange} disabled={active} frozen={active&&!!run?.topology} motion={false} nativeStress/></div></div>
    <div className="stress-network-foot"><Layers3 size={15} aria-hidden="true"/>{t('GET uses local-only reads, PUT goes to master. Replication delivery, PostgreSQL and profile HTTP are not measured here.','GET читает локально, PUT идёт в master. Доставка репликации, PostgreSQL и HTTP-профили здесь не измеряются.')}</div>
  </section>;
}

function GaugeLane({op,target,saturated=false,stats,dropCauses=true}:{op:Operation;target:number;saturated?:boolean;stats?:StressStats;dropCauses?:boolean}) {
  const {t,locale}=useI18n();
  const enabled=saturated||target>0;
  const observed=enabled?stats?.success_rps:undefined;
  const max=saturated?Math.max(1,Math.ceil((observed??0)/100)*100):Math.max(1,target,observed??0);
  const fraction=observed===undefined?0:Math.min(1,observed/max);
  const angle=fraction*180-90;
  const targetAngle=(target/max)*180-90;
  const completion=stats&&stats.success+stats.errors+stats.cancelled>0;
  return <article className={`stress-gauge ${op}`}>
    <div className="stress-gauge-heading"><h3>{opName(op,t)}</h3><small>{saturated?t('Maximum','Максимум'):enabled?t('Target','Цель')+' '+integer(locale,target)+' RPS':t('Disabled','Отключено')}</small></div>
    <div className="stress-gauge-face"><svg viewBox="0 0 180 104" aria-hidden="true"><path className="stress-gauge-track" d="M 17 89 A 73 73 0 0 1 163 89"/><path className="stress-gauge-arc" d="M 17 89 A 73 73 0 0 1 163 89" pathLength="100" strokeDasharray={`${fraction*100} 100`}/>{[0,1,2,3,4,5,6].map(i=><line key={i} className="stress-gauge-tick" x1="90" y1="19" x2="90" y2="27" transform={`rotate(${i*30-90} 90 89)`}/>)}{enabled&&!saturated&&<line className="stress-gauge-target" x1="90" y1="8" x2="90" y2="17" transform={`rotate(${targetAngle} 90 89)`}/>}<g className="stress-gauge-needle" style={{transform:`rotate(${angle}deg)`}}><path d="M 86 87 L 90 31 L 94 87 Z"/><circle cx="90" cy="89" r="5"/></g></svg><div className="stress-gauge-reading"><strong>{observed===undefined?'—':dec(locale,observed,1)}</strong><small>{t('successful RPS','успешных RPS')}</small></div></div>
    <div className="stress-gauge-scale"><span>0</span><span>{integer(locale,max)}</span></div>
    <div className="stress-gauge-footer"><span>{t('Completed RPS','Завершённых RPS')}<b>{dec(locale,stats?.completed_rps,1)}</b></span><span>{stats?.latency_method?.startsWith('histogram')?'≈ p95':'p95'} {t('ms','мс')}<b>{stats?.success?dec(locale,stats.p95_ms):'—'}</b></span><span>{t('Success','Успешно')}<b>{stats?integer(locale,stats.success):'—'}</b></span></div>
    {stats&&completion&&<div className="stress-gauge-bottom"><span>{t('Errors','Ошибки')} <b>{stats.errors}</b></span><span>{t('Dropped','Пропущено')} <b>{stats.dropped}</b></span>{dropCauses&&stats.capacity_dropped!==undefined&&<span>{t('No slot','Нет слота')} <b>{stats.capacity_dropped}</b></span>}{dropCauses&&stats.late_dropped!==undefined&&<span>{t('Scheduler','Генератор')} <b>{stats.late_dropped}</b></span>}</div>}
  </article>;
}

type Metric='rps'|'latency'|'drops';
function metricValue(w:StressWindow,op:Operation,metric:Metric):number|undefined {
  const s=w[op],seconds=(w.end_ms-w.start_ms)/1000;
  if(metric==='rps')return seconds>0?s.success/seconds:undefined;
  if(metric==='latency')return s.success>0?s.p95_ms:undefined;
  return s.dropped;
}
function StressTimeline({windows,settings}:{windows:readonly StressWindow[];settings:StressSettings}) {
  const {t,locale}=useI18n();const [metric,setMetric]=useState<Metric>('rps');const id=useId();
  const duration=Math.max(1,windows.at(-1)?.end_ms??0);
  return <section className="stress-timeline"><header><div><h3>{t('Measured intervals','Измеренные интервалы')}</h3><small>{t('Independent vertical scales · same time axis','Независимые шкалы · общее время')}</small></div><label htmlFor={id}>{t('Metric','Показатель')}<select id={id} value={metric} onChange={e=>setMetric(e.target.value as Metric)}><option value="rps">{t('Successful RPS','Успешный RPS')}</option><option value="latency">p95 {t('ms','мс')}</option><option value="drops">{t('Dropped offers','Пропущенные запросы')}</option></select></label></header>
    {!windows.length?<p className="stress-no-data">{t('No completed measurement windows yet.','Пока нет завершённых интервалов.')}</p>:<div className="stress-timeline-lanes">{ops.map(op=>{
      const target=op==='read'?settings.read_rps:settings.write_rps;
      const values=windows.map(w=>metricValue(w,op,metric));
      const max=Math.max(1,metric==='rps'?target:0,...values.map(v=>v??0));
      return <article className={`stress-chart ${op}`} key={op}><div className="stress-chart-label"><strong>{opName(op,t)}</strong><small>{metric==='rps'?(stressSaturated(settings,op)?t('Maximum, no fixed RPS','Максимум без заданного RPS'):`${t('Target','Цель')} ${integer(locale,target)} RPS`):metric==='latency'?`p95 ${t('ms','мс')}`:t('Dropped','Пропущено')}</small></div><div className="stress-chart-plot"><div className="stress-chart-axis"><span>{dec(locale,max,1)}</span><span>{dec(locale,max/2,1)}</span><span>0</span></div><svg viewBox="0 0 600 104" preserveAspectRatio="none" role="img" aria-label={`${opName(op,t)} · ${t('actual interval values','фактические значения интервалов')}`}><path d="M0 1H600 M0 52H600 M0 103H600" className="stress-chart-grid"/>{metric==='rps'&&target>0&&<path d={`M0 ${103-102*target/max}H600`} className="stress-chart-target"/>}{windows.map((w,i)=>{const v=values[i];if(v===undefined)return null;const x=600*w.start_ms/duration, width=Math.max(0,600*(w.end_ms-w.start_ms)/duration-1),height=102*v/max;return <rect key={w.start_ms} x={x} y={103-height} width={width} height={height} rx={Math.min(2,width/2)} className="stress-chart-bar"><title>{`${dec(locale,w.start_ms/1000,1)}–${dec(locale,w.end_ms/1000,1)} s: ${dec(locale,v,2)}`}</title></rect>;})}</svg></div><div className="stress-chart-time"><span>0 s</span><span>{dec(locale,duration/1000,1)} s</span></div></article>;
    })}</div>}
    {windows.length>0&&<details className="stress-window-details"><summary>{t('Exact interval values','Точные значения интервалов')}</summary><div className="stress-table-wrap" tabIndex={0} role="region" aria-label={t('Interval measurements','Измерения по интервалам')}><table><thead><tr><th scope="col">{t('Time, s','Время, с')}</th><th scope="col">RPC</th><th scope="col">{t('Started','Начато')}</th><th scope="col">{t('Success','Успешно')}</th><th scope="col">{t('Errors','Ошибки')}</th><th scope="col">{t('Cancelled','Отменено')}</th><th scope="col">{t('Dropped','Пропущено')}</th><th scope="col">{t('No slot','Нет слота')}</th><th scope="col">{t('Scheduler','Генератор')}</th><th scope="col">p95 {t('ms','мс')}</th></tr></thead><tbody>{windows.flatMap(w=>ops.map(op=><tr key={`${w.start_ms}-${op}`}><th scope="row">{dec(locale,w.start_ms/1000,2)}–{dec(locale,w.end_ms/1000,2)}</th><td>{op==='read'?'GET':'PUT'}</td><td>{w[op].started}</td><td>{w[op].success}</td><td>{w[op].errors}</td><td>{w[op].cancelled}</td><td>{w[op].dropped}</td><td>{w[op].capacity_dropped??'—'}</td><td>{w[op].late_dropped??'—'}</td><td>{w[op].success?dec(locale,w[op].p95_ms,3):'—'}</td></tr>))}</tbody></table></div></details>}
  </section>;
}

/** Used both in live telemetry and immutable archived details. */
export function StressResults({run,compact=false,detailsOnly=false}:{run:Run;compact?:boolean;detailsOnly?:boolean}) {
  const {t,locale}=useI18n();const data=run.stress;const settings=run.settings.stress;
  if(!settings)return null;
  const metrics:{label:string;value:(s:StressStats)=>string}[]=[
    {label:t('Target RPS','Целевой RPS'),value:s=>s.mode==='saturation'?t('Maximum','Максимум'):integer(locale,s.target_rps)},
    {label:t('Completed RPS','Завершённых RPS'),value:s=>dec(locale,s.completed_rps,2)},
    {label:t('Successful RPS','Успешный RPS'),value:s=>dec(locale,s.success_rps,2)},
    {label:t('Planned offers','Запланированные предложения'),value:s=>s.mode==='saturation'?'—':integer(locale,s.target_rps*settings.duration_sec)},
    {label:t('Scheduled','Наступило по плану'),value:s=>s.mode==='saturation'?'—':integer(locale,s.scheduled)},
    {label:t('Started RPC','Начато RPC'),value:s=>integer(locale,s.started)},
    {label:t('Success','Успешно'),value:s=>integer(locale,s.success)},
    {label:t('Errors','Ошибки'),value:s=>integer(locale,s.errors)},
    {label:t('Cancelled in flight','Отменено в полёте'),value:s=>integer(locale,s.cancelled)},
    {label:t('Dropped before start','Пропущено до старта'),value:s=>integer(locale,s.dropped)},
    {label:t('No free slot','Из-за занятых слотов'),value:s=>data?.protocol==='native-grpc-open-loop-v1'||s.capacity_dropped===undefined?'—':integer(locale,s.capacity_dropped)},
    {label:t('Generator scheduling delay','Из-за задержки генератора'),value:s=>data?.protocol==='native-grpc-open-loop-v1'||s.late_dropped===undefined?'—':integer(locale,s.late_dropped)},
    {label:t('Not scheduled','Не наступило по плану'),value:s=>s.mode==='saturation'?'—':integer(locale,s.not_scheduled)},
    {label:t('In flight','В полёте'),value:s=>integer(locale,s.in_flight??0)},
    {label:t('Misses','Промахи GET'),value:s=>integer(locale,s.misses)},
    {label:t('Latency method','Метод задержки'),value:s=>s.latency_method?.startsWith('histogram')?t('Estimated upper bound','Оценка сверху'):t('Exact samples','Точные отсчёты')},
    {label:'p50 '+t('ms','мс'),value:s=>s.success?dec(locale,s.p50_ms,3):'—'},
    {label:'p95 '+t('ms','мс'),value:s=>s.success?dec(locale,s.p95_ms,3):'—'},
    {label:'p99 '+t('ms','мс'),value:s=>s.success?dec(locale,s.p99_ms,3):'—'},
  ];
  return <section className={`stress-results${compact?' compact':''}`} aria-label={t('Native stress results','Результаты нативной нагрузки')}>
    {run.id&&<small className="stress-record-id">{t('Recorded run','Измеренный прогон')} #{run.id.slice(0,8)}</small>}
    {!detailsOnly&&<div className="stress-gauges"><GaugeLane op="read" target={settings.read_rps} saturated={stressSaturated(settings,'read')} stats={data&&data.elapsed_ms>0?data.read:undefined} dropCauses={data?.protocol!=='native-grpc-open-loop-v1'}/><GaugeLane op="write" target={settings.write_rps} saturated={stressSaturated(settings,'write')} stats={data&&data.elapsed_ms>0?data.write:undefined} dropCauses={data?.protocol!=='native-grpc-open-loop-v1'}/></div>}
    {data&&<div className="stress-observation"><span><b>{t('Offered for','Подача')}</b> {dec(locale,data.offered_ms/1000,2)} s</span><span><b>{t('Total measured','Всего замер')}</b> {dec(locale,data.elapsed_ms/1000,2)} s</span><span><b>{t('Preparation','Подготовка')}</b> {dec(locale,data.prepare_ms/1000,2)} s</span><span><b>{t('Protocol','Протокол')}</b> {data.protocol}</span>{run.topology&&<TopologyObservationBadge run={run}/>}<NetworkObservationBadge run={run}/></div>}
    <StressTimeline windows={data?.windows??[]} settings={settings}/>
    <details className="stress-exact"><summary>{t('Exact RPC results','Точные результаты RPC')}</summary>
      {data?<><div className="stress-table-wrap" role="region" aria-label={t('Exact stress RPC metrics','Точные метрики стресс-теста')} tabIndex={0}><table><thead><tr><th scope="col">{t('Metric','Метрика')}</th><th scope="col">GET</th><th scope="col">PUT</th></tr></thead><tbody>{metrics.map(m=><tr key={m.label}><th scope="row">{m.label}</th><td>{m.value(data.read)}</td><td>{m.value(data.write)}</td></tr>)}</tbody></table></div>
      {ops.map(op=>{const codes=Object.entries(data[op].error_codes??{});return codes.length>0?<p className="stress-codes" key={op}><b>{opName(op,t)}</b> {codes.map(([code,n])=><span key={code}>{code}: {n}</span>)}</p>:null;})}
      {!compact&&<RawRunDownload run={run}/>}</>:<p className="stress-no-data">{t('No measured RPC results yet.','Пока нет измеренных результатов RPC.')}</p>}
    </details>
    {anyStressSaturated(settings)&&<p className="stress-method-note">{t('Maximum: requests repeat when workers are free. Approximate latency percentiles are upper bounds from a bounded histogram.','Максимум: новый RPC при освобождении слота. Перцентили задержки оценены сверху по ограниченной гистограмме.')}</p>}
    <p className="stress-method-note">{t('Rates use measured wall time including drain; latency percentiles include successful RPCs only. Dropped offers never became RPCs, and are not latency samples.','RPS рассчитан по фактическому времени с завершением активных RPC; перцентили только по успешным RPC. Пропущенные запросы не были отправлены и не входят в задержку.')}</p>
  </section>;
}

export function StressMonitor({run,settings,topology,starting}:{run?:Run;settings:StressSettings;topology?:BenchmarkTopology;starting:boolean}) {
  const {t,locale}=useI18n();
  const active=starting||run?.state==='running';
  const recorded=run?.settings.stress??settings;
  const data=run?.stress;
  const duration=recorded.duration_sec*1000;
  const percent=run?.state==='done'?100:data&&duration>0?Math.max(0,Math.min(100,data.offered_ms/duration*100)):0;
  const status=starting?t('Starting','Запуск'):run?.state==='running'?run.phase==='stress'?t('Measuring','Измерение'):t('Preparing / measuring','Подготовка / измерение'):run?.state==='done'?t('Completed','Завершено'):run?.state==='cancelled'?t('Cancelled','Отменено'):run?.state==='error'?t('Failed','Ошибка'):t('Ready','Готов к запуску');
  return <section className="bench-instrument stress-instrument"><header className="instrument-header"><div><Gauge size={21} aria-hidden="true"/><h2>{t('Native RPC telemetry','Телеметрия нативных RPC')}</h2><span className="instrument-status"><i/>{status}</span></div><div className="stress-progress"><progress max={100} value={percent} aria-label={t('Offer duration progress','Прогресс длительности подачи')}/><b>{dec(locale,percent,0)}%</b></div></header>
    <StressPath run={run} settings={settings} topology={topology} active={active}/>
    <StressResults run={run??{state:'idle',phase:'idle',completed:0,total:0,settings:{scenario:'stress',requests:0,concurrency:1,rps:0,seed:42,view:'basic',stress:settings},results:[]}}/>
  </section>;
}
