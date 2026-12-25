import {Check, Circle, CircleAlert, LoaderCircle, Square} from 'lucide-react';
import type {Run, Scenario} from './benchmark';
import {axisLimit, modes, phaseLabel, type Phase} from './benchmark-chart-utils';
import {completeEvidence,completeReadPhase,readComparisonConstraint} from './benchmark-repeatability';
import {expectedOffers,isTimed,isMaximum} from './benchmark-duration';
import {useI18n, type Translate} from './i18n';
import './benchmark-cockpit.css';

type StageState='pending'|'active'|'done'|'issue'|'stopped';
interface Stage {id:string;label:string;state:StageState;detail?:string;}
interface Face {
  title:string;unit:string;target?:number;actual?:number;disabled?:boolean;note:string;
  facts:readonly {label:string;value?:number;unit?:string;digits?:number}[];
}
interface CockpitData {faces:[Face,Face];stages:Stage[];progress?:number;status:string;}
const valid=(value:number|undefined):number|undefined=>value!==undefined&&Number.isFinite(value)&&value>=0?value:undefined;
const terminal=(run:Run|undefined)=>run?.state==='done'||run?.state==='error'||run?.state==='cancelled';
const ratio=(value:number|undefined,total:number|undefined)=>value!==undefined&&total!==undefined&&total>0?Math.min(1,Math.max(0,value/total)):undefined;
const fraction=(value:number|undefined,total:number|undefined,t:Translate)=>value!==undefined&&total!==undefined?value.toLocaleString(t('en-US','ru-RU'))+' / '+total.toLocaleString(t('en-US','ru-RU')):undefined;
function stopped(run:Run|undefined,active:boolean):StageState {
  return active?(run?.state==='error'?'issue':run?.state==='cancelled'?'stopped':'active'):'pending';
}
function finishStage(run:Run|undefined,t:Translate,active=false):Stage {
  return {id:'finish',label:t('Finish / checks','Завершение / проверки'),state:run?.state==='done'?'done':run?.state==='error'?'issue':run?.state==='cancelled'?'stopped':active?'active':'pending'};
}
function readData(run:Run|undefined,draft:Run,t:Translate):Pick<CockpitData,'faces'|'stages'> {
  const settings=run?.settings??draft.settings;
  const live=run?.state==='running'&&run.live?.mode===run.phase&&run.live.completed>0?run.live:undefined;
  const final=terminal(run)?run?.results?.at(-1):run?.state==='running'&&!live?run.results?.find(row=>row.mode===run.phase):undefined;
  const sample=live??final;
  const phase=sample?.mode;
  const note=phase?(live?t('Current phase average: ','Среднее текущего этапа: '):t('Recorded phase: ','Записанный этап: '))+phaseLabel(phase,t):t('Awaiting measured phase','Ожидает замера этапа');
  const maximum=isMaximum(settings);
  const prepared=!!run&&(modes.includes(run.phase as Phase)||!!run.results?.length||run.state==='done');
  const stages:Stage[]=[{id:'prepare',label:t('Prepare database','Подготовка БД'),state:prepared?'done':stopped(run,!!run&&run.phase==='warming_db'),detail:prepared||maximum?undefined:fraction(run?.completed,run?.workload_plan?.unique_profiles,t)}];
  for(const mode of modes){
    const row=run?.results?.find(item=>item.mode===mode);
    const active=run?.phase===mode&&!row;
    const partial=run?.series?.find(series=>series.mode===mode&&series.partial)?.windows.reduce((sum,w)=>sum+w.completed,0);
    const sample=row?.pulse??(active&&live?.mode===mode?live.pulse:undefined);
    const scheduled=sample?.read.scheduled!==undefined&&sample.write.scheduled!==undefined?sample.read.scheduled+sample.write.scheduled:undefined;
    const count=(isTimed(settings)?scheduled:undefined)??row?.requests??(active&&live?.mode===mode?live.completed:undefined)??partial;
    const expected=expectedOffers(settings);
    stages.push({id:mode,label:phaseLabel(mode,t),state:row?(maximum?row.errors===0:expected!==undefined&&completeReadPhase(row,expected))?'done':'issue':stopped(run,active),detail:maximum?sample?.offered_ms!==undefined?`${(sample.offered_ms/1000).toLocaleString(t('en-US','ru-RU'),{maximumFractionDigits:1})} / ${settings.pulse?.duration_sec} ${t('s','с')}`:undefined:fraction(count,expected,t)});
  }
  stages.push(finishStage(run,t,run?.state==='running'&&modes.every(mode=>run.results?.some(row=>row.mode===mode))));
  const qps=final&&final.duration_ms>0?valid(final.pg_selects*1000/final.duration_ms):
    live&&live.elapsed_ms>0&&live.db_selects!==undefined?valid(live.db_selects*1000/live.elapsed_ms):undefined;
  return {stages,faces:[
    {title:'HTTP RPS',unit:'RPS',target:settings.rate_mode==='unlimited'||maximum?undefined:valid(settings.rps+(settings.pulse?.write_rps??0)),actual:valid(sample?.rps),note:maximum?t('Maximum load','Максимальная нагрузка')+' · '+note:settings.rate_mode==='unlimited'?t('Unlimited RPS','Без лимита RPS')+' · '+note:note,
      facts:[{label:maximum?'≈p95':'p95',value:sample?.success?valid(sample.p95_ms):undefined,unit:t('ms','мс'),digits:2},{label:t('Successful','Успешно'),value:sample?.success},{label:t('Errors','Ошибки'),value:sample?.errors}]},
    {title:live?t('App SELECT/s','SELECT приложения/с'):'PG SELECT/s',unit:t('SELECT/s','SELECT/с'),actual:qps,
      note:live?t('Response headers, not database counters','Заголовки HTTP, не счётчики БД'):final?t('Database counters at phase boundaries','Счётчики БД на границах этапа'):t('No database reading yet','Нет замера БД'),
      facts:[{label:live?t('Header SELECTs','SELECT из заголовков'):'PG SELECT',value:live?.db_selects??final?.pg_selects},{label:t('Cache hits','Попадания'),value:sample?.mode!=='direct'?sample?.hits:undefined},{label:t('Cache misses','Промахи'),value:sample?.mode!=='direct'?sample?.misses:undefined}]},
  ]};
}
function stressData(run:Run|undefined,draft:Run,t:Translate):Pick<CockpitData,'faces'|'stages'> {
  const settings=run?.settings.stress??draft.settings.stress;
  const sample=run?.stress;
  const measured=!!sample&&sample.elapsed_ms>0;
  const offerDone=!!settings&&!!sample&&sample.offered_ms>=settings.duration_sec*1000;
  const unlimited=!!(settings?.saturate_read||settings?.saturate_write);
  const total=settings?(settings.read_rps+settings.write_rps)*settings.duration_sec:undefined;
  const scheduled=sample?sample.read.scheduled+sample.write.scheduled:undefined;
  const inflight=sample?(sample.read.in_flight??0)+(sample.write.in_flight??0):undefined;
  const prepared=!!run&&(run.phase==='stress'||!!sample&&sample.prepare_ms>0||measured);
  const settled=offerDone&&measured&&inflight===0&&terminal(run);
  const stages:Stage[]=[
    {id:'prepare',label:t('Prepare / warm keys','Подготовка / прогрев'),state:prepared?'done':stopped(run,!!run&&run.phase==='preparing_stress')},
    {id:'offered',label:t('Offer load','Подача нагрузки'),state:offerDone?'done':stopped(run,prepared),detail:unlimited&&settings?`${((sample?.offered_ms??0)/1000).toLocaleString(t('en-US','ru-RU'),{maximumFractionDigits:1})} / ${settings.duration_sec} ${t('s','с')}`:fraction(scheduled,total,t)},
    {id:'drain',label:t('Finish in-flight RPCs','Завершение RPC'),state:settled?'done':offerDone?stopped(run,true):'pending',detail:offerDone&&inflight!==undefined?inflight.toLocaleString(t('en-US','ru-RU'))+' '+t('in flight','в полёте'):undefined},
    finishStage(run,t,run?.state==='running'&&offerDone&&inflight===0),
  ];
  const face=(op:'read'|'write'):Face=>{
    const target=op==='read'?settings?.read_rps:settings?.write_rps;
    const saturated=!!(op==='read'?settings?.saturate_read:settings?.saturate_write);
    const stats=sample?.[op],disabled=target===0&&!saturated;
    return {title:op==='read'?t('Read · GET','Чтение · GET'):t('Write · PUT','Запись · PUT'),unit:'RPS',target:saturated?undefined:valid(target),actual:measured&&!disabled?valid(stats?.success_rps):undefined,disabled,
      note:disabled?t('Stream disabled','Поток отключён'):saturated?t('Maximum · successful RPC/s','Максимум · успешных RPC/с'):t('Successful cache responses/s','Успешных ответов кэша/с'),
      facts:[{label:saturated?'≈ p95':'p95',value:stats?.success?valid(stats.p95_ms):undefined,unit:t('ms','мс'),digits:2},{label:t('Successful','Успешно'),value:measured?stats?.success:undefined},{label:t('Errors','Ошибки'),value:measured?stats?.errors:undefined},{label:t('Dropped','Пропущено'),value:measured?stats?.dropped:undefined}]};
  };
  return {faces:[face('read'),face('write')],stages};
}
function replicationData(run:Run|undefined,draft:Run,t:Translate):Pick<CockpitData,'faces'|'stages'> {
  const settings=run?.settings??draft.settings;
  const topology=run?run.topology:draft.topology;
  const slaveCount=topology?.regions.filter(r=>r.role==='slave').length;
  const expected=slaveCount===undefined?undefined:settings.requests*slaveCount;
  const ack=run?.write_ack;
  const rows=run?.replication_results??[];
  const observed=rows.length?rows.reduce((sum,row)=>sum+row.delivered,0):undefined;
  const attempts=rows.length?rows.reduce((sum,row)=>sum+row.attempted,0):undefined;
  const failures=rows.length?rows.reduce((sum,row)=>sum+row.mismatches+row.timeouts+(row.cancelled??0),0):undefined;
  const maxP95=rows.some(row=>row.delivered>0)?Math.max(...rows.filter(row=>row.delivered>0).map(row=>row.p95_ms)):undefined;
  const prepared=!!run&&(run.phase==='replication'||run.replication_plan?.connect_ms!==undefined||!!ack);
  const ackDone=!!ack&&ack.attempted>=settings.requests;
  const deliveriesDone=attempts!==undefined&&expected!==undefined&&expected>0&&attempts>=expected;
  const stages:Stage[]=[
    {id:'prepare',label:t('Connect gateways','Подключение Gateway'),state:prepared?'done':stopped(run,!!run&&['preparing_replication','connecting_gateways'].includes(run.phase))},
    {id:'ack',label:t('Master confirmations','Подтверждения master'),state:ackDone?ack!.success===settings.requests?'done':'issue':stopped(run,prepared),detail:fraction(ack?.attempted,settings.requests,t)},
    {id:'delivery',label:t('Verify local delivery','Проверка доставки'),state:deliveriesDone?observed===expected?'done':'issue':stopped(run,prepared),detail:fraction(observed,expected,t)},
    finishStage(run,t,run?.state==='running'&&ackDone&&deliveriesDone),
  ];
  return {stages,faces:[
    {title:t('Write confirmed','Запись подтверждена'),unit:t('writes','записей'),target:valid(settings.requests),actual:valid(ack?.success),note:t('Acknowledged by the primary region','Ответ главного региона'),facts:[{label:'p95',value:ack?.success?valid(ack.p95_ms):undefined,unit:t('ms','мс'),digits:2},{label:t('Attempted','Попыток'),value:ack?.attempted},{label:t('Errors','Ошибки'),value:ack?.errors}]},
    {title:t('Regional delivery','Доставка по регионам'),unit:t('deliveries','доставок'),target:valid(expected),actual:valid(observed),note:slaveCount===undefined?t('Verified by local reads','Проверено локальным чтением'):t('Plan: writes × regions','План: записи × регионы')+` · ${settings.requests} × ${slaveCount}`,facts:[{label:t('After confirmation · worst regional p95','После подтверждения · макс. p95 по регионам'),value:valid(maxP95),unit:t('ms','мс'),digits:2},{label:t('Attempted','Попыток'),value:attempts},{label:t('Failed / cancelled','Ошибка / отмена'),value:failures}]},
  ]};
}
/** Never project the previous scenario's measurements onto a freshly selected draft. */
export function cockpitData(scenario:Scenario,run:Run|undefined,draft:Run,starting:boolean,t:Translate):CockpitData {
  const observed=!starting&&run&&(run.settings.scenario??'read')===scenario&&run.state!=='idle'?run:undefined;
  const branch=scenario==='stress'?stressData(observed,draft,t):scenario==='replication'?replicationData(observed,draft,t):readData(observed,draft,t);
  if(starting&&branch.stages[0])branch.stages[0].state='active';
  const status=starting?t('Starting','Запуск'):observed?.state==='running'?observed.cancel_requested?t('Stopping','Остановка'):t('Live run','Текущий прогон'):
    observed?.state==='done'?(scenario==='read'&&readComparisonConstraint(observed)==='maximum'?t('Maximum measured · variable volume','Максимум измерен · разный объём'):scenario==='read'&&!completeEvidence(observed)?t('Result unverified','Результат не подтверждён'):scenario==='stress'?t('Stress test complete','Стресс-тест завершён'):t('Comparison complete','Сравнение завершено')):observed?.state==='cancelled'?t('Run stopped','Прогон остановлен'):observed?.state==='error'?t('Failed result','Ошибка прогона'):t('Draft · no measurements','Черновик · нет замеров');
  return {...branch,status,progress:ratio(observed?.completed,observed?.total)};
}

const polar=(r:number,degrees:number)=>{const a=degrees*Math.PI/180;return [120+r*Math.cos(a),116+r*Math.sin(a)] as const;};
const arcStart=145,arcSpan=250;
const startPoint=polar(96,arcStart),endPoint=polar(96,arcStart+arcSpan);
const arcPath='M '+startPoint.join(' ')+' A 96 96 0 1 1 '+endPoint.join(' ');
const stageIcon={done:Check,active:LoaderCircle,issue:CircleAlert,stopped:Square,pending:Circle};
function Gauge({face,accent}:{face:Face;accent:'teal'|'amber'}) {
  const {t,locale}=useI18n();
  const measured=face.actual!==undefined&&!face.disabled;
  const max=Math.max(1,face.target??0,face.actual??0);
  const scale=face.target!==undefined&&face.target>0&&max===face.target?max:axisLimit(max);
  const fill=measured?100*Math.min(1,face.actual!/scale):0;
  const hasScale=!face.disabled&&(face.target!==undefined||measured);
  const num=(value:number|undefined,digits=1)=>value===undefined?'—':value.toLocaleString(locale,{maximumFractionDigits:digits});
  const tickCount=30;
  return <article className="cockpit-face" data-accent={accent} data-measured={measured} data-disabled={!!face.disabled}>
    <div className="cockpit-dial">
      <svg viewBox="0 0 240 203" aria-hidden="true" focusable="false">
        <path className="cockpit-dial-track" d={arcPath}/>
        {measured&&fill>0&&<path className="cockpit-dial-fill" d={arcPath} pathLength="100" strokeDasharray={fill+' 100'}/>}
        {Array.from({length:tickCount+1},(_,i)=>{
          const a=arcStart+i*arcSpan/tickCount,major=i%5===0,outer=polar(82,a),inner=polar(major?72:77,a);
          return <line key={i} x1={outer[0]} y1={outer[1]} x2={inner[0]} y2={inner[1]} className="cockpit-dial-tick" data-major={major} data-filled={measured&&i/tickCount<=fill/100}/>;
        })}
        {face.target!==undefined&&face.target>0&&!face.disabled&&(()=>{const a=arcStart+arcSpan*Math.min(1,face.target/scale),p=polar(103,a),q=polar(90,a);return <line className="cockpit-dial-target" x1={p[0]} y1={p[1]} x2={q[0]} y2={q[1]}/>;})()}
      </svg>
      <div className="cockpit-face-center">
        <h3>{face.title}</h3>
        <span className="cockpit-dial-key">{face.target!==undefined&&!face.disabled?t('target / actual','цель / факт'):t('actual','факт')}</span>
        <div className="cockpit-dial-numbers">
          {face.target!==undefined&&!face.disabled&&<><span className="cockpit-dial-target-value">{num(face.target,0)}</span><span className="cockpit-dial-divider">/</span></>}
          <strong data-value={face.actual}>{face.disabled?'—':num(face.actual)}</strong>
        </div><span className="cockpit-dial-unit">{face.unit}</span>
      </div>
      <div className="cockpit-dial-scale" aria-label={t('Scale','Шкала')}><span>{hasScale?'0':'—'}</span><span>{hasScale?num(scale,1):'—'}</span></div>
    </div>
    <div className="cockpit-face-note">{face.note}</div>
    <div className="cockpit-dial-facts">{face.facts.map(fact=><span key={fact.label}><small>{fact.label}</small><b>{num(fact.value,fact.digits??0)}{fact.value!==undefined&&fact.unit?' '+fact.unit:''}</b></span>)}</div>
  </article>;
}

export function CockpitInstrument({scenario,run,draft,starting}:{scenario:Scenario;run?:Run;draft:Run;starting:boolean}) {
  const {t,locale}=useI18n();
  const data=cockpitData(scenario,run,draft,starting,t);
  const stateLabel=(state:StageState)=>({pending:t('Pending','Ожидает'),active:t('In progress','Выполняется'),done:t('Recorded','Готово'),issue:t('Issue','Ошибка'),stopped:t('Stopped','Прервано')})[state];
  return <section className="benchmark-cockpit" aria-label={t('Run instruments','Приборы прогона')}>
    <header className="cockpit-instrument-header"><h2>{t('Run telemetry','Телеметрия прогона')}</h2><span className="cockpit-observation-label">{data.status}</span></header>
    <div className="cockpit-instrument-grid">
      <div className="cockpit-gauges"><Gauge face={data.faces[0]} accent="teal"/><Gauge face={data.faces[1]} accent="amber"/></div>
      <section className="cockpit-stages" aria-label={t('Experiment stages','Этапы эксперимента')}>
        <header><h3>{t('Stages','Этапы')}</h3>{data.progress!==undefined&&<span>{(100*data.progress).toLocaleString(locale,{maximumFractionDigits:0})}%</span>}</header>
        <ol>{data.stages.map(stage=>{const Icon=stageIcon[stage.state];return <li key={stage.id} data-stage={stage.id} data-state={stage.state}>
          <div className="cockpit-stage-marker"><Icon aria-hidden="true" size={16}/></div>
          <div className="cockpit-stage-label"><strong>{stage.label}</strong>{stage.detail&&<small>{stage.detail}</small>}</div>
          <small className="cockpit-stage-status">{stateLabel(stage.state)}</small>
        </li>;})}</ol>
        {data.progress!==undefined&&<progress value={100*data.progress} max={100} aria-label={t('Recorded work progress','Прогресс зафиксированной работы')}/>}
      </section>
    </div>
  </section>;
}
