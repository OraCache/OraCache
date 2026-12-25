import {expectedOffers,isTimed,isMaximum} from './benchmark-duration';
import {phaseOps,adaptiveRange,dependencyErrorRows} from './benchmark-accounting';
import {warmPreparationLabel,warmPreparationCaveat} from './benchmark-warm-preparation';
import {networkCheckRows,networkEvidence,networkEvidenceLabel} from './benchmark-network-evidence';
import { gatewaySnapshotRows, topologyObservationLabel, topologySnapshotRows } from './benchmark-topology-observation';
import { defaultLatencyThreshold, latencyBounds, thresholdPercent, validLatencyDistribution } from './benchmark-latency';
import { RecordedDownload } from './benchmark-export-controls';
import { recordBundle, terminalRecord, validRecordID, type RawRunRecord, type RecordKind } from './benchmark-record-export';
import { completeEvidence, experimentScenario, repeatedMetrics, repetitionCohort, safeRevision, sameRecordedConditions, sameRequestPlan } from './benchmark-repeatability';
import { comparableRuns, comparisonDelta, comparisonRows } from './benchmark-comparison';
import type { Run, Result } from './benchmark';
import { axisLimit, modes, phaseLabel } from './benchmark-chart-utils';
import { pgWorkIssueText, pgWorkValue } from './benchmark-pgwork';
import { resultWarnings } from './benchmark-results';
import { patternName, patternRule } from './benchmark-workload';
import { english, russian, statusText, useI18n, type Language, type Translate } from './i18n';

// Standalone report: all dynamic strings escape before entering HTML. No scripts,
// remote assets, resource URLs, or external dependencies are included.
const entities:Readonly<Record<string,string>>={'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'};
const escapeHTML=(value:unknown):string=>String(value??'—').replace(/[&<>"']/g,c=>entities[c]!);
const heading=(text:string,level=2)=>`<h${level}>${escapeHTML(text)}</h${level}>`;
const paragraph=(text:string)=>`<p>${escapeHTML(text)}</p>`;
const note=(text:string)=>`<p class="note">${escapeHTML(text)}</p>`;
const table=(heads:readonly string[],rows:readonly (readonly unknown[])[])=>`<div class="table-scroll" tabindex="0"><table><thead><tr>${heads.map(h=>`<th scope="col">${escapeHTML(h)}</th>`).join('')}</tr></thead><tbody>${rows.map(row=>`<tr>${row.map((cell,index)=>index===0?`<th scope="row">${escapeHTML(cell)}</th>`:`<td>${escapeHTML(cell)}</td>`).join('')}</tr>`).join('')}</tbody></table></div>`;
const facts=(rows:readonly (readonly [string,unknown])[])=>`<dl class="facts">${rows.map(([label,value])=>`<div><dt>${escapeHTML(label)}</dt><dd>${escapeHTML(value)}</dd></div>`).join('')}</dl>`;
const section=(title:string,body:string)=>`<section>${heading(title)}${body}</section>`;
const details=(title:string,body:string,open=false)=>`<details${open?' open':''}><summary>${escapeHTML(title)}</summary>${body}</details>`;
const stylesheet=`
:root{color-scheme:light;--text:#24201d;--muted:#65584e;--accent:#a94400;--line:#ded4ca;--paper:#fffdfa;--wash:#f6eee6;--green:#19643a;--red:#a12824;font:15px/1.48 -apple-system,BlinkMacSystemFont,"Segoe UI",sans-serif;}
*{box-sizing:border-box}body{margin:0;background:#f4efe9;color:var(--text);padding:24px}main{max-width:1120px;margin:auto;background:var(--paper);border:1px solid var(--line);border-radius:14px;box-shadow:0 12px 50px #4e29150c;overflow:hidden}header.cover{padding:30px 34px 26px;background:#231b16;color:#fff4ea;display:grid;gap:12px;border-bottom:5px solid #ec7728}.brand{font-weight:780;letter-spacing:-.7px;font-size:23px}.brand span{color:#ff994e}.eyebrow{font-size:11px;letter-spacing:.13em;text-transform:uppercase;font-weight:720;color:#e5b899}.cover h1{font-size:clamp(28px,4vw,47px);letter-spacing:-1.6px;line-height:1.04;margin:0}.cover p{font-size:14px;color:#e6d5ca;margin:0}.cover .state{display:inline-flex;justify-self:start;align-items:center;gap:7px;min-height:26px;padding:4px 10px;border:1px solid #e8c1a8;border-radius:20px;font-size:12px;font-weight:700}.cover .state:before{content:"●";font-size:9px;color:#ef9658}.content{padding:8px 34px 28px}section{padding:22px 0;border-bottom:1px solid var(--line)}section:last-child{border-bottom:0}h2{font-size:20px;letter-spacing:-.4px;margin:0 0 13px}h3{font-size:15px;margin:15px 0 8px}p{margin:7px 0}.note{font-size:12px;color:var(--muted);max-width:88ch}.warning{padding:10px 12px;border-left:3px solid var(--accent);background:#fff0d9;color:#624315;font-size:13px;margin:8px 0}.kpis{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));border:1px solid var(--line);border-radius:8px;overflow:hidden;margin:12px 0}.kpis div{padding:15px;display:grid;gap:4px}.kpis div+div{border-left:1px solid var(--line)}.kpis small{color:var(--muted);font-size:12px}.kpis b{font-size:clamp(19px,2.4vw,30px);letter-spacing:-.8px;font-variant-numeric:tabular-nums;overflow-wrap:anywhere;line-height:1.2}.kpis span{font-size:12px;color:var(--muted)}.facts{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:0;border:1px solid var(--line);border-radius:8px;overflow:hidden;margin:10px 0}.facts div{min-width:0;padding:9px 12px;border-bottom:1px solid var(--line);border-right:1px solid var(--line)}.facts dt{font-size:11px;color:var(--muted)}.facts dd{font-size:13px;font-weight:650;margin:3px 0 0;overflow-wrap:anywhere;font-variant-numeric:tabular-nums}.charts{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:13px;margin:13px 0}.chart{border:1px solid var(--line);border-radius:8px;min-width:0;padding:13px;break-inside:avoid}.chart h3{margin:0 0 12px;line-height:1.25}.bar-row{display:grid;grid-template-columns:minmax(80px,1fr) minmax(0,1.7fr) minmax(53px,.75fr);gap:8px;align-items:center;margin:10px 0;min-height:18px;font-size:12px}.bar-row .value{text-align:right;font-weight:700;font-variant-numeric:tabular-nums;overflow-wrap:anywhere}.rail{background:#e8e0d7;border-radius:2px;height:12px;position:relative;overflow:hidden}.bar{height:100%;display:block;background:#8b7b70;border-radius:2px}.bar.cold,.bar.p95{background:#c05712}.bar.warm{background:#28834b}.scale{display:grid;grid-template-columns:minmax(80px,1fr) minmax(0,1.7fr) minmax(53px,.75fr);gap:8px;font-size:10px;color:var(--muted);margin:7px 0}.scale>div{grid-column:2;display:flex;justify-content:space-between}.scale>span{grid-column:3;text-align:right}.table-scroll{overflow:auto;max-width:100%;margin:12px 0}table{width:100%;border-collapse:collapse;font-size:12px;line-height:1.35;table-layout:auto;font-variant-numeric:tabular-nums}thead th{background:var(--wash);text-align:left;color:#493b32;font-weight:700;border-bottom:2px solid #d6c6b8}th,td{padding:8px 10px;border-bottom:1px solid var(--line);vertical-align:top;overflow-wrap:anywhere}tbody th{text-align:left;font-weight:650}tbody tr:nth-child(even){background:#fbf7f2}td{word-break:normal}details{margin:12px 0;border:1px solid var(--line);padding:0 12px 10px;border-radius:7px}summary{cursor:pointer;padding:11px 0;font-weight:650;color:var(--accent)}pre{font:11px/1.4 "SFMono-Regular",Consolas,monospace;white-space:pre-wrap;overflow-wrap:anywhere;max-height:350px;overflow:auto;background:#f5eee7;padding:12px;border-radius:5px}footer{padding:15px 34px;background:var(--wash);font-size:11px;color:var(--muted)}.mono{font-family:monospace}.small{font-size:12px;color:var(--muted)}.topology-group{margin:10px 0}.topology-group h3{margin:10px 0 4px}summary:focus-visible,pre:focus-visible,.table-scroll:focus-visible{outline:2px solid var(--accent);outline-offset:3px}
@media(max-width:680px){body{padding:8px}header.cover,.content,footer{padding-left:15px;padding-right:15px}header.cover{padding-top:20px}.kpis,.facts{grid-template-columns:1fr}.kpis div+div{border-left:0;border-top:1px solid var(--line)}.facts div{border-right:0}.charts{grid-template-columns:1fr}.bar-row,.scale{grid-template-columns:minmax(70px,1fr) minmax(0,1.5fr) minmax(42px,.6fr);gap:5px}th,td{padding:7px;min-width:76px}table{font-size:11px}}
@page{size:A4;margin:13mm}@media print{body{padding:0;background:white;font-size:11px}main{border:0;box-shadow:none;border-radius:0;max-width:none}header.cover{background:white!important;color:#221c18;border:0;border-bottom:3px solid #b75a1e;padding:2mm 0 3mm;gap:6px}.cover .brand span,.cover .eyebrow,.cover p{color:#5d4b3b}.cover h1{font-size:25px;letter-spacing:-.5px}.cover .state{color:#57351f;border-color:#b9a08c}.content,footer{padding-left:0;padding-right:0}section{padding:8px 0}h2{font-size:16px;margin-bottom:8px;break-after:avoid}h3{break-after:avoid}.facts,.kpis,.chart{break-inside:avoid}.kpis b{font-size:20px}.kpis>div{padding:9px}.facts>div{padding:5px 8px}.charts{gap:7px;margin:9px 0}.chart{padding:9px}.chart h3{margin-bottom:7px}.bar-row{margin:6px 0}.table-scroll{overflow:visible;margin:7px 0}table{font-size:9px}thead{display:table-header-group}tr{break-inside:avoid}th,td{padding:4px 5px}details{margin:7px 0;padding:0 8px 5px}summary{padding:6px 0}details:not([open]){display:none}.raw-data{display:none}.note,.warning{font-size:10px}.bar,.rail,thead th{-webkit-print-color-adjust:exact;print-color-adjust:exact}.cover .state:before{color:#7a3a10}footer{background:white;border-top:1px solid var(--line)}}`;

type Formats={t:Translate;locale:string;number:(n:number|undefined,digits?:number)=>string;ms:string};
function formatFor(lang:Language):Formats {
  const t=lang==='ru'?russian:english,locale=lang==='ru'?'ru-RU':'en-US';
  return {t,locale,number:(n,digits=3)=>n===undefined||!Number.isFinite(n)?'—':n.toLocaleString(locale,{maximumFractionDigits:digits}),ms:t('ms','мс')};
}
function chart(title:string,values:readonly {label:string;value:number|undefined;color?:string}[],f:Formats,unit:string,sharedMax?:number):string {
  const max=sharedMax??axisLimit(Math.max(0,...values.map(v=>v.value===undefined||!Number.isFinite(v.value)?0:v.value)));
  return `<div class="chart">${heading(title,3)}${values.map(v=>{
    const width=v.value===undefined||!Number.isFinite(v.value)?0:Math.max(0,Math.min(100,v.value/max*100));
    const color=['direct','cold','warm','p95'].includes(v.color??'')?v.color:'';
    return `<div class="bar-row"><span>${escapeHTML(v.label)}</span><div class="rail" aria-hidden="true">${v.value===undefined?'':`<i class="bar ${color}" style="width:${width}%"></i>`}</div><span class="value">${escapeHTML(f.number(v.value,2))}</span></div>`;
  }).join('')}<div class="scale"><div><span>0</span><span>${escapeHTML(f.number(max,2))}</span></div><span>${escapeHTML(unit)}</span></div></div>`;
}
function kpis(values:readonly (readonly [string,string,string])[]):string {
  return `<div class="kpis">${values.map(([label,value,description])=>`<div><small>${escapeHTML(label)}</small><b>${escapeHTML(value)}</b><span>${escapeHTML(description)}</span></div>`).join('')}</div>`;
}
function pulseReport(run:Run,f:Formats):string {
  const {t,number:n}=f,p=run.settings.pulse;
  if(!p)return '';
  const row=(mode:Result['mode'])=>run.results?.find(r=>r.mode===mode);
  const maximum=isMaximum(run.settings);
  const target=(kind:'read'|'write')=>run.settings.rate_mode==='unlimited'||maximum?undefined:kind==='read'?run.settings.rps:p.write_rps;
  const perSecond=(r:Result,value:number|undefined)=>r.duration_ms>0&&value!==undefined?value*1000/r.duration_ms:undefined;
  const metricRows: [string,(r:Result)=>number|undefined][]=[];
  for(const kind of ['read','write'] as const){
    const op=kind==='read'?'GET':'PUT';
    metricRows.push(
      [op+' '+t('target RPS','цель RPS'),()=>target(kind)],
      [op+' '+t('planned','по плану'),r=>r.pulse?.[kind].planned],
      [op+' '+t('scheduled','подано по расписанию'),r=>r.pulse?.[kind].scheduled],
      [op+' '+t('sent','отправлено'),r=>r.pulse?.[kind].sent],
      [op+' '+t('completed','завершено'),r=>r.pulse?.[kind].completed],
      [op+' '+t('sent RPS','отправлено RPS'),r=>perSecond(r,r.pulse?.[kind].sent)],
      [op+' '+t('successful','успешно'),r=>r.pulse?.[kind].success],
      [op+' '+t('errors','ошибок'),r=>r.pulse?.[kind].errors],
      [op+' '+t('completed RPS','завершено RPS'),r=>r.pulse?perSecond(r,r.pulse[kind].success+r.pulse[kind].errors):undefined],
      [op+' '+t('skipped: late','пропущено: опоздание'),r=>r.pulse?.[kind].late],
      [op+' '+t('skipped: capacity','пропущено: лимит'),r=>r.pulse?.[kind].capacity],
      ...(['p50_ms','p95_ms','p99_ms'] as const).map(key=>[op+' '+(maximum?'≈':'')+key.slice(0,3)+' '+f.ms,(r:Result)=>r.pulse?.[kind][key]] as [string,(r:Result)=>number|undefined])
    );
  }
  if(run.results?.some(r=>r.pulse?.accounting||r.pulse?.adaptive))for(const kind of ['read','write'] as const){
    const op=kind==='read'?'GET':'PUT';
    metricRows.push([op+' '+t('timeouts','тайм-ауты'),r=>r.pulse?.accounting?.[`${kind}_timeouts`]], [op+' '+t('transport errors','ошибки транспорта'),r=>r.pulse?.accounting?.[`${kind}_transport_errors`]], [op+' '+t('HTTP errors','ошибки HTTP'),r=>r.pulse?.accounting?.[`${kind}_http_errors`]], [op+' '+t('adaptive limit min','мин. адаптивный лимит'),r=>adaptiveRange(r.pulse?.adaptive?.[kind])?.min], [op+' '+t('adaptive limit max','макс. адаптивный лимит'),r=>adaptiveRange(r.pulse?.adaptive?.[kind])?.max], [op+' '+t('adaptive observed peak','пик одновременных запросов'),r=>adaptiveRange(r.pulse?.adaptive?.[kind])?.peak]);
  }
  metricRows.push(
    [t('PostgreSQL UPDATE','UPDATE PostgreSQL'),r=>r.pulse?.pg_updates],
    ['PostgreSQL SELECT QPS',r=>perSecond(r,r.pg_selects)],
    ['PostgreSQL UPDATE QPS',r=>perSecond(r,r.pulse?.pg_updates)],
    [t('Cache GET RPC','GET RPC кэша'),r=>r.pulse?.accounting?phaseOps(r.pulse)?.get:r.pulse?.ops.get],
    [t('Cache fill RPC','RPC заполнения кэша'),r=>r.pulse?.accounting?phaseOps(r.pulse)?.fill:r.pulse?.ops.fill],
    [t('Cache invalidation RPC','RPC инвалидации кэша'),r=>r.pulse?.accounting?phaseOps(r.pulse)?.invalidate:r.pulse?.ops.invalidate],
    ['OraCache GET RPC/s',r=>perSecond(r,phaseOps(r.pulse)?.get)],
    ['OraCache PUT + DELETE RPC/s',r=>{const ops=phaseOps(r.pulse);return perSecond(r,ops?ops.fill+ops.invalidate:undefined)}],
    ...(run.results?.some(r=>r.pulse?.accounting)?[
    [t('Verified server accounting','Подтверждённый учёт сервиса'),r=>r.pulse?.accounting===undefined?undefined:r.pulse.accounting.verified?1:0],
    [t('Server failed GET','Ошибки GET сервиса'),r=>r.pulse?.accounting?.failed_read],
    [t('Server failed PUT','Ошибки PUT сервиса'),r=>r.pulse?.accounting?.failed_write],
    [t('Response delivery errors','Ошибки отправки ответа'),r=>r.pulse?.accounting?.response_write_errors]
    ] as [string,(r:Result)=>number|undefined][]:[]),
    [t('Responses without operation counters','Ответы без счётчиков операций'),r=>r.pulse?.missing],
    [t('Peak in flight','Пик одновременных запросов'),r=>r.pulse?.peak_in_flight],
    [t('Concurrency limit','Лимит параллельности'),r=>r.pulse?.limit],
    [t('Verified distinct updated profiles','Проверено уникальных изменённых профилей'),r=>r.pulse?.verified_writes]
  );
  const intervals=(run.series??[]).filter(s=>s.windows.some(w=>w.pulse)).map(s=>details(phaseLabel(s.mode,t)+(s.partial?' · '+t('partial','неполный'):''),table([
    t('Interval (ms)','Интервал (мс)'),t('Operation','Операция'),t('Sent','Отправлено'),t('Success','Успешно'),t('Errors','Ошибки'),t('Late','Опоздание'),t('Capacity','Лимит'),'p50','p95','p99','SQL SELECT','SQL UPDATE','Cache GET','Cache fill','Cache invalidate',t('Unknown counters','Неизвестные счётчики')
  ],s.windows.flatMap(w=>(['read','write'] as const).map(key=>{
    const pw=w.pulse,op=pw?.[key],observed=key==='read'?pw:undefined;
    return [n(w.start_ms,6)+'–'+n(w.end_ms,6),key==='read'?'GET':'PUT',op?.sent,op?.success,op?.errors,op?.late,op?.capacity,n(op?.p50_ms,6),n(op?.p95_ms,6),n(op?.p99_ms,6),observed?.ops.select,observed?.ops.update,observed?.ops.get,observed?.ops.fill,observed?.ops.invalidate,observed?.missing];
  }))))).join('');
  const dependencies=(run.results??[]).flatMap(r=>dependencyErrorRows(r.pulse?.accounting,t).map(row=>[phaseLabel(r.mode,t),row.operation,row.stage,row.cause,row.count]));
  const dependencyDetails=dependencies.length?details(t('Failed server handlers','Ошибки обработки на сервисе'),table([t('Phase','Этап'),t('Operation','Операция'),t('Stage','Источник'),t('Cause','Причина'),t('Count','Количество')],dependencies)+note(t('Server-handler failures and HTTP errors are separate observations.','Ошибки обработчика сервиса и HTTP — отдельные наблюдения.'))):'';
  return section(t('Pulse Flow · HTTP GET / PUT','Pulse Flow · HTTP GET / PUT'),
    note(t('Configured targets differ from sent and completed rates. Requests skipped before dispatch are not successful HTTP responses. The SQL/RPC counts are confirmed operations; without verified server accounting, missing response counters make cache totals incomplete and aggregate RPC/s unavailable. SQL/RPC interval totals are shared by GET and PUT and shown once per interval. Cache writes comprise fill and invalidation, not user PUTs alone.','Заданные цели, отправленные и завершённые RPS различаются. Пропущенные перед отправкой запросы не являются успешными ответами HTTP. SQL/RPC учитывают подтверждённые операции; без подтверждённого учёта сервиса пропуски ответов делают итоги кэша неполными, общий RPC/с недоступен. SQL/RPC за интервал общие для GET и PUT и показаны один раз. Запись кэша включает заполнение и инвалидацию, а не только пользовательские PUT.'))+
    (run.results?.some(r=>r.pulse?.accounting)?note(t('Verified server accounting provides phase totals; interval counts still reflect received HTTP responses only. PostgreSQL may have executed cancelled SELECTs even when the response was lost.','Подтверждённый учёт сервиса задаёт итоги этапа; интервальные счётчики отражают только полученные HTTP-ответы. PostgreSQL мог выполнить отменённый SELECT, даже если ответ потерян.')):'')+
    table([t('Metric','Метрика'),...modes.map(m=>phaseLabel(m,t))],metricRows.map(([label,get])=>[label,...modes.map(m=>{const r=row(m);return r?n(get(r),6):'—'})]))+
    dependencyDetails+
    (intervals?details(t('Recorded Pulse intervals','Записанные интервалы Pulse'),intervals):''));
}

function readBody(run:Run,f:Formats):string {
  const {t,ms,number:n}=f;
  const results=run.results??[];
  const byMode=(mode:Result['mode'])=>results.find(r=>r.mode===mode);
  const direct=byMode('direct'),warm=byMode('warm');
  const valid=completeEvidence(run);
  const p95=(r:Result|undefined)=>r?.success?r.p95_ms:undefined;
  const arrow=(a:number|undefined,b:number|undefined,digits=2,unit='')=>`${n(a,digits)} → ${n(b,digits)}${unit?' '+unit:''}`;
  const delta=valid&&direct&&warm&&direct.p95_ms>0?(warm.p95_ms/direct.p95_ms-1)*100:undefined;
  const maximum=isMaximum(run.settings);
  const writeEnabled=maximum?!!run.settings.pulse?.saturate_write:run.settings.rate_mode!=='unlimited'&&(run.settings.pulse?.write_rps??0)>0;
  const readEnabled=maximum?!!run.settings.pulse?.saturate_read:run.settings.rate_mode==='unlimited'||run.settings.rps>0||!run.settings.pulse;
  const mixed=readEnabled&&writeEnabled;
  const p95Heading=(mixed?t('Overall HTTP p95 · GET and PUT','Общий HTTP p95 · GET и PUT'):'HTTP p95')+(maximum?' ≈':'');
  const sampleLabel=mixed?t('successful GET and PUT','успешные GET и PUT'):writeEnabled?t('successful PUT','успешные PUT'):t('successful GET','успешные GET');
  const change=delta===undefined?t('No valid relative comparison','Нет валидного относительного сравнения'):`${delta>0?'+':''}${n(delta,1)}% ${t('warm cache vs direct','прогретый кэш относительно прямой БД')}, ${sampleLabel}`;
  const values=(get:(r:Result)=>number|undefined)=>modes.map(mode=>{const r=byMode(mode);return {label:phaseLabel(mode,t),value:r?get(r):undefined,color:mode};});
  const pg=(r:Result,key:keyof NonNullable<Result['pg_work']>)=>r.pg_work?n(r.pg_work[key],key==='execution_ms'?6:0):'—';
  const metricRows:readonly (readonly [string,(r:Result)=>string])[]=[
    [maximum?t('Successful / sent','Успешные / отправленные'):run.settings.pulse?t('Successful / planned','Успешные / по плану'):t('Successful / requested','Успешные / запрошено'),r=>`${r.success} / ${run.settings.pulse?(expectedOffers(run.settings)??r.requests):r.requests}`],
    ['HTTP p50 ('+ms+')',r=>n(r.success?r.p50_ms:undefined,6)],['HTTP p95 ('+ms+')',r=>n(p95(r),6)],['HTTP p99 ('+ms+')',r=>n(r.success?r.p99_ms:undefined,6)],
    [t('Actual offered interval (ms)','Фактическое время подачи (мс)'),r=>n(r.pulse?.offered_ms,6)],[t('Phase duration (ms)','Длительность этапа (мс)'),r=>n(r.duration_ms,6)],[t('Actual HTTP requests/s','Фактические HTTP запросы/с'),r=>n(r.rps,6)],
    ['PostgreSQL SELECT',r=>n(r.pg_selects,0)],[results.some(r=>r.pulse?.accounting)?t('Application SELECT attempts','Попытки SELECT приложения'):t('Application SELECT','SELECT приложения'),r=>n(r.db_selects,0)],[t('PostgreSQL SELECT/s','SELECT PostgreSQL/с'),r=>n(r.duration_ms>0?r.pg_selects*1000/r.duration_ms:undefined,6)],
    [t('PG total SELECT execution (ms)','PG выполнение SELECT (мс всего)'),r=>pg(r,'execution_ms')],[t('PG shared buffer hits','PG попадания в shared buffers'),r=>pg(r,'shared_blks_hit')],[t('PG shared buffer reads','PG чтения shared buffers'),r=>pg(r,'shared_blks_read')],
    [t('PG returned rows','PG возвращённые строки'),r=>pg(r,'rows')],[t('PG temp blocks read','PG временные блоки прочитаны'),r=>pg(r,'temp_blks_read')],[t('PG temp blocks written','PG временные блоки записаны'),r=>pg(r,'temp_blks_written')],
    [t('PG counter status','Статус счётчиков PG'),r=>r.pg_work_issue?pgWorkIssueText(r.pg_work_issue,t):r.pg_work?t('Observed','Измерено'):'—'],
    [t('Cache hits / misses','HIT / MISS кэша'),r=>r.mode==='direct'?'—':`${r.hits} / ${r.misses}`],[t('Cache hit rate','Доля HIT'),r=>r.mode==='direct'?'—':n(r.hit_rate*100,3)+'%'],[t('Errors / mismatches','Ошибки / расхождения'),r=>n(r.errors,0)],
  ];
  const warnings=[...resultWarnings(results,t,valid),...(maximum?[t('Maximum mode measures variable request counts. Percentiles are histogram upper bounds; no matched-workload percentage is claimed.','Максимальный режим измеряет разное число запросов. Перцентили — верхние границы гистограммы; процент сравнения одинаковой нагрузки не выводится.')]:!valid?[t('Incomplete or inconsistent phase measurements: no reliable relative conclusion.','Неполные или несогласованные измерения: относительный вывод не делается.')]:[])];
  const chartBody=chart(p95Heading+' · '+ms,values(r=>p95(r)),f,ms)+chart('HTTP RPS',values(r=>r.rps),f,'RPS')+chart('PostgreSQL SELECT',values(r=>r.pg_selects),f,'SELECT')+(results.some(r=>r.pg_work)?chart(t('PG SELECT time / 100','Время SELECT PG / 100'),values(r=>pgWorkValue(r,'execution')),f,ms):'');
  const distributions=modes.map(mode=>validLatencyDistribution(byMode(mode)));
  const distributionChart=distributions.some(Boolean)?chart(t('HTTP responses ≤ 16 ms','HTTP-ответы ≤ 16 мс'),modes.map((mode,i)=>({label:phaseLabel(mode,t),color:mode,value:thresholdPercent(distributions[i],defaultLatencyThreshold)})),f,'%',100):'';
  const distributionDetails=distributions.some(Boolean)?details(t('Exact latency distribution','Точное распределение задержек'),note(t('Inclusive cumulative counts; successful responses only. 16 ms is an inspection threshold, not an SLA. Missing values are not zero.','Накопленные количества, включая границу; только успешные ответы. 16 мс — порог для сравнения, не SLA. Нет данных не означает ноль.'))+table([t('Latency threshold (ms)','Порог задержки (мс)'),...modes.map(m=>phaseLabel(m,t))],[...latencyBounds.map((bound,i)=>[`≤ ${n(bound,3)}`,...distributions.map(d=>d?.buckets[i]?.cumulative??'—')]),['>8192',...distributions.map(d=>d?.overflow??'—')],[t('Successful samples','Успешные наблюдения'),...distributions.map(d=>d?.sample_count??'—')],[t('Minimum (ms)','Минимум (мс)'),...distributions.map(d=>n(d?.min_ms,6))],[t('Maximum (ms)','Максимум (мс)'),...distributions.map(d=>n(d?.max_ms,6))]])):'';
  const intervals=(run.series??[]).map(series=>details(`${phaseLabel(series.mode,t)} · ${series.windows.length} ${t('intervals','интервалов')}${series.partial?' · '+t('partial','неполный'):''}`,table([t('Interval (ms)','Интервал (мс)'),t('Completed','Завершено'),t('Success','Успех'),t('Errors','Ошибки'),'RPS','p50','p95','p99','HIT','MISS',t('Response SELECT','SELECT ответов')],series.windows.map(w=>[`${n(w.start_ms,6)}–${n(w.end_ms,6)}`,w.completed,w.success,w.errors,n(w.rps,6),n(w.p50_ms,6),n(w.p95_ms,6),n(w.p99_ms,6),w.hits,w.misses,w.response_selects])))).join('');
  const prep=run.warm_preparation;const preparation=prep?details(t('Recorded warm preparation','Зафиксированная подготовка прогретого этапа'),facts([[t('Status','Статус'),warmPreparationLabel(prep.status,t)],[t('Wait before timing (ms)','Ожидание до замера (мс)'),n(prep.wait_ms,3)],[t('Observations','Наблюдений'),prep.samples],[t('Expected queues','Ожидаемых очередей'),prep.expected_queues],[t('First pending','В начале в очереди'),prep.first_pending],[t('Last pending','В конце в очереди'),prep.last_pending]])+note(warmPreparationCaveat(t))):'';
  return section(t('Measured comparison','Сравнение замеров'),kpis([[p95Heading,arrow(p95(direct),p95(warm),2,ms),change],[t('PostgreSQL SELECT','SELECT PostgreSQL'),arrow(direct?.pg_selects,warm?.pg_selects,0),t('Direct → warm cache','Напрямую → прогретый кэш')],[t('Actual throughput','Фактическая пропускная способность'),arrow(direct?.rps,warm?.rps,1,'RPS'),t('Completed HTTP requests per second','Завершённые HTTP-запросы в секунду')]])+warnings.map(w=>`<p class="warning">${escapeHTML(w)}</p>`).join('')+`<div class="charts">${chartBody}${distributionChart}</div>`+table([t('Metric','Метрика'),...modes.map(m=>phaseLabel(m,t))],metricRows.map(([label,get])=>[label,...modes.map(m=>{const r=byMode(m);return r?get(r):'—';})]))+note(t('PG execution time sums profile SELECT only, not UPDATE, CPU utilization or HTTP latency. Shared buffers count accesses for these SELECT queries, not physical disk reads.','Время исполнения PG — суммарное время SELECT профилей, не UPDATE, CPU и не HTTP-задержка. Shared buffers относятся к тем же SELECT, не к физическим чтениям с диска.'))+preparation+distributionDetails+ (intervals?details(t('Recorded completion intervals','Записанные интервалы завершения'),intervals):''));
}
function replicationBody(run:Run,f:Formats):string {
  const {t,number:n,ms}=f;
  const rows=run.replication_results??[],ack=run.write_ack;
  const observed=rows.reduce((sum,r)=>sum+r.delivered,0),attempted=rows.reduce((sum,r)=>sum+r.attempted,0);
  const master=run.topology?.regions.find(r=>r.role==='master')?.id??'Master';
  const sharedMax=axisLimit(Math.max(0,...rows.filter(r=>r.delivered>0).map(r=>r.p95_ms)));
  const charts=chart(t('Post-ACK delivery p50','Доставка после ACK · p50'),rows.map(r=>({label:r.region,value:r.delivered?r.p50_ms:undefined})),f,ms,sharedMax)+chart(t('Post-ACK delivery p95','Доставка после ACK · p95'),rows.map(r=>({label:r.region,value:r.delivered?r.p95_ms:undefined,color:'p95'})),f,ms,sharedMax);
  const stats=table([t('Region','Регион'),t('Attempted','Попыток'),t('Delivered','Доставлено'),t('Mismatch','Расхождения'),t('Timeout','Таймаут'),t('Cancelled','Прервано')],rows.map(r=>[`${master} → ${r.region}`,r.attempted,r.delivered,r.mismatches,r.timeouts,r.cancelled??0]))+table([t('Region','Регион'),t('Added RTT (ms)','RTT (мс)'),'p50 '+ms,'p95 '+ms,'p99 '+ms],rows.map(r=>[`${master} → ${r.region}`,n(run.settings.network?.replication_rtt_ms?.[r.region],0),n(r.delivered?r.p50_ms:undefined,6),n(r.delivered?r.p95_ms:undefined,6),n(r.delivered?r.p99_ms:undefined,6)]));
  const observations=(run.write_observations??[]).flatMap(w=>[
    [w.number,w.partition_id??'—',t('Master ACK','ACK master'),w.ack_ok?'ACK':w.ack_error??'—',n(w.ack_ms,6),w.ack_instance,w.ack_revision,'—'],
    ...w.deliveries.map(d=>[w.number,w.partition_id??'—',d.region,d.reason?`${d.state} (${d.reason})`:d.state,n(d.observed_ms,6),d.instance,d.revision,d.probe_attempts??'—'])
  ]);
  return section(t('Measured regional delivery','Измеренная межрегиональная доставка'),kpis([[t('Master confirmations','Подтверждения master'),ack?`${ack.success}/${ack.attempted}`:'—',t('Successful / attempted writes','Успех / попытки записи')],[t('Master ACK p95','ACK master p95'),n(ack?.success?ack.p95_ms:undefined,2)+' '+ms,t('From Put to acknowledgement','От Put до подтверждения')],[t('Local slave verifications','Локальные проверки slave'),rows.length?`${observed}/${attempted}`:'—',t('Verified / attempted deliveries','Подтверждено / проверок')]])+facts([[t('ACK p50','ACK p50'),n(ack?.success?ack.p50_ms:undefined,6)+' '+ms],['ACK p99',n(ack?.success?ack.p99_ms:undefined,6)+' '+ms],[t('ACK errors / cancelled','Ошибка / отмена ACK'),ack?`${ack.errors} / ${ack.cancelled??0}`:'—'],[t('Protocol','Протокол'),run.replication_plan?.protocol],[t('Shard selection','Выбор шардов'),run.replication_plan?.shard_strategy],[t('Connection outside measurement (ms)','Подключение вне замера (мс)'),n(run.replication_plan?.connect_ms,6)],[t('Probe interval (ms)','Интервал проверок (мс)'),run.replication_plan?.poll_interval_ms],[t('Slave deadline (ms)','Дедлайн slave (мс)'),run.replication_plan?.slave_deadline_ms]])+`<div class="charts">${charts}</div>`+stats+note(t('Observed delivery is time from successful master acknowledgement to a matching revision and payload served locally by the slave; configured RTT is not that time. A small sample does not establish a stable p95/p99 distribution.','Наблюдаемая доставка — время от успешного ACK master до получения совпадающей ревизии и значения локально в slave; заданная RTT не равна этому времени. Малая выборка не определяет стабильные p95/p99.'))+(observations.length?details(t('Individual write evidence','Подтверждения отдельных записей'),table([t('Write','Запись'),t('Shard','Шард'),t('Observation','Наблюдение'),t('State','Состояние'),ms,t('Storage node','Узел хранения'),t('Revision','Ревизия'),t('Probes','Проверок')],observations)):''));
}
function stressBody(run:Run,f:Formats):string {
  const {t,number:n,ms}=f;
  const measured=run.stress,settings=run.settings.stress;
  const ops=[measured?.read,measured?.write];
  const count=(label:string,key:'target_rps'|'scheduled'|'started'|'success'|'errors'|'cancelled'|'dropped'|'late_dropped'|'capacity_dropped'|'not_scheduled'|'misses'|'completed_rps'|'success_rps'|'p50_ms'|'p95_ms'|'p99_ms'):readonly unknown[]=>[label,...ops.map(op=>op?.mode==='saturation'&&key==='target_rps'?t('Maximum','Максимум'):op?.mode==='saturation'&&(key==='scheduled'||key==='not_scheduled')?'—':n((key==='p50_ms'||key==='p95_ms'||key==='p99_ms')&&!op?.success?undefined:op?.[key],6))];
  const codeRows=ops.flatMap((op,i)=>Object.entries(op?.error_codes??{}).map(([code,total])=>[i===0?'GET':'PUT',code,total]));
  const windows=(measured?.windows??[]).flatMap(w=>(['read','write'] as const).map(key=>[n(w.start_ms,6),n(w.end_ms,6),key==='read'?'GET':'PUT',w[key].started,w[key].success,w[key].errors,w[key].cancelled,w[key].dropped,w[key].capacity_dropped??'—',w[key].late_dropped??'—',n(w[key].success?w[key].p95_ms:undefined,6)]));
  const maxMode=!!(settings?.saturate_read||settings?.saturate_write);
  const achieved=[{label:'GET',value:measured?.read.success_rps,color:'direct'},{label:'PUT',value:measured?.write.success_rps,color:'cold'}];
  const targets=[{label:'GET',value:settings?.saturate_read?undefined:settings?.read_rps,color:'direct'},{label:'PUT',value:settings?.saturate_write?undefined:settings?.write_rps,color:'cold'}];
  const scale=axisLimit(Math.max(0,...achieved.map(item=>item.value??0),...targets.map(item=>item.value??0)));
  return section(t('Native gRPC operation measurements','Замеры операций gRPC'),
    facts([[t('Protocol','Протокол'),measured?.protocol],[t('Write target region','Целевой регион записи'),measured?.write_region],[t('Read regions used in result','Регионы чтения в результате'),measured?.read_regions?.join(', ')],
      [t('Preparation (ms)','Подготовка (мс)'),n(measured?.prepare_ms,6)],[t('Offering interval (ms)','Интервал подачи (мс)'),n(measured?.offered_ms,6)],[t('Measured elapsed (ms)','Измеренная длительность (мс)'),n(measured?.elapsed_ms,6)]])+
    '<div class="charts">'+(maxMode&&!targets.some(item=>item.value!==undefined&&item.value>0)?'':chart(t('Configured target RPS','Целевые RPS'),targets,f,'RPS',scale))+chart(t('Successful measured RPS','Измеренные успешные RPS'),achieved,f,'RPS',scale)+'</div>'+
    table([t('Operation metric','Метрика операции'),'GET','PUT'],[
      count(t('Observed target RPS','Наблюдавшийся целевой RPS'),'target_rps'),count(t('Scheduled','Запланировано'),'scheduled'),count(t('Started','Начато'),'started'),count(t('Successful','Успешно'),'success'),count(t('Errors','Ошибки'),'errors'),count(t('Cancelled','Отменено'),'cancelled'),count(t('Dropped','Пропущено при подаче'),'dropped'),count(t('Dropped: no free slot','Пропущено: нет слота'),'capacity_dropped'),count(t('Dropped: generator scheduling delay','Пропущено: задержка генератора'),'late_dropped'),count(t('Not scheduled','Не запланировано'),'not_scheduled'),[t('In flight','В полёте'),...ops.map(op=>n(op===undefined?undefined:op.in_flight??0,0))],count(t('Misses','Промахи'),'misses'),count(t('Completed RPS','Завершённые RPS'),'completed_rps'),count(t('Successful RPS','Успешные RPS'),'success_rps'),[t('Latency method','Метод задержки'),...ops.map(op=>op?.latency_method?.startsWith('histogram')?t('Estimated upper bound','Оценка сверху'):op?t('Exact samples','Точные отсчёты'):'—')],count('p50 '+ms,'p50_ms'),count('p95 '+ms,'p95_ms'),count('p99 '+ms,'p99_ms')])+
    (codeRows.length?heading(t('Recorded error codes','Зафиксированные коды ошибок'),3)+table([t('Operation','Операция'),t('Code','Код'),t('Count','Количество')],codeRows):'')+
    (windows.length?details(t('Recorded measurement windows','Зафиксированные интервалы замера'),table([t('Start (ms)','Начало (мс)'),t('End (ms)','Конец (мс)'),t('Operation','Операция'),t('Started','Начато'),t('Successful','Успешно'),t('Errors','Ошибки'),t('Cancelled','Отменено'),t('Dropped','Пропущено'),t('No slot','Нет слота'),t('Scheduler','Генератор'),'p95 '+ms],windows)):'')+
    (maxMode?note(t('In maximum mode, workers send the next RPC as soon as a slot is free. No fixed offered RPS or number of operations is promised. Histogram percentiles are upper-bound estimates.','В режиме максимум новый RPC отправляется при освобождении слота. Нет заданного RPS или числа операций. Перцентили по гистограмме оценены сверху.')):'')+
    note(t('Configured offered rate and achieved successful/completed throughput differ. Dropped offers are split into capacity and generator scheduling delays when recorded; cancelled and unscheduled operations are retained separately; unavailable values are not zero; latency percentiles without successful observations are unavailable. These are native GET / PUT measurements, not HTTP profile requests or standalone replication delivery observations.','Заданный темп подачи отличается от достигнутой пропускной способности успешных / завершённых операций. Пропуски разделены на занятые слоты и задержку генератора, если эти данные записаны; отменённые и незапланированные операции выделены отдельно; отсутствие замера не равно нулю; при отсутствии успешных операций перцентили не определены. Это замеры GET / PUT по gRPC, а не HTTP-запросы профилей и не отдельная проверка доставки репликации.')));
}
function runContext(run:Run,f:Formats):string {
  const {t,number:n}=f,s=run.settings,network=s.network,top=run.topology;
  const native=s.scenario==='stress',replication=s.scenario==='replication',timed=!native&&!replication&&isTimed(s),maximum=timed&&isMaximum(s),plan=native?undefined:run.workload_plan;
  const stress=s.stress;
  const settings:readonly (readonly [string,unknown])[]=[
    [t('Scenario','Сценарий'),native?t('Native gRPC stress','Нагрузка gRPC'):replication?t('Write & replicate','Записи и репликация'):s.view==='basic'?t('Basic profile','Базовый профиль'):t('Profile overview','Расширенный профиль')],
    [t('Started at (UTC)','Начало (UTC)'),run.started_at?.replace('T',' ').replace(/(\.\d{3})\d+Z$/,'$1Z')],[t('Finished at (UTC)','Окончание (UTC)'),run.finished_at?.replace('T',' ').replace(/(\.\d{3})\d+Z$/,'$1Z')],
    ...(native?[
      [t('Configured duration (s)','Заданная длительность (с)'),stress?.duration_sec],[t('Target GET RPS','Целевой GET RPS'),stress?.saturate_read?t('Maximum','Максимум'):stress?.read_rps],[t('Target PUT RPS','Целевой PUT RPS'),stress?.saturate_write?t('Maximum','Максимум'):stress?.write_rps],
      [t('GET concurrency','Параллельность GET'),stress?.read_concurrency],[t('PUT concurrency','Параллельность PUT'),stress?.write_concurrency],[t('Configured read regions','Заданные регионы чтения'),stress?.read_regions?.join(', ')],[t('Payload bytes','Размер значения (байт)'),stress?.payload_bytes],
      ] as const:timed?[[t('Configured offering time per stage (s)','Заданное время подачи на этап (с)'),s.pulse!.duration_sec],[t('Planned offers per stage','Запросов по плану на этап'),maximum?t('Not fixed','Не задано фиксированно'):expectedOffers(s)],[t('Recorded request count','Записанное число запросов'),maximum?'—':s.requests]] as const:[[replication?t('Writes requested','Запрошено записей'):t('Requests per phase','Запросов за этап'),s.requests]] as const),[native?(stress?.saturate_read||stress?.saturate_write?t('Offering time / configured (ms)','Время подачи / заданное (мс)'):t('Scheduled / planned operations','Наступило по плану / всего операций')):maximum?t('Offering time / configured (ms)','Время подачи / заданное (мс)'):t('Completed work steps','Завершено шагов'),`${run.completed}/${run.total}`],
    ...(!native?[
    [t('Concurrent requests','Параллельных запросов'),s.pulse?.auto_concurrency?t('Automatic · up to 256','Авто · до 256'):s.concurrency],[t('Rate mode','Режим нагрузки'),replication?t('Sequential writes','Последовательные записи'):maximum?t('Maximum','Максимум')+' · '+[s.pulse?.saturate_read?'GET':null,s.pulse?.saturate_write?'PUT':null].filter(Boolean).join(' / '):s.rate_mode==='unlimited'?t('Unlimited, bounded concurrency','Без лимита RPS, ограничение параллельностью'):`${s.rps} RPS · ${t('dispatch cap','предел отправки')}`],['Seed',s.seed],
        ] as const:[]),
    ...(run.deployment?[
      [t('Deployment receipt','ID развёртывания'),run.deployment.receipt_id],
      [t('Source revision at build','Ревизия исходников сборки'),run.deployment.source_revision+(run.deployment.source_dirty?' · '+t('local modifications','локальные изменения'):'')],
      [t('Requested topology','Запрошенная топология'),`${run.deployment.requested.regions} R × ${run.deployment.requested.partitions} S × RF ${run.deployment.requested.replicas} · ${run.deployment.requested.gateways} GW/R`],
      [t('Requested PostgreSQL','Запрошенный PostgreSQL'),`${run.deployment.requested.profile_count} · ${run.deployment.requested.shared_buffers_mb} MiB`],
      [t('Source vs observed','Источники метрик'),t('Requested geometry is from the controller; actual topology and database observations are recorded separately.','Запрошенная схема от контроллера; фактические топология и параметры БД ниже.')],
    ] as const:[]),
    ...(run.database?[
      [t('Profile fixture (observed)','Профилей (измерено)'),run.database.profile_count],
      [t('PostgreSQL database size (MiB)','Размер БД PostgreSQL (МиБ)'),n(run.database.database_bytes/1048576,2)],
      [t('PostgreSQL shared_buffers (MiB)','shared_buffers PostgreSQL (МиБ)'),n(run.database.shared_buffers_bytes/1048576,2)],
      [t('Buffer / database ratio','Буферы / размер БД'),n(run.database.buffers_to_database_ratio*100,1)+'%'],
      [t('Buffer interpretation','Интерпретация буферов'),t('Database buffers, not OS page cache or physical I/O.','Буферы базы данных, не файловый кэш ОС и не физический диск.')],
    ] as const:[]),
    [t('Configured network','Настроенная сеть'),t('Added RTT is emulated locally, not geographic latency.','Добавленная RTT эмулируется локально, не географическая задержка.')],
    [t('Network verification','Проверка сетевых настроек'),networkEvidenceLabel(run,t)],
    [t('Topology observation','Наблюдение топологии'),run.topology?topologyObservationLabel(run,t):'—'],
    [t('Start topology observed (UTC)','Начальный снимок (UTC)'),run.topology_start_at],[t('End topology observed (UTC)','Конечный снимок (UTC)'),run.topology_end_at],
    [t('CP topology revision','Ревизия топологии CP'),safeRevision(top?.revision)??(top?.revision===undefined?'—':t('See original JSON','См. исходный JSON'))],[t('Routing mode','Режим маршрутизации'),top?.routing_mode],[t('Routing revision','Ревизия маршрутизации'),safeRevision(top?.routing_revision)??(top?.routing_revision===undefined?'—':t('See original JSON','См. исходный JSON'))],[t('Regions / partitions','Регионы / партиции'),top?`${top.regions.length} / ${top.partition_count}`:'—']
  ];
  const networkRows=[ [t('Client ↔ profile service','Клиент ↔ сервис профилей'),n(network?.client_rtt_ms,0)], [t('Profile service ↔ OraCache','Сервис профилей ↔ OraCache'),n(network?.cache_rtt_ms,0)],[t('Profile service ↔ PostgreSQL','Сервис профилей ↔ PostgreSQL'),n(network?.db_rtt_ms,0)],...Object.entries(network?.replication_rtt_ms??{}).map(([region,delay])=>[t('Replication → ','Репликация → ')+region,n(delay,0)]) ];
  const topology=(top?.regions??[]).map(region=>`<div class="topology-group">${heading(`${region.id} · ${region.role}`,3)}${paragraph(`Gateway: ${region.gateways.length} · ${t('Shards','Шарды')}: ${region.partitions.length}`)}${table(['Gateway',t('Ready','Готов')],region.gateways.map(g=>[g.id,g.ready?t('Yes','Да'):t('No','Нет')]))}${table([t('Shard / Raft group','Шард / Raft-группа'),t('Leader','Лидер'),t('Replicas (ID / role / ready)','Реплики (ID / роль / готовность)')],region.partitions.map(p=>[`P${p.id} · ${p.group_id}`,p.leader,p.replicas.map(r=>`${r.id} · ${r.role??'—'} · ${r.ready===undefined?'—':r.ready?t('ready','готов'):t('not ready','не готов')}`).join('; ')]))}</div>`).join('');
  const observation=top?details(t('Start and end topology evidence','Свидетельства топологии до и после'),note(t('These are boundary observations, not continuous monitoring.','Это снимки на границах эксперимента, не непрерывный мониторинг.'))+table([t('Snapshot','Снимок'),t('Region / shard','Регион / шард'),t('Group','Группа'),t('Leader','Лидер'),t('Term','Терм'),t('Config index','Индекс состава'),t('Confirmed','Подтверждён'),t('Joint','Joint'),t('Matches assignment','Совпадение'),t('Replicas','Реплики')],[...topologySnapshotRows(top,t('Start','До'),t),...(run.topology_end?topologySnapshotRows(run.topology_end,t('End','После'),t):[])])+table([t('Snapshot','Снимок'),t('Region','Регион'),'Gateway',t('Endpoint','Адрес'),'CP rev',t('Routing rev','Рев. маршрутов'),t('Read map','Карта чтения'),t('Write map','Карта записи'),t('Ready','Готов'),t('Issue','Причина')],[...gatewaySnapshotRows(top,t('Start','До'),t),...(run.topology_end?gatewaySnapshotRows(run.topology_end,t('End','После'),t):[])])):'';
  const networkEvidence=run.network_checks?.length?details(t('Recorded WAN boundary checks','Записанные проверки WAN на границах'),note(t('Proxy configurations were observed outside timed intervals; this is not measured RTT or continuous monitoring.','Настройки прокси наблюдались вне измеряемых интервалов; это не измеренный RTT или непрерывный мониторинг.'))+table([t('Boundary','Граница'),t('Observed at UTC','Время UTC'),t('Status','Статус'),t('Verified proxies','Проверено прокси'),t('Details','Причина')],networkCheckRows(run,t))):'';
  return section(t('Recorded experiment configuration','Зафиксированные настройки эксперимента'),facts(settings)+(plan?heading(t('Exact request plan','Точный план запросов'),3)+facts([[t('Access pattern','Доступ к ключам'),patternName(plan.access_pattern,t)],[t('Sequence version','Версия последовательности'),plan.trace_version],[t('Unique / repeated IDs','Уникальные / повторные ID'),`${plan.unique_profiles} / ${plan.repeat_requests}`],[t('Hot requests','Горячих запросов'),plan.hot_requests],['SHA-256',plan.trace_sha256]])+note(patternRule(plan.access_pattern,t)):'')+(native?'':heading(t('Configured additional RTT','Заданная дополнительная RTT'),3)+table([t('Link','Связь'),t('Added RTT (ms)','Дополнительная RTT (мс)')],networkRows))+(replication?note(t('The HTTP and database links were not used by the gRPC replication probe.','HTTP-связи и БД не использовались в gRPC-проверке репликации.')):'')+(topology?details(t('Recorded regional topology','Зафиксированная региональная топология'),topology,true):'')+observation+networkEvidence);
}
export function canExportReport(run:Run|undefined):run is Run {return !!run&&validRecordID(run.id)&&terminalRecord(run);}
export function reportFilename(run:Run):string {return `oracache-${run.settings.scenario==='stress'?'stress':run.settings.scenario==='replication'?'replication':'benchmark'}-${run.id&&/^[a-f0-9]{32}$/.test(run.id)?run.id.slice(0,8):'recorded'}.html`;}
export function benchmarkReport(run:Run,lang:Language,rawJSON:string):string {
  const f=formatFor(lang),{t}=f;
  const native=run.settings.scenario==='stress',replication=run.settings.scenario==='replication';
  const title=native?t('Native gRPC stress report','Отчёт о нагрузке gRPC'):replication?t('Regional delivery report','Отчёт о межрегиональной доставке'):t('Cache performance report','Отчёт о производительности кэша');
  const method=native?t('Native gRPC GET and PUT use independent bounded operation pools and configured offered rates. Preparation is outside the measurement interval; the measured elapsed duration is recorded separately from the offering interval. Successful latency percentiles describe observed RPCs, not dropped or unscheduled operations. This is not a profile HTTP / PostgreSQL comparison or a standalone replication delivery probe.','Независимые пулы операций GET и PUT по gRPC имеют заданные темп подачи и параллельность. Подготовка вынесена за пределы замера; измеренная длительность записана отдельно от интервала подачи. Перцентили успешных RPC описывают наблюдаемые вызовы, не пропущенные и незапланированные операции. Это не сравнение HTTP / PostgreSQL и не отдельная проверка доставки репликации.'):replication?t('One synthetic write at a time, direct gRPC Put to master, independent local-only reads in slave regions. No PostgreSQL or profile HTTP traffic. The resulting latency is measured observation, not direct network RTT.','По одной синтетической записи, прямой gRPC Put в master и независимые local-only чтения в slave. Без PostgreSQL и HTTP-сервиса профилей. Задержка — наблюдаемый результат, не сетевой RTT.'):
    isMaximum(run.settings)?t('Each phase offers the maximum bounded concurrent HTTP load for the configured duration, cycling through the same bounded profile ID pool. Actual requests and measurement-plus-drain elapsed time are recorded; request counts may differ by phase. Percentiles are histogram upper bounds, not exact order statistics. Preparation, warming and verification are outside timing. SQL counters must agree. No matched-workload percentage is claimed.','Каждый этап подаёт максимальную ограниченную параллельную HTTP-нагрузку в течение заданного времени, циклически используя одно кольцо профилей. Число запросов и фактическое время с завершением работы измеряются и могут отличаться. Перцентили — верхние границы гистограммы, а не точные порядковые значения. Подготовка, прогрев и проверка вне замера. Счётчики SQL должны совпадать. Процент сравнения одинаковой нагрузки не выводится.'):
    run.settings.pulse?t('Pulse Flow replays the same ordered synthetic profile IDs, GET/PUT methods and target schedule with a freshly restored fixture and namespace for each phase. Preparation, warm prefills and verification are outside the timed interval. GET and PUT percentiles use successful full HTTP responses. Fixed mode has bounded in-flight concurrency; late/capacity skips are never queued. A partial or differently executed workload cannot support a relative latency or SQL comparison. SQL totals are checked against pg_stat_statements. RTT is configured, not measured ping.','Pulse Flow воспроизводит одну последовательность синтетических ID, методы GET/PUT и расписание целей с отдельным восстановлением данных и пространства имён для каждой фазы. Подготовка, прогрев и проверка вне замера. Перцентили GET и PUT только по полным успешным HTTP-ответам. Фиксированный режим ограничивает параллельность; пропуски не накапливаются в очереди. Неполные или различно исполненные нагрузки не допускают относительного сравнения задержек или SQL. Итоги SQL сверяются с pg_stat_statements. RTT заданная, а не измеренный ping.'):
    t('The same ordered profile IDs and HTTP endpoint are replayed: direct PostgreSQL, empty cache namespace, warmed cache. HTTP percentiles include successful full responses only. PostgreSQL counters come from pg_stat_statements at phase boundaries; application SELECTs are an independent check. Fixed mode caps dispatch rate; unlimited mode is bounded by the configured concurrent requests. Added RTT is split across directions by TCP proxies and is configuration, not measured ping. Work-step progress includes database preparation. A single run does not prove a universal speedup.','Повторяется одна последовательность ID профилей и HTTP-метод: напрямую PostgreSQL, пустое пространство кэша, прогретый кэш. В HTTP-перцентили входят только полные успешные ответы. Счётчики PostgreSQL — pg_stat_statements на границах этапов; счётчик SELECT приложения даёт независимую проверку. Фиксированный режим ограничивает частоту отправки; без лимита — ограничение параллельными запросами. Добавленная RTT распределяется TCP-прокси между направлениями и является настройкой, не измеренным ping. Прогресс включает подготовку БД. Один прогон не доказывает универсальное ускорение.');
  return `<!doctype html><html lang="${lang}"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><meta http-equiv="Content-Security-Policy" content="default-src 'none'; style-src 'unsafe-inline'; base-uri 'none'; form-action 'none'"><title>${escapeHTML('OraCache · '+title)}</title><style>${stylesheet}</style></head><body><main><header class="cover"><div class="brand">Ora<span>Cache</span></div><div class="eyebrow">${escapeHTML(t('Recorded experiment · offline report','Записанный эксперимент · автономный отчёт'))}</div><h1>${escapeHTML(title)}</h1><p>${escapeHTML(t('Run ID','ID прогона')+': '+(run.id??'—'))}</p><div class="state">${escapeHTML(statusText(run.state,lang))}</div></header><div class="content">${run.error?`<p class="warning">${escapeHTML(run.error)}</p>`:''}${native?stressBody(run,f):replication?replicationBody(run,f):readBody(run,f)+pulseReport(run,f)}${runContext(run,f)}${section(t('Measurement boundaries','Границы измерения'),paragraph(method))}<section class="raw-data">${heading(t('Reproducible source record','Воспроизводимый исходный протокол'))}${note(t('Full exact run JSON is embedded below. Open it for all unrounded measurements and recorded observations. Ctrl/Cmd+P prints the formatted report; raw JSON remains in the HTML.','Ниже встроен полный JSON прогона без округления. Откройте его для точных значений и всех наблюдений. Ctrl/Cmd+P печатает оформленный отчёт; исходный JSON остаётся в HTML.'))}${details(t('Full original run JSON','Полный исходный JSON прогона'),`<pre id="raw-record" tabindex="0">${escapeHTML(rawJSON)}</pre>`)}</section></div><footer>${escapeHTML(t('Generated locally from recorded OraCache telemetry. Full exact JSON and interval/write detail remain in the HTML edition. No external resources or scripts.','Создан локально из записанной телеметрии OraCache. Полный точный JSON и детали интервалов/записей остаются в HTML-версии. Без внешних ресурсов и скриптов.'))}</footer></main></body></html>`;
}
export function ReportButton({run}:{run?:Run}) {
  const {t,lang}=useI18n();
  if(!canExportReport(run))return null;
  return <RecordedDownload key={run.id} runs={[run]} label={t('Download HTML report','Скачать HTML-отчёт')} build={records=>{
    const record=records[0]!;
    return {filename:reportFilename(record.run),mime:'text/html;charset=utf-8',content:benchmarkReport(record.run,lang,record.raw)};
  }}/>;
}

const recordSetStyles=`
.record-context{font-variant-numeric:tabular-nums}.record-context code{display:block;max-width:33ch;overflow-wrap:anywhere;white-space:normal}.record-context small{color:var(--muted);font-size:11px}.range-plot{border:1px solid var(--line);border-radius:8px;padding:12px;margin:12px 0;break-inside:avoid}.range-row,.range-axis{display:grid;grid-template-columns:minmax(82px,1fr) minmax(0,2fr) minmax(69px,.8fr);gap:10px;align-items:center;padding:7px 0;font-size:12px}.range-track{height:31px;position:relative;background:linear-gradient(to right,#ded4ca 1px,transparent 1px);background-size:25% 100%;border-right:1px solid #ded4ca}.range-line{position:absolute;height:3px;top:14px;background:#8b7b70;min-width:2px}.range-point,.range-median{position:absolute;top:50%;width:7px;height:7px;border-radius:50%;background:#a94400;border:1px solid white;transform:translate(-50%,-50%)}.range-point.selected{width:11px;height:11px;background:#d05a10}.range-median{width:9px;height:9px;border-radius:1px;background:#24201d;transform:translate(-50%,-50%) rotate(45deg);top:22%}.range-value{text-align:right;font-variant-numeric:tabular-nums}.range-value b{display:block;font-size:17px}.range-value small{font-size:10px;color:var(--muted)}.range-axis div{grid-column:2;display:flex;justify-content:space-between;font-size:10px;color:var(--muted)}.record-set-source pre{max-height:300px;overflow:auto;white-space:pre-wrap;overflow-wrap:anywhere}.record-set-info{font-size:12px;color:var(--muted)}.comparison-delta{font-weight:700}
@media(max-width:680px){.range-row,.range-axis{grid-template-columns:minmax(62px,.8fr) minmax(0,1.3fr) minmax(55px,.7fr);gap:6px;}.range-row{font-size:11px}.range-axis div span:nth-child(2n){display:none}.range-value b{font-size:14px;}}
@media print{.record-set .cover h1{font-size:23px}.record-set section{padding:6px 0}.record-set table th,.record-set table td{padding:3px 4px}.record-set .range-track{height:25px}.record-set .range-line{top:11px}.record-set-comparison .charts{grid-template-columns:repeat(3,minmax(0,1fr));gap:6px}.record-set-comparison .chart{padding:7px}.record-set-comparison .chart h3{font-size:11px}.record-set-comparison .bar-row,.record-set-comparison .scale{grid-template-columns:minmax(45px,.85fr) minmax(0,1fr) minmax(32px,.65fr);gap:4px;font-size:10px}.range-plot{break-inside:avoid}.range-track,.range-line,.range-point,.range-median{-webkit-print-color-adjust:exact;print-color-adjust:exact}.record-set-source{display:none}.range-row{font-size:10px}.range-row,.range-axis{padding:5px 0}}
`;

function shortRun(run:Run):string{return '#'+(run.id?.slice(0,8)??'—');}
function recordSetContext(records:readonly RawRunRecord[],f:Formats):string {
  const {t,number:n,ms}=f;
  return section(t('Recorded experiment contexts','Зафиксированные условия экспериментов'),table(
    [t('Run / UTC start','Прогон / начало UTC'),t('Workload','Нагрузка'),t('Requests / rate','Запросы / темп'),t('Added RTT (ms)','Добавленная RTT (мс)'),t('Topology','Топология'),t('Trace / probe','План / протокол')],
    records.map(({run})=>{
      const s=run.settings,p=run.workload_plan,top=run.topology,net=s.network;
      const replication=experimentScenario(run)==='replication';
      return [
        `${shortRun(run)} · ${run.started_at??'—'}`,
        replication?t('Write & replicate','Записи и репликация'):`${s.view==='basic'?t('Basic profile','Базовый профиль'):t('Profile overview','Расширенный профиль')} · ${patternName(s.access_pattern,t)}`,
        replication?`${s.requests} ${t('sequential writes','записей последовательно')}`:`${s.requests} × 3 · ${s.rate_mode==='unlimited'?t('Unlimited','Без лимита'):`${s.rps} RPS`} · ${s.concurrency} ${t('in flight','параллельно')} · seed ${s.seed}`,
        net?[!replication?`${net.client_rtt_ms}/${net.cache_rtt_ms}/${net.db_rtt_ms} ${ms}`:'',...Object.entries(net.replication_rtt_ms??{}).map(([id,v])=>id+'='+n(v,0)+' '+ms)].filter(Boolean).join(' · '):'—',
        top?`${top.regions.length} × ${top.partition_count} · ${top.routing_mode??'—'} · CP rev ${safeRevision(top.revision)??t('see source','см. JSON')}`:'—',
        replication?`${run.replication_plan?.protocol??'—'} · ${run.replication_plan?.shard_strategy??'—'}`:p?.trace_sha256??'—',
      ];
    })
  )+note(t('HTTP RTT columns: client / cache / PostgreSQL. Independent per-slave replication RTT values are shown by region. For complete topology membership, routing revisions and raw intervals, expand the individual contexts and original JSON below.','HTTP RTT: клиент / кэш / PostgreSQL. RTT репликации указаны по регионам. Полный состав топологии, ревизии маршрутизации и интервалы находятся в индивидуальных настройках и исходном JSON ниже.'))
    +records.map(({run})=>details(`${shortRun(run)} · ${t('Full recorded configuration','Полная зафиксированная конфигурация')}`,runContext(run,f))).join(''));
}

function comparisonRecordBody(a:Run,b:Run,f:Formats):string {
  const {t,number:n,ms}=f;
  const comparable=comparableRuns(a,b),samePlan=sameRequestPlan(a,b),sameConditions=sameRecordedConditions(a,b);
  const rows=comparisonRows(a,b,t);
  const primary=rows.filter(row=>row.unit===ms&&row.label.includes('p95'));
  const axis=axisLimit(Math.max(0,...primary.flatMap(row=>[row.a??0,row.b??0])));
  const message=!samePlan?t('Different or unverified request plans: absolute values only.','Параметры нагрузки отличаются или не подтверждены: только абсолютные значения.'):
    !comparable?t('At least one run is incomplete or invalid: no relative conclusion.','Хотя бы один прогон неполный или невалидный: без относительного вывода.'):
    sameConditions?t('Same verified request plan and recorded WAN/topology conditions. This is a descriptive comparison, not a causal or statistically controlled claim.','Совпадают подтверждённый план нагрузки и зафиксированные WAN/топология. Сравнение описательное, не причинное и не статистически контролируемое.'):
    t('Same verified request plan; WAN, placement or other conditions differ or are unverified. A relative delta describes recorded differences, not proof of cause.','Совпадает подтверждённый план нагрузки; WAN, размещение и другие условия различаются или не подтверждены. Относительная разница описывает замеры, а не доказывает причину.');
  const value=(v:number|undefined,unit:string)=>v===undefined?'—':n(v,6)+(unit?' '+unit:'');
  return section(t('A/B measured comparison','Сравнение замеров A/B'),
    kpis([['A',shortRun(a),statusText(a.state,f.locale==='ru-RU'?'ru':'en')],['B',shortRun(b),statusText(b.state,f.locale==='ru-RU'?'ru':'en')],[t('Relative delta','Относительная разница'),comparable?'A / B':t('Absolute only','Только абсолютные'),t('Selected A relative to reference B','Выбранный A относительно B')]])+
    paragraph(message)+`<div class="charts">${primary.map(row=>chart(row.label,[{label:'A '+shortRun(a),value:row.a,color:'direct'},{label:'B '+shortRun(b),value:row.b,color:'cold'}],f,ms,axis)).join('')}</div>`+
    table([t('Metric','Метрика'),'A '+shortRun(a),'B '+shortRun(b),'Δ A/B'],rows.map(row=>{
      const delta=comparisonDelta(row,comparable);
      return [row.label,value(row.a,row.unit),value(row.b,row.unit),delta===undefined?'—':`${delta>0?'+':''}${n(delta,2)}%`];
    }))+note(t('No delta is computed for zero or unavailable denominators. A and B charts share one latency scale; RTT is configured, not observed delivery time.','При нулевом или отсутствующем знаменателе Δ не вычисляется. Графики A и B имеют общую шкалу задержки; RTT задана, это не измеренное время доставки.')));
}

function repetitionRecordBody(runs:readonly Run[],f:Formats):string {
  const {t,number:n,ms}=f,metrics=repeatedMetrics(runs,t);
  const limit=axisLimit(Math.max(0,...metrics.map(metric=>metric.maximum)));
  const pct=(value:number)=>100*value/limit;
  const plot=`<div class="range-plot">${metrics.map(m=>`<div class="range-row"><strong>${escapeHTML(m.label)}</strong><div class="range-track" aria-hidden="true"><i class="range-line" style="left:${pct(m.minimum)}%;width:${pct(m.maximum-m.minimum)}%"></i>${m.samples.map(s=>`<i class="range-point${s.id===runs[0]?.id?' selected':''}" style="left:${pct(s.value)}%"></i>`).join('')}<i class="range-median" style="left:${pct(m.median)}%"></i></div><div class="range-value"><b>${escapeHTML(n(m.median,3))} ${escapeHTML(ms)}</b><small>${escapeHTML(n(m.minimum,3))}–${escapeHTML(n(m.maximum,3))}</small></div></div>`).join('')}<div class="range-axis"><div>${[0,1,2,3,4].map(tick=>`<span>${escapeHTML(n(limit*tick/4,2))}</span>`).join('')}</div></div></div>`;
  return section(t('Repeatability of recorded p95 values','Повторяемость записанных p95'),
    facts([[t('Independent records','Независимые прогоны'),runs.length],[t('Samples per phase / probe','Наблюдений за этап / пробу'),runs[0]&&expectedOffers(runs[0].settings)],[t('Matched conditions','Совпадение условий'),t('Matching recorded plan, WAN and topology','Совпадающий записанный план, WAN и топология')],[t('Boundary observations','Граничные наблюдения'),runs.every(run=>networkEvidence(run)==='verified'&&run.topology_status==='matched')?t('WAN and topology checked','WAN и топология проверены'):t('Historical configuration match; full boundaries not recorded','Исторические настройки; полные границы не записаны')]])+
    plot+note(t('Dots represent individual observed run p95 values. The diamond is their median; the line is the observed minimum–maximum. This is not a pooled p95 or confidence interval.','Точки — отдельные измеренные p95 прогонов. Ромб — их медиана, линия — наблюдаемый минимум–максимум. Это не объединённый p95 и не доверительный интервал.'))+
    (runs.length===2?note(t('Only two observations; prefer at least three.','Только два наблюдения; лучше не менее трёх.')):'')+
    ((expectedOffers(runs[0]!.settings)??Infinity)<20?note(t('Each p95 is the observed maximum with fewer than 20 samples.','При менее 20 наблюдениях каждый p95 равен наблюдаемому максимуму.')):'')+
    table([t('Run','Прогон'),...metrics.map(m=>m.label+' · p95 '+ms)],runs.map(r=>[shortRun(r),...metrics.map(m=>n(m.samples.find(s=>s.id===r.id)?.value,6))]))+
    note(t('Matching recorded settings do not control background load, database warm state or random cache placement.','Совпадающие зафиксированные настройки не контролируют фоновую нагрузку, состояние прогрева БД или случайное размещение ключей.')));
}

/** Full records are frozen and fetched before this function. Do not silently
 * produce a repeatability report for a smaller surviving subset. */
function verifyRecordSet(kind:RecordKind,records:readonly RawRunRecord[],t:Translate):Run[] {
  const runs=records.map(record=>record.run);
  if(runs.length<2||runs.length>8||new Set(runs.map(r=>r.id)).size!==runs.length||runs.some(r=>!validRecordID(r.id)||!terminalRecord(r)||experimentScenario(r)==='stress'))throw new Error(t('Expected complete distinct retained records.','Нужны разные сохранённые полные записи.'));
  if(kind==='comparison'&&(runs.length!==2||experimentScenario(runs[0]!)!==experimentScenario(runs[1]!)))throw new Error(t('Select two runs of the same experiment type.','Выберите два прогона одного типа эксперимента.'));
  if(kind==='repeatability'&&repetitionCohort(runs[0]!,runs).length!==runs.length)throw new Error(t('Recorded conditions no longer match the selected cohort; no report was produced.','Условия записей не совпадают с выбранной группой; отчёт не создан.'));
  return runs;
}
export function recordSetReport(kind:RecordKind,records:readonly RawRunRecord[],lang:Language):string {
  const f=formatFor(lang),{t}=f;
  const runs=verifyRecordSet(kind,records,t);
  const title=kind==='comparison'?t('Recorded A/B comparison','Сравнение сохранённых замеров A/B'):t('Repeatability report','Отчёт о повторяемости');
  const body=kind==='comparison'?comparisonRecordBody(runs[0]!,runs[1]!,f):repetitionRecordBody(runs,f);
  const raw=section(t('Full original records','Полные исходные записи'),note(t('These exact JSON responses were loaded from the run journal. Numeric tokens and all observed intervals and writes are retained without browser reserialization.','Точные JSON-ответы загружены из журнала. Числовые токены, интервалы и наблюдения записей сохранены без пересериализации браузером.'))+records.map(({run,raw})=>details(`${shortRun(run)} · ${t('Original JSON','Исходный JSON')}`,`<pre data-record-id="${escapeHTML(run.id)}" tabindex="0">${escapeHTML(raw)}</pre>`)).join(''));
  return `<!doctype html><html lang="${lang}"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><meta http-equiv="Content-Security-Policy" content="default-src 'none'; style-src 'unsafe-inline'; base-uri 'none'; form-action 'none'"><title>${escapeHTML('OraCache · '+title)}</title><style>${stylesheet}${recordSetStyles}</style></head><body class="record-set record-set-${kind}"><main><header class="cover"><div class="brand">Ora<span>Cache</span></div><div class="eyebrow">${escapeHTML(t('Recorded experiment set · offline report','Набор записанных экспериментов · автономный отчёт'))}</div><h1>${escapeHTML(title)}</h1><p>${escapeHTML(runs.map(shortRun).join(' · '))}</p><div class="state">${escapeHTML(`${runs.length} ${t('complete source records','полных исходных записей')}`)}</div></header><div class="content">${body}${recordSetContext(records,f)}<div class="record-set-source">${raw}</div></div><footer>${escapeHTML(t('Generated locally from original OraCache records. No external resources or scripts. The HTML edition retains full original JSON.','Создан локально из исходных записей OraCache. Без внешних ресурсов и скриптов. HTML-версия сохраняет полный исходный JSON.'))}</footer></main></body></html>`;
}

export function RecordSetDownloads({kind,runs}:{kind:RecordKind;runs:readonly Run[]}) {
  const {t,lang}=useI18n();
  const build=(records:readonly RawRunRecord[],json:boolean)=>{
    // Re-evaluate the exact record set even for JSON export, not just HTML.
    const filename=`oracache-${kind}-${records[0]!.run.id!.slice(0,8)}-${kind==='comparison'?records[1]!.run.id!.slice(0,8):records.length+'runs'}`;
    if(json){verifyRecordSet(kind,records,t);return {filename:filename+'.json',mime:'application/json;charset=utf-8',content:recordBundle(kind,records)};}
    return {filename:filename+'.html',mime:'text/html;charset=utf-8',content:recordSetReport(kind,records,lang)};
  };
  const selection=runs.map(run=>run.id).join(':');
  return <div className="record-set-downloads"><RecordedDownload key={selection+'-html'} runs={runs} label={kind==='comparison'?t('Download A/B report','Скачать отчёт A/B'):t('Download repeatability report','Скачать отчёт повторяемости')} build={records=>build(records,false)}/>
    <RecordedDownload key={selection+'-json'} runs={runs} label={kind==='comparison'?t('Download A/B JSON','Скачать A/B JSON'):t('Download cohort JSON','Скачать JSON группы')} build={records=>build(records,true)}/></div>;
}
