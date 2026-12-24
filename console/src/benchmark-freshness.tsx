import { useId, useRef, useState } from 'react';
import { ArrowRight, Check, Database, Download, RefreshCw, ShieldCheck } from 'lucide-react';
import { message } from './api';
import { useI18n, type Translate } from './i18n';
import { Badge, Problem, Table } from './ui';

type View='basic'|'overview';
type Stage='before_direct'|'before_fill'|'before_hit'|'after_direct'|'after_miss'|'after_hit';
interface Step {
  readonly view:View;readonly stage:Stage;readonly source?:string;readonly db_selects:number;
  readonly city?:string;readonly payload_sha256?:string;readonly payload_bytes?:number;readonly matches_direct?:boolean;readonly error?:string;
}
interface Invalidation {readonly view:View;readonly key:string;readonly status:string;}
export interface FreshnessReport {
  readonly profile_id:1;readonly state:'verified'|'incomplete';readonly mutation_state:'applied'|'not_applied'|'unknown';
  readonly expected_city:string;readonly previous_city?:string;readonly requested_city:string;
  readonly started_at:string;readonly finished_at:string;readonly steps:readonly Step[];readonly invalidations:readonly Invalidation[];readonly issue?:string;
}
const views=['basic','overview'] as const;
const stages=['before_direct','before_fill','before_hit','after_direct','after_miss','after_hit'] as const;
const viewLabel=(view:View,t:Translate)=>view==='basic'?t('Basic profile','Базовый профиль'):t('Profile overview','Расширенный профиль');
const stageLabel=(stage:Stage,t:Translate)=>({
  before_direct:t('Before · direct','До · напрямую'),before_fill:t('Before · warm cache','До · заполнение'),before_hit:t('Before · repeated read','До · повтор'),
  after_direct:t('After · direct','После · напрямую'),after_miss:t('After · first cache read','После · первое чтение'),after_hit:t('After · repeated read','После · повтор'),
})[stage];
const sourceName=(source:string|undefined)=>source==='direct'?'SQL':source==='miss'?'MISS':source==='hit'?'HIT':'—';
const find=(r:FreshnessReport,view:View,stage:Stage)=>r.steps.find(s=>s.view===view&&s.stage===stage);
function issueText(issue:string|undefined,t:Translate):string|undefined {
  if(!issue)return undefined;
  return ({
    expected_city_changed:t('The city changed since the last read. Read the current profile again before editing.','Город изменился после последнего чтения. Сначала перечитайте текущий профиль.'),
    before_read_failed:t('Could not establish the old direct profile. No city update was made.','Не удалось подтвердить исходный профиль напрямую. Город не изменён.'),
    before_cache_mismatch:t('The pre-update cache value or source did not match the direct profile. No city update was made.','До обновления значение или источник кэша не совпали с прямым чтением. Город не изменён.'),
    invalidation_failed:t('An invalidation failed before the database update. No city update was made.','Инвалидация не завершилась до обновления БД. Город не изменён.'),
    deadline_before_update:t('The proof timed out before the database update. No city update was made.','Время проверки истекло до обновления БД. Город не изменён.'),
    update_status_unknown:t('Database acknowledgement was not confirmed. Read the current city before retrying or restoring.','Подтверждение записи БД не получено. Перечитайте текущий город перед повтором или восстановлением.'),
    after_read_failed:t('The database update was acknowledged, but the new direct value could not be verified.','БД подтвердила обновление, но новый профиль напрямую не подтверждён.'),
    after_cache_mismatch:t('The database update was acknowledged, but a post-update cache path or value did not match.','БД подтвердила обновление, но после него путь или значение кэша не совпали.'),
  } as Record<string,string>)[issue]??issue;
}
function isReport(value:unknown):value is FreshnessReport {
  if(!value||typeof value!=='object')return false;
  const r=value as Partial<FreshnessReport>;
  return r.profile_id===1&&(r.state==='verified'||r.state==='incomplete')&&
    (r.mutation_state==='applied'||r.mutation_state==='not_applied'||r.mutation_state==='unknown')&&
    typeof r.expected_city==='string'&&typeof r.requested_city==='string'&&typeof r.started_at==='string'&&typeof r.finished_at==='string'&&Array.isArray(r.steps)&&Array.isArray(r.invalidations)&&
    r.steps.every(s=>!!s&&views.includes(s.view)&&stages.includes(s.stage)&&Number.isSafeInteger(s.db_selects)&&s.db_selects>=0)&&
    r.invalidations.every(i=>!!i&&views.includes(i.view)&&typeof i.key==='string'&&typeof i.status==='string');
}

/** A green result requires the real six observations in each view, correct
 * sources, counts and equal body fingerprints, not merely a status string. */
export function verifiedFreshness(r:FreshnessReport):boolean {
  if(r.state!=='verified'||r.mutation_state!=='applied'||r.previous_city!==r.expected_city||
    r.requested_city===r.expected_city||r.steps.length!==12||r.invalidations.length!==2)return false;
  return views.every(view=>{
    const old=find(r,view,'before_direct'),current=find(r,view,'after_direct');
    const evidence=(s:Step|undefined,city:string)=>!!s&&!s.error&&s.city===city&&!!s.payload_sha256&&/^[a-f0-9]{64}$/.test(s.payload_sha256)&&Number.isSafeInteger(s.payload_bytes)&&s.payload_bytes!>0;
    const direct=(s:Step|undefined,city:string)=>evidence(s,city)&&s!.source==='direct'&&s!.db_selects===1;
    const same=(s:Step|undefined,ref:Step,source:string)=>evidence(s,ref.city!)&&s!.payload_sha256===ref.payload_sha256&&s!.payload_bytes===ref.payload_bytes&&s!.matches_direct===true&&s!.source===source&&s!.db_selects===(source==='hit'?0:1);
    const fill=find(r,view,'before_fill'),hit=find(r,view,'before_hit'),miss=find(r,view,'after_miss'),afterHit=find(r,view,'after_hit');
    const invalidation=r.invalidations.find(i=>i.view===view);
    return direct(old,r.expected_city)&&direct(current,r.requested_city)&&old!.payload_sha256!==current!.payload_sha256&&
      !!fill&&['hit','miss'].includes(fill.source??'')&&same(fill,old!,fill.source!)&&same(hit,old!,'hit')&&
      same(miss,current!,'miss')&&same(afterHit,current!,'hit')&&!!invalidation&&['deleted','not_found'].includes(invalidation.status)&&
      invalidation.key===(view==='basic'?'profile-demo:manual:1':'profile-demo:manual:overview:1');
  });
}
function downloadReport(report:FreshnessReport) {
  const url=URL.createObjectURL(new Blob([JSON.stringify(report,null,2)],{type:'application/json;charset=utf-8'}));
  const anchor=document.createElement('a');anchor.href=url;anchor.download='oracache-profile-freshness.json';document.body.appendChild(anchor);anchor.click();anchor.remove();
  setTimeout(()=>URL.revokeObjectURL(url),2000);
}
function ProofStep({step,label}:{step?:Step;label:string}) {
  const {t}=useI18n();
  const actual=step&&step.source&&!step.error;
  return <div className="freshness-step" data-observation={actual?step.source:'missing'}>
    <small>{label}</small><strong>{actual?sourceName(step.source):'—'}</strong>
    <span>{step?`${step.db_selects} SELECT`:'—'}</span><small title={step?.city}>{step?.city??t('Not observed','Нет замера')}</small>
  </div>;
}
export function FreshnessEvidence({report}:{report:FreshnessReport}) {
  const {t}=useI18n();
  const verified=verifiedFreshness(report);
  const issue=issueText(report.issue,t);
  const deletionLabel=(status:string|undefined)=>status==='deleted'?t('Deleted','Удалён'):status==='not_found'?t('Already absent','Уже отсутствовал'):status==='failed'?t('Failed','Ошибка'):'—';
  return <section className="freshness-evidence" aria-label={t('Observed cache freshness evidence','Наблюдаемые подтверждения свежести кэша')}>
    <header><div><h3><ShieldCheck size={18} aria-hidden="true"/>{t('Freshness proof','Проверка актуальности')}</h3><span>{t('Synthetic profile','Синтетический профиль')} #1 · {t('primary Gateway path','путь через основной Gateway')}</span></div>
      <Badge label={verified?t('Verified','Подтверждено'):t('Incomplete','Неполная проверка')} tone={verified?'good':'warn'}/></header>
    <div className="freshness-change">
      <div><small>{t('Old observed city','Исходный город')}</small><strong>{report.previous_city??'—'}</strong></div><ArrowRight size={20} aria-hidden="true"/><div><small>{report.mutation_state==='applied'?t('Acknowledged database update','БД подтвердила изменение'):t('Requested city (not confirmed)','Запрошенный город (не подтверждён)')}</small><strong>{report.requested_city}</strong></div>
      <Badge label={report.mutation_state==='applied'?t('UPDATE confirmed','UPDATE подтверждён'):report.mutation_state==='not_applied'?t('Not applied','Не применено'):t('Unknown update state','Статус записи неизвестен')} tone={report.mutation_state==='applied'?'good':'warn'}/>
    </div>
    {issue&&<Problem>{issue}</Problem>}
    {report.state==='verified'&&!verified&&<Problem>{t('The proof contains incomplete or inconsistent evidence.','Протокол содержит неполные или несогласованные свидетельства.')}</Problem>}
    <div className="freshness-views">
      {views.map(view=>{
        const deletion=report.invalidations.find(i=>i.view===view);
        return <article key={view} className="freshness-view"><h4>{viewLabel(view,t)}</h4><div className="freshness-flow">
          <ProofStep step={find(report,view,'before_hit')} label={t('Before · cache','До · кэш')}/><ArrowRight className="freshness-arrow" size={15} aria-hidden="true"/>
          <div className="freshness-step freshness-invalidation" data-observation={deletion?.status??'missing'}><small>{t('Invalidate','Инвалидация')}</small><strong>{deletionLabel(deletion?.status)}</strong><small>{deletion?.key??'—'}</small></div><ArrowRight className="freshness-arrow" size={15} aria-hidden="true"/>
          <ProofStep step={find(report,view,'after_miss')} label={t('After · first','После · первое')}/><ArrowRight className="freshness-arrow" size={15} aria-hidden="true"/>
          <ProofStep step={find(report,view,'after_hit')} label={t('After · repeat','После · повтор')}/>
        </div></article>;
      })}
    </div>
    {verified&&<p className="freshness-verified"><Check size={16} aria-hidden="true"/>{t('Both updated cache values match the direct response (SHA-256 and length); the repeated reads execute zero SELECTs.','Обе обновлённые версии кэша совпадают с прямым ответом (SHA-256 и длина); повторные чтения выполняют 0 SELECT.')}</p>}
    <details className="freshness-exact"><summary>{t('Exact read and invalidation evidence','Точные свидетельства чтений и инвалидации')}</summary>
      <Table heads={[t('View / stage','Вид / этап'),t('Source','Источник'),'SELECT',t('City','Город'),t('Bytes','Байт'),'SHA-256',t('Matches direct','Совпадение')]}>
        {report.steps.map((step,index)=><tr key={index}><th scope="row">{viewLabel(step.view,t)}<small>{stageLabel(step.stage,t)}</small></th><td>{sourceName(step.source)}{step.error&&<small>{step.error}</small>}</td><td>{step.db_selects}</td><td>{step.city??'—'}</td><td>{step.payload_bytes??'—'}</td><td><code>{step.payload_sha256??'—'}</code></td><td>{step.matches_direct===undefined?'—':step.matches_direct?t('Yes','Да'):t('No','Нет')}</td></tr>)}
      </Table>
    </details>
    <div className="row"><button type="button" className="button" onClick={()=>downloadReport(report)}><Download size={15} aria-hidden="true"/>{t('Download proof JSON','Скачать JSON проверки')}</button></div>
  </section>;
}

export function ProfileFreshness({disabled,onBusy}:{disabled:boolean;onBusy:(busy:boolean)=>void}) {
  const {t}=useI18n();
  const id=useId();
  const input=useRef<HTMLInputElement>(null);
  const [busy,setBusy]=useState(false);
  const [city,setCity]=useState<string>();
  const [newCity,setNewCity]=useState('');
  const [report,setReport]=useState<FreshnessReport>();
  const [error,setError]=useState('');
  const locked=disabled||busy;
  const startBusy=()=>{setBusy(true);onBusy(true);setError('');};
  const endBusy=()=>{setBusy(false);onBusy(false);};
  async function readCurrent(){
    if(locked)return;
    startBusy();
    try{
      const response=await fetch('/api/v1/benchmark/profiles/1?mode=direct&view=basic');
      if(!response.ok)throw new Error((await response.json().catch(()=>({})))?.error??`HTTP ${response.status}`);
      const value=await response.json() as {id?:number;city?:string};
      if(value.id!==1||typeof value.city!=='string'||!value.city||response.headers.get('X-Profile-Source')!=='direct'||response.headers.get('X-DB-Queries')!=='1')throw new Error(t('Current profile could not be confirmed','Текущий профиль не подтверждён'));
      setCity(value.city);
    }catch(e){setCity(undefined);setError(message(e));}finally{endBusy();}
  }
  async function update(){
    if(locked||!city||!newCity.trim()||newCity.trim()===city)return;
    const requested=newCity.trim(),expected=city;
    startBusy();setReport(undefined);
    try{
      const response=await fetch('/api/v1/benchmark/profile-freshness',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({city:requested,expected_city:expected})});
      const result:unknown=await response.json();
      if(!isReport(result)){
        const errorBody=result as {error?:string}|null;
        throw new Error(errorBody?.error??`HTTP ${response.status}`);
      }
      setReport(result);
      if(result.mutation_state==='applied')setCity(result.requested_city);
      else if(result.mutation_state==='unknown'||result.issue==='expected_city_changed')setCity(undefined);
      else setCity(result.previous_city??expected);
      if(result.mutation_state==='applied')setNewCity('');
    }catch(e){
      setCity(undefined);
      setError(t('The update result is not confirmed. Read the current city before taking another action.','Результат изменения не подтверждён. Перечитайте текущий город перед новым действием.')+' '+message(e));
    }finally{endBusy();}
  }
  return <details className="bench-disclosure freshness-disclosure">
    <summary><span><ShieldCheck size={16} aria-hidden="true"/>{t('Verify cache freshness','Проверка актуальности кэша')}</span><small>{t('Demo profile #1','Демо-профиль #1')}</small></summary>
    <div className="freshness-panel">
      <p className="freshness-intro">{t('Read the current city, then explicitly change this synthetic profile. The profile service verifies both views before and after the edit. The city is retained until you change it back. This is separate from the load test, not a slave-region freshness guarantee.','Прочитайте текущий город, затем явно измените этот синтетический профиль. Сервис проверит обе версии до и после изменения. Город сохранится, пока вы не вернёте его обратно. Это отдельная проверка, не нагрузочный тест и не гарантия свежести в slave.')}</p>
      <div className="freshness-controls">
        <div className="freshness-current"><Database size={18} aria-hidden="true"/><div><small>{t('Current observed city','Текущий наблюдаемый город')}</small><strong>{city??'—'}</strong></div><button type="button" className="button" disabled={locked} onClick={()=>{void readCurrent();}}><RefreshCw size={15} aria-hidden="true"/>{t('Read city','Прочитать город')}</button></div>
        <form onSubmit={event=>{event.preventDefault();void update();}}>
          <label htmlFor={id}>{t('New city for profile #1','Новый город профиля #1')}<input ref={input} id={id} value={newCity} maxLength={100} disabled={locked||city===undefined} onChange={event=>setNewCity(event.target.value)} placeholder={t('Enter a different city','Введите другой город')}/></label>
          <button type="submit" className="primary" disabled={locked||!city||!newCity.trim()||newCity.trim()===city}>{t('Change city and verify','Изменить город и проверить')}</button>
        </form>
      </div>
      {busy&&<div className="quiet-banner" role="status">{t('Waiting for real profile requests…','Ожидаем реальные запросы профиля…')}</div>}
      {error&&<Problem>{error}</Problem>}
      {report&&<><FreshnessEvidence report={report}/>{report.previous_city&&city!==undefined&&city!==report.previous_city&&<button type="button" className="button" disabled={locked} onClick={()=>{setNewCity(report.previous_city!);input.current?.focus();}}>{t('Prepare original city','Подставить исходный город')}: {report.previous_city}</button>}</>}
    </div>
  </details>;
}
