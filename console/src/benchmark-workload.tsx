import { useState } from 'react';
import { Check, Copy, Fingerprint, Layers3 } from 'lucide-react';
import { useI18n, type Translate } from './i18n';

export const patterns=['hot','uniform','distinct'] as const;
export type AccessPattern=typeof patterns[number];
export interface WorkloadPlan {
  readonly saturation_pool?: boolean;
  readonly operation_plan_sha256?:string; readonly planned_reads?:number; readonly planned_writes?:number; readonly trace_version:string; readonly access_pattern:AccessPattern;
  readonly requests:number; readonly unique_profiles:number; readonly repeat_requests:number;
  readonly hot_requests:number; readonly trace_sha256:string;
}
export function patternName(pattern:AccessPattern|undefined,t:Translate):string {
  return ({hot:t('Popular profiles','Популярные профили'), uniform:t('Uniform selection','Все профили поровну'), distinct:t('Distinct IDs','Без повторов')})[pattern??'hot'];
}
export function patternRule(pattern:AccessPattern|undefined,t:Translate):string {
  return ({hot:t('80% of draws from 100 popular profiles, 20% from the remaining seeded profiles.','80% запросов к 100 популярным профилям, 20% — к остальным.'),
    uniform:t('Equal probability for all seeded profiles except the manual profile.','У каждого профиля одинаковый шанс, кроме отдельного профиля для ручной проверки.'),
    distinct:t('No repeated profile within a phase; every phase replays the same IDs.','Без повторов внутри этапа; каждый этап повторяет те же ID.')})[pattern??'hot'];
}
/** This describes planned profile IDs, not observed cache hits. */
export function WorkloadPlanSummary({plan,active=false}:{plan:WorkloadPlan;active?:boolean}) {
  const {t,locale}=useI18n();
  const [copy,setCopy]=useState<'ready'|'copied'|'failed'>('ready');
  const number=(n:number)=>n.toLocaleString(locale);
  const fraction=plan.requests>0?Math.max(0,Math.min(1,plan.unique_profiles/plan.requests)):0;
  return <details className="workload-plan-summary">
    <summary><span className="workload-plan-name"><Fingerprint size={16} aria-hidden="true"/><strong>{active?t('Frozen workload plan','Зафиксированный план'):t('Recorded workload plan','Записанный план')}</strong><small>{patternName(plan.access_pattern,t)}</small></span>
      <span className="workload-plan-short"><b>{number(plan.unique_profiles)}</b> {t('unique','уникальных')} · <b>{number(plan.repeat_requests)}</b> {t('repeats','повторов')} <code title={plan.trace_sha256}>#{plan.trace_sha256.slice(0,10)}</code></span>
    </summary>
    <div className="workload-plan-content">
      <div className="workload-plan-distribution">
        <h3><Layers3 size={15} aria-hidden="true"/>{plan.saturation_pool?t('Reusable profile ID pool','Кольцо ID профилей'):t('Planned profile IDs per phase','План ID профилей на этап')}</h3>
        <div className="workload-stacked-bar" aria-hidden="true"><i style={{transform:`scaleX(${fraction})`}}/></div>
        <div className="workload-plan-legend"><span><i/>{t('Distinct profiles','Уникальные профили')} <b>{number(plan.unique_profiles)}</b></span><span><i/>{t('Repeated selections','Повторные выборы')} <b>{number(plan.repeat_requests)}</b></span></div>
        <small>{t('This is the request sequence, not a predicted or measured cache hit rate.','Это последовательность запросов, а не прогноз или замер попаданий в кэш.')}</small>
      </div>
      <dl className="workload-fingerprint">
        <div><dt>{plan.saturation_pool?t('Profile IDs in pool','ID в кольце профилей'):t('Requests per phase','Запросов за этап')}</dt><dd>{number(plan.requests)}</dd></div>
        <div><dt>{t('Selections from IDs 2–101','Выборов ID 2–101')}</dt><dd>{number(plan.hot_requests)}</dd></div>
        <div><dt>{t('Generator protocol','Протокол генератора')}</dt><dd>{plan.trace_version}</dd></div>
        {plan.operation_plan_sha256&&<><div><dt>{t("Planned HTTP GET / PUT","План HTTP GET / PUT")}</dt><dd>{number(plan.planned_reads??0)} / {number(plan.planned_writes??0)}</dd></div><div><dt>{t("Method, ID and schedule","Метод, ID и расписание")}</dt><dd><code>{plan.operation_plan_sha256}</code></dd></div></>}<div><dt>SHA-256 · ID</dt><dd className="workload-copy"><code>{plan.trace_sha256}</code><button type="button" aria-label={t('Copy trace fingerprint','Копировать отпечаток')} title={t('Copy trace fingerprint','Копировать отпечаток')} onClick={()=>{void navigator.clipboard.writeText(plan.trace_sha256).then(()=>setCopy('copied'),()=>setCopy('failed'));}}>{copy==='copied'?<Check size={14} aria-hidden="true"/>:<Copy size={14} aria-hidden="true"/>}</button><small role="status">{copy==='copied'?t('Copied','Скопировано'):copy==='failed'?t('Could not copy','Не удалось скопировать'):''}</small></dd></div>
      </dl>
      <p>{patternRule(plan.access_pattern,t)} {plan.saturation_pool?t('Each phase cycles through the same bounded ID pool; the number of operations is measured and may differ.','Каждый этап проходит по одному кольцу ID, но число операций измеряется и может отличаться.'):t('All three paths replay the exact ordered IDs. A new random cache namespace keeps the cold phase empty and can change shard placement between runs.','Все три пути повторяют точную последовательность ID. Новое случайное пространство ключей обеспечивает холодный кэш и может изменить размещение по шардам между прогонами.')}</p>
    </div>
  </details>;
}
