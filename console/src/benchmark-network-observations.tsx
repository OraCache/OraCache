import {ChevronRight} from 'lucide-react';
import type {Run} from './benchmark';
import {networkCheckRows,networkEvidence,networkEvidenceLabel} from './benchmark-network-evidence';
import {useI18n} from './i18n';
import {Badge,Table} from './ui';

export function NetworkObservationBadge({run}:{run:Run}) {
  const {t}=useI18n();
  const status=networkEvidence(run);
  if(status==='legacy')return null;
  return <span className="topology-observation-badge" title={t('Proxy definitions checked at experiment boundaries, not measured ping or continuous monitoring.','Параметры прокси проверены на границах эксперимента, это не измеренный ping и не непрерывный мониторинг.')}><Badge label={networkEvidenceLabel(run,t)} tone={status==='verified'?'good':status==='failed'?'warn':'neutral'}/></span>;
}

export function NetworkObservations({run}:{run:Run}) {
  const {t,locale}=useI18n();
  const rows=networkCheckRows(run,t,value=>new Date(value).toLocaleString(locale));
  return <details className="topology-observation network-observation"><summary><strong><ChevronRight size={14} aria-hidden="true"/>{t('Network verification','Проверка сетевых настроек')}</strong>
    {rows.length?<NetworkObservationBadge run={run}/>:<Badge label={networkEvidenceLabel(run,t)} tone="neutral"/>}</summary>
    <p>{run.settings.scenario==='stress'?t('Native RPC traffic bypasses HTTP proxy paths. The zero added-delay configuration is checked at the experiment boundaries; this is not measured RTT or continuous monitoring.','Нативные RPC обходят HTTP-прокси. Нулевая добавленная задержка проверяется на границах эксперимента; это не измеренный RTT и не непрерывный мониторинг.'):run.settings.scenario==='replication'?t('Active TCP proxy definitions are checked after applying RTT, before cleanup and again after clearing delays. These are boundary checks, not measured RTT or continuous monitoring.','Активные параметры TCP-прокси проверяются после настройки RTT, перед очисткой и после сброса задержек. Это граничные проверки, не измеренный RTT и не непрерывный мониторинг.'):t('Active TCP proxy definitions are checked before and between measured phases, before cleanup, and against zero added delay after cleanup. These checks do not establish continuous stability or actual RTT.','Активные параметры TCP-прокси проверяются до и между этапами, перед очисткой и после сброса задержек до нуля. Это не непрерывный мониторинг и не фактический RTT.')}</p>
    {rows.length>0&&<Table label={t('Observed network checks','Наблюдения сетевых настроек')} heads={[t('Boundary','Граница'),t('Time','Время'),t('Status','Статус'),t('Verified proxies','Проверено прокси'),t('Details','Причина')]}>
      {rows.map((row,index)=><tr key={index}>{row.map((cell,i)=>i===0?<th scope="row" key={i}>{cell}</th>:<td key={i}>{cell}</td>)}</tr>)}
    </Table>}
  </details>;
}
