import type {Run} from './benchmark';
import type {Translate} from './i18n';

export interface NetworkCheck {
  readonly stage:string;
  readonly observed_at:string;
  readonly status:'matched'|'failed';
  readonly verified_proxies?:number;
  readonly error?:string;
}
export function networkEvidence(run:Run):'legacy'|'verified'|'failed'|'partial' {
  const checks=run.network_checks;
  if(!checks?.length)return 'legacy';
  if(checks.some(check=>check.status==='failed'))return 'failed';
  const expected=run.settings.scenario==='replication'||run.settings.scenario==='stress'?['applied','before_cleanup','cleared']:['applied','prepared','after_direct','after_cold','before_cleanup','cleared'];
  const count=checks[0]?.verified_proxies;
  return count!==undefined&&Number.isSafeInteger(count)&&count>=3&&checks.length===expected.length&&checks.every((check,i)=>
    check.stage===expected[i]&&check.status==='matched'&&Number.isFinite(Date.parse(check.observed_at))&&check.verified_proxies===count)?'verified':'partial';
}
export function networkEvidenceLabel(run:Run,t:Translate):string {
  const state=networkEvidence(run);
  return state==='verified'?t('WAN boundaries verified','WAN на границах проверена'):
    state==='failed'?t('WAN check failed','Проверка WAN не прошла'):
    state==='partial'?t('Partial WAN verification','Частичная проверка WAN'):
    t('WAN checks not recorded','Проверки WAN не записаны');
}
export function networkStageLabel(stage:string,t:Translate):string {
  return ({applied:t('After applying RTT','После настройки RTT'),prepared:t('After DB preparation','После подготовки БД'),after_direct:t('After direct phase','После прямого этапа'),after_cold:t('After cold phase','После холодного этапа'),before_cleanup:t('Before network cleanup','Перед очисткой сети'),cleared:t('After clearing RTT','После сброса RTT')} as Record<string,string>)[stage]??stage;
}
export function networkCheckRows(run:Run,t:Translate,formatTime:(value:string)=>string=value=>value):string[][] {
  return (run.network_checks??[]).map(check=>[networkStageLabel(check.stage,t),formatTime(check.observed_at),check.status==='matched'?t('Matched','Совпало'):t('Failed','Ошибка'),String(check.verified_proxies??'—'),check.error??'—']);
}
