import type { Translate } from './i18n';

export const modes = ['direct', 'cold', 'warm'] as const;
export type Phase = typeof modes[number];
export const phaseLabel = (m: Phase, t: Translate) => m === 'direct' ? t('Direct', 'Напрямую') : m === 'cold' ? t('Cold cache', 'Холодный кэш') : t('Warm cache', 'Прогретый кэш');

export function axisLimit(n:number): number {
  if (!(n > 0) || !Number.isFinite(n)) return 1;
  const unit = 10 ** Math.floor(Math.log10(n));
  return ([1,2,2.5,5,10].find(v=>v*unit >= n) ?? 10) * unit;
}
