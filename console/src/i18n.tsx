import { createContext, useContext, useEffect, useMemo, useState } from 'react';
import type { ReactNode } from 'react';

export type Language = 'en' | 'ru';
export type Translate = (en: string, ru: string) => string;
const languageKey = 'oracache-language';
export const english: Translate = (en) => en;
export const russian: Translate = (_en, ru) => ru;
interface I18n {
  lang: Language;
  locale: 'en-US' | 'ru-RU';
  t: Translate;
  setLang: (lang: Language) => void;
}
const fallback: I18n = { lang: 'en', locale: 'en-US', t: english, setLang: () => undefined };
const LanguageContext = createContext<I18n>(fallback);

function savedLanguage(): Language {
  if (typeof window === 'undefined') return 'en';
  try { return window.localStorage.getItem(languageKey) === 'ru' ? 'ru' : 'en'; }
  catch { return 'en'; }
}
export function I18nProvider({ children, initialLang }: { children: ReactNode; initialLang?: Language }) {
  const [lang, setLang] = useState<Language>(() => initialLang ?? savedLanguage());
  useEffect(() => {
    document.documentElement.lang = lang;
    try { window.localStorage.setItem(languageKey, lang); } catch { /* preference may be blocked */ }
  }, [lang]);
  const value = useMemo<I18n>(() => ({ lang, locale: lang === 'ru' ? 'ru-RU' : 'en-US', t: lang === 'ru' ? russian : english, setLang }), [lang]);
  return <LanguageContext.Provider value={value}>{children}</LanguageContext.Provider>;
}
export function useI18n() { return useContext(LanguageContext); }

// Translate a closed set of known machine-readable states for display only.
// IDs, error details, field names, resource names and unknown statuses stay intact.
const statuses: Readonly<Record<string, string>> = {
  connected: 'Подключено', connecting: 'Подключение', ready: 'Готов', running: 'В работе', healthy: 'Исправен',
  leader: 'Лидер', follower: 'Реплика', replica: 'Реплика', unspecified: 'Не указан', 'outgoing voter': 'Выбывающий участник', joint: 'Переходный состав', 'waiting for confirmation': 'Ожидание подтверждения', learner: 'Ученик', voter: 'Голосующая реплика',
  hit: 'Попадание (HIT)', miss: 'Промах (MISS)', direct: 'Напрямую', ok: 'ОК',
  completed: 'Завершено', done: 'Завершено', deleted: 'Удалено', failed: 'Сбой', error: 'Ошибка',
  unavailable: 'Недоступно', unobserved: 'Нет данных', disabled: 'Отключено', unknown: 'Неизвестно',
  stale: 'Устаревшие данные', degraded: 'Деградация', waiting: 'Ожидание', 'waiting for heartbeat': 'Ожидание heartbeat',
  starting: 'Запуск', stopped: 'Остановлено', dead: 'Недоступен', confirmed: 'Подтверждено', unconfirmed: 'Не подтверждено',
  conflict: 'Конфликт', version_not_found: 'Ревизия не найдена', too_large: 'Слишком большой объём', unconfigured: 'Не настроено', not_found: 'Не найдено', 'not found': 'Не найдено', idle: 'Готов к запуску',
  pending: 'Ожидание', queued: 'В очереди', rejected: 'Отклонено', cancelled: 'Отменено', canceled: 'Отменено',
  master: 'Ведущий', slave: 'Ведомый', enabled: 'Включено', unmonitored: 'Без мониторинга',
  readable: 'Чтение доступно', writable: 'Запись доступна', 'read only': 'Только чтение', 'read-only': 'Только чтение',
  region_role_master: 'Ведущий (master)', region_role_slave: 'Ведомый (slave)',
  warming_db: 'Прогрев PostgreSQL', cold: 'Холодный кэш', warm: 'Прогретый кэш',
};
export function statusText(value: string, lang: Language): string {
  return lang === 'ru' ? statuses[value.toLowerCase()] ?? value : value;
}
export function problemText(value: string, lang: Language): string {
  if (lang === 'en') return value;
  switch (value) {
    case 'Request failed': return 'Запрос не выполнен';
    case 'Failed to fetch': return 'Не удалось подключиться к сервису';
    case 'NetworkError when attempting to fetch resource.': return 'Ошибка сети при подключении к сервису';
    case 'Cache benchmark is not configured': return 'Стенд тестирования кэша не настроен';
    case 'Benchmark service unavailable': return 'Сервис тестирования недоступен';
    case 'Wait until the benchmark finishes': return 'Дождитесь завершения сравнения';
    case 'run is not active': return 'Этот прогон уже не выполняется';
    case 'run not found in history': return 'Прогон не найден в журнале';
    case 'invalid run ID': return 'Некорректный ID прогона';
    case 'Invalid benchmark run ID': return 'Некорректный ID прогона';
    case 'access_pattern must be hot, uniform or distinct': return 'Выберите допустимый режим доступа к ключам';
    case 'benchmark already running': return 'Сравнение уже запущено';
    case 'Invalid demo profile ID': return 'Некорректный ID демо-профиля';
    case 'Profile dependency could not complete request': return 'Кэш или база данных не смогли обработать запрос';
    case 'Profile not found': return 'Профиль не найден';
    default: return value; // preserve server diagnostics verbatim
  }
}

export function profileNameText(name: string, t: Translate): string {
  switch (name) {
    case 'Profile benchmark': return t(name, 'Тест профилей');
    case 'Profile topology benchmark': return t(name, 'Тест топологии');
    case 'Local Docker': return t(name, 'Локальный Docker');
    default: return name;
  }
}
