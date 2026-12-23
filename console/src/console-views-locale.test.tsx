import { renderToStaticMarkup } from 'react-dom/server';
import type { ReactNode } from 'react';
import { MemoryRouter } from 'react-router';
import { describe, expect, it } from 'vitest';
import { DataPage } from './data';
import { InfrastructurePage, LogsPage, ServicesPage } from './infrastructure';
import { I18nProvider } from './i18n';
import type { Language } from './i18n';
import { GRPCPage, ReplicationPage, SettingsPage } from './system';

const empty = { config: undefined, snapshot: undefined };
const view = (node: ReactNode, lang: Language = 'ru', path = '/') =>
  renderToStaticMarkup(<I18nProvider initialLang={lang}><MemoryRouter initialEntries={[path]}>{node}</MemoryRouter></I18nProvider>);

describe('localized console tools', () => {
  it('renders the Russian Data Explorer without translating protocol actions', () => {
    const html = view(<DataPage {...empty} />);
    for (const text of ['Данные кэша', 'Ключ кэша', 'Создать ключ', 'Ключи сеанса', 'Ревизия', 'Метаданные', 'Только чтение', '>GET<', '>PUT<', '>DELETE<']) expect(html).toContain(text);
    expect(html).not.toContain('Compare Regions');
    expect(view(<DataPage {...empty} />, 'en')).toContain('Compare Regions');
  });

  it('keeps protocols and service IDs readable in Russian API documentation', () => {
    const html = view(<GRPCPage {...empty} documentation />);
    for (const text of ['Гарантии', 'Документация API', 'gateway.v1.CacheGateway', 'Get, Put, Delete, BatchGet, BatchPut']) expect(html).toContain(text);
  });

  it('localizes monitoring, Docker views and their empty and connection states', () => {
    expect(view(<ReplicationPage {...empty} />)).toContain('Пока нет метрик репликации.');
    const inventory = view(<InfrastructurePage {...empty} />);
    for (const text of ['Контейнеры', 'Сети', 'Тома', 'Контейнеры проекта не обнаружены.']) expect(inventory).toContain(text);
    expect(view(<InfrastructurePage {...empty} />, 'ru', '/containers?tab=networks')).toContain('Подсети');
    expect(view(<LogsPage {...empty} />)).toContain('Подходящих строк не найдено.');
    expect(view(<ServicesPage {...empty} />)).toContain('Обмен сообщениями и состав группы Raft');
  });

  it('exposes accessible language and theme settings in either language', () => {
    const page = <SettingsPage {...empty} theme="dark" changeTheme={() => undefined} />;
    const ru = view(page), en = view(page, 'en');
    expect(ru).toContain('aria-label="Язык интерфейса"');
    expect(ru).toContain('lang="ru" aria-pressed="true"');
    expect(en).toContain('lang="en" aria-pressed="true"');
    expect(ru).toContain('Тёмная');
    expect(en).toContain('Settings');
    expect(view(<SettingsPage {...empty} theme="dark" changeTheme={() => undefined} profiles />)).not.toContain('aria-label="Язык интерфейса"');
  });
});
