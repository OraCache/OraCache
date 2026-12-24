import type { Language } from './i18n';
import { useI18n } from './i18n';
import { useState } from 'react';
import { Link, useSearchParams } from 'react-router';
import { Box, Clipboard, Network, Pause, Play, RefreshCw, Terminal } from 'lucide-react';
import { useQuery } from './api';
import type { Container } from './api';
import type { ClusterProps } from './cluster';
import { Badge, bytes, clock, Details, Empty, Heading, Panel, Problem, SourceNotice, Table } from './ui';
import { ServiceArchitecture } from './service-architecture';

interface Inspection {
  readonly state: { readonly StartedAt: string; readonly ExitCode: number; readonly OOMKilled: boolean };
  readonly networks: Readonly<Record<string, { readonly IPAddress: string; readonly Aliases: readonly string[] | null }>>;
  readonly ports: Readonly<Record<string, readonly { readonly HostIP: string; readonly HostPort: string }[] | null>> | null;
  readonly cpu_nanos: number;
  readonly memory_limit: number;
  readonly restart: string;
  readonly mounts: readonly { readonly Type: string; readonly Name: string; readonly Destination: string; readonly RW: boolean }[] | null;
}
interface Stats { readonly memory_bytes: number; readonly memory_limit: number; readonly cpu_percent: number | null; readonly processes: number; }
interface NetworkResource { readonly Id: string; readonly Name: string; readonly Driver: string; readonly Scope: string; readonly Internal: boolean; readonly IPAM: { readonly Config: readonly { readonly Subnet: string; readonly Gateway: string }[] }; }
interface VolumeResource { readonly Name: string; readonly Driver: string; readonly Scope: string; readonly CreatedAt: string; }
interface LogLine { readonly stream: string; readonly text: string; }

export function category(item: Container): string {
  if (item.managed || /^(?:[ab]|node)-\d+$/.test(item.service) || /^region-[a-z]+-s\d+-n\d+$/.test(item.service)) return 'Storage Node';
  if (item.service.startsWith('api-gateway') || /^gw-region-/.test(item.service)) return 'API Gateway';
  if (item.service === 'cp-api') return 'Control Plane';
  if (item.service === 'oracache-profiles') return 'Profile Demo';
  if (item.service === 'oracache-load') return 'Load Generator';
  if (item.service === 'postgres') return 'PostgreSQL';
  if (item.service === 'oracache-network' || item.image.includes('toxiproxy')) return 'Network Emulator';
  if (item.service === 'prometheus') return 'Prometheus';
  if (item.service === 'grafana') return 'Grafana';
  if (item.service.includes('grpcui')) return 'grpcui';
  if (item.service.includes('provisioner')) return 'Docker Provisioner';
  if (item.service.includes('console')) return 'Console Backend';
  return item.service || 'Unclassified';
}
const modules: Readonly<Record<string, readonly string[]>> = {
  'Storage Node': ['gRPC cache service', 'Raft transport and membership', 'Versioned Store', 'Embedded CP Agent', 'Replication Sender or Receiver'],
  'API Gateway': ['CacheGateway gRPC', 'MembershipAdmin forwarding', 'Control Plane poller', 'Regional routing map'],
  'Control Plane': ['GetConfig and ReportHeartbeat', 'StateStore', 'Storage discovery endpoint'],
  'Prometheus': ['HTTP Service Discovery', 'Scrape engine and recording rules'],
  'Grafana': ['OraCache dashboards', 'Prometheus datasource'],
  'Console Backend': ['HTTP API and web assets', 'Lifecycle Controller'],
  'Docker Provisioner': ['Unix socket adapter', 'Scoped inventory and node templates'],
  'grpcui': ['Upstream gRPC browser', 'Static OraCache descriptors'],
  'Profile Demo': ['Profile HTTP API', 'Cache-aside client', 'PostgreSQL queries'],
  'Load Generator': ['Bounded HTTP load', 'Replication delivery probe'],
  'PostgreSQL': ['Synthetic profile dataset', 'Statement statistics'],
  'Network Emulator': ['TCP proxy links', 'Configurable added RTT'],
};

const descriptions: Readonly<Record<string, string>> = {
  "Storage Node": "Узел хранения",
  "API Gateway": "API-шлюз",
  "Control Plane": "Управляющий сервис (CP)",
  "Console Backend": "Сервер консоли",
  "Docker Provisioner": "Управление контейнерами Docker",
  "Unclassified": "Без категории",
  "Profile Demo": "Демо-сервис профилей",
  "Load Generator": "Генератор нагрузки",
  "Network Emulator": "Эмулятор сети",
  "Profile HTTP API": "HTTP API профилей",
  "Cache-aside client": "Клиент cache-aside",
  "PostgreSQL queries": "Запросы PostgreSQL",
  "Bounded HTTP load": "Ограниченная HTTP-нагрузка",
  "Replication delivery probe": "Проверка межрегиональной доставки",
  "Synthetic profile dataset": "Тестовые данные профилей",
  "Statement statistics": "Статистика SQL-запросов",
  "TCP proxy links": "TCP-прокси между сервисами",
  "Configurable added RTT": "Настраиваемая дополнительная RTT",
  "gRPC cache service": "gRPC-сервис кэша",
  "Raft transport and membership": "Обмен сообщениями и состав группы Raft",
  "Versioned Store": "Версионное хранилище",
  "Embedded CP Agent": "Встроенный агент CP",
  "Replication Sender or Receiver": "Отправитель или получатель репликации",
  "CacheGateway gRPC": "gRPC-сервис CacheGateway",
  "MembershipAdmin forwarding": "Пересылка вызовов MembershipAdmin",
  "Control Plane poller": "Опрос управляющего сервиса",
  "Regional routing map": "Таблица маршрутов региона",
  "GetConfig and ReportHeartbeat": "Методы GetConfig и ReportHeartbeat",
  "StateStore": "Хранилище состояния (StateStore)",
  "Storage discovery endpoint": "Обнаружение узлов хранения",
  "HTTP Service Discovery": "Обнаружение сервисов по HTTP",
  "Scrape engine and recording rules": "Сбор метрик и правила агрегации",
  "OraCache dashboards": "Панели OraCache",
  "Prometheus datasource": "Источник данных Prometheus",
  "HTTP API and web assets": "HTTP API и ресурсы веб-интерфейса",
  "Lifecycle Controller": "Управление жизненным циклом",
  "Unix socket adapter": "Адаптер Unix-сокета",
  "Scoped inventory and node templates": "Инвентаризация проекта и шаблоны узлов",
  "Upstream gRPC browser": "Веб-клиент gRPC",
  "Static OraCache descriptors": "Статические дескрипторы OraCache",
};
const localized = (name: string, lang: Language) => lang === 'ru' ? descriptions[name] ?? name : name;

export function InfrastructurePage({ snapshot }: ClusterProps) {
  const { t, lang } = useI18n();
  const [params, setParams] = useSearchParams();
  const views = { containers: t('containers', 'Контейнеры'), networks: t('networks', 'Сети'), volumes: t('volumes', 'Тома') };
  const tab = params.get('tab') ?? 'containers';
  const id = params.get('id') ?? '';
  const [filter, setFilter] = useState('');
  const containers = snapshot?.containers ?? [];
  const matching = containers.filter(item => [item.name, item.service, category(item), localized(category(item), lang)].join(' ').toLowerCase().includes(filter.trim().toLowerCase()));
  const selected = containers.find(container => container.id === id);
  const networks = useQuery<readonly NetworkResource[]>(tab === 'networks' && snapshot?.docker === 'connected' ? '/infrastructure/networks' : undefined, 8000);
  const volumes = useQuery<readonly VolumeResource[] | null>(tab === 'volumes' && snapshot?.docker === 'connected' ? '/infrastructure/volumes' : undefined, 8000);
  return <>
    <Heading title={t("Infrastructure Explorer", "Инфраструктура")} caption={t("Project-scoped inventory from Docker Engine", "Контейнеры, сети и тома проекта по данным Docker Engine")} icon={<Box size={26} />} />
    <div className="segments section-tabs" role="group" aria-label={t("Infrastructure views", "Разделы инфраструктуры")}>{(['containers', 'networks', 'volumes'] as const).map(item =>
      <button aria-pressed={item === tab} key={item} onClick={() => setParams(item === 'containers' ? {} : { tab: item })}>{views[item]}</button>)}</div>
    <SourceNotice source="Docker" state={snapshot?.docker}>{t("Container, network and volume inventory is deliberately unavailable in this read-only connection.", "Просмотр контейнеров, сетей и томов недоступен в этом профиле без доступа к Docker.")}</SourceNotice>
    {tab === 'networks' ? <Panel title={t("Networks", "Сети")}><Table heads={[t("Name", "Название"), t("Driver", "Драйвер"), t("Scope", "Область действия"), t("Subnets", "Подсети"), t("Internet access", "Доступ в интернет")]}>
      {networks.data?.map(item => <tr key={item.Id}><td>{item.Name}</td><td>{item.Driver}</td><td>{item.Scope}</td><td>{item.IPAM.Config?.map(entry => entry.Subnet).join(', ')}</td><td>{item.Internal ? t("Internal", "Только внутри сети") : t("External routing enabled", "Внешняя маршрутизация включена")}</td></tr>)}
    </Table>{snapshot?.docker === 'disabled' && <Empty>{t("Network inventory is not enabled.", "Инвентаризация сетей не настроена.")}</Empty>}{!networks.error && networks.data?.length === 0 && <Empty>{t('No project networks reported.', 'У проекта нет сетей.')}</Empty>}{networks.error && <Problem>{t('Network list unavailable:', 'Не удалось получить список сетей:')} {networks.error}</Problem>}</Panel> : tab === 'volumes' ? <Panel title={t("Volumes", "Тома")}>
      <Table heads={[t("Name", "Название"), t("Driver", "Драйвер"), t("Scope", "Область действия"), t("Created", "Создан")]}>{volumes.data?.map(item => <tr key={item.Name}><td>{item.Name}</td><td>{item.Driver}</td><td>{item.Scope}</td><td>{item.CreatedAt}</td></tr>)}</Table>
      {volumes.error && <Problem>{t('Volume list unavailable:', 'Не удалось получить список томов:')} {volumes.error}</Problem>}
      {snapshot?.docker === 'disabled' && <Empty>{t("Volume inventory is not enabled.", "Инвентаризация томов не настроена.")}</Empty>}{!volumes.error && volumes.data?.length === 0 && <Empty>{t("No project volumes reported.", "У проекта нет томов.")}</Empty>}
    </Panel> : <div className={selected ? 'inventory-layout' : ''}>
      <Panel title={`${t('Containers', 'Контейнеры')} (${containers.length})`} icon={<Box size={17} />} action={<input aria-label={t("Filter containers", "Поиск контейнеров")} placeholder={t("Filter containers", "Найти контейнер")} value={filter} onChange={e => setFilter(e.target.value)} />}>
        {containers.length === 0 ? <Empty>{snapshot?.docker === 'disabled' ? t("Docker inventory is not configured.", "Инвентаризация Docker не настроена.") : t("No containers reported.", "Контейнеры проекта не обнаружены.")}</Empty> : matching.length === 0 ? <Empty>{t('No matching containers.', 'Контейнеры не найдены по этому запросу.')}</Empty> : <Table heads={[t("Name / Service", "Имя / сервис"), t("State", "Состояние"), t("Ports", "Порты"), t("Networks", "Сети")]}>
          {matching.map(item =>
            <tr key={item.id} className={item.id === id ? 'selected-row' : ''}><td><button className="link-button" onClick={() => setParams({ id: item.id })}>{item.name}</button>
              <small>{localized(category(item), lang)}{item.managed && t(" · managed", " · управляемый")}</small></td><td><Badge label={item.state} /><small>{item.status}</small></td>
              <td className="mono">{item.ports?.join(', ') || '—'}</td><td>{item.networks?.join(', ') || '—'}</td></tr>)}</Table>}
      </Panel>
      {selected && <ContainerInspector item={selected} close={() => setParams({})} />}
    </div>}
  </>;
}

function ContainerInspector({ item, close }: { item: Container; close: () => void }) {
  const { t, lang, locale } = useI18n();
  const target = `/infrastructure/containers/${item.id}`;
  const inspection = useQuery<Inspection>(target + '/inspect', 10000);
  const stats = useQuery<Stats>(item.state === 'running' ? target + '/stats' : undefined, 12000);
  const detail = inspection.data;
  return <Panel title={t("Container Inspector", "Сведения о контейнере")} action={<button onClick={close}>{t("Close", "Закрыть")}</button>}>
    <div className="panel-body"><strong className="break">{item.name}</strong><Details rows={[
      [t("Image", "Образ"), item.image], [t("Process state", "Состояние процесса"), <Badge label={item.state} />], [t("Started", "Запущен"), clock(detail?.state.StartedAt, locale)],
      [t("Exit code", "Код выхода"), detail?.state.ExitCode], [t("Restart policy", "Правило перезапуска"), detail?.restart], ['CPU', stats.data?.cpu_percent == null ? undefined : `${stats.data.cpu_percent.toLocaleString(locale, { minimumFractionDigits: 2, maximumFractionDigits: 2 })}%`],
      [t("Memory used", "Занято памяти"), bytes(stats.data?.memory_bytes, locale)], [t("Container memory cap", "Лимит памяти"), detail?.memory_limit ? bytes(detail.memory_limit, locale) : t("Not set", "Не задан")],
      [t("Process count", "Процессов"), stats.data?.processes], [t("Networks", "Сети"), detail && Object.entries(detail.networks).map(([name, net]) => <div key={name}>{name} · {net.IPAddress || t("no address", "без адреса")}</div>)],
      [t("Bindings", "Проброс портов"), detail?.ports && Object.entries(detail.ports).map(([name, bindings]) => <div key={name}>{name} {bindings?.map(binding => `→ ${binding.HostIP}:${binding.HostPort}`).join(', ')}</div>)],
      [t("Volumes", "Тома"), detail?.mounts?.map(entry => <div key={entry.Destination}>{entry.Name || entry.Type} → {entry.Destination} ({entry.RW ? 'rw' : 'ro'})</div>)],
      [t("Modules", "Компоненты"), modules[category(item)]?.map(part => localized(part, lang)).join(', ')],
    ]} />
    {(inspection.error || stats.error) && <Problem>{t('Container data unavailable:', 'Не удалось загрузить данные контейнера:')} {inspection.error || stats.error}</Problem>}
    <Link className="button subtle" to={`/logs?id=${item.id}`}><Terminal size={15} />{t("View Logs", "Открыть журнал")}</Link></div>
  </Panel>;
}

export function LogsPage({ snapshot }: ClusterProps) {
  const { t } = useI18n();
  const [params, setParams] = useSearchParams();
  const [tail, setTail] = useState('150');
  const [stream, setStream] = useState('');
  const [live, setLive] = useState(false);
  const [query, setQuery] = useState('');
  const [level, setLevel] = useState('');
  const [format, setFormat] = useState(false);
  const [clipboard, setClipboard] = useState('');
  const containers = snapshot?.containers ?? [];
  const id = params.get('id') ?? containers[0]?.id ?? '';
  const logs = useQuery<readonly LogLine[]>(id && snapshot?.docker === 'connected' ? `/infrastructure/containers/${id}/logs?tail=${tail}&stream=${stream}` : undefined, live ? 3000 : 0);
  const filtered = (logs.data ?? []).filter(line => line.text.toLowerCase().includes(query.toLowerCase()) &&
    (!level || line.text.includes(`"level":"${level}"`)));
  const display = (line: string): string => {
    if (!format) return line;
    const start = line.indexOf('{');
    if (start === -1) return line;
    try { return line.slice(0, start) + '\n' + JSON.stringify(JSON.parse(line.slice(start)), null, 2) + '\n'; } catch { return line; }
  };
  return <>
    <Heading title={t("Container Logs", "Журналы контейнеров")} caption={t("Bounded stdout and stderr from Docker Engine", "Последние строки stdout и stderr по данным Docker Engine")} icon={<Terminal size={24} />} />
    <SourceNotice source="Docker" state={snapshot?.docker}>{t("Container logs require the scoped Docker provider. Application and benchmark metrics remain available independently.", "Журналы контейнеров требуют подключения провайдера Docker. Метрики приложения и бенчмарка доступны независимо.")}</SourceNotice>
    <Panel title={t("Log viewer", "Просмотр журналов")} action={<div className="row"><button disabled={!id} onClick={() => setLive(!live)}>{live ? <Pause size={15} /> : <Play size={15} />}{live ? t("Pause", "Приостановить") : t("Live tail", "Следить за журналом")}</button>
      <button aria-label={t("Reload logs", "Обновить журнал")} disabled={!id} onClick={logs.refresh}><RefreshCw size={15} /></button>
      <button onClick={() => { void navigator.clipboard.writeText(filtered.map(line => line.text).join('')).then(() => setClipboard('Copied'), () => setClipboard('Copy failed')); }} disabled={filtered.length === 0}><Clipboard size={15} />{t("Copy", "Скопировать")}</button>
      <span className="muted" role="status">{clipboard === 'Copied' ? t('Copied', 'Скопировано') : clipboard ? t('Copy failed', 'Не удалось скопировать') : ''}</span></div>}>
      <div className="log-toolbar">
        <label>{t("Container", "Контейнер")}<select value={id} onChange={e => { setParams({ id: e.target.value }); setClipboard(''); }}>
          {containers.length === 0 && <option value="">{t("No containers", "Нет контейнеров")}</option>}{containers.map(item => <option key={item.id} value={item.id}>{item.name}</option>)}</select></label>
        <label>{t("Tail", "Последние строки")}<select value={tail} onChange={e => setTail(e.target.value)}>{['50', '150', '300', '500'].map(n => <option key={n}>{n}</option>)}</select></label>
        <label>{t("Stream", "Поток")}<select value={stream} onChange={e => setStream(e.target.value)}><option value="">{t("Both", "Оба")}</option><option>stdout</option><option>stderr</option></select></label>
        <label>{t("Level", "Уровень")}<select value={level} onChange={e => setLevel(e.target.value)}><option value="">{t("All", "Все")}</option>{['DEBUG','INFO','WARN','ERROR'].map(value => <option key={value}>{value}</option>)}</select></label>
        <label className="grow">{t("Find in logs", "Поиск в журнале")}<input placeholder={t("Filter loaded lines", "Поиск по загруженным строкам")} value={query} onChange={e => setQuery(e.target.value)} /></label>
        <label className="checkbox"><input type="checkbox" checked={format} onChange={e => setFormat(e.target.checked)} />{t("Format JSON", "Форматировать JSON")}</label>
      </div>
      {logs.error ? <Problem>{t('Could not load logs:', 'Не удалось загрузить журнал:')} {logs.error}</Problem> : <pre className="logs" aria-label={t("Container log output", "Журнал контейнера")}>
        {filtered.length === 0 ? snapshot?.docker === 'disabled' ? t("Docker log access is not configured.", "Доступ к журналам Docker не настроен.") : t("No matching log lines.", "Подходящих строк не найдено.") : filtered.map((line, index) => <span key={index} className={`log-line ${line.stream}`}><small>{line.stream}</small>{display(line.text)}</span>)}
      </pre>}
    </Panel>
  </>;
}

export function ServicesPage({ snapshot, config }: ClusterProps) {
  const { t, lang } = useI18n();
  const observed = snapshot?.containers ?? [];
  const names = Object.keys(modules).filter(name=>!['Profile Demo','Load Generator','PostgreSQL','Network Emulator'].includes(name)||config?.benchmark_enabled||observed.some(item=>category(item)===name));
  const unknown=observed.filter(item=>!names.includes(category(item)));
  return <>
    <Heading title={t("Services & Components", "Сервисы и компоненты")} caption={t("OraCache architecture and observed Docker processes", "Архитектура OraCache и работающие процессы Docker")} icon={<Network size={25} />} />
    <ServiceArchitecture snapshot={snapshot} benchmarkAvailable={config?.benchmark_enabled}/>
    <SourceNotice source="Docker" state={snapshot?.docker}>{t("Architecture descriptions are available; process observations require Docker inventory.", "Описание архитектуры доступно; для наблюдения процессов требуется инвентаризация Docker.")}</SourceNotice>
    <div className="service-grid">
      {names.map(name => <Panel key={name} title={localized(name, lang)} icon={<Box size={17} />}>
        <div className="panel-body">
          <ul className="module-list">{modules[name]?.map(part => <li key={part}>{localized(part, lang)}</li>)}</ul>
          <div className="muted">{t("Observed containers", "Найденные контейнеры")}</div>
          <div className="row">{observed.filter(item => category(item) === name).map(item => <Link className="button" key={item.id} to={`/containers?id=${item.id}`}>{item.service} <Badge label={item.state} /></Link>)}</div>
          {observed.every(item => category(item) !== name) && <small className="muted">{snapshot?.docker === 'disabled' ? t("Inventory not configured.", "Инвентаризация не настроена.") : t("No matching process observed.", "Соответствующих процессов не обнаружено.")}</small>}
        </div>
      </Panel>)}
      {unknown.length>0&&<Panel title={t('Other observed services','Другие найденные сервисы')} icon={<Box size={17}/>}><div className="panel-body row">{unknown.map(item=><Link className="button" key={item.id} to={`/containers?id=${item.id}`}>{item.service||item.name}<Badge label={item.state}/></Link>)}</div></Panel>}
    </div>
  </>;
}
