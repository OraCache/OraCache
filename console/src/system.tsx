import { profileNameText, useI18n } from './i18n';
import { Link } from 'react-router';
import { ArrowRight, ChartNoAxesCombined, CodeXml, Database, ExternalLink, Settings } from 'lucide-react';
import type { ClusterProps } from './cluster';
import { useQuery } from './api';
import type { Run } from './benchmark';
import { OutboxOverview, ReplicationProbeOverview, latestReplicationRun } from './replication-overview';
import { Badge, Details, GrafanaLink, Heading, Panel, SourceNotice, Table } from './ui';

export function ReplicationPage({ snapshot, config }: ClusterProps) {
  const { t } = useI18n();
  const history=useQuery<readonly Run[]>(config?.benchmark_enabled?'/benchmark/runs/history':undefined,8000);
  return <>
    <Heading title={t("Cross-region Replication", "Межрегиональная репликация")} caption={t("Observed delivery and source-leader outbox samples", "Наблюдаемая доставка и очередь отправки лидеров")} action={<Link className="button subtle" to="/data">{t("Compare a key", "Сравнить ключ")}<ArrowRight size={15} /></Link>} />
    {config?.benchmark_enabled&&<ReplicationProbeOverview run={latestReplicationRun(history.data)} loading={!history.data&&!history.error} error={history.error} regionCount={snapshot?.config?.regions?.length}/>}
    <SourceNotice source="Prometheus" state={snapshot?.monitoring}>{t("This profile does not collect continuous outbox metrics. Benchmark replication can still measure real regional delivery.", "Этот профиль не собирает постоянные метрики outbox. В тесте репликации можно измерить реальную межрегиональную доставку.")}</SourceNotice>
    <OutboxOverview snapshot={snapshot} config={config}/>
  </>;
}

export function GrafanaPage({ snapshot, config }: ClusterProps) {
  const { t } = useI18n();
  return <><Heading title="Grafana" caption={t("Operational dashboards and historical metrics", "Панели мониторинга и история метрик")} icon={<ChartNoAxesCombined size={26} />} action={<GrafanaLink config={config} />} />
    {config?.grafana&&snapshot?.grafana==='unmonitored'?<div className="quiet-banner" role="status">{t('A Grafana address is configured; its health probe is not configured. Dashboard access has not been verified.','Адрес Grafana задан, но проверка состояния не настроена. Доступность панели не подтверждена.')}</div>:<SourceNotice source="Grafana" state={snapshot?.grafana}>{t("This connection profile does not include a monitoring dashboard.", "В этом профиле не подключена панель мониторинга.")}</SourceNotice>}
    <Panel title={t("Monitoring connections", "Подключения мониторинга")}><div className="panel-body">
      <Details rows={[
        ['Prometheus', <Badge label={snapshot?.monitoring ?? 'Connecting'} />],
        ['Grafana', <Badge label={snapshot?.grafana ?? 'Connecting'} />],
        [t("Dashboard template", "Шаблон панели"), 'OraCache MVP'], [t("Regional dashboard template", "Шаблон панели региона"), 'Raft Inspector'],
      ]} />
      <div className="row">{config?.regions.map(item => <GrafanaLink key={item.id} config={config} region={item.id} label={item.id} />)}{!config?.grafana&&config?.benchmark_enabled&&<Link to="/benchmark" className="button">{t('Open measured benchmark results','Открыть реальные замеры кэша')}<ArrowRight size={15}/></Link>}</div>
    </div></Panel></>;
}

export function GRPCPage({ config, documentation = false }: ClusterProps & { documentation?: boolean }) {
  const { t } = useI18n();
  return <>
    <Heading title={documentation ? t("API Documentation", "Документация API") : t("gRPC API Explorer", "Обозреватель gRPC API")} icon={<CodeXml size={25} />}
      caption={documentation ? t("Schemas and consistency contracts used by the console", "Схемы и гарантии согласованности, которые использует консоль") : t("Regional Gateway endpoints and configured gRPC tools", "Адреса региональных Gateway и доступные инструменты gRPC")} />
    {documentation ? <Panel title={t("OraCache protocols", "Протоколы OraCache")}><Table heads={[t("Service", "Сервис"), t("Operations", "Операции"), t("Contract", "Гарантии")]}>
      <tr><td>gateway.v1.CacheGateway</td><td>Get, Put, Delete, BatchGet, BatchPut</td><td>{t("Values are opaque bytes. Revisions are assigned by the master and transported as strings in JSON.", "Значения хранятся как последовательности байтов. Мастер назначает номера ревизий; в JSON они передаются строками.")}</td></tr>
      <tr><td>membership.v1.MembershipAdmin</td><td>GetMembership, ChangeMembership</td><td>{t("Membership changes apply in the selected regional group and use a stable operation ID.", "Состав реплик меняется в выбранной региональной группе. Идентификатор операции остаётся неизменным.")}</td></tr>
      <tr><td>controlplane.v1.ControlPlaneAPI</td><td>GetConfig, ReportHeartbeat</td><td>{t("The console reads live-view using GetConfig. Storage Nodes send heartbeats through their CP Agents.", "Консоль получает состояние кластера через GetConfig. Узлы хранения отправляют heartbeat через агенты Control Plane.")}</td></tr>
    </Table><div className="panel-body"><Link to="/grpc" className="button">{t("Open regional descriptors", "Открыть описания API регионов")}<ArrowRight size={16} /></Link></div></Panel> :
      <div className="two-up">{config?.regions.map(region => <Panel key={region.id} title={region.id} icon={<CodeXml size={18} />}>
        <div className="panel-body"><Details rows={[[ t("Gateway endpoint", "Адрес шлюза"), <code>{region.gateway}</code> ], [t("Methods", "Методы"), config.write_enabled ? 'Get, Put, Delete, BatchGet, BatchPut, GetMembership' : 'Get, BatchGet, GetMembership']]} />
          <div className="row">{region.grpcui ? <a className="button subtle" target="_blank" rel="noreferrer" href={`/grpcui/${region.id}/`}>{t("Open gRPC UI", "Открыть gRPC UI")}<ExternalLink size={15} /></a> : <Badge label={t("grpcui not configured","grpcui не настроен")} tone="neutral"/>}
            {!region.grpcui&&<Link className="button" to={`/data?region=${encodeURIComponent(region.id)}`}>{t('Open Data Explorer','Просмотр данных')}<ArrowRight size={14}/></Link>}<Link className="button" to="/api-docs">{t("API Documentation", "Документация API")}</Link></div>
        </div>
      </Panel>)}</div>}
  </>;
}

export type Theme = 'dark' | 'light' | 'system';
export function SettingsPage({ config, theme, changeTheme, profiles = false }: ClusterProps & {
  theme: Theme; changeTheme: (value: Theme) => void; profiles?: boolean;
}) {
  const { t, lang, setLang } = useI18n();
  const themeNames = { dark: t('dark', 'Тёмная'), light: t('light', 'Светлая'), system: t('system', 'Как в системе') };
  return <><Heading title={profiles ? t("Connection Profiles", "Профили подключения") : t("Settings", "Настройки")} icon={<Settings size={24} />}
    caption={profiles ? t("Server-configured endpoints for this console instance", "Адреса, заданные на сервере для этой консоли") : t("Display preferences and local connection capabilities", "Язык, оформление и возможности локального подключения")} />
    {!profiles && <Panel title={t("Appearance", "Оформление")} className="spaced"><div className="panel-body"><div className="segments" role="group" aria-label={t("Theme", "Тема")}>
      {(['dark', 'light', 'system'] as const).map(item => <button key={item} aria-pressed={theme === item} onClick={() => changeTheme(item)}>{themeNames[item]}</button>)}
    </div></div></Panel>}
    {!profiles && <Panel title={t('Language', 'Язык')} className="spaced"><div className="panel-body"><div className="segments" role="group" aria-label={t('Interface language', 'Язык интерфейса')}>
      {([ ['en', 'English'], ['ru', 'Русский'] ] as const).map(([code, label]) => <button type="button" key={code} lang={code} aria-pressed={lang === code} onClick={() => setLang(code)}>{label}</button>)}
    </div></div></Panel>}
    <Panel title={config ? profileNameText(config.profile, t) : t("Connection", "Подключение")} icon={<Database size={17} />}><div className="panel-body">
      <Details rows={[
        [t("Console version", "Версия консоли"), config?.version], [t("Cache and membership mutations", "Изменение кэша и состава реплик"), config ? config.write_enabled ? t("Enabled", "Разрешено") : t("Read only", "Только чтение") : undefined],
        [t("Docker mutations", "Изменения в Docker"), config ? config.docker_writes ? t("Enabled", "Разрешено") : t("Disabled", "Запрещено") : undefined],
        [t("Project network", "Сеть проекта"), config?.network], [t("Storage template", "Шаблон узла хранения"), config?.image],
        [t("Access model", "Модель доступа"), t("Intended for trusted local operators; binding is configured on the server", "Для доверенных локальных операторов; адрес прослушивания задаётся на сервере")],
      ]} />
      {config?.regions.map(item => <Details key={item.id} rows={[[item.id, <code>{item.gateway}</code>], [t("Configured coordinates", "Заданные координаты"), item.point?.join(', ')]]} />)}
      {!profiles && <Link className="button" to="/profiles">{t("Connection Profiles", "Профили подключения")}</Link>}
    </div></Panel>
  </>;
}
