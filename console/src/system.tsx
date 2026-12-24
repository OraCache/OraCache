import { profileNameText, useI18n } from './i18n';
import { Link } from 'react-router';
import { ArrowRight, ChartNoAxesCombined, CodeXml, Database, ExternalLink, Settings } from 'lucide-react';
import type { ClusterProps } from './cluster';
import { metric } from './api';
import { Badge, clock, Details, Empty, GrafanaLink, Heading, Panel, SourceNotice, Table } from './ui';

export function ReplicationPage({ snapshot, config }: ClusterProps) {
  const { t, locale } = useI18n();
  const discovered = snapshot?.metrics?.filter(item => item.metric.console_metric === 'oracache_replication_outbox_limit') ?? [];
  const links = Array.from(new Map(discovered.map(item => [`${item.metric.region}:${item.metric.target_region}:${item.metric.partition}`, item])).values());
  return <>
    <Heading title={t("Cross-region Replication", "Межрегиональная репликация")} caption={t("Asynchronous delivery and confirmed outbox samples", "Асинхронная доставка и измерения очереди отправки")} action={<Link className="button subtle" to="/data">{t("Compare a key", "Сравнить ключ")}<ArrowRight size={15} /></Link>} />
    <SourceNotice source="Prometheus" state={snapshot?.monitoring}>{t("This profile does not collect continuous outbox metrics. Benchmark replication can still measure real regional delivery.", "Этот профиль не собирает постоянные метрики outbox. В тесте репликации можно измерить реальную межрегиональную доставку.")}</SourceNotice>
    {config?.benchmark_enabled && <div className="quiet-banner"><Link to="/benchmark?scenario=replication">{t("Open the regional delivery benchmark", "Открыть тест межрегиональной доставки")} <ArrowRight size={14} aria-hidden="true"/></Link></div>}
    {!links.length && <Empty>{t("No replication series available.", "Пока нет метрик репликации.")}</Empty>}
    {links.map(item => {
      const { region, target_region: target, partition } = item.metric;
      if (!region || !target || partition === undefined) return null;
      const group = snapshot?.config?.partitions?.find(entry => entry.region === region && (entry.partition_id ?? 0) === Number(partition));
      const destination = snapshot?.config?.partitions?.find(entry => entry.region === target && (entry.partition_id ?? 0) === Number(partition));
      const leader = snapshot?.control === 'connected' && group?.readable ? group.leader_node_id : undefined;
      const labels = { target_region: target, partition };
      const pending = leader ? metric(snapshot, 'oracache_replication_outbox_pending', leader, region, labels)?.value[1] : undefined;
      const limit = leader ? metric(snapshot, 'oracache_replication_outbox_limit', leader, region, labels)?.value[1] : undefined;
      return <Panel className="spaced" key={`${region}:${target}:${partition}`} title={`${region} → ${target} · P${partition}`} icon={<ArrowRight size={17} />}
        action={<GrafanaLink config={config} region={region} partition={Number(partition)} label={t("Open metrics", "Открыть метрики")} />}>
        <div className="panel-body"><Details rows={[
          [t("Source leader", "Лидер исходного региона"), leader], [t("Destination leader", "Лидер целевого региона"), destination?.leader_node_id],
          [t("Destination route", "Маршрут назначения"), destination?.readable ? t("Readable", "Доступен для чтения") : t("Unavailable", "Недоступен")],
          [t("Pending changes", "В очереди на отправку"), pending], [t("Outbox limit", "Лимит очереди"), limit], [t("Observed sample", "Время замера"), clock(snapshot?.at, locale)],
        ]} />
        {limit && pending && <progress value={Number(pending)} max={Number(limit)} aria-label={t("Replication outbox occupancy", "Заполнение очереди репликации")} />}
        <div className="panel-note">{t("Pending changes are measured on the source leader. Compare a specific key to verify its regional delivery.", "Длину очереди измеряет лидер исходного региона. Сравните ключ в разных регионах, чтобы проверить доставку.")}</div></div>
      </Panel>;
    })}
  </>;
}

export function GrafanaPage({ snapshot, config }: ClusterProps) {
  const { t } = useI18n();
  return <><Heading title="Grafana" caption={t("Operational dashboards and historical metrics", "Панели мониторинга и история метрик")} icon={<ChartNoAxesCombined size={26} />} action={<GrafanaLink config={config} />} />
    <SourceNotice source="Grafana" state={snapshot?.grafana}>{t("This connection profile does not include a monitoring dashboard.", "В этом профиле не подключена панель мониторинга.")}</SourceNotice>
    <Panel title={t("Monitoring connections", "Подключения мониторинга")}><div className="panel-body">
      <Details rows={[
        ['Prometheus', <Badge label={snapshot?.monitoring ?? 'Connecting'} />],
        ['Grafana', <Badge label={snapshot?.grafana ?? 'Connecting'} />],
        [t("Dashboard", "Панель мониторинга"), 'OraCache MVP'], [t("Regional dashboard", "Панель региона"), 'Raft Inspector'],
      ]} />
      <div className="row">{config?.regions.map(item => <GrafanaLink key={item.id} config={config} region={item.id} label={item.id} />)}</div>
    </div></Panel></>;
}

export function GRPCPage({ config, documentation = false }: ClusterProps & { documentation?: boolean }) {
  const { t } = useI18n();
  return <>
    <Heading title={documentation ? t("API Documentation", "Документация API") : t("gRPC API Explorer", "Обозреватель gRPC API")} icon={<CodeXml size={25} />}
      caption={documentation ? t("Schemas and consistency contracts used by the console", "Схемы и гарантии согласованности, которые использует консоль") : t("Inspect and call the actual regional Gateway with upstream grpcui", "Просматривайте и вызывайте методы регионального шлюза через grpcui")} />
    {documentation ? <Panel title={t("OraCache protocols", "Протоколы OraCache")}><Table heads={[t("Service", "Сервис"), t("Operations", "Операции"), t("Contract", "Гарантии")]}>
      <tr><td>gateway.v1.CacheGateway</td><td>Get, Put, Delete, BatchGet, BatchPut</td><td>{t("Values are opaque bytes. Revisions are assigned by the master and transported as strings in JSON.", "Значения хранятся как последовательности байтов. Мастер назначает номера ревизий; в JSON они передаются строками.")}</td></tr>
      <tr><td>membership.v1.MembershipAdmin</td><td>GetMembership, ChangeMembership</td><td>{t("Membership changes apply in the selected regional group and use a stable operation ID.", "Состав реплик меняется в выбранной региональной группе. Идентификатор операции остаётся неизменным.")}</td></tr>
      <tr><td>controlplane.v1.ControlPlaneAPI</td><td>GetConfig, ReportHeartbeat</td><td>{t("The console reads live-view using GetConfig. Storage Nodes send heartbeats through their CP Agents.", "Консоль получает состояние кластера через GetConfig. Узлы хранения отправляют heartbeat через агенты Control Plane.")}</td></tr>
    </Table><div className="panel-body"><Link to="/grpc" className="button">{t("Open regional descriptors", "Открыть описания API регионов")}<ArrowRight size={16} /></Link></div></Panel> :
      <div className="two-up">{config?.regions.map(region => <Panel key={region.id} title={region.id} icon={<CodeXml size={18} />}>
        <div className="panel-body"><Details rows={[[ t("Gateway endpoint", "Адрес шлюза"), <code>{region.gateway}</code> ], [t("Methods", "Методы"), config.write_enabled ? 'Get, Put, Delete, BatchGet, BatchPut, GetMembership' : 'Get, BatchGet, GetMembership']]} />
          <div className="row">{region.grpcui ? <a className="button subtle" target="_blank" rel="noreferrer" href={`/grpcui/${region.id}/`}>{t("Open gRPC UI", "Открыть gRPC UI")}<ExternalLink size={15} /></a> : <Badge label="Unconfigured" />}
            <Link className="button" to="/api-docs">{t("API Documentation", "Документация API")}</Link></div>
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
        [t("Access model", "Модель доступа"), t("Trusted local operator · loopback only", "Доверенный локальный оператор · только с этого компьютера")],
      ]} />
      {config?.regions.map(item => <Details key={item.id} rows={[[item.id, <code>{item.gateway}</code>], [t("Configured coordinates", "Заданные координаты"), item.point?.join(', ')]]} />)}
      {!profiles && <Link className="button" to="/profiles">{t("Connection Profiles", "Профили подключения")}</Link>}
    </div></Panel>
  </>;
}
