import { useRef, useState } from 'react';
import type { PointerEvent } from 'react';
import { Link, useSearchParams } from 'react-router';
import { ArrowLeftRight, BarChart3, Box, CircleCheck, Gauge, Globe2, Layers3, MapPin, Maximize, Minus, Network, Plus, RotateCcw, Server, Timer, X } from 'lucide-react';
import { useI18n } from './i18n';
import './cluster-localization.css';
import { metric } from './api';
import type { Assignment, Config, Member, Node, Region, Snapshot } from './api';
import { Activity, Badge, bytes, clock, Details, Empty, GrafanaLink, Heading, health, Panel, Problem, Table } from './ui';
import { changeGroupQuery, GroupFilters, groupMatches, groupMembers, pageWindow, PaginationBar, readGroupQuery, RouteStateBadge, ShardAtlas } from './cluster-navigation';
export { groupMembers } from './cluster-navigation';

export interface ClusterProps {
  readonly snapshot: Snapshot | undefined;
  readonly config: Config | undefined;
}
export function memberRole(member: Member | undefined, assignment: Assignment | undefined, node: string): string {
  if (member?.learner) return 'Learner';
  if (member?.outgoing_voter && !member.voter) return 'Outgoing voter';
  if (member?.voter && assignment?.leader_node_id === node) return 'Leader';
  return member?.voter ? 'Follower' : 'Unconfirmed';
}
function groupsFor(snapshot: Snapshot | undefined, region: string): readonly Assignment[] {
  return snapshot?.config?.partitions?.filter(group => group.region === region) ?? [];
}
function nodesFor(snapshot: Snapshot | undefined, region: string): readonly Node[] {
  return snapshot?.config?.nodes?.filter(node => node.region === region) ?? [];
}
function regionRole(region: Region): string {
  return region.role === 'REGION_ROLE_MASTER' ? 'Master' : region.role === 'REGION_ROLE_SLAVE' ? 'Replica' : 'Unspecified';
}
function roleText(role: string, t: (en: string, ru: string) => string): string {
  const ru: Record<string, string> = { Leader: 'Лидер', Follower: 'Реплика', Learner: 'Ученик', 'Outgoing voter': 'Выбывающий участник', Unconfirmed: 'Не подтверждён', Master: 'Ведущий', Replica: 'Реплика', Unspecified: 'Не указан' };
  return t(role, ru[role] ?? role);
}
function healthText(state: string, t: (en: string, ru: string) => string): string {
  const ru: Record<string, string> = { Healthy: 'В норме', Connecting: 'Подключение', Unavailable: 'Недоступен', Stale: 'Устаревшие данные', Degraded: 'Деградация', connected: 'подключена', connecting: 'подключается', unavailable: 'недоступна' };
  return t(state, ru[state] ?? state);
}
function groupReady(groups: readonly Assignment[]): boolean {
  return groups.length > 0 && groups.every(group => group.readable);
}
function ClusterObservation({ snapshot }: Pick<ClusterProps, 'snapshot'>) {
  const { t } = useI18n();
  if (!snapshot?.control || snapshot.control === 'connected') return null;
  return <Problem>{t("Control Plane", "Плоскость управления")} {healthText(snapshot.control, t)}. {snapshot.config && t(`Last topology at ${clock(snapshot.topology_at)}.`, `Последняя топология: ${clock(snapshot.topology_at)}.`)}</Problem>;
}

function RouteCoverage({ routes, total }: { routes?: Readonly<Record<string, unknown>>; total?: number }) {
  const { t } = useI18n();
  if (total === 0) return <Badge label={t("No routing map", "Нет карты маршрутов")} tone="warn" />;
  if (!routes || total === undefined) return <Badge label="Unobserved" />;
  const count = Object.keys(routes).length;
  const tone = count === total ? 'good' : count === 0 ? 'bad' : 'warn';
  return <span className="route-coverage" data-tone={tone}><Badge label={`${count} / ${total}`} tone={tone} />
    <span className="route-track" aria-hidden="true"><i style={{transform: `scaleX(${Math.min(1, count / total)})`}}/></span>
  </span>;
}

export function OverviewPage({ snapshot, config }: ClusterProps) {
  const { t, locale } = useI18n();
  const topology = snapshot?.config;
  const regions = topology?.regions ?? [];
  const nodes = topology?.nodes;
  const clusterHealth = health(snapshot);
  const rate = Number(metric(snapshot, 'console_rpc_rps')?.value[1] ?? Number.NaN);
  const p95 = Number(metric(snapshot, 'console_rpc_p95')?.value[1] ?? Number.NaN);
  const leaders = topology?.partitions?.filter(group => group.writable && group.leader_node_id) ?? [];
  const store = leaders.map(group => Number(metric(snapshot, 'oracache_storage_accounted_bytes', group.leader_node_id, group.region)?.value[1] ?? Number.NaN));
  const metricUnavailable = snapshot?.monitoring === 'disabled' ? t("Not configured", "Не настроено") : t("No sample", "Нет замера");
  const cards = [
    { label: t("Cluster Health", "Состояние кластера"), value: healthText(clusterHealth, t), icon: CircleCheck, tone: clusterHealth === 'Healthy' ? 'green' : 'amber', detail: topology?.revision ? `CP rev ${topology.revision}` : undefined },
    { label: t("Ready Storage Nodes", "Готовые узлы хранения"), value: nodes ? `${nodes.filter(node => node.state === 'ready').length} / ${nodes.length}` : '—', icon: Server, tone: '', detail: topology ? `${regions.length} ${t("regions", "рег.")} · ${topology.partitions?.length ?? '—'} ${t("Raft groups", "Raft-групп")}` : undefined },
    { label: t("Gateway RPC rate", "Частота RPC шлюза"), value: Number.isFinite(rate) ? `${rate.toLocaleString(locale, {maximumFractionDigits:2})} ${t("req/s", "запр/с")}` : '—', icon: Gauge, tone: '', detail: Number.isFinite(rate) ? 'Prometheus' : metricUnavailable },
    { label: t("Gateway p95", "p95 шлюза"), value: Number.isFinite(p95) ? `${(p95 * 1000).toLocaleString(locale,{maximumFractionDigits:2})} ${t("ms", "мс")}` : '—', icon: Timer, tone: '', detail: Number.isFinite(p95) ? 'Prometheus' : metricUnavailable },
  ];
  return <>
    <Heading title={t("Cluster Overview", "Обзор кластера")} caption={t("Cluster health, regional availability, and recent activity", "Состояние кластера, доступность регионов и последние события")}
      action={<><Link className="button" to="/data">{t("Data Explorer", "Просмотр данных")}</Link><Link className="button primary" to="/topology">{t("Open Topology", "Открыть топологию")}</Link></>} />
    <ClusterObservation snapshot={snapshot} />
    <div className="summary overview-summary">{cards.map(({ label, value, icon: Icon, tone, detail }) => <div className="summary-card" key={label}>
      <Icon className={tone} size={27} aria-hidden="true"/><div><span>{label}</span><strong className={tone === 'green' ? tone : ''}>{value}</strong>{detail && <small>{detail}</small>}</div>
    </div>)}</div>
    {config?.benchmark_enabled && <section className="overview-lab">
      <div className="overview-lab-icon"><BarChart3 size={25} aria-hidden="true"/></div>
      <div><h2>{t("Cache performance lab", "Лаборатория производительности")}</h2><p>{t("Compare PostgreSQL and cache reads, or verify cross-region delivery on this live stand.", "Сравните PostgreSQL и чтение из кэша или проверьте межрегиональную доставку на этом стенде.")}</p></div>
      <Link to="/benchmark" className="button primary">{t("Open benchmark", "Открыть тест кэша")}</Link>
    </section>}
    <div className="overview-grid">
      <div className="stack">
        <Panel title={t("Regional availability", "Доступность регионов")} icon={<Globe2 size={17} />} action={<Link to="/regions">{t("All regions", "Все регионы")}</Link>}>
          {regions.length === 0 ? <Empty>{t("No observed regions.", "Нет данных о регионах.")}</Empty> :
            <Table heads={[t("Region", "Регион"), t("Role", "Роль"), t("Ready nodes", "Готовые узлы"), t("Read routes", "Маршруты чтения"), t("Write routes", "Маршруты записи")]}>
              {regions.map(region => {
                const regionalNodes = nodesFor(snapshot, region.region_id);
                const route = snapshot?.routes?.[region.region_id];
                return <tr key={region.region_id}>
                  <td><Link to={`/regions?region=${encodeURIComponent(region.region_id)}`}><strong>{region.region_id}</strong></Link></td>
                  <td>{roleText(regionRole(region), t)}</td>
                  <td>{regionalNodes.filter(node => node.state === 'ready').length} / {regionalNodes.length}</td>
                  <td><RouteCoverage routes={route?.read_routes} total={route?.partition_count} /></td>
                  <td><RouteCoverage routes={route?.write_routes} total={route?.partition_count} />
                    {route?.master_region && route.master_region !== region.region_id && <small>{t("Write to", "Запись в")} {route.master_region}</small>}
                  </td>
                </tr>;
              })}
            </Table>}
        </Panel>
        <Activity events={snapshot?.events ?? []} compact />
      </div>
      <div className="stack">
        <Panel title={t("Dependencies", "Зависимости")} icon={<Server size={17} />}><div className="panel-body"><Details rows={[
          [t("Control Plane", "Control Plane"), <Badge label={snapshot?.control ?? 'Unobserved'} />],
          ['Docker', <Badge label={snapshot?.docker ?? 'Unobserved'} />],
          ['Prometheus', <Badge label={snapshot?.monitoring ?? 'Unobserved'} />],
          ['Grafana', <Badge label={snapshot?.grafana ?? 'Unobserved'} />],
        ]} /></div></Panel>
        <Panel title={t("Resources", "Ресурсы")} icon={<Layers3 size={17} />}
          action={config?.write_enabled && <Link to="/nodes?add=1">{t("Add Node", "Добавить узел")}</Link>}>
          <div className="panel-body"><Details rows={[
            [t("Raft groups", "Raft-группы"), topology?.partitions?.length], [t("Logical partitions", "Логические партиции"), topology?.partition_count],
            [t("Store on writable leaders", "Данные на лидерах записи"), store.length > 0 && store.every(Number.isFinite) ? bytes(store.reduce((total, value) => total + value, 0)) : '—'],
            [t("Running containers", "Запущенные контейнеры"), snapshot?.containers?.filter(container => container.state === 'running').length],
          ]} /></div>
        </Panel>
      </div>
    </div>
  </>;
}

export function TopologyPage({ config, snapshot }: ClusterProps) {
  const { t } = useI18n();
  const [params, setParams] = useSearchParams();
  const active = params.get('node');
  const filter = params.get('region') ?? '';
  const mode = params.get('view') === 'logical' ? 'logical' : 'map';
  const groups = snapshot?.config?.partitions ?? [];
  const selected = active === 'none' ? undefined : active ?? groups.find(group => group.leader_node_id)?.leader_node_id ?? snapshot?.config?.nodes?.[0]?.node_id;
  const set = (key: string, value: string) => setParams(previous => {
    const next = new URLSearchParams(previous);
    if (value) next.set(key, value); else next.delete(key);
    return next;
  });
  return <>
    <Heading title={t("Cluster Topology", "Топология кластера")}
      caption={t("Regional Raft groups and cross-region replication", "Региональные Raft-группы и межрегиональная репликация")}
      action={config?.write_enabled && <Link className="button primary" to="/nodes?add=1"><Plus size={16} />{t("Add Node", "Добавить узел")}</Link>} />
    <ClusterObservation snapshot={snapshot} />
    <div className="topology-workspace">
      <section className="panel topology-panel">
        <div className="map-toolbar">
          <div className="segments" aria-label={t("Topology view", "Вид топологии")}>
            <button aria-pressed={mode === 'map'} onClick={() => set('view', '')}><Globe2 size={15} />{t("Geographic Map", "Карта мира")}</button>
            <button aria-pressed={mode === 'logical'} onClick={() => set('view', 'logical')}><Network size={15} />{t("Logical", "Логическая схема")}</button>
          </div>
          <label className="map-filter"><span className="sr-only">{t("Filter map by region", "Фильтр по региону")}</span><select value={filter} onChange={e => set('region', e.target.value)}>
            <option value="">{t("All regions", "Все регионы")}</option>
            {snapshot?.config?.regions?.map(region => <option key={region.region_id}>{region.region_id}</option>)}
          </select></label>
        </div>
        {mode === 'map'
          ? <Geographic config={config} snapshot={snapshot} filter={filter} selected={selected} select={id => set('node', id)} />
          : <Logical snapshot={snapshot} filter={filter} selected={selected} select={id => set('node', id)} />}
        <div className="map-legend"><span><i className="dot green" /> {t("Leader", "Лидер")}</span><span><i className="dot amber" /> {t("Follower", "Реплика")}</span>
          <span><i className="dot outline" /> {t("Learner", "Ученик")}</span><span><i className="dash" /> {t("Async replication", "Асинхронная репликация")}</span></div>
      </section>
      <aside className="stack topology-inspector">
        <Inspector snapshot={snapshot} config={config} id={selected} close={() => set('node', 'none')} />
      </aside>
    </div>
  </>;
}

function RegionCard({ region, snapshot, selected, select, style }: {
  region: Region; snapshot: Snapshot | undefined; selected: string | undefined;
  select: (id: string) => void; style?: { left: string; top: string };
}) {
  const { t } = useI18n();
  const groups = groupsFor(snapshot, region.region_id);
  const nodes = nodesFor(snapshot, region.region_id);
  return <article className={`map-region ${regionRole(region).toLowerCase()}`} style={style}>
    <header><div><MapPin size={17} /><strong>{region.region_id}</strong></div><span className="pill">{roleText(regionRole(region), t)}</span></header>
    <div className="map-region-meta"><span>{nodes.filter(n => n.state === 'ready').length}/{nodes.length} {t("nodes", "узл.")} · {groups.length} {t(groups.length === 1 ? "group" : "groups", "гр.")}</span>
      <span className={groupReady(groups) ? 'green' : 'amber'}>{groupReady(groups) ? t("Readable", "Чтение доступно") : t("Degraded", "Деградация")}</span></div>
    {groups.slice(0, 4).map(group => {
      const membership = groupMembers(snapshot, group);
      const members = membership?.members?.map(member => member.node_id) ?? group.replica_node_ids ?? [];
      return <div key={group.group_id ?? group.partition_id ?? 0} className="map-group">
        <Link className="partition-chip" to={`/shards?region=${region.region_id}`}>P{group.partition_id ?? 0}</Link>
        {members.slice(0, 6).map(id => {
          const member = membership?.members?.find(item => item.node_id === id);
          const role = memberRole(member, group, id);
          const ready = nodes.find(item => item.node_id === id)?.state === 'ready';
          return <button title={`${id} · ${roleText(role, t)} · ${ready ? t("ready", "готов") : t("unavailable", "недоступен")}`} key={id}
            className={`node-chip ${selected === id ? 'active' : ''}`} onClick={() => select(id)}>
            <span className={`dot ${!ready ? 'offline' : role === 'Leader' ? 'green' : role === 'Follower' ? 'amber' : 'outline'}`} />{id}
          </button>;
        })}
        {members.length > 6 && <Link to="/nodes">+{members.length - 6}</Link>}
      </div>;
    })}
    {groups.length > 4 && <Link to={`/shards?region=${region.region_id}`}>{t("View all groups", "Все группы")}</Link>}
  </article>;
}

const coords = (point: readonly [number, number]): readonly [number, number] =>
  [(point[0] + 180) / 360 * 100, (90 - point[1]) / 180 * 100];

function Geographic({ config, snapshot, filter, selected, select }: ClusterProps & {
  filter: string; selected: string | undefined; select: (id: string) => void;
}) {
  const { t } = useI18n();
  const viewport = useRef<HTMLDivElement>(null);
  const [camera, setCamera] = useState({ x: 0, y: 0, zoom: 1 });
  const [activeRegion, setActiveRegion] = useState('');
  const drag = useRef<{ x: number; y: number; panX: number; panY: number }>(undefined);
  const regions = (snapshot?.config?.regions ?? []).filter(region => !filter || region.region_id === filter);
  const raw = regions.flatMap(region => {
    const point = config?.regions.find(entry => entry.id === region.region_id)?.point;
    return point ? [{ region, point: coords(point) }] : [];
  });
  const positions = [...raw].sort((a, b) => a.point[0] - b.point[0]);
  const showAllCards = positions.length <= 2 && positions.every(item => groupsFor(snapshot, item.region.region_id).length < 3);
  const expanded = (positions.some(item => item.region.region_id === activeRegion) ? activeRegion : '') || positions.find(item => nodesFor(snapshot, item.region.region_id).some(node => node.node_id === selected))?.region.region_id
    || positions[0]?.region.region_id;
  const master = positions.find(item => regionRole(item.region) === 'Master');
  const replicationLinks = new Set(snapshot?.metrics?.filter(item => item.metric.console_metric === 'oracache_replication_outbox_limit')
    .map(item => `${item.metric.region}:${item.metric.target_region}`));
  const unmapped = regions.filter(region => !positions.some(item => item.region === region));
  const zoom = (multiplier: number) => setCamera(previous => ({ ...previous, zoom: Math.max(0.75, Math.min(2.75, previous.zoom * multiplier)) }));
  const startDrag = (e: PointerEvent<HTMLDivElement>) => {
    if (e.button !== 0 || !(e.target instanceof Element) || e.target.closest('button, a, article')) return;
    e.currentTarget.setPointerCapture(e.pointerId);
    drag.current = { x: e.clientX, y: e.clientY, panX: camera.x, panY: camera.y };
  };
  const moveDrag = (e: PointerEvent<HTMLDivElement>) => {
    const initial = drag.current;
    if (initial) setCamera(prev => ({ ...prev, x: e.clientX - initial.x + initial.panX, y: e.clientY - initial.y + initial.panY }));
  };
  const selectRegion = (id: string) => {
    setActiveRegion(id);
    const node = groupsFor(snapshot, id).find(group => group.leader_node_id)?.leader_node_id;
    if (node) select(node);
  };
  const fullscreen = () => {
    if (document.fullscreenElement) void document.exitFullscreen().catch(() => undefined);
    else void viewport.current?.requestFullscreen().catch(() => undefined);
  };
  return <>
    {positions.length > 0 && <div className="map-region-selector" aria-label={t("Inspect a mapped region", "Выбрать регион на карте")}>
      {positions.map(({region}) => <button key={region.region_id} type="button" aria-pressed={region.region_id===expanded} onClick={()=>selectRegion(region.region_id)}>
        <span className={`dot ${groupReady(groupsFor(snapshot,region.region_id))?'green':'offline'}`} aria-hidden="true"/>{region.region_id}<small>{roleText(regionRole(region),t)}</small>
      </button>)}
    </div>}
    <div className="map-viewport" ref={viewport} onPointerDown={startDrag} onPointerMove={moveDrag} tabIndex={0}
      aria-label={t("Geographic topology. Use arrow keys to pan.", "Географическая топология. Перемещайтесь клавишами со стрелками.")}
      onKeyDown={e => {
        if (e.target !== e.currentTarget) return;
        const offsets: Readonly<Record<string, readonly [number, number]>> = { ArrowLeft: [24, 0], ArrowRight: [-24, 0], ArrowUp: [0, 24], ArrowDown: [0, -24] };
        const offset = offsets[e.key];
        if (offset) { e.preventDefault(); setCamera(prev => ({ ...prev, x: prev.x + offset[0], y: prev.y + offset[1] })); }
      }}
      onPointerUp={() => { drag.current = undefined; }} onPointerCancel={() => { drag.current = undefined; }}>
      <div className="map-stage" style={{ transform: `translate(${camera.x}px,${camera.y}px) scale(${camera.zoom})` }}>
        <img className="world" src="/world.svg" alt="" draggable={false} />
        <svg className="map-links" viewBox="0 0 100 100" preserveAspectRatio="none" aria-hidden="true">
          <defs><marker id="replica-arrow" orient="auto" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="3" markerHeight="3">
            <polygon points="0 0 8 4 0 8" fill="var(--accent)" />
          </marker></defs>
          {master && positions.filter(item => replicationLinks.has(`${master.region.region_id}:${item.region.region_id}`)).map(item => {
            const [x1, y1] = master.point;
            const [x2, y2] = item.point;
            return <path key={item.region.region_id} markerEnd="url(#replica-arrow)" d={`M ${x1} ${y1} Q ${(x1 + x2) / 2} ${Math.min(y1, y2) - 14} ${x2} ${y2}`} />;
          })}
        </svg>
        {positions.map(({ region, point }, i) => {
          const upper = positions.length === 2 && i === 1;
          const labelX = upper ? point[0] + (point[0] > 70 ? -23 : 22) : point[0];
          const left = Math.max(25, Math.min(75, labelX));
          const top = upper ? 13 : Math.min(56, Math.max(44, point[1] + 8));
          return <div key={region.region_id}>
            <button className="map-pin" aria-label={`${t("Inspect region", "Открыть регион")} ${region.region_id}`} title={region.region_id}
              aria-pressed={region.region_id===expanded} onClick={()=>selectRegion(region.region_id)} style={{ left: `${point[0]}%`, top: `${point[1]}%` }}>
              <span className="map-pin-dot" aria-hidden="true"/><span className="map-pin-label">{region.region_id}</span>
            </button>
            {(showAllCards || region.region_id === expanded) && <div className="map-card-wrap" data-expanded={region.region_id===expanded}>
              <RegionCard region={region} snapshot={snapshot} selected={selected} select={select} style={{ left: `${left}%`, top: `${top}%` }} /></div>}
          </div>;
        })}
      </div>
      {regions.length === 0 && <div className="map-empty">{t("Waiting for a Control Plane topology", "Ожидание топологии от Control Plane")}</div>}
      <div className="map-controls">
        <button aria-label={t("Zoom in", "Увеличить")} onClick={() => zoom(1.2)}><Plus size={17} /></button>
        <button aria-label={t("Zoom out", "Уменьшить")} onClick={() => zoom(1 / 1.2)}><Minus size={17} /></button>
        <button aria-label={t("Fit regions", "Показать все регионы")} onClick={() => setCamera({ x: 0, y: 0, zoom: 1 })}><RotateCcw size={15} /></button>
        <button aria-label={t("Toggle fullscreen", "Полноэкранный режим")} onClick={fullscreen}><Maximize size={14} /></button>
      </div>
      <span className="map-caption">{t("Logical locations · illustrative coordinates", "Условное размещение · иллюстративные координаты")}</span>
    </div>
    {unmapped.length > 0 && <div className="unmapped">{unmapped.map(region =>
      <RegionCard key={region.region_id} region={region} snapshot={snapshot} selected={selected} select={select} />)}</div>}
  </>;
}

function Logical({ snapshot, filter, selected, select }: {
  snapshot: Snapshot | undefined; filter: string; selected: string | undefined; select: (id: string) => void;
}) {
  const { t } = useI18n();
  const regions = (snapshot?.config?.regions ?? []).filter(region => !filter || region.region_id === filter);
  return <div className="logical">
    <div className="logical-top"><div className="graph-service"><Network size={19} /><strong>{t("Control Plane", "Control Plane")}</strong>
      <Badge label={snapshot?.control ?? 'Connecting'} /></div></div>
    <div className="logical-regions">
      {regions.map(region => <div key={region.region_id} className="graph-region">
        <div className="graph-edge">{t("configuration · heartbeat", "конфигурация · heartbeat")}</div>
        <div className="graph-service"><Box size={17} /><strong>{region.region_id} {t("Gateway", "Шлюз")}</strong></div>
        <div className="graph-edge client">{t("client gRPC", "клиентский gRPC")}</div>
        <RegionCard region={region} snapshot={snapshot} selected={selected} select={select} />
        <div className="graph-edge metrics">{t("Prometheus ← Storage HTTP metrics", "Prometheus ← HTTP-метрики узла хранения")}</div>
      </div>)}
    </div>
    <div className="logical-foot"><ArrowLeftRight size={15} /> {t("Replication Sender → Receiver · Raft traffic stays within each region", "Replication Sender → Receiver · Raft-трафик остаётся в пределах региона")}</div>
  </div>;
}
function Inspector({ snapshot, config, id, close }: ClusterProps & { id: string | undefined; close: () => void }) {
  const { t } = useI18n();
  const node = snapshot?.config?.nodes?.find(item => item.node_id === id);
  const membership = snapshot?.config?.memberships?.find(group => group.members?.some(member => member.node_id === id));
  const member = membership?.members?.find(item => item.node_id === id);
  const assignment = snapshot?.config?.partitions?.find(group => group.region === (node?.region ?? membership?.region) &&
    (group.partition_id ?? 0) === (membership?.partition_id ?? 0));
  const region = node?.region ?? membership?.region;
  const container = snapshot?.containers?.find(item => item.node === id || item.service === id);
  const stats = (name: string) => metric(snapshot, name, id, region)?.value[1];
  if (!id || (!node && !member)) return <Panel title={t("Node Inspector", "Сведения об узле")} icon={<Server size={20} />}><Empty>{t("Select a node on the map.", "Выберите узел на карте.")}</Empty></Panel>;
  const role = memberRole(member, assignment, id);
  return <Panel title={`${t("Node", "Узел")}: ${id}`} icon={<Server size={20} />} action={<button className="icon-button bare" aria-label={t("Close node inspector", "Закрыть сведения об узле")} onClick={close}><X size={17} /></button>}>
    <div className="panel-body inspector-content">
      <div className="row"><Badge label={role} /><Badge label={node?.state ?? 'Unobserved'} /></div>
      <Details rows={[
        [t("Region", "Регион"), region], [t("Partition", "Партиция"), assignment?.partition_id ?? 0], [t("Peer ID", "Peer ID"), member?.peer_id],
        ['gRPC', <code>{member?.address ?? node?.address ?? '—'}</code>],
        ['Raft', member?.raft_address ? <code title={member.raft_address}>{member.raft_address.replace(/^https?:\/\//, '').replace(/\/raft$/, '')}</code> : undefined],
        [t("Membership", "Состав группы"), membership?.confirmed ? t("Confirmed", "Подтверждён") : t("Unconfirmed", "Не подтверждён")], [t("Raft term", "Терм Raft"), assignment?.observed_term],
        [t("Commit / applied", "Коммит / применение"), `${stats('oracache_raft_commit_index') ?? '—'} / ${stats('oracache_raft_applied_index') ?? '—'}`],
        [t("Store accounted", "Учтённый объём данных"), bytes(stats('oracache_storage_accounted_bytes'))],
      ]} />
      <div className="row inspector-sources">{container && <Badge label={`Docker · ${container.state === "running" ? t("running", "запущен") : container.state === "exited" ? t("exited", "остановлен") : container.state}`} tone={container.state === 'running' ? 'good' : 'warn'} />}
        <Badge label={stats('up') === '1' ? t("Prometheus · scraped", "Prometheus · метрики собраны") : stats('up') === '0' ? t("Prometheus · scrape failed", "Prometheus · ошибка сбора") : t("Prometheus · unobserved", "Prometheus · нет данных")} tone={stats('up') === '1' ? 'good' : 'neutral'} /></div>
      <div className="row">{container && <Link className="button" to={`/containers?id=${container.id}`}>{t("Container", "Контейнер")}</Link>}
        <GrafanaLink config={config} region={region} node={id} partition={assignment?.partition_id ?? 0} label="Grafana" /></div>
    </div>
  </Panel>;
}

function RegionalGroupsPanel({snapshot,config,region,groups,shards}:{snapshot?:Snapshot;config?:Config;region:Region;groups:readonly Assignment[];shards:boolean}) {
  const {t}=useI18n();
  const [requested,setPage]=useState(1);
  const [size,setSize]=useState(20);
  const window=pageWindow(groups,requested,size);
  const allGroups=groupsFor(snapshot,region.region_id);
  const route=snapshot?.routes?.[region.region_id];
  return <Panel className="spaced regional-groups" title={region.region_id} icon={<Globe2 size={17} />}
    action={<div className="row"><Badge label={regionRole(region)} /><GrafanaLink config={config} region={region.region_id} label={t('Metrics','Метрики')} /></div>}>
    {!shards&&<div className="panel-body regional-details"><Details rows={[
      [t('Gateway','Шлюз'),config?.regions.find(item=>item.id===region.region_id)?.gateway??region.gateway_endpoints?.join(', ')],
      [t('Readable groups','Группы для чтения'),allGroups.filter(group=>group.readable).length],
      [t('Writable groups','Группы для записи'),allGroups.filter(group=>group.writable).length],
      [t('Routing revision','Ревизия маршрутизации'),route?.revision],
      [t('Gateway write target','Регион записи шлюза'),route?.master_region],
    ]}/></div>}
    {groups.length===0?<Empty>{allGroups.length?t('No groups match the filters.','Нет групп по заданным фильтрам.'):t('No groups reported by Control Plane.','Control Plane пока не сообщил о группах.')}</Empty>:<>
      {groups.length>10&&<PaginationBar total={groups.length} {...window} size={size} onPage={setPage} onSize={n=>{setSize(n);setPage(1);}} label={t('Group pages for ','Страницы групп для ')+region.region_id}/>}
      <Table heads={[t('Partition / Group','Партиция / группа'),t('Raft leader','Лидер Raft'),t('Apply index','Индекс применения'),t('Members','Участники'),t('Routing','Маршрутизация'),t('Source','Источник')]}>
        {window.items.map(group=>{
          const membership=groupMembers(snapshot,group);
          const partition=group.partition_id??0;
          const nodeParams=(id:string)=>new URLSearchParams({region:region.region_id,node:id}).toString();
          const groupParams=new URLSearchParams({region:region.region_id,partition:String(partition)}).toString();
          const read=route?.read_routes?.[partition],write=route?.write_routes?.[partition];
          return <tr key={group.group_id??partition}>
            <td><Link to={`/nodes?${groupParams}`}><strong>P{partition}</strong><small>{group.group_id}</small></Link></td>
            <td>{group.leader_node_id?<Link to={`/topology?${nodeParams(group.leader_node_id)}`}>{group.leader_node_id}</Link>:'—'}</td>
            <td>{membership?.config_index??'—'}</td>
            <td>{membership?.members?.map(member=><Link className="inline-node" key={member.peer_id} to={`/topology?${nodeParams(member.node_id)}`}>{member.node_id} · {roleText(memberRole(member,group,member.node_id),t)}</Link>)??'—'}</td>
            <td><div className="group-route-details"><RouteStateBadge snapshot={snapshot} group={group}/>
              <span>{t('CP','CP')}: {group.readable?t('Read','Чтение'):t('Unavailable','Недоступно')}{group.writable&&t(' / Write',' / Запись')}</span>
              <small>{t('Read','Чтение')}: {read?<>{read.NodeID} · {read.Region}<br/>{read.Address}</>:'—'}</small>
              <small>{t('Write','Запись')}: {write?<>{write.NodeID} · {write.Region}<br/>{write.Address}</>:'—'}</small>
            </div></td>
            <td><Badge label={membership?.joint?'Joint':membership?.confirmed?'Confirmed':'Unconfirmed'}/></td>
          </tr>;
        })}
      </Table>
      {window.pages>1&&<PaginationBar total={groups.length} {...window} size={size} onPage={setPage} onSize={n=>{setSize(n);setPage(1);}} label={t('Next group pages for ','Следующие страницы групп для ')+region.region_id}/>}
    </>}
    <div className="group-panel-footer"><Link to={`/nodes?region=${encodeURIComponent(region.region_id)}`} className="button">{t('Storage nodes','Узлы хранения')}</Link>{!shards&&<Link to={`/shards?region=${encodeURIComponent(region.region_id)}`} className="button">{t('Raft groups','Raft-группы')}</Link>}</div>
  </Panel>;
}

export function RegionsPage({snapshot,config,shards=false}:ClusterProps & {shards?:boolean}) {
  const {t}=useI18n();
  const [params,setParams]=useSearchParams();
  const query=readGroupQuery(params,'route');
  const allRegions=snapshot?.config?.regions??[];
  const allGroups=snapshot?.config?.partitions??[];
  const regions=allRegions.filter(region=>!query.region||query.region===region.region_id);
  const matched=allGroups.filter(group=>groupMatches(snapshot,group,query,'route'));
  const change=(next:Partial<typeof query>,replace=false)=>setParams(previous=>changeGroupQuery(previous,next),{replace});
  const filterKey=JSON.stringify(query);
  return <>
    <Heading title={shards?t('Raft Groups','Raft-группы'):t('Regions','Регионы')} caption={shards?t('Applied membership and routes per regional partition','Применённый состав и маршруты региональных партиций'):t('Regional Gateway endpoints and availability','Адреса и доступность региональных шлюзов')}/>
    <ClusterObservation snapshot={snapshot}/>
    <GroupFilters snapshot={snapshot} query={query} mode="route" count={matched.length} total={allGroups.length} change={change}/>
    <ShardAtlas snapshot={snapshot} query={query} pick={(region,partition)=>change({region,partition:String(partition),state:'',query:''})} selectRegion={region=>change({region:query.region===region?'':region,partition:''})} selectState={state=>change({state:query.state===state?'':state})}/>
    {regions.length===0&&<Empty>{allRegions.length?t('No region matches the filter.','Нет региона по заданному фильтру.'):t('No observed regions.','Нет данных о регионах.')}</Empty>}
    {regions.map(region=><RegionalGroupsPanel key={region.region_id+filterKey} region={region} groups={matched.filter(group=>group.region===region.region_id)} snapshot={snapshot} config={config} shards={shards}/>)}
  </>;
}
