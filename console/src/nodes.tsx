import { useI18n } from './i18n';
import { useState } from 'react';
import { Link, useNavigate, useSearchParams } from 'react-router';
import { ArrowUp, CircleAlert, ListChecks, Plus, Server, Trash2 } from 'lucide-react';
import type { ClusterProps } from './cluster';
import { groupMembers, memberRole } from './cluster';
import { changeGroupQuery, GroupFilters, groupMatches, pageWindow, PaginationBar, readGroupQuery, routeMapStatus, routeState } from './cluster-navigation';
import { freshControl, partitionMetric, metric, message, send, useQuery } from './api';
import type { Assignment, Member, Operation, OperationRequest } from './api';
import { Activity, Badge, bytes, clock, Details, Empty, GrafanaLink, Heading, Panel, Problem, Table } from './ui';

interface Selection {
  readonly action: OperationRequest['action'];
  readonly group: Assignment;
  readonly member?: Member;
}
export function NodesPage({ snapshot, config }: ClusterProps) {
  const { t } = useI18n();
  const [params, setParams] = useSearchParams();
  const query=readGroupQuery(params,'membership');
  const allGroups=(snapshot?.config?.partitions??[]).filter(group=>group.group_id);
  const groupList=allGroups.filter(group=>groupMatches(snapshot,group,query,'membership'));
  const [selection,setSelection]=useState<Selection>();
  const [requested,setPage]=useState(1);
  const [size,setSize]=useState(10);
  const window=pageWindow(groupList,requested,size);
  const selected=selection??(config?.write_enabled&&params.has('add')&&groupList[0]?{group:groupList[0],action:'add-learner' as const}:undefined);
  const openAdd=()=>setParams(previous=>{const next=new URLSearchParams(previous);next.set('add','1');return next;});
  const close=()=>{setSelection(undefined);setParams(previous=>{const next=new URLSearchParams(previous);next.delete('add');return next;},{replace:true});};
  const change=(next:Partial<typeof query>,replace=false)=>{setPage(1);setParams(previous=>changeGroupQuery(previous,next),{replace});};
  const memberships=groupList.map(group=>groupMembers(snapshot,group));
  const confirmed=freshControl(snapshot)?memberships.filter(m=>m?.confirmed).length:0;
  const voters=memberships.reduce((sum,m)=>sum+(m?.members?.filter(r=>r.voter).length??0),0);
  const learners=memberships.reduce((sum,m)=>sum+(m?.members?.filter(r=>r.learner).length??0),0);
  const actionsVisible=!!(config?.write_enabled||config?.grafana);
  return <>
    <Heading title={t("Storage Nodes", "Узлы хранения")} caption={t("Observed membership, routing readiness and storage processes", "Состав групп, готовность маршрутизации и процессы хранения")}
      action={config?.write_enabled?<button className="primary" disabled={groupList.length===0||!!selected||!freshControl(snapshot)} onClick={openAdd}><Plus size={16}/>{t('Add Node','Добавить узел')}</button>:<Badge label={t('Read only','Только чтение')}/>}/>
    <GroupFilters snapshot={snapshot} query={query} mode="membership" count={groupList.length} total={allGroups.length} change={change} disabled={!!selected}/>
    <section className="node-role-summary" aria-label={t('Matched membership summary','Сводка выбранного состава')}>
      <div><strong>{groupList.length}</strong><span>{t('Matched groups','Выбранных групп')}</span></div>
      <div><strong>{freshControl(snapshot)?confirmed:'—'}</strong><span>{t('Confirmed membership','Подтверждённый состав')}</span></div>
      <div><strong>{memberships.some(m=>m?.members)?voters:'—'}</strong><span>{t('Voter memberships','Участники голосования')}{!freshControl(snapshot)&&` · ${t('last snapshot','последний снимок')}`}</span></div>
      <div><strong>{memberships.some(m=>m?.members)?learners:'—'}</strong><span>{t('Learner memberships','Learner в группах')}{!freshControl(snapshot)&&` · ${t('last snapshot','последний снимок')}`}</span></div>
    </section>
    {!config?.write_enabled && <div className="quiet-banner">{t("Membership administration is disabled on this connection.", "Управление составом групп отключено.")}</div>}
    {!freshControl(snapshot) && <Problem>{t("Current membership is unavailable. Administrative operations require a confirmed CP observation.", "Текущий состав групп недоступен. Для управления нужны подтверждённые данные CP.")}</Problem>}
    {selected && <NodeForm config={config} snapshot={snapshot} selection={selected} groups={groupList} close={close} />}
    {groupList.length === 0 && <Empty>{allGroups.length?t('No groups match the filters.','Нет групп по заданным фильтрам.'):t('No groups reported by Control Plane.','Control Plane пока не сообщил о группах.')}</Empty>}
    {groupList.length>10&&<div className="panel spaced"><PaginationBar total={groupList.length} {...window} size={size} onPage={setPage} onSize={n=>{setSize(n);setPage(1);}} label={t('Storage group pages','Страницы групп хранения')}/></div>}
    {window.items.map(group => {
      const membership = groupMembers(snapshot, group);
      const members = membership?.members ?? [];
      const allowed = Boolean(config?.write_enabled && freshControl(snapshot) && membership?.confirmed && !membership.joint);
      return <Panel className="spaced" key={group.group_id} title={<span className="node-group-title">P{group.partition_id??0} · {group.region}<small>{group.group_id}</small></span>} icon={<Server size={18} />}
        action={<Badge label={!freshControl(snapshot)?t('Last snapshot','Последний снимок'):membership?.confirmed?'Confirmed':'Unconfirmed'} tone={!freshControl(snapshot)?'neutral':undefined}/>}>
        <Table heads={[t("Storage Node", "Узел хранения"), t("Peer / Role", "Peer / роль"), t("Heartbeat", "Heartbeat"), t("Commit / Applied", "Коммит / применение"), t("Routing / Scrape", "Маршрут / метрики"), ...(actionsVisible?[t("Actions", "Действия")]:[])]}>
          {members.map(member => {
            const id = member.node_id;
            const node = snapshot?.config?.nodes?.find(item => item.node_id === id && item.region === group.region);
            const role = memberRole(member, group, id);
            const index = partitionMetric(snapshot, 'oracache_raft_commit_index', id, group.region,group.partition_id??0)?.value[1];
            const applied = partitionMetric(snapshot, 'oracache_raft_applied_index', id, group.region,group.partition_id??0)?.value[1];
            const leaderCommit = group.leader_node_id ?
              partitionMetric(snapshot, 'oracache_raft_commit_index', group.leader_node_id, group.region,group.partition_id??0)?.value[1] : undefined;
            const scraped = metric(snapshot, 'up', id, group.region)?.value[1];
            const syncKnown = freshControl(snapshot)&&applied !== undefined && leaderCommit !== undefined && scraped === '1';
            const joining = scraped === '0' || (snapshot?.monitoring === 'connected' && !syncKnown) ||
              (syncKnown && Number(applied) < Number(leaderCommit));
            const route = snapshot?.routes?.[group.region]?.read_routes?.[group.partition_id ?? 0];
            const mapFresh=routeMapStatus(snapshot,group.region)==='current'&&routeState(snapshot,group)!=='stale';
            const hasLearner = members.some(item => item.learner);
            return <tr key={member.peer_id}><td><Link to={`/topology?${new URLSearchParams({node:id,region:group.region,nodeRegion:group.region,nodePartition:String(group.partition_id??0)})}`}><strong>{id}</strong></Link><small>{member.address}</small></td>
              <td><Badge label={role} tone={!freshControl(snapshot)?'neutral':undefined}/><small>{t("Peer", "Peer")} {member.peer_id}</small></td><td><Badge label={node?.state??'Unobserved'} tone={!freshControl(snapshot)?'neutral':undefined}/></td>
              <td className="mono">{index ?? '—'} / {applied ?? '—'}{member.learner && <small>{joining ? t("Synchronizing", "Синхронизация") :
                syncKnown ? t("Caught up in latest sample", "Догнал лидера по последнему замеру") : t("Sync sample unavailable", "Нет данных синхронизации")}</small>}</td>
              <td>{!mapFresh?t('Route not confirmed current','Актуальность маршрута не подтверждена'):route?.NodeID === id&&group.leader_node_id===id&&group.readable===true ? t("Read leader", "Лидер чтения") : member.learner ? t("Learner · no client route", "Ученик · нет клиентского маршрута") : route ? t("No leader route", "Нет маршрута лидера") : t("Route unavailable", "Маршрут недоступен")}<small>{snapshot?.observation_stale?t('Last scrape snapshot','Последний снимок метрик'):scraped === '1' ? t("Prometheus scraped", "Метрики Prometheus получены") : scraped === '0' ? t("Scrape failed", "Ошибка сбора метрик") : t("No scrape sample", "Нет метрик")}</small></td>
              {actionsVisible&&<td><div className="row">
                <GrafanaLink config={config} label={t("Metrics", "Метрики")} region={group.region} node={id} partition={group.partition_id ?? 0} />
                {member.learner && allowed && <button disabled={joining} onClick={() => setSelection({ action: 'promote', group, member })}><ArrowUp size={14} />{t("Promote", "Повысить")}</button>}
                {member.voter && role !== 'Leader' && hasLearner && allowed && <button onClick={() => setSelection({ action: 'replace', group, member })}>{t("Replace", "Заменить")}</button>}
                {role !== 'Leader' && allowed && <button className="danger" onClick={() => setSelection({ action: 'remove', group, member })}><Trash2 size={14} />{t("Remove", "Удалить")}</button>}
              </div></td>}</tr>;
          })}
          {members.length === 0 && <tr><td colSpan={actionsVisible?6:5}>{t("Awaiting applied membership. Assigned members:", "Ожидается применение состава. Назначенные участники:")} {group.replica_node_ids?.join(', ') ?? '—'}</td></tr>}
        </Table>
      </Panel>;
    })}
    {window.pages>1&&<div className="panel spaced"><PaginationBar total={groupList.length} {...window} size={size} onPage={setPage} onSize={n=>{setSize(n);setPage(1);}} label={t('More storage group pages','Другие страницы групп хранения')}/></div>}
  </>;
}

function actionTitle(action: OperationRequest['action'], t: (en: string, ru: string) => string) {
  const titles = { 'add-learner': t("Add Storage Node", "Добавление узла хранения"), promote: t("Promote Learner", "Повышение ученика"), remove: t("Remove Member", "Удаление участника"), replace: t("Replace Member", "Замена участника") };
  return titles[action];
}

function NodeForm({ config, snapshot, selection, groups, close }: ClusterProps & {
  selection: Selection; groups: readonly Assignment[]; close: () => void;
}) {
  const { t } = useI18n();
  const navigate = useNavigate();
  const [groupID, setGroup] = useState(selection.group.group_id ?? '');
  const group = groups.find(item => item.group_id === groupID) ?? selection.group;
  const membership = groupMembers(snapshot, group);
  const [mode, setMode] = useState<'docker' | 'attach'>(config?.docker_writes ? 'docker' : 'attach');
  const [name, setName] = useState('');
  const [peer, setPeer] = useState('');
  const [memoryOverride, setMemory] = useState(0);
  const storeBudget = group.leader_node_id ? Number(partitionMetric(snapshot, 'oracache_storage_budget_bytes', group.leader_node_id, group.region,group.partition_id??0)?.value[1] ?? 0) : 0;
  const minMemory = Math.max(128, Math.ceil(storeBudget * 3 / 1048576));
  const memory = memoryOverride || Math.max(384, minMemory);
  const [cpu, setCPU] = useState(500);
  const [cleanup, setCleanup] = useState(false);
  const [error, setError] = useState('');
  const [review, setReview] = useState(false);
  const [busy, setBusy] = useState(false);
  const [operation, setOperation] = useState(crypto.randomUUID());
  const isAdd = selection.action === 'add-learner';
  const outgoing = selection.member;
  const replace = selection.action === 'replace';
  const managed = snapshot?.containers?.some(item => item.managed && item.node === outgoing?.node_id);
  const nextID = [...(membership?.members?.map(member => member.peer_id) ?? []), ...(membership?.removed_ids ?? [])]
    .reduce((largest, id) => BigInt(id) > largest ? BigInt(id) : largest, 0n) + 1n;
  const nodeID = name || (mode === 'docker' ? `${group.region}-node-${nextID}` : '');
  const peerID = isAdd ? peer || (mode === 'docker' ? String(nextID) : '') : replace ? peer : outgoing?.peer_id ?? '';
  const request: OperationRequest = {
    operation, action: selection.action, node: isAdd ? nodeID : outgoing?.node_id ?? '',
    partition: group.partition_id ?? 0, group: group.group_id ?? '', region: group.region, peer: peerID,
    ...(isAdd ? { mode, memory_mib: memory, cpu_milli: cpu } : {}),
    ...(replace ? { remove: outgoing?.peer_id } : {}), ...(cleanup ? { cleanup: true } : {}),
  };
  const canSubmit=!!config?.write_enabled&&!!group.group_id&&freshControl(snapshot)&&!!membership?.confirmed&&!membership.joint&&groups.some(item=>item.group_id===group.group_id&&item.region===group.region&&(item.partition_id??0)===(group.partition_id??0));
  const submit = async () => {
    if(!canSubmit)return;
    setBusy(true); setError('');
    try {
      await send<Operation>('/operations', request);
      void navigate(`/operations?id=${operation}`);
    } catch (issue) { setError(message(issue)); }
    finally { setBusy(false); }
  };
  return <Panel title={actionTitle(selection.action, t)} icon={<Server size={19} />} action={<button onClick={close} disabled={busy}>{t("Close", "Закрыть")}</button>} className="spaced wizard">
    <form className="panel-body" onSubmit={e => { e.preventDefault(); if(!canSubmit)return; if (review) void submit(); else setReview(true); }}>
      <div className="wizard-progress"><span className={review ? '' : 'active'}>{t("1 · Configure", "1 · Настройка")}</span><span className={review ? 'active' : ''}>{t("2 · Review and submit", "2 · Проверка и отправка")}</span></div>
      {!canSubmit ? <Problem>{t("Wait for confirmed membership before submitting.", "Дождитесь подтверждения состава группы.")}</Problem> : null}
      {!review && isAdd && <div className="form-grid">
        <label>{t("Regional group", "Региональная группа")}<select value={groupID} onChange={e => { setGroup(e.target.value); setName(''); setPeer(''); }}>
          {groups.map(item => <option key={item.group_id}>{item.group_id}</option>)}</select></label>
        <label>{t("Provisioning mode", "Способ подключения")}<select value={mode} onChange={e => setMode(e.target.value === 'docker' ? 'docker' : 'attach')}>
          {config?.docker_writes && <option value="docker">{t("Create Docker container", "Создать Docker-контейнер")}</option>}<option value="attach">{t("Attach existing project container", "Подключить существующий контейнер")}</option>
        </select></label>
        <label>{t("Node ID", "ID узла")}<input value={name} required={mode === 'attach'} placeholder={nodeID || 'storage-service-name'} pattern="[a-z][a-z0-9-]{0,47}" onChange={e => setName(e.target.value)} /></label>
        <label>{t("Raft Peer ID", "Raft Peer ID")}<input value={peer} required={mode === 'attach'} placeholder={peerID || t("Unique unsigned integer", "Уникальное положительное целое число")} pattern="[1-9][0-9]{0,19}" onChange={e => setPeer(e.target.value)} /></label>
        {mode === 'docker' && <>
          <label>{t("Container memory cap (MiB)", "Лимит памяти (MiB)")}<input type="number" min={minMemory} max={4096} value={memory} onChange={e => setMemory(e.target.valueAsNumber)} required /></label>
          <label>{t("Inherited Store budget", "Унаследованный бюджет хранения")}<input readOnly value={storeBudget ? bytes(storeBudget) : t("Checked on the leader before creating the container", "Проверяется на лидере перед созданием контейнера")} /></label>
          <label>{t("CPU limit (millicores)", "Лимит CPU (миллиядер)")}<input type="number" min={100} max={4000} step={1} value={cpu} onChange={e => setCPU(e.target.valueAsNumber)} required /></label>
          <div className="callout"><strong>{t("Docker resource caps", "Лимиты ресурсов Docker")}</strong><span>{t(`${memory} MiB maximum and ${(cpu / 1000).toFixed(2)} CPU cores. The Store settings are inherited to preserve consistent apply.`, `До ${memory} MiB и ${(cpu / 1000).toFixed(2)} ядра CPU. Настройки хранилища наследуются для согласованного применения.`)}</span></div>
        </>}
      </div>}
      {!review && replace && <label className="form-short">{t("Learner to promote", "Ученик для повышения")}<select value={peer} required onChange={e => setPeer(e.target.value)}><option value="">{t("Choose a Learner", "Выберите ученика")}</option>
        {membership?.members?.filter(item => item.learner).map(item => <option key={item.peer_id} value={item.peer_id}>{item.node_id} · {item.peer_id}</option>)}</select></label>}
      {!review && (replace || selection.action === 'remove') && managed && config?.docker_writes &&
        <label className="checkbox"><input type="checkbox" checked={cleanup} onChange={e => setCleanup(e.target.checked)} />{t("Remove", "Удалить")} the managed container after membership and routes are confirmed</label>}
      <Details rows={isAdd ? [
        [t("Region / partition", "Регион / партиция"), `${group.region} / ${group.partition_id ?? 0}`], [t("Node / peer", "Узел / peer"), `${nodeID || '—'} / ${peerID || '—'}`],
        [t("Client Address", "Адрес клиента"), nodeID ? `${nodeID}:28091` : '—'], [t("Raft Address", "Адрес Raft"), nodeID ? `http://${nodeID}:28191/raft` : '—'],
        [t("Image", "Образ"), mode === 'docker' ? config?.image : t("Existing container", "Существующий контейнер")], [t("Network", "Сеть"), config?.network],
        [t("Membership mode", "Режим членства"), t("Add Learner · promotion is manual", "Добавление ученика · повышение вручную")],
      ] : [[t("Group", "Группа"), groupID], [t("Target", "Цель"), outgoing?.node_id], [t("Peer", "Peer"), peerID], [t("Container cleanup", "Очистка контейнера"), cleanup ? t("After confirmed removal", "После подтверждения удаления") : t("Keep container", "Сохранить контейнер")]]}/>
      <div className="callout"><CircleAlert size={17} /><span>{isAdd
        ? t("The process starts in join mode and joins the existing group as a non-voting Learner.", "Процесс запускается в режиме присоединения и входит в группу как ученик (Learner) без права голоса.")
        : t("Raft verifies the change and synchronization on the leader. The current leader cannot be removed.", "Raft проверяет изменение и синхронизацию на лидере. Текущего лидера удалить нельзя.")}</span></div>
      {error && <Problem>{error}</Problem>}
      <div className="row form-footer">
        {review && <button type="button" disabled={busy} onClick={() => { setReview(false); if (!error) setOperation(crypto.randomUUID()); }}>{t("Back", "Назад")}</button>}
        <button type="submit" className="primary" disabled={busy||!canSubmit||!peerID||(isAdd&&!nodeID)}>{review ? (busy ? t("Submitting…", "Отправка…") : t("Confirm operation", "Подтвердить операцию")) : t("Review operation", "Проверить операцию")}</button>
      </div>
    </form>
  </Panel>;
}

export function OperationsPage({ snapshot, config }: ClusterProps) {
  const { t } = useI18n();
  const history = useQuery<readonly Operation[]>('/operations', 2000);
  const [params, setParams] = useSearchParams();
  const selected = history.data?.find(item => item.request.operation === params.get('id')) ?? history.data?.[0];
  const [error, setError] = useState('');
  const [busy, setBusy] = useState(false);
  const retry = async (item: Operation) => {
    setBusy(true); setError('');
    try { await send<Operation>('/operations', item.request); history.refresh(); }
    catch (issue) { setError(message(issue)); }
    finally { setBusy(false); }
  };
  return <>
    <Heading title={t("Operations & Activity", "Операции и события")} caption={t("Lifecycle operations and observed cluster changes", "Операции жизненного цикла и изменения кластера")} icon={<ListChecks size={25} />} />
    {(history.error || error) && <Problem>{history.error || error}</Problem>}
    <div className="operations-layout">
      <Panel title={t("Lifecycle journal", "Журнал операций")} action={config?.write_enabled && <Link className="button" to="/nodes?add=1">{t("Add Node", "Добавить узел")}</Link>}>
        {!history.data?.length ? <Empty>{history.data ? t("No recorded operations.", "Нет записанных операций.") : t("Loading journal…", "Загрузка журнала…")}</Empty> :
          <Table heads={[t("Operation", "Операция"), t("Group", "Группа"), t("State", "Состояние"), t("Started", "Запуск")]}>{history.data.map(item => <tr key={item.request.operation} className={selected?.request.operation === item.request.operation ? 'selected-row' : ''}>
            <td><button className="link-button" onClick={() => setParams({ id: item.request.operation })}>{actionTitle(item.request.action, t)}</button><small>{item.request.node || item.request.peer}</small></td>
            <td>{item.request.region} · P{item.request.partition}</td><td><Badge label={item.state} /></td><td>{clock(item.created)}</td>
          </tr>)}</Table>}
      </Panel>
      <div className="stack">
        {selected && <Panel title={t("Operation details", "Сведения об операции")}><div className="panel-body">
          <Details rows={[[t("Operation ID", "ID операции"), <code>{selected.request.operation}</code>], [t("Group", "Группа"), selected.request.group], [t("State", "Состояние"), <Badge label={selected.state} />], [t("Updated", "Обновлено"), clock(selected.updated)], [t("Commit index", "Индекс коммита"), selected.index],
            [t("Elapsed", "Длительность"), `${((Date.parse(selected.updated) - Date.parse(selected.created)) / 1000).toFixed(1)} ${t("s", "с")}`]]} />
          {selected.error && <Problem>{selected.error}</Problem>}
          {selected.steps && <ol className="steps">{selected.steps.map((step, index) => <li key={index}><time>{clock(step.at)}</time>{step.message}</li>)}</ol>}
          {config?.write_enabled && (selected.state === 'Waiting for confirmation' || selected.state === 'Failed') &&
            <button disabled={busy} className="subtle" onClick={() => void retry(selected)}>{t("Retry same operation", "Повторить ту же операцию")}</button>}
        </div></Panel>}
        <Activity events={snapshot?.events ?? []} />
      </div>
    </div>
  </>;
}
