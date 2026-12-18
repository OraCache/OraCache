package gateway

// RoutesSnapshot — снимок routing map для диагностики и админ-эндпоинтов.
// Revision относится к каталогу, TopologyRevision — к карте бакетов.
// ReadRoutes и WriteRoutes показывают подтверждённых Control Plane лидеров.
// Резервные попытки к готовым репликам не считаются маршрутами к лидеру.
type RoutesSnapshot struct {
	Revision         uint64            `json:"revision"`
	TopologyRevision uint64            `json:"topology_revision"`
	LocalRegion      string            `json:"local_region"`
	MasterRegion     string            `json:"master_region"`
	PartitionCount   uint32            `json:"partition_count"`
	RetiredCount     int               `json:"retired_count,omitempty"`
	ReadRoutes       map[uint32]Leader `json:"read_routes"`
	WriteRoutes      map[uint32]Leader `json:"write_routes"`
}

// Ready сообщает, применима ли routing map. До первого удачного pull карты
// нет, и Gateway не должен обслуживать трафик.
func (s RoutesSnapshot) Ready() bool { return s.PartitionCount > 0 && s.Revision > 0 }

// MissingReads/MissingWrites считают партиции без маршрута. Ненулевые значения
// означают деградацию: часть партиций не имеет доступного лидера.
func (s RoutesSnapshot) MissingReads() int {
	return int(s.PartitionCount) - s.RetiredCount - len(s.ReadRoutes)
}
func (s RoutesSnapshot) MissingWrites() int {
	return int(s.PartitionCount) - s.RetiredCount - len(s.WriteRoutes)
}

// Routes возвращает снимок текущей routing map. Данные не копируются: Leader —
// значение, а snapshot иммутабелен между Apply/ApplyView.
func (r *Router) Routes() RoutesSnapshot {
	cur := r.cur.Load()
	snapshot := RoutesSnapshot{LocalRegion: r.region}
	if cur == nil {
		return snapshot
	}
	snapshot.Revision = cur.revision
	snapshot.TopologyRevision = cur.topology.GetRevision()
	snapshot.MasterRegion = cur.masterRegion
	snapshot.PartitionCount = cur.partitionCount
	snapshot.RetiredCount = int(cur.partitionCount) - len(cur.local)
	snapshot.ReadRoutes = make(map[uint32]Leader, len(cur.local))
	for id, route := range cur.local {
		if route.leader.NodeID != "" {
			snapshot.ReadRoutes[id] = route.leader
		}
	}
	snapshot.WriteRoutes = make(map[uint32]Leader, len(cur.write))
	for id, route := range cur.write {
		if route.leader.NodeID != "" {
			snapshot.WriteRoutes[id] = route.leader
		}
	}
	return snapshot
}
