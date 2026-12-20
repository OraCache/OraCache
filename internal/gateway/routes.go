package gateway

import (
	"strconv"

	spb "github.com/OraCache/oracache/gen/sharding/v1"
)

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
	missingReads     int
	missingWrites    int
}

// Ready сообщает, применима ли routing map. До первого удачного pull карты
// нет, и Gateway не должен обслуживать трафик.
func (s RoutesSnapshot) Ready() bool { return s.PartitionCount > 0 && s.Revision > 0 }

// Только текущие владельцы бакетов влияют на доступность. Подготовленные
// группы остаются видимыми в /routes до первой передачи им данных.
func (s RoutesSnapshot) MissingReads() int {
	return s.missingReads
}
func (s RoutesSnapshot) MissingWrites() int {
	return s.missingWrites
}

func missingLeaders(region *spb.RegionMap, routes map[uint32]Leader, partitions int) int {
	if region == nil {
		return partitions - len(routes)
	}
	missing := make(map[uint32]struct{})
	for _, owner := range region.Buckets {
		id, _ := strconv.ParseUint(owner.ShardId, 10, 32) // validated by ValidateTopology
		if _, ok := routes[uint32(id)]; !ok {
			missing[uint32(id)] = struct{}{}
		}
	}
	return len(missing)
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
	current := cur.topology.GetCurrent()
	snapshot.missingReads = missingLeaders(current[r.region], snapshot.ReadRoutes, len(cur.local))
	snapshot.missingWrites = missingLeaders(current[cur.masterRegion], snapshot.WriteRoutes, len(cur.write))
	return snapshot
}
