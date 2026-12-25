package console

import (
	"path/filepath"
	"testing"
	"time"

	pb "github.com/OraCache/oracache/gen/membership/v1"
)

func TestOpenJournalPreservesInterruptedOperationIdentity(t *testing.T) {
	file := filepath.Join(t.TempDir(), "operations.json")
	first, err := openJournal(file)
	if err != nil {
		t.Fatal(err)
	}
	req := operationRequest{nodeTemplate: nodeTemplate{Operation: "interrupt-001", Node: "node-a", Peer: "4"}, Action: "add-learner"}
	saved := operation{Request: req, State: "Applying membership", Steps: []operationStep{{At: time.Now(), Message: "Submitted"}}}
	if err := first.store(saved); err != nil {
		t.Fatal(err)
	}

	reopened, err := openJournal(file)
	if err != nil {
		t.Fatal(err)
	}
	items := reopened.list()
	if len(items) != 1 || items[0].Request != req || items[0].State != unknown || len(items[0].Steps) != 1 {
		t.Fatalf("lost operation on recovery: %+v", items)
	}
}

func TestRemovalRequiresStableMembershipAndTombstone(t *testing.T) {
	group := "region-a/shard-0/replication-1"
	req := operationRequest{nodeTemplate: nodeTemplate{Group: group}, Action: "remove"}
	tests := []struct {
		name       string
		membership *pb.Membership
		want       bool
	}{
		{"absent without tombstone", &pb.Membership{GroupId: group}, false},
		{"joint", &pb.Membership{GroupId: group, Joint: true, RemovedIds: []uint64{9}}, false},
		{"different incarnation", &pb.Membership{GroupId: "old", RemovedIds: []uint64{9}}, false},
		{"applied", &pb.Membership{GroupId: group, RemovedIds: []uint64{9}}, true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := operationApplied(req, test.membership, 9, 0); got != test.want {
				t.Fatalf("got %t, want %t", got, test.want)
			}
		})
	}
}
