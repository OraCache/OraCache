package node

import (
	"strings"
	"testing"
	"time"

	"github.com/OraCache/oracache/internal/store"
)

func TestBootstrapExpirationChecksRewrittenSnapshotBudget(t *testing.T) {
	s, err := store.New(store.Config{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Put("seed", []byte("value"), nil); err != nil {
		t.Fatal(err)
	}
	data, err := s.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	size := int64(len(data))
	n := &Node{cfg: Config{TTL: time.Minute}, store: s}
	if err := n.initializeBootstrapExpiration(size, size+5); err == nil || !strings.Contains(err.Error(), "Raft wire budget") {
		t.Fatalf("snapshot limit after initializing TTL: %v", err)
	}
	if err := s.Restore(data); err != nil {
		t.Fatal(err)
	}
	if err := n.initializeBootstrapExpiration(size, size+25); err != nil {
		t.Fatalf("snapshot with room for its deadline: %v", err)
	}
}
