package shardraft

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"slices"
	"testing"

	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
)

type snapshotTestMachine struct {
	StateMachine
	transfer uint64
	encode   func(context.Context, io.Writer) error
}

func (m snapshotTestMachine) TransferID() uint64 { return m.transfer }

func (m snapshotTestMachine) CaptureCheckpoint() func(context.Context, io.Writer) error {
	return m.encode
}

func TestOversizedTransferDefersCompaction(t *testing.T) {
	m := &snapshotTestMachine{transfer: 7, encode: func(_ context.Context, w io.Writer) error {
		_, err := w.Write(make([]byte, 4096))
		return err
	}}
	n := Instance{storage: raft.NewMemoryStorage(), cache: m, workerCtx: t.Context(),
		conf: raftpb.ConfState{Voters: []uint64{1}}, applied: 1,
		cfg: Config{SnapshotEntries: 1, MaxWireBytes: wireOverhead + 1024}}
	if err := n.storage.Append([]raftpb.Entry{{Index: 1, Term: 1}, {Index: 2, Term: 1}}); err != nil {
		t.Fatal(err)
	}
	capture := func() {
		t.Helper()
		if err := n.maybeCheckpoint(); err != nil || n.checkpointDone == nil {
			t.Fatalf("checkpoint did not start: %v", err)
		}
		result := <-n.checkpointDone
		n.checkpointDone = nil
		if err := n.finishCheckpoint(result); err != nil {
			t.Fatal(err)
		}
	}
	capture()
	if first, _ := n.storage.FirstIndex(); first != 1 || n.snapshotIndex != 0 {
		t.Fatal("compacted without a usable snapshot")
	}
	if err := n.maybeCheckpoint(); err != nil || n.checkpointDone != nil {
		t.Fatalf("retried the same oversized transfer: %v", err)
	}
	m.transfer = 0
	m.encode = func(context.Context, io.Writer) error { return nil }
	n.applied = 2
	capture()
	if first, _ := n.storage.FirstIndex(); first != 1 || n.snapshotIndex != 2 {
		t.Fatal("checkpoint did not resume after transfer")
	}
}

func TestCheckpointRetainsLogTail(t *testing.T) {
	for _, stream := range []bool{false, true} {
		n := Instance{storage: raft.NewMemoryStorage(), workerCtx: t.Context(),
			cfg:   Config{MaxWireBytes: DefaultMaxWireBytes, SnapshotEntries: 1},
			cache: snapshotTestMachine{encode: func(context.Context, io.Writer) error { return nil }}}
		if stream {
			n.cache = &fakeMachine{}
		}
		entries := make([]raftpb.Entry, 501)
		for i := range entries {
			entries[i] = raftpb.Entry{Index: uint64(i + 1), Term: 1}
		}
		if err := n.storage.Append(entries); err != nil {
			t.Fatal(err)
		}
		for _, tc := range []struct{ index, first uint64 }{{500, 1}, {501, 2}} {
			n.applied = tc.index
			if err := n.maybeCheckpoint(); err != nil {
				t.Fatal(err)
			}
			if n.checkpointDone != nil {
				if err := n.finishCheckpoint(<-n.checkpointDone); err != nil {
					t.Fatal(err)
				}
				n.checkpointDone = nil
			}

			first, _ := n.storage.FirstIndex()
			snap, _ := n.storage.Snapshot()
			if (n.image != nil) != stream || first != tc.first || snap.Metadata.Index != tc.index {
				t.Fatalf("stream=%v checkpoint %d: first=%d snapshot=%d", stream, tc.index, first, snap.Metadata.Index)
			}
		}
	}
}

type transferMachine struct {
	sizedMachine
	transfer uint64
}

func (m *transferMachine) TransferID() uint64 { return m.transfer }

func TestOversizedTransferDefersImage(t *testing.T) {
	machine := &transferMachine{sizedMachine{&fakeMachine{}, sizedImage{DefaultMaxWireBytes}}, 7}
	n := Instance{storage: raft.NewMemoryStorage(), cache: machine, applied: 1, cfg: Config{MaxWireBytes: DefaultMaxWireBytes, SnapshotEntries: 1}}
	if err := n.storage.Append([]raftpb.Entry{{Index: 1, Term: 1}}); err != nil {
		t.Fatal(err)
	}
	if err := n.maybeCheckpoint(); err != nil || n.deferredFor != 7 || n.snapshotIndex != 0 {
		t.Fatalf("oversize: %v", err)
	}
	machine.image = sizedImage{1}
	if err := n.maybeCheckpoint(); err != nil || n.snapshotIndex != 0 {
		t.Fatalf("retried deferred transfer: %v", err)
	}
	machine.transfer = 0
	if err := n.maybeCheckpoint(); err != nil || n.snapshotIndex != 1 {
		t.Fatalf("checkpoint after transfer: %v", err)
	}
}

func TestRegisterCapturedIndexAndCompactOnlyAfterSuccess(t *testing.T) {
	for _, mode := range []string{"success", "encode-error", "wire-limit"} {
		t.Run(mode, func(t *testing.T) {
			gate := make(chan struct{})
			defer func() { // release a worker even on an early assertion failure
				select {
				case <-gate:
				default:
					close(gate)
				}
			}()
			m := snapshotTestMachine{encode: func(_ context.Context, w io.Writer) error {
				<-gate
				if mode == "encode-error" {
					return errors.New("injected encoder error")
				}
				size := 10
				if mode == "wire-limit" {
					size = 4096
				}
				_, err := w.Write(make([]byte, size))
				return err
			}}
			n := Instance{storage: raft.NewMemoryStorage(), cache: m, workerCtx: context.Background(),
				peers: map[uint64]Peer{1: {ID: 1, NodeID: "original"}}, removed: map[uint64]bool{}, operations: map[string]membershipRecord{},
				conf: raftpb.ConfState{Voters: []uint64{1}}, configIndex: 1, applied: 2,
				cfg: Config{SnapshotEntries: 2, MaxWireBytes: wireOverhead + 1024}}
			if err := n.storage.Append([]raftpb.Entry{{Index: 1, Term: 1}, {Index: 2, Term: 1}, {Index: 3, Term: 2}}); err != nil {
				t.Fatal(err)
			}
			if err := n.maybeCheckpoint(); err != nil {
				t.Fatal(err)
			}
			n.applied = 3
			n.conf.Voters[0] = 2
			n.configIndex = 3
			delete(n.peers, 1)
			n.removed[1] = true
			n.operations["later"] = membershipRecord{Index: 3}
			close(gate)
			result := <-n.checkpointDone
			n.workers.Wait()
			err := n.finishCheckpoint(result)
			snap, _ := n.storage.Snapshot()
			first, _ := n.storage.FirstIndex()
			if mode != "success" {
				if err == nil || n.snapshotIndex != 0 || snap.Metadata.Index != 0 || first != 1 {
					t.Fatalf("failed checkpoint changed storage: err=%v first=%d snapshot=%d", err, first, snap.Metadata.Index)
				}
				return
			}
			if err != nil || n.applied != 3 || n.snapshotIndex != 2 || first != 1 || snap.Metadata.Index != 2 || snap.Metadata.Term != 1 || !slices.Equal(snap.Metadata.ConfState.Voters, []uint64{1}) {
				t.Fatalf("wrong snapshot: %v %+v first=%d", err, snap.Metadata, first)
			}
			var meta snapshotMetadata
			end := 4 + binary.BigEndian.Uint32(snap.Data)
			if err := json.Unmarshal(snap.Data[4:end], &meta); err != nil {
				t.Fatal(err)
			}
			if meta.Index != 1 || meta.Peers[1].NodeID != "original" || len(meta.Removed) != 0 || len(meta.Operations) != 0 {
				t.Fatalf("wrong registry: %+v", meta)
			}
		})
	}
}

func TestSnapshotIntervalConfig(t *testing.T) {
	for _, tt := range []struct {
		name     string
		interval uint64
		want     uint64
	}{
		{"default", 0, 10000},
		{"explicit interval", 1000, 1000},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cfg := Config{RegionID: "r", GroupID: "g", PeerID: 1, Peers: []Peer{{ID: 1}}, SnapshotEntries: tt.interval}
			normalized, err := cfg.normalized()
			if err != nil || normalized.SnapshotEntries != tt.want {
				t.Fatalf("snapshot interval = %d, want %d, err=%v", normalized.SnapshotEntries, tt.want, err)
			}
		})
	}
}

func TestCompactionConfig(t *testing.T) {
	cfg := Config{RegionID: "r", GroupID: "g", PeerID: 1, Peers: []Peer{{ID: 1}}, CompactEntries: DefaultRetainEntries}
	if _, err := cfg.normalized(); err == nil {
		t.Fatal("threshold must exceed retained tail")
	}
	cfg.RetainEntries = new(uint64)
	normalized, err := cfg.normalized()
	if err != nil {
		t.Fatal(err)
	}
	*cfg.RetainEntries = 1
	if normalized.retained() != 0 || normalized.SnapshotEntries != 0 || normalized.CompactEntries != cfg.CompactEntries {
		t.Fatal("explicit zero retention or threshold mode lost")
	}
	cfg.SnapshotEntries = 1
	if _, err := cfg.normalized(); err == nil {
		t.Fatal("accepted conflicting checkpoint triggers")
	}
}

func TestCompactionThresholdAndTail(t *testing.T) {
	for _, keep := range []uint64{0, 2} {
		n := Instance{storage: raft.NewMemoryStorage(), workerCtx: t.Context(), cache: snapshotTestMachine{encode: func(context.Context, io.Writer) error { return nil }}, cfg: Config{CompactEntries: 5, RetainEntries: &keep, MaxWireBytes: DefaultMaxWireBytes}}
		for i := uint64(1); i <= 10; i++ {
			if err := n.storage.Append([]raftpb.Entry{{Term: 1, Index: i}}); err != nil {
				t.Fatal(err)
			}
			n.applied = i
			first, _ := n.storage.FirstIndex()
			due := i-first+1 == 5
			if err := n.maybeCheckpoint(); err != nil {
				t.Fatal(err)
			}
			if (n.checkpointDone != nil) != due {
				t.Fatalf("unexpected trigger at %d first %d", i, first)
			}
			if due {
				result := <-n.checkpointDone
				n.checkpointDone = nil
				if err := n.finishCheckpoint(result); err != nil {
					t.Fatal(err)
				}
				first, _ = n.storage.FirstIndex()
				if first != i-keep+1 {
					t.Fatal(first)
				}
			}
		}
		n.workers.Wait()
	}
}
