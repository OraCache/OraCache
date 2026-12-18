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
	if first, _ := n.storage.FirstIndex(); first != 3 || n.snapshotIndex != 2 {
		t.Fatal("compaction did not resume after transfer")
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
			if err != nil || n.applied != 3 || n.snapshotIndex != 2 || first != 3 || snap.Metadata.Index != 2 || snap.Metadata.Term != 1 || !slices.Equal(snap.Metadata.ConfState.Voters, []uint64{1}) {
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
