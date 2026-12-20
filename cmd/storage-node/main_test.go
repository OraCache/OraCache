package main

import (
	"net"
	"testing"

	cpb "github.com/OraCache/oracache/gen/controlplane/v1"
	"github.com/OraCache/oracache/internal/cpapi"
	"github.com/OraCache/oracache/internal/cpconfig"
	"github.com/OraCache/oracache/internal/statestore"
	"google.golang.org/grpc"
)

func TestDiscoverRoutingBeforeFirstHeartbeat(t *testing.T) {
	for _, tc := range []struct {
		name, file     string
		buckets, fixed bool
	}{
		{"three regions", "cp-replication-compose.json", false, false},
		{"prepared groups", "cp-sharding-compose.json", true, false},
		{"fixed partitions", "cp-sharding-compose.json", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := cpconfig.LoadFile("../../configs/" + tc.file)
			if err != nil {
				t.Fatal(err)
			}
			if tc.fixed {
				cfg.BucketCount = 0
			}
			store := statestore.NewMemory()
			if err := store.ApplyConfig(t.Context(), cfg); err != nil {
				t.Fatal(err)
			}
			api := cpapi.New(store)
			defer api.Close()
			server := grpc.NewServer()
			defer server.Stop()
			cpb.RegisterControlPlaneAPIServer(server, api)
			if err := api.RegisterShards(server); err != nil {
				t.Fatal(err)
			}
			if tc.buckets {
				// Before heartbeats, a live view would mark every remote
				// voter dead, stranding the sender until its next poll.
				view, err := api.GetConfig(t.Context(), &cpb.GetConfigRequest{
					NodeId: cfg.Nodes[0].ID, Kind: cpb.AgentKind_AGENT_KIND_STORAGE_NODE,
				})
				if err != nil {
					t.Fatal(err)
				}
				got, err := cpconfig.FromProto(view.Config)
				if err != nil {
					t.Fatal(err)
				}
				for _, node := range got.Nodes {
					if node.State == cpconfig.NodeStateDead {
						t.Fatalf("bootstrap voter %s already marked dead", node.ID)
					}
				}
			}
			lis, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			go server.Serve(lis)
			got, err := initialShards(t.Context(), lis.Addr().String(), cfg.Nodes[0].ID)
			if err != nil || (got > 0) != tc.buckets {
				t.Fatalf("bucket routing = %v, want %v, err=%v", got, tc.buckets, err)
			}
		})
	}
}
