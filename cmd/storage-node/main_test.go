package main

import (
	"flag"
	"net"
	"testing"

	cpb "github.com/OraCache/oracache/gen/controlplane/v1"
	"github.com/OraCache/oracache/internal/cpapi"
	"github.com/OraCache/oracache/internal/cpconfig"
	"github.com/OraCache/oracache/internal/statestore"
	"google.golang.org/grpc"
)

func TestReplicationParallelismFlag(t *testing.T) {
	for _, tt := range []struct {
		name string
		args []string
		want int
	}{
		{"default", nil, 8},
		{"explicit zero", []string{"--replication-parallelism=0"}, 0},
		{"explicit one", []string{"--replication-parallelism=1"}, 1},
		{"explicit parallelism", []string{"--replication-parallelism=4"}, 4},
	} {
		t.Run(tt.name, func(t *testing.T) {
			fs := flag.NewFlagSet("storage-node", flag.ContinueOnError)
			var parallelism int
			registerReplicationParallelism(fs, &parallelism)
			if err := fs.Parse(tt.args); err != nil || parallelism != tt.want {
				t.Fatalf("parallelism = %d, want %d, err=%v", parallelism, tt.want, err)
			}
		})
	}
}

func startRoutingCP(t *testing.T, store statestore.Store) (*cpapi.Server, string) {
	t.Helper()
	api := cpapi.New(store)
	t.Cleanup(api.Close)
	server := grpc.NewServer()
	t.Cleanup(server.Stop)
	cpb.RegisterControlPlaneAPIServer(server, api)
	if err := api.RegisterShards(t.Context(), server); err != nil {
		t.Fatal(err)
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go server.Serve(lis)
	return api, lis.Addr().String()
}

func TestEmptyCatalogDoesNotSelectFixedPartitions(t *testing.T) {
	_, addr := startRoutingCP(t, statestore.NewMemory())
	if _, err := initialShards(t.Context(), addr, "eu-1"); err == nil {
		t.Fatal("selected a routing mode before the first catalog was published")
	}
}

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
			api, addr := startRoutingCP(t, store)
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
			got, err := initialShards(t.Context(), addr, cfg.Nodes[0].ID)
			if err != nil || (got > 0) != tc.buckets {
				t.Fatalf("bucket routing = %v, want %v, err=%v", got, tc.buckets, err)
			}
		})
	}
}
