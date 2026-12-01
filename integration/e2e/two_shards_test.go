//go:build e2e

package e2e

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
)

func TestStaticTwoShards(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	project := "oracache-two-shards-e2e-" + uuid.NewString()
	image := os.Getenv("ORACACHE_CP_IMAGE")
	build := image == ""
	if build {
		image = project + ":local"
	}
	compose := func(ctx context.Context, args ...string) (string, error) {
		cmd := exec.CommandContext(ctx, "docker", append([]string{"compose", "-p", project, "-f", "compose.two-shards.yaml"}, args...)...)
		cmd.Dir = "../.."
		cmd.Env = append(os.Environ(), "ORACACHE_CP_IMAGE="+image)
		out, err := cmd.Output()
		if exit, ok := err.(*exec.ExitError); ok {
			err = fmt.Errorf("%w: %s", err, exit.Stderr)
		}
		return strings.TrimSpace(string(out)), err
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if t.Failed() {
			logs, _ := compose(ctx, "logs", "--tail=12")
			t.Log(logs)
		}
		args := []string{"down", "-v"}
		if build {
			args = append(args, "--rmi", "all")
		}
		if out, err := compose(ctx, args...); err != nil {
			t.Errorf("compose down: %v\n%s", err, out)
		}
	})
	run := func(t *testing.T, args ...string) string {
		t.Helper()
		out, err := compose(ctx, args...)
		if err != nil {
			t.Fatalf("compose %v: %v\n%s", args, err, out)
		}
		return out
	}
	if build {
		run(t, "build", "cp-api")
	}
	run(t, "up", "-d", "--no-build")

	dial := func(t *testing.T, service, port string) pb.CacheGatewayClient {
		t.Helper()
		conn, err := grpc.NewClient(run(t, "port", service, port), grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		return pb.NewCacheGatewayClient(conn)
	}
	gateway := dial(t, "api-gateway", "28080")
	httpClient := &http.Client{Timeout: time.Second}
	defer httpClient.CloseIdleConnections()
	urlA := "http://" + run(t, "port", "api-gateway", "9466") + "/routes"
	urlB := "http://" + run(t, "port", "api-gateway-b", "9466") + "/routes"
	waitRoutes := func(t *testing.T, oldA, oldB cpRoutes) (a, b cpRoutes) {
		t.Helper()
		waitGeo(t, ctx, "routes for both shards in both regions", func(ctx context.Context) error {
			var err error
			if a, err = readCPRoutes(ctx, httpClient, urlA); err != nil {
				return err
			}
			if b, err = readCPRoutes(ctx, httpClient, urlB); err != nil {
				return err
			}
			for shard := range uint32(2) {
				source, dest := a.Write[shard].NodeID, b.Read[shard].NodeID
				if source == "" || dest == "" || a.Read[shard].NodeID != source || b.Write[shard].NodeID != source {
					return fmt.Errorf("shard %d: routes A=%+v B=%+v", shard, a, b)
				}
			}
			if a.Write[1].NodeID == oldA.Write[1].NodeID || b.Read[1].NodeID == oldB.Read[1].NodeID {
				return fmt.Errorf("waiting for replacement leaders: A=%+v B=%+v", a, b)
			}
			return nil
		})
		return a, b
	}

	// xxhash64(key) % 2 is 0 for the first key and 1 for the second.
	keys := [2]string{"two-shards-smoke-1", "two-shards-smoke-0"}
	var revisions [2]uint64
	check := func(t *testing.T, a, b cpRoutes, value string) {
		t.Helper()
		var source, dest [2]pb.CacheGatewayClient
		for shard := range keys {
			source[shard] = dial(t, a.Write[uint32(shard)].NodeID, "28091")
			dest[shard] = dial(t, b.Read[uint32(shard)].NodeID, "28091")
		}
		for shard, key := range keys {
			payload := fmt.Sprintf("%s/shard-%d", value, shard)
			rpc, cancel := context.WithTimeout(ctx, 5*time.Second)
			out, err := gateway.Put(rpc, &pb.PutRequest{Key: key, Data: []byte(payload), ExpectedRev: proto.Uint64(revisions[shard])})
			cancel()
			if err != nil || out.GetStatus() != pb.PutStatus_PUT_STATUS_OK || out.GetRev() <= revisions[shard] || out.GetServedBy().GetInstance() != a.Write[uint32(shard)].NodeID {
				t.Fatalf("Put shard %d: %v, %v", shard, out, err)
			}
			revisions[shard] = out.GetRev()
			waitGeo(t, ctx, fmt.Sprintf("shard %d revision %d directly in B", shard, out.GetRev()), func(ctx context.Context) error {
				got, err := dest[shard].Get(ctx, &pb.GetRequest{Key: key})
				if err != nil || got.GetStatus() != pb.GetStatus_GET_STATUS_HIT || got.GetRev() != out.GetRev() || string(got.GetData()) != payload {
					return fmt.Errorf("Get: %v, %v", got, err)
				}
				return nil
			})
			for _, wrong := range []pb.CacheGatewayClient{source[1-shard], dest[1-shard]} {
				rpc, cancel := context.WithTimeout(ctx, 5*time.Second)
				miss, err := wrong.Get(rpc, &pb.GetRequest{Key: key})
				cancel()
				if err != nil || miss.GetStatus() != pb.GetStatus_GET_STATUS_MISS {
					t.Fatalf("key %q on wrong shard: %v, %v", key, miss, err)
				}
			}
		}
	}
	beforeA, beforeB := waitRoutes(t, cpRoutes{}, cpRoutes{})
	if !t.Run("RoutingAndWAN", func(t *testing.T) { check(t, beforeA, beforeB, "before") }) {
		return
	}
	t.Run("Shard1LeaderLoss", func(t *testing.T) {
		oldA, oldB := beforeA.Write[1].NodeID, beforeB.Read[1].NodeID
		run(t, "kill", oldA, oldB)
		a, b := waitRoutes(t, beforeA, beforeB)
		if a.Revision != beforeA.Revision || b.Revision != beforeB.Revision || a.Write[0] != beforeA.Write[0] || b.Read[0] != beforeB.Read[0] {
			t.Fatalf("loss of shard 1 leaders changed shard 0 or topology revision: A=%+v B=%+v", a, b)
		}
		// Conditional writes require the old revisions in A; check the old value
		// directly on the new B leader before sending any new updates.
		rpc, cancel := context.WithTimeout(ctx, 5*time.Second)
		old, err := dial(t, b.Read[1].NodeID, "28091").Get(rpc, &pb.GetRequest{Key: keys[1]})
		cancel()
		if err != nil || old.GetStatus() != pb.GetStatus_GET_STATUS_HIT || old.GetRev() != revisions[1] || string(old.GetData()) != "before/shard-1" {
			t.Fatalf("shard 1 on new B leader: %v, %v", old, err)
		}
		check(t, a, b, "after")
		t.Logf("shard 1 leaders: A %s → %s, B %s → %s", oldA, a.Write[1].NodeID, oldB, b.Read[1].NodeID)
	})
}
