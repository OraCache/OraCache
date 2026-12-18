//go:build e2e && chaos

package e2e

import (
	"fmt"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/compose-spec/compose-go/v2/cli"
	"github.com/compose-spec/compose-go/v2/types"
)

func loadChaosFixture(t *testing.T, dir string, f chaosFixture) *types.Project {
	t.Helper()
	path := filepath.Join(dir, "compose.json")
	writeFixture(t, path, f.compose, 0600)
	options, err := cli.NewProjectOptions([]string{path}, cli.WithName("fixture-validation"),
		cli.WithEnv([]string{"ORACACHE_CP_IMAGE=oracache-cp:fixture"}))
	if err != nil {
		t.Fatal(err)
	}
	model, err := options.LoadProject(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if len(model.Services) != len(f.services) {
		t.Fatalf("Compose contains %d services, startup selected %d", len(model.Services), len(f.services))
	}
	return model
}

func TestChaosFixtureConfiguration(t *testing.T) {
	for _, n := range []int{2, 3, 4, 8, 12} {
		t.Run(strconv.Itoa(n), func(t *testing.T) {
			dir := t.TempDir()
			cpPath := filepath.Join(dir, "cp.json")
			f := regionalFixtureConfig(regionalOptions{regions: n, outbox: 8}, cpPath)
			model := loadChaosFixture(t, dir, f)
			regions := f.config["regions"].([]fixtureFields)
			nodes := f.config["nodes"].([]fixtureFields)
			groups := f.config["partitions"].([]fixtureFields)
			if len(model.Services) != 1+4*n+3*(n-1) || len(regions) != n || len(nodes) != 3*n || len(groups) != n {
				t.Fatalf("expected %d complete regions, got %d services and topology %+v", n, len(model.Services), f.config)
			}
			targets := make([]string, 0, n-1)
			for i := 1; i < n; i++ {
				targets = append(targets, "--replication-target-region="+regionName(i))
			}
			for i := range n {
				region := regionName(i)
				role := "slave"
				if i == 0 {
					role = "master"
				}
				if regions[i]["id"] != region || regions[i]["role"] != role || groups[i]["region"] != region ||
					!slices.Equal(groups[i]["replica_node_ids"].([]string), regionalNodes(i)) ||
					!slices.Contains(model.Services["gw-"+region].Command, "--region="+region) {
					t.Fatalf("incorrect topology for %s: %v %v", region, regions[i], groups[i])
				}
				for j, node := range regionalNodes(i) {
					service := model.Services[node]
					if nodes[i*3+j]["address"] != node+":28091" {
						t.Fatalf("unexpected advertised address for %s: %v", node, nodes[i*3+j])
					}
					if i == 0 {
						var got []string
						for _, arg := range service.Command {
							if strings.HasPrefix(arg, "--replication-target-region=") {
								got = append(got, arg)
							}
						}
						if _, bypass := service.Networks["receiver"]; bypass || !slices.Equal(got, targets) ||
							!slices.Contains(service.Command, "--replication-outbox-limit=8") {
							t.Fatalf("incorrect replication configuration for %s: %+v", node, service)
						}
						continue
					}
					proxy := model.Services["proxy-"+node]
					if len(service.Networks) != 1 || service.Networks["receiver"] == nil ||
						!slices.Contains(service.Networks["receiver"].Aliases, "real-"+node) ||
						proxy.Networks["sender"] == nil || !slices.Contains(proxy.Networks["sender"].Aliases, node) ||
						!slices.Contains(service.Command, "--replication-source-region=region-a") {
						t.Fatalf("incorrect proxied replication destination for %s", node)
					}
				}
			}
			if got := model.Services["cp-api"].Volumes[0].Source; got != cpPath {
				t.Fatalf("CP mounted %q, want generated config %q", got, cpPath)
			}
		})
	}
	t.Run("scenario extras", func(t *testing.T) {
		dir := t.TempDir()
		f := regionalFixtureConfig(regionalOptions{regions: 2, postgres: true, netem: true}, filepath.Join(dir, "cp.json"))
		model := loadChaosFixture(t, dir, f)
		if len(model.Services) != 16 || model.Services["postgres"].NetworkMode != "none" {
			t.Fatalf("incorrect services for a two-region fixture with extras: %v", model.ServiceNames())
		}
		for _, node := range regionalNodes(1) {
			proxy := "proxy-" + node
			if got := model.Services["netem-"+proxy].NetworkMode; got != "service:"+proxy {
				t.Fatalf("netem for %s has network mode %q", node, got)
			}
		}
	})
	t.Run("local partitions", func(t *testing.T) {
		dir := t.TempDir()
		f := localFixture(2, localOptions{}, filepath.Join(dir, "cp.json"))
		model := loadChaosFixture(t, dir, f)
		groups := f.config["partitions"].([]fixtureFields)
		if len(model.Services) != 8 || f.config["partition_count"] != 2 || len(groups) != 2 {
			t.Fatalf("incorrect two-shard setup: %v", f.config)
		}
		for p, voters := range localVoters {
			group := fmt.Sprintf("region-a/shard-%d/poc-1", p)
			if groups[p]["group_id"] != group || !slices.Equal(groups[p]["replica_node_ids"].([]string), voters) {
				t.Fatalf("incorrect CP group for shard %d: %v", p, groups[p])
			}
			for _, node := range voters {
				args := model.Services[node].Command
				if !slices.Contains(args, fmt.Sprintf("--shard-id=%d", p)) || !slices.Contains(args, "--group-id="+group) {
					t.Fatalf("incorrect shard flags for %s: %v", node, args)
				}
			}
		}
	})
}
