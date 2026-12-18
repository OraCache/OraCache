//go:build e2e && chaos

package e2e

import "fmt"

const localChaosGroup = "region-a/shard-0/poc-1"

type localOptions struct {
	backup      bool
	raftNetwork bool
	learner     bool
	disk        bool
	storeLimit  int
}

func localFixture(partitions int, opts localOptions, configPath string) chaosFixture {
	services := map[string]fixtureFields{}
	volume := fixtureFields{}
	f := chaosFixture{
		compose: fixtureFields{"services": services, "volumes": fixtureFields{"cp-state": volume}},
	}
	add := func(name string, service fixtureFields) {
		services[name] = service
		f.services = append(f.services, name)
	}
	cp := fixtureFields{"image": "${ORACACHE_CP_IMAGE}", "pull_policy": "never",
		"command": []string{"/cp-api", "--config=/fixture.json", "--listen=0.0.0.0:28081", "--metrics-listen=0.0.0.0:9464", "--membership-state=/state/membership.json"},
		"volumes": []string{configPath + ":/fixture.json:ro", "cp-state:/state"},
		"ports":   []string{"127.0.0.1:0:28081", "127.0.0.1:0:9464"},
	}
	add("cp-api", cp)
	gateway := func(id string) fixtureFields {
		return fixtureFields{"image": "${ORACACHE_CP_IMAGE}", "pull_policy": "never", "depends_on": []string{"cp-api"},
			"command": []string{"/api-gateway", "--region=region-a", "--node-id=" + id, "--cp-addr=cp-api:28081", "--listen=0.0.0.0:28080",
				"--status-listen=0.0.0.0:9466", "--poll-interval=1s"},
			"ports": []string{"127.0.0.1:0:28080", "127.0.0.1:0:9466"},
		}
	}
	add("api-gateway", gateway("gw-local"))
	if opts.backup {
		add("api-backup", gateway("gw-backup"))
	}
	if opts.disk {
		volume["driver"] = "local"
		volume["driver_opts"] = map[string]string{"type": "tmpfs", "device": "tmpfs", "o": "size=4m,uid=65532,gid=65532,mode=0700"}
		add("disk-fixture", fixtureFields{"image": chaosToolboxImage, "network_mode": "none", "user": "65532:65532",
			"entrypoint": []string{"sleep", "3600"}, "volumes": []string{"cp-state:/state"}})
	}
	raftHost := func(node string) string { return node }
	if opts.raftNetwork {
		f.compose["networks"] = fixtureFields{"raft": fixtureFields{}}
		raftHost = func(node string) string { return "raft-" + node }
	}
	raftAddr := func(node string) string { return "http://" + raftHost(node) + ":28191/raft" }
	var nodes, groups []fixtureFields
	for p, voters := range localVoters[:partitions] {
		group := fmt.Sprintf("region-a/shard-%d/poc-1", p)
		groups = append(groups, fixtureFields{"partition_id": p, "region": "region-a", "group_id": group,
			"leader_node_id": voters[0], "replica_node_ids": voters})
		members := voters
		if opts.learner {
			members = append(append([]string(nil), voters...), "node-4")
		}
		peerFlag := func(index int, node string) string {
			return fmt.Sprintf("--peer=%d,%s,%s:28091,%s", index+1, node, node, raftAddr(node))
		}
		for i, node := range members {
			args := []string{"/storage-node", "--cp-addr=cp-api:28081", "--heartbeat-interval=1s",
				"--grpc-listen=0.0.0.0:28091", "--raft-listen=0.0.0.0:28191", "--ttl=15m", "--node-id=" + node,
				fmt.Sprintf("--shard-id=%d", p), "--group-id=" + group, fmt.Sprintf("--peer-id=%d", i+1)}
			for j, voter := range voters {
				args = append(args, peerFlag(j, voter))
			}
			if i < len(voters) {
				nodes = append(nodes, fixtureFields{"id": node, "region": "region-a", "address": node + ":28091", "raft_address": raftAddr(node)})
			} else {
				args = append(args, "--join", peerFlag(i, node))
			}
			service := fixtureFields{"image": "${ORACACHE_CP_IMAGE}", "pull_policy": "never", "depends_on": []string{"cp-api"},
				"command": args, "ports": []string{"127.0.0.1:0:28091", "127.0.0.1:0:28191"}}
			if opts.raftNetwork {
				service["networks"] = fixtureFields{"default": fixtureFields{}, "raft": fixtureFields{"aliases": []string{raftHost(node)}}}
			}
			if opts.storeLimit > 0 {
				service["command"] = append(args, fmt.Sprintf("--max-bytes=%d", opts.storeLimit))
				service["mem_limit"], service["memswap_limit"] = "192m", "192m"
			}
			add(node, service)
		}
	}
	f.config = fixtureFields{"revision": 1, "partition_count": partitions, "regions": []fixtureFields{{"id": "region-a", "role": "master"}},
		"nodes": nodes, "partitions": groups}
	return f
}
