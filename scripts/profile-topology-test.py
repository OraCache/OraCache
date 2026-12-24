"""Contract checks for the cold-start demo fixture generator."""
import importlib.util
import json
from pathlib import Path
import unittest

spec=importlib.util.spec_from_file_location("profile_topology",Path(__file__).with_name("profile-topology.py"))
fixture=importlib.util.module_from_spec(spec)
spec.loader.exec_module(fixture)

class Topology(unittest.TestCase):
    def test_matrix(self):
        for regions in range(1,5):
            for partitions in (1,2,4):
                for replicas in (1,3):
                    for gw in (1,2):
                        if regions*partitions*replicas>fixture.LIMIT_NODES:
                            with self.assertRaises(ValueError):
                                fixture.config(regions,partitions,replicas,gw)
                            continue
                        manifest,files,gateways=fixture.config(regions,partitions,replicas,gw)
                        cp=files["cp.json"]
                        self.assertNotIn("bucket_count",cp) # fixed hash partitions support 3+ regions
                        services=manifest["services"]
                        self.assertEqual(len(cp["nodes"]),regions*partitions*replicas)
                        self.assertEqual(len(cp["partitions"]),regions*partitions)
                        self.assertEqual(len(gateways),regions)
                        self.assertEqual(sum(r["role"]=="master" for r in cp["regions"]),1)
                        self.assertEqual(sum(len(x) for x in gateways.values()),regions*gw)
                        env=services["oracache-load"]["environment"]
                        self.assertEqual(env["BENCHMARK_JOURNAL_PATH"],"/journal/runs.json")
                        self.assertIn("benchmark-journal",manifest["volumes"])
                        self.assertEqual([name for name,x in services.items() if "benchmark-journal:/journal" in (x.get("volumes") or [])],["oracache-load"])
                        self.assertTrue(services["oracache-load"]["read_only"])
                        wan=json.loads(env["BENCHMARK_REPLICATION_PROXIES"])
                        self.assertEqual(sum(len(x) for x in wan.values()),(regions-1)*partitions*replicas)
                        self.assertEqual(json.loads(env["BENCHMARK_REGIONAL_GATEWAYS"]),gateways)
                        for group in cp["partitions"]:
                            self.assertEqual(len(group["replica_node_ids"]),replicas)
                            for node in group["replica_node_ids"]:
                                cmd=services[node]["command"]
                                self.assertIn(f"--shard-id={group['partition_id']}",cmd)
                                self.assertIn(f"--group-id={group['group_id']}",cmd)
                                if group["region"]=="region-a":
                                    self.assertEqual(sum(x.startswith("--replication-target-region=") for x in cmd),regions-1)
                                    self.assertIn("sender",services[node]["networks"])
                                else:
                                    self.assertIn("--replication-source-region=region-a",cmd)
                                    self.assertIn(f"--replication-source-group=region-a/shard-{group['partition_id']}/replication-1",cmd)
                                    self.assertEqual(set(services[node]["networks"]),{"receiver"})
                                    proxy="repl-proxy-"+node
                                    self.assertEqual(services[proxy]["networks"]["sender"]["aliases"],[node])
                                    self.assertEqual(files[proxy+".json"][0]["upstream"],"real-"+node+":28091")
                        self.assertEqual([name for name,x in services.items() if x.get("ports")],["oracache-console"])
    def test_invalid(self):
        for args in ((0,1,1,1,4089),(5,1,1,1,4089),(1,3,1,1,4089),(1,1,2,1,4089),
                     (1,1,1,3,4089),(1,1,1,1,4088)):
            with self.assertRaises(ValueError):
                fixture.config(*args)

if __name__=="__main__":
    unittest.main()
