#!/usr/bin/env python3
"""Cold-start an isolated, bounded OraCache profile benchmark topology."""
import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import sys
import time

ROOT = Path(__file__).resolve().parents[1]
STATE = ROOT / ".console-state" / "profile-topology"
PROJECT = "oracache-profiles-topology"
CACHE_IMAGE = PROJECT + "-cache:local"
PROFILE_IMAGE = PROJECT + "-demo:local"
LIMIT_NODES = 12
TOXI_IMAGE = "ghcr.io/shopify/toxiproxy:2.13.0"

def validate(regions, partitions, replicas, gateways, port):
    if not (1 <= regions <= 4 and partitions in (1, 2, 4)
            and replicas in (1, 3) and gateways in (1, 2)):
        raise ValueError("regions 1–4; partitions 1/2/4; replicas 1/3; gateways 1/2")
    if regions * partitions * replicas > LIMIT_NODES:
        raise ValueError(f"region × partition × replica count must be ≤ {LIMIT_NODES}")
    if not (1024 <= port <= 65535) or port == 4088:
        raise ValueError("port must be 1024–65535 and not 4088 (default benchmark)")

def gateway(region, i):
    name = f"gw-{region}-{i}"
    return {"id": name, "address": f"{name}:28080", "routes": f"http://{name}:9466/routes"}

def config(regions, partitions, replicas, gateways, port=4089, state=STATE, *, project=PROJECT, profile_count=10000, shared_buffers_mb=None):
    if profile_count not in (10000,100000,1000000) or shared_buffers_mb not in (None,16,32,64,128,256):
        raise ValueError("unsupported dataset size or shared_buffers")
    cache_image = project + "-cache:local"
    profile_image = project + "-demo:local"
    db_volume = "profiles-db" if project == PROJECT and profile_count == 10000 else f"profiles-db-{profile_count}"
    validate(regions, partitions, replicas, gateways, port)
    names = [f"region-{chr(97+i)}" for i in range(regions)]
    regional = {r: [gateway(r,k+1) for k in range(gateways)] for r in names}
    proxies = {r: [] for r in names[1:]}
    cp = {"revision": 1, "partition_count": partitions,
          "regions": [{"id":r, "role":"master" if i==0 else "slave"} for i,r in enumerate(names)],
          "nodes": [], "partitions": []}
    services = {}
    files = {}
    def mount(file, target):
        return f"{state / file}:{target}:ro"
    def app(command, nets):
        return {"image": cache_image, "pull_policy":"never", "command": command,
                "networks":nets, "depends_on":["cp-api"]}
    cp_service = app(["/cp-api","--config=/fixture.json","--listen=0.0.0.0:28081",
                      "--metrics-listen=0.0.0.0:9464"], ["control","receiver"])
    cp_service.pop("depends_on")
    cp_service.pop("pull_policy")
    cp_service.update({"build":{"context":str(ROOT),"dockerfile":"Dockerfile.cp"}, "volumes":[mount("cp.json","/fixture.json")]})
    services["cp-api"] = cp_service
    def proxy(file, nets):
        return {"image":TOXI_IMAGE, "command":["-host=0.0.0.0","-port=8474","-config=/config/toxiproxy.json"],
                "user":"65532:65532","volumes":[mount(file,"/config/toxiproxy.json")],
                "read_only":True,"cap_drop":["ALL"],"security_opt":["no-new-privileges:true"],
                "networks":nets,"healthcheck":{"test":["CMD","/toxiproxy-cli","list"],"interval":"2s","timeout":"2s","retries":30}}
    for i,region in enumerate(names):
        for gw in regional[region]:
            services[gw["id"]] = app(["/api-gateway",f"--region={region}",f"--node-id={gw['id']}",
                "--cp-addr=cp-api:28081","--listen=0.0.0.0:28080","--status-listen=0.0.0.0:9466","--poll-interval=1s"],
                ["control","receiver"])
        for shard in range(partitions):
            group = f"{region}/shard-{shard}/replication-1"
            nodes = [f"{region}-s{shard}-n{k+1}" for k in range(replicas)]
            cp["partitions"].append({"partition_id":shard,"region":region,"group_id":group,
                                     "leader_node_id":nodes[0],"replica_node_ids":nodes})
            peers = [f"--peer={k+1},{n},{n}:28091,http://{n}:28191/raft" for k,n in enumerate(nodes)]
            for j,node in enumerate(nodes):
                cp["nodes"].append({"id":node,"region":region,"address":f"{node}:28091","raft_address":f"http://{node}:28191/raft"})
                cmd = ["/storage-node",f"--shard-id={shard}","--cp-addr=cp-api:28081",
                   "--heartbeat-interval=1s","--grpc-listen=0.0.0.0:28091","--raft-listen=0.0.0.0:28191",
                   f"--region={region}",f"--group-id={group}",f"--node-id={node}",f"--peer-id={j+1}",
                   "--ttl=15m","--max-bytes=33554432"] + peers
                if i == 0:
                    cmd += [f"--replication-target-region={r}" for r in names[1:]]
                    cmd += ["--replication-outbox-limit=10000"]
                    services[node] = app(cmd,["control","sender"])
                else:
                    cmd += ["--replication-source-region=region-a",f"--replication-source-group=region-a/shard-{shard}/replication-1"]
                    services[node] = app(cmd,{"receiver":{"aliases":[f"real-{node}"]}})
                    proxy_id = f"repl-proxy-{node}"
                    filename = proxy_id + ".json"
                    files[filename] = [{"name":"replication","listen":"0.0.0.0:28091",
                                        "upstream":f"real-{node}:28091","enabled":True}]
                    services[proxy_id] = proxy(filename,{"receiver":{}, "sender":{"aliases":[node]}})
                    proxies[region].append(f"http://{proxy_id}:8474")
    primary = regional[names[0]][0]
    files["cp.json"] = cp
    files["toxiproxy.json"] = [
        {"name":"client","listen":"0.0.0.0:18080","upstream":"oracache-profiles:8080","enabled":True},
        {"name":"cache","listen":"0.0.0.0:28080","upstream":primary["address"],"enabled":True},
        {"name":"db","listen":"0.0.0.0:15432","upstream":"postgres:5432","enabled":True},
    ]
    services["postgres"] = {"image":"postgres:16-alpine","environment":{"POSTGRES_USER":"profiles","POSTGRES_PASSWORD":"profiles","POSTGRES_DB":"profiles","PROFILE_COUNT":str(profile_count)},
      "command":["postgres","-c","shared_preload_libraries=pg_stat_statements"] + (["-c",f"shared_buffers={shared_buffers_mb}MB"] if shared_buffers_mb is not None else []),
      "volumes":[f"{db_volume}:/var/lib/postgresql/data",str(ROOT/"configs/profile-demo/init.sql")+":/docker-entrypoint-initdb.d/10-profiles.sql:ro"],
      "networks":["control"],"healthcheck":{"test":["CMD-SHELL","pg_isready -U profiles -d profiles -h 127.0.0.1"],"interval":"2s","timeout":"2s","retries":45}}
    services["oracache-network"] = proxy("toxiproxy.json",["control"])
    def demo(binary, env, deps, listen, nets):
        return {"image":profile_image,"build":{"context":str(ROOT),"dockerfile":"Dockerfile.profiles"},
                "command":[binary],"environment":env,"depends_on":deps, "networks":nets,"read_only":True,
                "cap_drop":["ALL"],"security_opt":["no-new-privileges:true"],"healthcheck":{
                  "test":["CMD","wget","-q","-O","/dev/null",f"http://127.0.0.1:{listen}/healthz"],
                  "interval":"2s","timeout":"3s","retries":45}}
    services["oracache-profiles"] = demo("/oracache-profiles",
        {"DB_DSN":"postgres://profiles:profiles@oracache-network:15432/profiles?sslmode=disable",
         "GATEWAY_ADDR":"oracache-network:28080","GATEWAY_ROUTES":primary["routes"],"LISTEN":":8080","PROFILE_COUNT":str(profile_count)},
        {"postgres":{"condition":"service_healthy"},"oracache-network":{"condition":"service_healthy"},primary["id"]:{"condition":"service_started"}},
         8080,["control"])
    deps = {"oracache-profiles":{"condition":"service_healthy"}}
    deps.update({n:{"condition":"service_healthy"} for n in services if n.startswith("repl-proxy-")})
    services["oracache-load"] = demo("/oracache-load",
        {"PROFILE_URL":"http://oracache-network:18080","PROFILE_CONTROL_URL":"http://oracache-profiles:8080",
         "TOXIPROXY_URL":"http://oracache-network:8474","LISTEN":":8081","PROFILE_COUNT":str(profile_count),
         "BENCHMARK_REGIONAL_GATEWAYS":json.dumps(regional,separators=(",",":")),
         "BENCHMARK_REPLICATION_PROXIES":json.dumps(proxies,separators=(",",":")),
         "BENCHMARK_CP_ADDR":"cp-api:28081","BENCHMARK_JOURNAL_PATH":"/journal/runs.json"},deps,8081,["control","receiver"])
    services["oracache-load"]["volumes"]=["benchmark-journal:/journal"]
    points=[[-80,37],[16,52],[103,1],[138,35]]
    endpoints=[{"id":r,"gateway":regional[r][0]["address"],"routes":regional[r][0]["routes"],"point":points[i]} for i,r in enumerate(names)]
    services["oracache-console"] = {"build":{"context":str(ROOT),"dockerfile":"Dockerfile.console","target":"console"},
        "environment":{"CONSOLE_LISTEN":"0.0.0.0:4080","CONSOLE_PROFILE":"Profile topology benchmark","CONSOLE_CP":"cp-api:28081",
          "CONSOLE_REGIONS":json.dumps(endpoints,separators=(",",":")),"CONSOLE_PROMETHEUS":"","CONSOLE_GRAFANA":"",
          "CONSOLE_BENCHMARK_URL":"http://oracache-load:8081","CONSOLE_PROFILES_URL":"http://oracache-profiles:8080",
          "CONSOLE_WRITE":"false","CONSOLE_DOCKER_WRITE":"false"},
        "depends_on":{"oracache-load":{"condition":"service_healthy"}},"networks":["control","receiver"],"ports":[f"127.0.0.1:{port}:4080"],
        "read_only":True,"cap_drop":["ALL"],"security_opt":["no-new-privileges:true"],"tmpfs":["/state:uid=65532,gid=65532,mode=0700"],
        "healthcheck":{"test":["CMD","wget","-q","-O","/dev/null","http://127.0.0.1:4080/healthz"],"interval":"2s","timeout":"3s","retries":30}}
    manifest = {"name":project,"services":services,"networks":{"control":{},"sender":{},"receiver":{}},
                "volumes":{db_volume:{},"benchmark-journal":{}}}
    return manifest,files,regional

def shell(cmd, **kw):
    return subprocess.run(cmd, check=True, text=True, **kw)

def write_files(manifest, files, state, *, private=False):
    state.mkdir(mode=0o700 if private else 0o777,parents=True,exist_ok=True)
    for name,value in {**files,"compose.json":manifest}.items():
        # Only the generated, nonsensitive CP/proxy fixtures are bind-mounted
        # into containers running as UID 65532. The host-only Compose document
        # contains credentials and the manager token; never make it public.
        mounted = name in ("cp.json", "toxiproxy.json") or re.fullmatch(
            r"repl-proxy-region-[b-d]-s[0-3]-n[1-3]\.json", name) is not None
        mode = 0o644 if mounted else 0o600
        target = state/name
        fd,filename=tempfile.mkstemp(prefix=".profile-topology-",suffix=".tmp",dir=state)
        temporary=Path(filename)
        try:
            with os.fdopen(fd,"w") as out:
                out.write(json.dumps(value,indent=2)+"\n")
                out.flush()
                # Explicit mode is needed even with umask 077 on Linux/WSL.
                os.fchmod(out.fileno(),mode)
            temporary.replace(target)
        finally:
            temporary.unlink(missing_ok=True)

def matches_expected_topology(data, regional, partitions, replicas):
    """Check actual CP shape and every Gateway map, not just container state."""
    if not data.get("ready") or data.get("routing_mode") != "fixed" or data.get("partition_count") != partitions:
        return False
    observed = {r["id"]: r for r in data.get("regions", [])}
    if set(observed) != set(regional) or set(data.get("replication_targets", [])) != set(regional) - {"region-a"}:
        return False
    for region, expected in regional.items():
        actual = observed[region]
        if actual.get("role") != ("master" if region == "region-a" else "slave"):
            return False
        gateways = actual.get("gateways", [])
        if {g["id"] for g in gateways} != {g["id"] for g in expected} or len(gateways) != len(expected):
            return False
        if not all(g.get("ready") and g.get("route_revision") == data.get("revision")
                   and g.get("read_routes") == partitions and g.get("write_routes") == partitions for g in gateways):
            return False
        groups = actual.get("partitions", [])
        if {p["id"] for p in groups} != set(range(partitions)) or len(groups) != partitions:
            return False
        for group in groups:
            members = group.get("replicas", [])
            if (not group.get("membership_confirmed") or group.get("membership_joint")
                    or not group.get("membership_matches") or len(members) != replicas
                    or not all(n.get("ready") and n.get("role") in ("leader", "follower") for n in members)
                    or sum(n.get("role") == "leader" for n in members) != 1
                    or not any(n.get("id") == group.get("leader") and n.get("role") == "leader" for n in members)):
                return False
    return True


def ready(compose, regional, partitions, replicas):
    deadline = time.monotonic() + 120
    last = "no actual topology response"
    while time.monotonic() < deadline:
        try:
            raw = shell(compose + ["exec", "-T", "oracache-load", "wget", "-T", "6", "-q", "-O", "-",
                                   "http://127.0.0.1:8081/topology"], capture_output=True, timeout=8).stdout
            data = json.loads(raw)
            if matches_expected_topology(data, regional, partitions, replicas):
                return
            last = data.get("error") or "actual group membership, replica readiness or route maps not yet confirmed"
        except (subprocess.SubprocessError, json.JSONDecodeError, KeyError, TypeError):
            last = "waiting for the load generator topology endpoint"
        time.sleep(1)
    raise RuntimeError(f"regional topology not ready: {last}")


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action",choices=("up","down","render"))
    parser.add_argument("--regions",type=int,default=1)
    parser.add_argument("--partitions",type=int,default=1)
    parser.add_argument("--replicas",type=int,default=3)
    parser.add_argument("--gateways",type=int,default=1)
    parser.add_argument("--port",type=int,default=4089)
    parser.add_argument("--context",help="Docker context (for example colima); defaults to active context")
    args=parser.parse_args()
    docker=["docker"]+(["--context",args.context] if args.context else [])
    compose=docker+["compose","-p",PROJECT,"-f",str(STATE/"compose.json")]
    if args.action=="down":
        if not (STATE/"compose.json").is_file():
            raise ValueError("no generated topology manifest; refusing to run down")
        shell(compose+["down"])
        return
    manifest,files,regional=config(args.regions,args.partitions,args.replicas,args.gateways,args.port)
    if args.action=="render":
        print(json.dumps({"compose":manifest,"files":files},indent=2))
        return
    existing=shell(docker+["ps","-aq","--filter",f"label=com.docker.compose.project={PROJECT}"],capture_output=True).stdout.strip()
    if existing:
        raise ValueError(f"dedicated topology containers already exist; run 'python3 scripts/profile-topology.py down' (same Docker context) before changing settings")
    write_files(manifest,files,STATE)
    shell(compose+["up","--build","-d","--wait","--wait-timeout","120"])
    ready(compose,regional,args.partitions,args.replicas)
    print(f"Ready: {args.regions} regions × {args.partitions} shards × {args.replicas} replicas, {args.gateways} Gateway(s)/region")
    print(f"http://127.0.0.1:{args.port}/benchmark")

if __name__=="__main__":
    try:
        main()
    except (ValueError,RuntimeError,subprocess.SubprocessError) as err:
        print(f"Topology: {err}",file=sys.stderr)
        sys.exit(1)
