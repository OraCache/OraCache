#!/usr/bin/env python3
"""Loopback-only host controller for the disposable, fixed demo Compose project."""
import argparse
import base64
import hashlib
import contextlib
import fcntl
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import importlib.util
import json
import os
import secrets
import stat
import sys
from pathlib import Path
import shutil
import subprocess
import threading
import time
from urllib.parse import urlsplit

ROOT = Path(__file__).resolve().parents[1]
STATE = ROOT / ".console-state" / "profile-stand-manager"
PROJECT = "oracache-demo-managed"
PORT = 4090
BACKEND = 4092
HOST = f"127.0.0.1:{PORT}"
ORIGIN = "http://" + HOST
MAX_BODY = 4096
MAX_RESPONSE = 32 * 1024 * 1024
PREFIX = "/api/v1/demo-stand/"
OPTIONS = dict(regions=[1,2,3,4], partitions=[1,2,4], replicas=[1,3], gateways=[1,2],
               profile_count=[10000,100000,1000000], shared_buffers_mb=[16,32,64,128,256])
DEFAULT = dict(regions=1, partitions=1, replicas=3, gateways=1, profile_count=10000, shared_buffers_mb=128)
LIMITS = {**OPTIONS, "max_nodes": 12}
spec = importlib.util.spec_from_file_location("profile_topology", Path(__file__).with_name("profile-topology.py"))
topology = importlib.util.module_from_spec(spec)
spec.loader.exec_module(topology)


def validated(data):
    if not isinstance(data, dict) or set(data) != set(OPTIONS):
        raise ValueError("Provide exactly the six stand settings")
    for key, values in OPTIONS.items():
        if type(data[key]) is not int or data[key] not in values:
            raise ValueError(f"{key}: choose from {values}")
    topology.validate(data["regions"], data["partitions"], data["replicas"], data["gateways"], BACKEND)
    return dict(data)


def validate_benchmark(data, cfg):
    if not isinstance(data, dict) or set(data) - {"scenario","requests","concurrency","rps","rate_mode","seed","view","access_pattern","network","pulse","profile_count"}:
        raise ValueError("Invalid benchmark fields")
    if data.get("scenario","read")!="read":
        raise ValueError("Apply and run currently supports HTTP profiles")
    def integer(d,key,default,lo,hi):
        v=d.get(key,default)
        if type(v) is not int or not lo<=v<=hi:
            raise ValueError(f"Invalid benchmark {key}")
        return v
    n=integer(data,"requests",1000,100,5000)
    integer(data,"concurrency",8,1,32)
    integer(data,"seed",42,-(1<<63),(1<<63)-1)
    if "profile_count" in data and data["profile_count"]!=cfg["profile_count"]:
        raise ValueError("Benchmark profile_count differs from the requested dataset")
    rps=integer(data,"rps",0,0,10000)
    rate=data.get("rate_mode","fixed")
    if rate not in ("fixed","unlimited") or data.get("view","basic") not in ("basic","overview") or data.get("access_pattern","hot") not in ("hot","uniform","distinct"):
        raise ValueError("Invalid benchmark workload or rate mode")
    pulse=data.get("pulse")
    if pulse is not None:
        if not isinstance(pulse,dict) or set(pulse)-{"write_rps","auto_concurrency"} or type(pulse.get("auto_concurrency",False)) is not bool:
            raise ValueError("Invalid benchmark pulse")
        write=integer(pulse,"write_rps",0,0,2000)
        if rate=="fixed" and (rps+write==0 or n>300*(rps+write)):
            raise ValueError("Invalid fixed GET/PUT rate or offer duration")
        if rate=="unlimited" and (write or pulse.get("auto_concurrency")):
            raise ValueError("Unlimited is read-only with explicit concurrency")
    elif rate=="fixed" and 0<rps<20:
        raise ValueError("Legacy fixed-rate benchmarks require at least 20 RPS")
    if rate=="unlimited" and rps:
        raise ValueError("Unlimited requires zero RPS")
    network=data.get("network",{})
    if not isinstance(network,dict) or set(network)-{"client_rtt_ms","cache_rtt_ms","db_rtt_ms","replication_rtt_ms"}:
        raise ValueError("Invalid network settings")
    for key in ("client_rtt_ms","cache_rtt_ms","db_rtt_ms"):
        integer(network,key,0,0,200)
    rep=network.get("replication_rtt_ms",{})
    if not isinstance(rep,dict) or set(rep)-{f"region-{chr(97+i)}" for i in range(1,cfg["regions"])}:
        raise ValueError("Unknown replication delay target")
    for key in rep:integer(rep,key,0,0,200)
    return dict(data)


def verified_receipt(data):
    if data is None:return None
    if not isinstance(data,dict) or set(data)!={"receipt_id","source_revision","source_dirty","requested"}:
        raise ValueError("Invalid deployment receipt")
    def hex_id(s,sizes):
        return isinstance(s,str) and len(s) in sizes and all(c in "0123456789abcdef" for c in s)
    if not hex_id(data["receipt_id"],(32,)) or not hex_id(data["source_revision"],(40,64)) or type(data["source_dirty"]) is not bool:
        raise ValueError("Invalid deployment identity")
    validated(data["requested"])
    return dict(data)


def atomic_json(path, data):
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(data, indent=2) + "\n")
    temporary.replace(path)


def proxy_request(method, path, body=None, headers=None, timeout=8):
    conn = http.client.HTTPConnection("127.0.0.1", BACKEND, timeout=timeout)
    try:
        conn.request(method, path, body=body, headers=headers or {})
        response = conn.getresponse()
        data = response.read(MAX_RESPONSE + 1)
        if len(data) > MAX_RESPONSE:
            raise RuntimeError("Backend response too large")
        return response.status, response.getheaders(), data
    finally:
        conn.close()


def control_token(state):
    path=state/"control.token"
    try:
        fd=os.open(path,os.O_WRONLY|os.O_CREAT|os.O_EXCL|os.O_NOFOLLOW,0o600)
    except FileExistsError:
        if path.is_symlink() or not stat.S_ISREG(path.stat().st_mode) or stat.S_IMODE(path.stat().st_mode)!=0o600:
            raise RuntimeError("Managed control token must be a private regular file")
        token=path.read_text().strip()
        if len(token)!=64 or any(c not in "0123456789abcdef" for c in token):
            raise RuntimeError("Managed control token is invalid")
        return token
    token=secrets.token_hex(32)
    with os.fdopen(fd,"w") as out:
        out.write(token+"\n")
        out.flush()
        os.fsync(out.fileno())
    return token


class LocalCompose:
    """Only predetermined host commands; the web containers never see Docker."""
    def __init__(self, context=None, state=STATE):
        self.state = state
        self.token=control_token(state)
        self.deployment=None
        self.docker = ["docker"] + (["--context", context] if context else [])
        self.compose = self.docker + ["compose", "-p", PROJECT, "-f", str(state / "compose.json")]

    def command(self, args, timeout):
        try:
            return subprocess.run(args, cwd=ROOT, timeout=timeout, check=True, text=True,
                                  stdout=subprocess.PIPE, stderr=subprocess.PIPE).stdout
        except subprocess.TimeoutExpired as e:
            print("Local host operation timed out",file=sys.stderr,flush=True)
            raise RuntimeError("Local Docker operation timed out") from e
        except subprocess.CalledProcessError as e:
            # Log bounded output locally; the HTTP status receives only a
            # generic failure and the host control token is never logged.
            detail=(e.stderr or "").replace(self.token,"[redacted]")[-2500:]
            print(f"Local host operation exited {e.returncode}: {detail}",file=sys.stderr,flush=True)
            raise RuntimeError("Local Docker command failed; inspect the manager terminal") from e

    def exists(self):
        return bool(self.command(self.docker + ["ps", "-aq", "--filter",
                     f"label=com.docker.compose.project={PROJECT}"], 10).strip())

    def running(self):
        return bool(self.command(self.docker + ["ps", "-q", "--filter",
                     f"label=com.docker.compose.project={PROJECT}"], 10).strip())

    def generator_idle(self):
        # Recovery is safe if a verified local project has no running loader.
        # If it has one, ask the loader directly rather than rely on Console.
        if not self.exists():return True
        self.safe_manifest()
        ids=self.command(self.docker+["ps","-q","--filter",f"label=com.docker.compose.project={PROJECT}","--filter","label=com.docker.compose.service=oracache-load"],10).splitlines()
        if not ids:return True
        if len(ids)!=1:return False
        raw=self.command(self.compose+["exec","-T","oracache-load","wget","-T","5","-q","-O","-","http://127.0.0.1:8081/runs/current"],8)
        return json.loads(raw).get("state") in ("idle","done","error","cancelled")

    def resources(self, cfg):
        info = json.loads(self.command(self.docker + ["info", "--format", "{{json .}}"], 20))
        nodes = cfg["regions"] * cfg["partitions"] * cfg["replicas"]
        ram = int(info.get("MemTotal", 0))
        count = cfg["profile_count"]
        ram_needed = (1536 + nodes*192 + cfg["shared_buffers_mb"] +
                      (512 if count == 100000 else 3072 if count == 1000000 else 0)) * (1<<20)
        disk_needed = ({10000: 3, 100000: 8, 1000000: 50}[count]) * (1<<30)
        disk = shutil.disk_usage(ROOT).free
        source = "host-estimate"
        # The million-profile seed has 130M indexed related rows: require a
        # real Docker-filesystem observation, not just free space on the Mac.
        if count == 1000000 and disk < disk_needed:
            raise ValueError(f"One million profiles requires at least {disk_needed//(1<<30)} GiB free disk; current host has {disk//(1<<30)} GiB")
        if count == 1000000:
            try:
                line = self.command(self.compose + ["exec","-T","postgres","df","-Pk","/var/lib/postgresql/data"], 8).strip().splitlines()[-1]
                disk = min(disk, int(line.split()[3]) * 1024)
                source = "minimum-host-and-docker-volume"
            except (RuntimeError, ValueError, IndexError):
                raise ValueError("One million profiles requires measuring existing Docker volume free space; start a smaller managed dataset first")
        if ram < ram_needed or disk < disk_needed:
            raise ValueError(f"Insufficient resources: need {ram_needed//(1<<20)} MiB Docker RAM and {disk_needed//(1<<30)} GiB free disk")
        return {"docker_memory_bytes":ram,"free_disk_bytes":disk,"disk_source":source,"minimum_memory_bytes":ram_needed,"minimum_disk_bytes":disk_needed}

    def safe_manifest(self):
        path = self.state / "compose.json"
        if not path.is_file() or path.is_symlink():
            raise RuntimeError("Managed manifest missing; refusing to alter existing project")
        doc = json.loads(path.read_text())
        if doc.get("name") != PROJECT:
            raise RuntimeError("Unexpected project name; refusing to alter existing project")
        return doc

    def stop(self):
        if self.exists():
            self.safe_manifest()
            # Refuse a same-name project created with a different manifest.
            labels=self.command(self.docker+["ps","-a","--filter",f"label=com.docker.compose.project={PROJECT}","--format",'{{.Label "com.docker.compose.project.config_files"}}'],10).splitlines()
            if not labels or any(label != str(self.state / "compose.json") for label in labels):
                raise RuntimeError("Existing containers do not use the fixed manager manifest")
            self.command(self.compose + ["down", "--timeout", "25"], 180)

    def render(self, cfg):
        args=[cfg[k] for k in ("regions","partitions","replicas","gateways")]
        doc, files, regional = topology.config(*args, port=BACKEND,state=self.state,project=PROJECT,
                    profile_count=cfg["profile_count"],shared_buffers_mb=cfg["shared_buffers_mb"])
        self.deployment=verified_receipt({
            "receipt_id":secrets.token_hex(16),
            "source_revision":self.command(["git","rev-parse","HEAD"],10).strip(),
            "source_dirty":bool(self.command(["git","status","--porcelain"],10).strip()),
            "requested":dict(cfg),
        })
        doc["services"]["oracache-load"]["environment"]["BENCHMARK_DEPLOYMENT"]=json.dumps(self.deployment,separators=(",",":"))
        doc["services"]["oracache-console"]["environment"]["CONSOLE_STAND_CONTROL_TOKEN"]=self.token
        topology.write_files(doc,files,self.state,private=True)
        return regional

    def start(self):
        self.safe_manifest()
        self.command(self.compose + ["up","--build","-d","--wait","--wait-timeout","1200"], 1800)

    def verify(self, cfg, regional=None):
        regional = regional or {f"region-{chr(97+i)}":[topology.gateway(f"region-{chr(97+i)}", j+1)
                    for j in range(cfg["gateways"])] for i in range(cfg["regions"])}
        topology.ready(self.compose,regional,cfg["partitions"],cfg["replicas"])
        db = self.database()
        manifest=self.safe_manifest()
        env=manifest["services"]["oracache-load"]["environment"]
        expected=verified_receipt(json.loads(env["BENCHMARK_DEPLOYMENT"])) if "BENCHMARK_DEPLOYMENT" in env else None
        if expected is not None:
            current=verified_receipt(json.loads(self.command(self.compose+["exec","-T","oracache-load","printenv","BENCHMARK_DEPLOYMENT"],8)))
            if current!=expected or expected["requested"]!=cfg:
                raise RuntimeError("Deployment receipt does not match the running load generator")
        self.deployment=expected
        if db.get("profile_count") != cfg["profile_count"] or db.get("shared_buffers_bytes") != cfg["shared_buffers_mb"]*(1<<20):
            raise RuntimeError("Measured database configuration does not match the requested dataset or buffers")
        return db

    def database(self):
        raw = self.command(self.compose + ["exec","-T","oracache-profiles","wget","-T","6","-q","-O","-",
                                           "http://127.0.0.1:8080/database"], 10)
        return json.loads(raw)


class Manager:
    def __init__(self, provider, state=STATE):
        self.provider=provider
        self.state=state
        self.lock=threading.RLock()
        self.status_data={"available":True,"state":"stopped","stage":"idle","requested":dict(DEFAULT),
                     "actual":None,"deployment":None,"revision":0,"busy":False,"limits":LIMITS}
        self.persisted=state / "manager.json"
        if self.persisted.is_file():
            last=json.loads(self.persisted.read_text())
            self.status_data["requested"]=validated(last["requested"])
            self.status_data["revision"]=int(last["revision"])
            self.status_data["deployment"]=verified_receipt(last.get("deployment"))
        # If interrupted in a lifecycle operation, only reconcile the known
        # project; no automatic deletion or restart on host manager startup.
        try:
            if provider.exists():
                provider.safe_manifest()
                if not provider.running():
                    raise RuntimeError("Managed containers exist but are stopped; restart to reconcile")
                self.status_data["database"]=provider.verify(self.status_data["requested"])
                if getattr(provider,"deployment",None)!=self.status_data["deployment"]:
                    raise RuntimeError("Persisted deployment receipt differs from running stand")
                self.status_data.update(state="running",stage="ready",actual={**self.status_data["requested"],**self.status_data["database"]})
        except (RuntimeError,ValueError,TypeError,KeyError,subprocess.SubprocessError) as e:
            self.status_data.update(state="error",stage="failed",error=str(e))

    def status(self):
        with self.lock:
            out=dict(self.status_data)
            if out["state"]=="running" and not out["busy"]:
                try:
                    code,_,data=proxy_request("GET","/api/v1/benchmark/runs/current",timeout=2)
                    out["run_active"]=json.loads(data).get("state")=="running" if code==200 else None
                except (OSError,ValueError,RuntimeError,http.client.HTTPException):
                    out["run_active"]=None
            else:out["run_active"]=None
            return out

    def transition(self, **kw):
        with self.lock:
            self.status_data.update(kw)

    def operation(self, action, cfg, benchmark=None):
        with self.lock:
            if self.status_data["busy"]:
                return 409, {"error":"Stand is changing"}
            if action != "stop":
                cfg = validated(cfg if action in ("apply","apply-and-run") else self.status_data["requested"])
            if self.status_data["state"] == "running":
                try:
                    code,_,data=proxy_request("GET","/api/v1/benchmark/runs/current")
                    state=json.loads(data).get("state")
                    if code==200 and state=="running":
                        return 409,{"error":"Stop the active benchmark before changing the stand"}
                    if code!=200 or state not in ("idle","done","error","cancelled"):
                        raise RuntimeError("Unknown generator status")
                except (OSError,ValueError,RuntimeError,http.client.HTTPException):
                    try:
                        if not self.provider.generator_idle():
                            return 409,{"error":"Unable to confirm that the generator is idle"}
                    except (OSError,ValueError,RuntimeError,http.client.HTTPException):
                        return 409,{"error":"Unable to confirm that the generator is idle"}
            elif self.provider.running():
                try:
                    if not self.provider.generator_idle():
                        return 409,{"error":"Unable to confirm that the generator is idle"}
                except (OSError,ValueError,RuntimeError,http.client.HTTPException):
                    return 409,{"error":"Unable to confirm that the generator is idle"}
            self.status_data.update(state="changing",stage="checking",busy=True,error=None,run_id=None)
            snapshot=self.status()
            threading.Thread(target=self.worker,args=(action,cfg,benchmark),daemon=True).start()
            return 202,snapshot

    def worker(self, action, cfg, benchmark=None):
        prior=self.status()
        changed=False
        try:
            if action!="stop":
                resources=self.provider.resources(cfg)
                self.transition(resources=resources)
            self.transition(stage="stopping")
            changed=True
            self.provider.stop()
            self.transition(actual=None,database=None)
            if action=="stop":
                self.transition(state="stopped",stage="idle")
            else:
                self.transition(stage="rendering",requested=cfg)
                regional=self.provider.render(cfg)
                receipt=getattr(self.provider,"deployment",None)
                atomic_json(self.persisted,{"requested":cfg,"revision":prior["revision"]+1,"deployment":receipt})
                self.transition(stage="starting",revision=prior["revision"]+1,deployment=receipt)
                self.provider.start()
                self.transition(stage="verifying")
                db=self.provider.verify(cfg,regional)
                self.transition(actual={**cfg,**db},database=db)
                if action=="apply-and-run":
                    self.transition(stage="launching")
                    # Admission remains exclusive via busy=true until the
                    # single fixed endpoint has accepted or rejected the run.
                    try:
                        headers={"Host":f"127.0.0.1:{BACKEND}","Origin":f"http://127.0.0.1:{BACKEND}","Content-Type":"application/json"}
                        headers["X-OraCache-Stand-Control"]=getattr(self.provider,"token","")
                        code,_,body=proxy_request("POST","/api/v1/benchmark/runs",json.dumps(benchmark).encode(),headers,timeout=30)
                        data=json.loads(body)
                        if code!=202 or not isinstance(data.get("id"),str):
                            self.transition(error=data.get("error","Benchmark was not accepted"))
                        else:self.transition(run_id=data["id"])
                    except (RuntimeError,ValueError,OSError,http.client.HTTPException):
                        self.transition(error="Unable to confirm benchmark admission; not retried")
                self.transition(state="running",stage="ready")
        except (RuntimeError,ValueError,TypeError,KeyError,OSError,subprocess.SubprocessError) as e:
            self.transition(state="error" if changed else "stopped" if prior["actual"] is None else "running",
                            stage="failed",error=str(e))
        finally:
            self.transition(busy=False)


FALLBACK=b"""<!doctype html><meta charset=utf-8><title>OraCache demo stand</title>
<meta name=viewport content="width=device-width, initial-scale=1"><style>
 :root{color-scheme:dark;--bg:#151211;--panel:#1d1917;--raised:#24201e;--line:#38312c;--control:#83786f;--text:#f4f0ec;--muted:#b2a7a0;--accent:#f88433;--red:#f28e87}
:root[data-theme=light]{color-scheme:light;--bg:#f5f2ee;--panel:#fffdf9;--raised:#f2ede7;--line:#dcd3ca;--control:#8b7b6e;--text:#25201c;--muted:#655a52;--accent:#a74100;--red:#a42722}
*{box-sizing:border-box}body{font:16px/1.45 system-ui;max-width:860px;margin:6vh auto;padding:24px;background:var(--bg);color:var(--text)}
main{border:1px solid var(--line);padding:24px;border-radius:12px;background:var(--panel)}h1{font-size:24px;letter-spacing:-.03em}#phase{color:var(--muted)}
form{display:grid;grid-template-columns:repeat(auto-fit,minmax(160px,1fr));gap:14px}
select,button{display:block;width:100%;margin-top:8px;padding:10px;border-radius:8px;border:1px solid var(--control);background:var(--raised);color:var(--text)}
#apply{border-color:var(--accent);background:var(--accent);color:#151211;font-weight:650}:root[data-theme=light] #apply{color:white}
pre{white-space:pre-wrap;color:var(--red)}button{cursor:pointer}button:disabled{opacity:.5}select:focus-visible,button:focus-visible{outline:2px solid var(--accent);outline-offset:3px}</style><main>
<h1>OraCache | Demo stand</h1><p id=phase>Loading status...</p><form id=cfg></form>
<p><button id=apply>Apply and start</button><button id=restart>Restart</button><button id=stop>Stop</button></p><pre id=error></pre></main>
<script>try{const theme=localStorage.getItem('oracache-theme');document.documentElement.dataset.theme=theme==='light'||theme==='system'&&matchMedia('(prefers-color-scheme: light)').matches?'light':'dark'}catch{}let built=false;const f=document.querySelector('#cfg');const actions=['apply','restart','stop'];
async function refresh(){try{const r=await fetch('/api/v1/demo-stand/status',{cache:'no-store'});const s=await r.json();
document.querySelector('#phase').textContent=s.state+' / '+s.stage;document.querySelector('#error').textContent=s.error||'';
if(!built){for(const [k,v] of Object.entries(s.requested)){const l=document.createElement('label');l.textContent=k;const e=document.createElement('select');e.name=k;for(const x of s.limits[k]){const o=document.createElement('option');o.value=x;o.textContent=x;e.append(o)}e.value=v;l.append(e);f.append(l)}built=true}
for(const a of actions)document.getElementById(a).disabled=s.busy;
if(s.state==='running'&&!s.busy&&s.stage==='ready'){const ready=await fetch('/api/v1/benchmark/runs/current',{cache:'no-store'});if(ready.ok)location.replace('/benchmark')}
}catch(e){document.querySelector('#error').textContent='Manager unavailable'}}for(const a of actions){document.getElementById(a).onclick=async()=>{const data=a==='apply'?Object.fromEntries([...new FormData(f)].map(([k,v])=>[k,Number(v)])):{};const r=await fetch('/api/v1/demo-stand/'+a,{method:'POST',headers:{'Content-Type':'application/json','X-Stand-Action':'1'},body:JSON.stringify(data)});if(!r.ok){const e=await r.json();document.querySelector('#error').textContent=e.error||'Action rejected'}else refresh()}}
refresh();setInterval(refresh,2000);</script>"""


FALLBACK_CSP = "default-src 'self'; frame-ancestors 'none'; base-uri 'none'; object-src 'none'; " + "; ".join(
    key+" 'sha256-"+base64.b64encode(hashlib.sha256(FALLBACK.split(start,1)[1].split(end,1)[0]).digest()).decode()+"'"
    for key,start,end in (("script-src",b"<script>",b"</script>"),("style-src",b"<style>",b"</style>")))


class Handler(BaseHTTPRequestHandler):
    server_version="OraCacheStand"
    def send_data(self, code, body, content_type="application/json", headers=()):
        self.send_response(code)
        self.send_header("Content-Type",content_type)
        self.send_header("Content-Length",str(len(body)))
        self.send_header("X-Content-Type-Options","nosniff")
        self.send_header("Cache-Control","no-store")
        self.send_header("Referrer-Policy","no-referrer")
        self.send_header("X-Frame-Options","DENY")
        for key,value in headers:
            if key.lower() in ("x-profile-source","x-db-queries","x-profile-cache-key","content-disposition","content-security-policy"):
                self.send_header(key,value)
        self.end_headers()
        if self.command!="HEAD":
            self.wfile.write(body)

    def json(self,code,body):
        self.send_data(code,json.dumps(body).encode())

    def do_GET(self): self.dispatch()
    def do_HEAD(self): self.dispatch()
    def do_POST(self): self.dispatch()

    def dispatch(self):
        self.close_connection=True
        if self.headers.get_all("Host") != [HOST]:
            self.json(403,{"error":"Loopback Host required"})
            return
        raw_path=self.requestline.split()[1]
        path=urlsplit(self.path)
        if raw_path.startswith("//") or path.scheme or path.netloc or not self.path.startswith("/") or self.path.startswith("//") or "\\" in self.path or len(self.path)>4096:
            self.json(400,{"error":"Invalid request path"})
            return
        origins=self.headers.get_all("Origin")
        if origins is not None and origins != [ORIGIN]:
            self.json(403,{"error":"Cross-origin request rejected"});return
        body=None
        if self.command=="POST":
            if self.headers.get_all("Origin") != [ORIGIN]:
                self.json(403,{"error":"Same-origin POST required"});return
            if self.headers.get("Transfer-Encoding") or len(self.headers.get_all("Content-Length") or [])!=1:
                self.json(400,{"error":"Bounded Content-Length required"});return
            try:
                n=int(self.headers["Content-Length"])
                if not 0<=n<=MAX_BODY: raise ValueError()
                if self.headers.get_content_type()!="application/json":raise ValueError()
                body=self.rfile.read(n)
            except (ValueError,OSError):
                self.json(400,{"error":"Bounded JSON request required"});return
        manager=self.server.manager
        if path.path.startswith(PREFIX):
            endpoint=path.path[len(PREFIX):]
            if self.command=="GET" and endpoint=="status" and not path.query:
                self.json(200,manager.status());return
            if self.command=="POST" and endpoint in ("apply","apply-and-run","stop","restart") and not path.query:
                if self.headers.get_all("X-Stand-Action") != ["1"]:
                    self.json(403,{"error":"Stand action header required"});return
                try:
                    cfg=json.loads(body)
                    if endpoint=="apply-and-run":
                        if not isinstance(cfg,dict) or set(cfg)!={"config","benchmark"}:
                            raise ValueError("Provide config and benchmark")
                        stand=validated(cfg["config"])
                        benchmark=validate_benchmark(cfg["benchmark"],stand)
                        code,data=manager.operation(endpoint,stand,benchmark)
                    else:
                        if endpoint!="apply" and cfg!={}:raise ValueError("Expected empty object")
                        code,data=manager.operation(endpoint,cfg)
                    self.json(code,data)
                except (ValueError,TypeError) as e:
                    self.json(400,{"error":str(e)})
                except (RuntimeError,OSError):
                    self.json(503,{"error":"Stand control unavailable"})
                return
            self.json(404,{"error":"Unknown manager endpoint"});return
        if self.command=="POST" and not path.path.startswith("/api/v1/"):
            self.json(405,{"error":"POST is restricted to local console API"});return
        # Atomic admission: manager actions and generator start cannot pass
        # this lock at the same time. Other mutations are also blocked when down.
        try:
            with manager.lock if self.command=="POST" else contextlib.nullcontext():
                if self.command=="POST" and (manager.status()["busy"] or manager.status()["state"]!="running"):
                    self.json(409,{"error":"Stand is not ready"});return
                headers={"Host":f"127.0.0.1:{BACKEND}"}
                if self.command=="POST":
                    headers.update({"Origin":f"http://127.0.0.1:{BACKEND}","Content-Type":"application/json","X-OraCache-Stand-Control":getattr(manager.provider,"token","")})
                code,rheaders,data=proxy_request(self.command,self.path,body,headers,timeout=30)
                typ=next((v for k,v in rheaders if k.lower()=="content-type"),"application/octet-stream")
                self.send_data(code,data,typ,rheaders)
        except (RuntimeError,OSError,http.client.HTTPException):
            if self.command in ("GET","HEAD") and not path.path.startswith("/api/"):
                self.send_data(200,FALLBACK,"text/html; charset=utf-8",[("Content-Security-Policy",FALLBACK_CSP)])
            else:self.json(503,{"error":"Managed stand unavailable"})


class Server(ThreadingHTTPServer):
    daemon_threads=True
    def get_request(self):
        conn,address=super().get_request()
        conn.settimeout(10)
        return conn,address


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--context",help="Local Docker context (for example colima)")
    args=parser.parse_args()
    STATE.mkdir(parents=True,exist_ok=True)
    with (STATE/"manager.lock").open("a+") as lock:
        try:fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BlockingIOError:raise SystemExit("Another local demo manager holds the lock")
        manager=Manager(LocalCompose(args.context))
        with Server(("127.0.0.1",PORT),Handler) as server:
            server.manager=manager
            print(f"Demo stand manager: {ORIGIN}/benchmark",flush=True)
            server.serve_forever()


if __name__=="__main__":
    main()
