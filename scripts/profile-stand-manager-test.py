"""Tests never invoke Docker or the real managed stand."""
import http.client
import importlib.util
import json
from pathlib import Path
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

spec=importlib.util.spec_from_file_location("manager",Path(__file__).with_name("profile-stand-manager.py"))
m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m)

class Fake:
    def __init__(self):self.actions=[];self.up=False;self.wait=None;self.reject=False
    def exists(self):return self.up
    def running(self):return self.up
    def generator_idle(self):return True
    def safe_manifest(self):return {}
    def resources(self,c):
        self.actions.append("resources")
        if self.reject:raise ValueError("not enough disk")
        return {"free_disk_bytes":10**10}
    def stop(self):self.actions.append("stop");self.up=False
    def render(self,c):self.actions.append("render");return {}
    def start(self):
        self.actions.append("start")
        if self.wait:self.wait.wait(2)
        self.up=True
    def verify(self,c,r=None):self.actions.append("verify");return {"profile_count":c["profile_count"],"shared_buffers_bytes":c["shared_buffers_mb"]*(1<<20),"database_bytes":123}


def terminal(manager):
    for _ in range(400):
        s=manager.status()
        if not s["busy"]:return s
        time.sleep(.005)
    raise AssertionError("lifecycle did not finish")


def idle(*args,**kwargs):return 200,[],b'{"state":"idle"}'

class ControllerTest(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory()
        self.p=Fake()
        self.manager=m.Manager(self.p,Path(self.temp.name))
    def tearDown(self):self.temp.cleanup()
    def test_strict_settings_and_guard(self):
        for change in ({"regions":True},{"profile_count":9999},{"regions":4,"partitions":4,"replicas":3},{"shell":"oops"}):
            with self.assertRaises(ValueError): m.validated({**m.DEFAULT,**change})
        self.assertEqual(m.validated(m.DEFAULT),m.DEFAULT)
        self.p.reject=True
        code,_=self.manager.operation("apply",m.DEFAULT)
        self.assertEqual(code,202)
        s=terminal(self.manager)
        self.assertEqual(self.p.actions,["resources"])
        self.assertEqual(s["error"],"not enough disk")
    def test_lifecycle_and_admission(self):
        self.p.wait=threading.Event()
        self.assertEqual(self.manager.operation("apply",m.DEFAULT)[0],202)
        self.assertEqual(self.manager.operation("apply",m.DEFAULT)[0],409)
        self.p.wait.set()
        with patch.object(m,"proxy_request",idle):
            s=terminal(self.manager)
            self.assertEqual(s["state"],"running")
            self.assertEqual(s["actual"]["profile_count"],10000)
            self.assertEqual(self.p.actions,["resources","stop","render","start","verify"])
            with patch.object(m,"proxy_request",return_value=(200,[],b'{"state":"running"}')):
                self.assertEqual(self.manager.operation("stop",None)[0],409)
            self.assertEqual(self.manager.operation("restart",None)[0],202)
            self.assertEqual(terminal(self.manager)["revision"],2)
            self.assertEqual(self.manager.operation("stop",None)[0],202)
            self.assertEqual(terminal(self.manager)["state"],"stopped")
        self.assertEqual(json.loads((Path(self.temp.name)/"manager.json").read_text())["requested"],m.DEFAULT)
    def test_apply_and_run_once(self):
        benchmark={"scenario":"read","requests":100,"rps":100,"pulse":{"write_rps":10,"auto_concurrency":True}}
        requests=[]
        def upstream(method,path,*args,**kwargs):
            if method=="POST":
                requests.append((path,args[0]))
                return 202,[],b'{"id":"test-run"}'
            return idle()
        with patch.object(m,"proxy_request",side_effect=upstream):
            self.assertEqual(self.manager.operation("apply-and-run",m.DEFAULT,m.validate_benchmark(benchmark,m.DEFAULT))[0],202)
            status=terminal(self.manager)
            self.assertEqual(status["run_id"],"test-run")
            self.assertEqual(status["stage"],"ready")
            self.assertEqual(len(requests),1)
            self.assertEqual(json.loads(requests[0][1]),benchmark)
            self.assertEqual(self.manager.operation("restart",None)[0],202)
            self.assertIsNone(terminal(self.manager)["run_id"])
            self.assertEqual(len(requests),1)
        with self.assertRaises(ValueError):
            m.validate_benchmark({"scenario":"stress"},m.DEFAULT)
        with self.assertRaises(ValueError):
            m.validate_benchmark({"rps":100000000},m.DEFAULT)
    def test_timed_benchmark_validation(self):
        settings={"scenario":"read","requests":300,"rps":10000,"pulse":{"write_rps":2000,"auto_concurrency":True,"duration_sec":60}}
        self.assertEqual(m.validate_benchmark(settings,m.DEFAULT),settings)
        self.assertEqual(m.validate_benchmark({**settings,"concurrency":256},m.DEFAULT)["concurrency"],256)
        with self.assertRaises(ValueError):
            m.validate_benchmark({**settings,"concurrency":257},m.DEFAULT)
        with self.assertRaises(ValueError):
            m.validate_benchmark({"rps":100,"concurrency":33},m.DEFAULT)
        self.assertEqual(m.validate_benchmark({**settings,"requests":720000},m.DEFAULT)["requests"],720000)
        self.assertEqual(m.validate_benchmark({"rps":1,"pulse":{"duration_sec":1}},m.DEFAULT)["rps"],1)
        self.assertEqual(m.validate_benchmark({"rps":0,"pulse":{"write_rps":1,"duration_sec":1}},m.DEFAULT)["rps"],0)
        for change in ({"access_pattern":"distinct"},{"rate_mode":"unlimited","rps":0},
                       {"pulse":{"duration_sec":61}}, {"pulse":{"duration_sec":-1}},
                       {"pulse":{"duration_sec":True}}, {"pulse":{"duration_sec":1.5}},
                       {"pulse":{"duration_sec":15},"rps":0}, {"requests":720001}):
            with self.subTest(change=change),self.assertRaises(ValueError):
                m.validate_benchmark({**settings,**change},m.DEFAULT)
        maximum={"rps":0,"pulse":{"duration_sec":15,"saturate_read":True,"saturate_write":True,"auto_concurrency":True}}
        self.assertEqual(m.validate_benchmark(maximum,m.DEFAULT),maximum)
        for change in ({"rate_mode":"unlimited"},{"access_pattern":"distinct"},{"rps":1},{"pulse":{"saturate_write":True}},{"pulse":{"duration_sec":1,"saturate_read":True,"write_rps":1}},{"pulse":{"duration_sec":1,"saturate_read":True,"saturate_write":True},"concurrency":1}):
            with self.subTest(change=change),self.assertRaises(ValueError):
                m.validate_benchmark({**maximum,**change},m.DEFAULT)
        # Old API budget validation still applies without the duration.
        with self.assertRaises(ValueError):
            m.validate_benchmark({"rps":1000,"requests":5001,"pulse":{"write_rps":0}},m.DEFAULT)
        self.assertEqual(m.validate_benchmark({"rps":100,"requests":5000,"pulse":{"write_rps":0}},m.DEFAULT)["requests"],5000)
    def test_private_token(self):
        state=Path(self.temp.name)
        token=m.control_token(state)
        self.assertEqual(len(token),64)
        self.assertEqual(m.control_token(state),token)
        self.assertEqual((state/"control.token").stat().st_mode & 0o777,0o600)
        provider=m.LocalCompose(state=state)
        provider.render(m.DEFAULT)
        doc=json.loads((state/"compose.json").read_text())
        self.assertEqual(doc["services"]["oracache-console"]["environment"]["CONSOLE_STAND_CONTROL_TOKEN"],token)
        self.assertEqual((state/"compose.json").stat().st_mode & 0o777,0o600)
        receipt=json.loads(doc["services"]["oracache-load"]["environment"]["BENCHMARK_DEPLOYMENT"])
        self.assertEqual(receipt,provider.deployment)
        self.assertEqual(receipt["requested"],m.DEFAULT)
        self.assertEqual(len(receipt["receipt_id"]),32)
        self.assertIn(len(receipt["source_revision"]),(40,64))
        self.assertIs(type(receipt["source_dirty"]),bool)
        self.assertNotIn(token,json.dumps(self.manager.status()))
    def test_receipt_recovery_and_partial_stand(self):
        receipt={"receipt_id":"a"*32,"source_revision":"b"*40,"source_dirty":True,"requested":m.DEFAULT}
        self.p.deployment=receipt
        self.manager.operation("apply",m.DEFAULT)
        with patch.object(m,"proxy_request",idle):
            finished=terminal(self.manager)
            reloaded=m.Manager(self.p,Path(self.temp.name))
            self.assertEqual(reloaded.status()["deployment"],receipt)
            self.assertEqual(finished["deployment"],receipt)
        self.manager.transition(state="error",stage="failed")
        with patch.object(m,"proxy_request",side_effect=OSError):
            code,_=self.manager.operation("stop",None)
            self.assertEqual(code,202)
            self.assertEqual(terminal(self.manager)["state"],"stopped")
    def test_manifest_isolation(self):
        doc,files,_=m.topology.config(2,2,3,1,port=m.BACKEND,state=Path(self.temp.name),project=m.PROJECT,profile_count=100000,shared_buffers_mb=32)
        self.assertEqual(doc["name"],m.PROJECT)
        self.assertEqual(set(doc["volumes"]),{"profiles-db-100000","benchmark-journal"})
        pg=doc["services"]["postgres"]
        self.assertIn("shared_buffers=32MB",pg["command"])
        for svc in ("postgres","oracache-profiles","oracache-load"):
            self.assertEqual(doc["services"][svc]["environment"]["PROFILE_COUNT"],"100000")
        self.assertEqual(doc["services"]["oracache-console"]["ports"],["127.0.0.1:4092:4080"])
        self.assertNotIn("docker.sock",json.dumps(doc))

class HTTPTest(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory()
        self.manager=m.Manager(Fake(),Path(self.temp.name))
        self.s=m.Server(("127.0.0.1",0),m.Handler);self.s.manager=self.manager
        self.t=threading.Thread(target=self.s.serve_forever);self.t.start()
    def tearDown(self):
        self.s.shutdown();self.s.server_close();self.t.join();self.temp.cleanup()
    def call(self,method,path,host=m.HOST,origin=m.ORIGIN,action=None,body=None):
        headers={"Host":host}
        if origin:headers["Origin"]=origin
        if action:headers["X-Stand-Action"]=action
        if body is not None:headers["Content-Type"]="application/json"
        c=http.client.HTTPConnection("127.0.0.1",self.s.server_port,timeout=4)
        try:
            c.request(method,path,body,headers);r=c.getresponse();return r.status,r.read()
        finally:c.close()
    def test_http_security_and_proxy(self):
        self.assertEqual(self.call("GET",m.PREFIX+"status",host="evil.local")[0],403)
        self.assertEqual(self.call("GET","//foreign.example")[0],400)
        self.assertEqual(self.call("POST",m.PREFIX+"stop",body=b"{}",origin="http://evil.local",action="1")[0],403)
        self.assertEqual(self.call("POST",m.PREFIX+"stop",body=b"{}")[0],403)
        self.assertEqual(self.call("POST",m.PREFIX+"apply",body=b"{}",action="1")[0],400)
        self.assertEqual(self.call("POST",m.PREFIX+"stop",body=b" "*4097,action="1")[0],400)
        self.assertEqual(self.call("POST","/api/v1/benchmark/runs",body=b"{}")[0],409)
        self.assertEqual(self.call("GET",m.PREFIX+"status")[0],200)
        with patch.object(m,"proxy_request",side_effect=OSError):
            self.assertIn(b"Demo stand",self.call("GET","/benchmark")[1])
        self.assertEqual(self.call("POST",m.PREFIX+"apply",body=json.dumps(m.DEFAULT),action="1")[0],202)
        with patch.object(m,"proxy_request",idle):
            terminal(self.manager)
            self.assertEqual(self.call("POST","/api/v1/benchmark/runs",body=b"{}")[0],200)

if __name__=="__main__":unittest.main()
