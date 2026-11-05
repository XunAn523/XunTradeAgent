"""Exercise real child processes and explicit input capability violations."""
import asyncio
from copy import deepcopy
from datetime import datetime,timedelta,timezone
import hashlib
import json
from pathlib import Path
import socket
import sys
import time
from uuid import uuid4

import psutil
import pytest

from platforms.factor_hub.adapters.mining_process import run_process
from platforms.factor_hub.adapters.phase_executor import execute_phase
from platforms.factor_hub.adapters.phase_capabilities import compute_environment,compute_capabilities,read_packet,write_packet
from platforms.factor_hub.application.mining_phases import search_phase,validation_phase
from platforms.factor_hub.domain.mining_contracts import MiningRequest,canonical_hash
from platforms.factor_hub.domain.research_input import InputProtocol,preflight

ROOT=Path(__file__).resolve().parents[2]


def search_input():
    config=MiningRequest.model_validate({"snapshot_id":str(uuid4()),"research_series_id":"process-technical-fixture",
        "templates":[{"kind":"MOMENTUM","parameters":{"window":[2,3]}}],
        "validation":{"evaluation_scope":"TECHNICAL_TEST","minimum_abs_validation_ic":0,"minimum_holdout_ic":-1,
            "minimum_net_return":-1,"minimum_positive_validation_folds":0},
        "execution":{"market":"CONFIGURED_TEST","quantity_step":"1","settlement_sessions":0,"price_limit_rate":None,
            "commission_rate":"0","minimum_commission":"0","sell_tax_rate":"0","slippage_bps":"0"},
        "split":{"warmup":4,"train_fraction":0.5,"validation_fraction":0.25,"minimum_train":4,
            "minimum_validation":4,"minimum_holdout":4,"minimum_coverage":0.5}})
    start=datetime(2026,1,1,1,30,tzinfo=timezone.utc)
    prices=[10+(i%8)/10 for i in range(80)]
    bars=[{"instrument_id":"EQUITY:CN.SSE:600519","timeframe":"1d","open_time":(start+timedelta(days=i)).isoformat(),
        "close_time":(start+timedelta(days=i,hours=5)).isoformat(),"open":str(price),"close":str(price),
        "high":str(price+0.1),"low":str(price-0.1),"volume":"100000","is_closed":True,"quality_status":"AVAILABLE"}
        for i,price in enumerate(prices)]
    calendar=[bar["open_time"] for bar in bars]
    split=preflight(bars,calendar,InputProtocol(**config.split.model_dump()))["segments"]
    # Known arithmetic labels exercise process separation, not market performance.
    from platforms.factor_hub.domain.formula_evaluator import evaluate_formula
    from platforms.factor_hub.domain.registry import make_formula
    values=evaluate_formula(make_formula("MOMENTUM",{"window":2}),tuple(bars)).values
    for segment in split.values():
        for sample in segment["samples"]:
            sample["label"]=values[sample["index"]]
    payload={"configuration":config.search_configuration().canonical(),"bars":bars[:60],
        "split":{key:split[key] for key in ("train","validation")},"expected_opens":calendar[:60],
        "reference_manifest":[],"previous_attempts":0}
    return config,payload,bars,calendar,split


def test_capabilities_exclude_credentials_unregistered_files_and_network(tmp_path,monkeypatch):
    monkeypatch.setenv("DATABASE_URL","must-not-leak")
    monkeypatch.setenv("AGENT_LLM_API_KEY","must-not-leak")
    monkeypatch.setenv("S3_SECRET_KEY","must-not-leak")
    assert not set(compute_environment()) & {"DATABASE_URL","AGENT_LLM_API_KEY","S3_SECRET_KEY"}
    allowed=tmp_path/"allowed.json"
    secret=tmp_path/"secret.json"
    allowed.write_text("allowed")
    secret.write_text("hidden")
    with compute_capabilities(read_paths=(allowed,),write_paths=()):
        assert allowed.read_text()=="allowed"
        with pytest.raises(PermissionError,match="capability"):
            secret.read_text()
        with pytest.raises(PermissionError,match="capability"):
            allowed.write_text("changed")
        with pytest.raises(PermissionError,match="network"):
            socket.socket()
    assert secret.read_text()=="hidden" and allowed.read_text()=="allowed"


def test_phase_packets_reject_corruption_wrong_role_and_full_holdout(tmp_path):
    config,payload,bars,calendar,split=search_input()
    path=tmp_path/"input.json"
    digest=write_packet(path,role="search",run_id="run",request_hash=config.request_hash(),payload=payload)
    assert read_packet(path,role="search",expected_hash=digest)["payload"]==payload
    with pytest.raises(PermissionError,match="wrong role"):
        read_packet(path,role="validate",expected_hash=digest)
    path.write_bytes(path.read_bytes()+b" ")
    with pytest.raises(ValueError,match="checksum"):
        read_packet(path,role="search",expected_hash=digest)
    for changed in ({**payload,"split":split},{**payload,"bars":bars},{**payload,"expected_opens":calendar},
                    {**payload,"configuration":config.canonical()}):
        with pytest.raises((PermissionError,ValueError)):
            search_phase(changed)


async def phase(tmp_path,role,payload):
    directory=tmp_path/role
    events=[]
    async def progress(item):
        events.append(item)
    outcome,result=await execute_phase(role=role,run_id="run-1",request_hash="a"*64,payload=payload,
        directory=directory,seconds=15,memory_mb=512,progress=progress)
    assert outcome.state=="SUCCEEDED",(outcome,(directory/"process.log").read_text())
    raw=(directory/"result.json").read_bytes()
    packet=read_packet(directory/"result.json",role=role,expected_hash=hashlib.sha256(raw).hexdigest())
    assert packet["run_id"]=="run-1" and packet["request_hash"]=="a"*64
    assert packet["payload"]["usage"]["maximum_rss_bytes"]>0 and outcome.maximum_rss_bytes>0
    return result,events


@pytest.mark.asyncio
async def test_actual_search_then_independent_validator_processes(tmp_path):
    config,payload,bars,calendar,split=search_input()
    searched,events=await phase(tmp_path,"search",payload)
    assert searched["state"]=="SUCCEEDED" and searched["attempt_count"]==2 and searched["selected"]
    assert [item["type"] for item in events]==["START","DONE","START","DONE"]
    validation={"configuration":payload["configuration"],"bars":bars,"split":split,"expected_opens":calendar,
        "snapshot_hash":"b"*64,"preflight_ready":True,"trial_count":2,"selected":searched["selected"],
        "selection_hash":searched["selection_hash"],"holdout_access":{"state":"GRANTED","prior_seen":False}}
    validated,_=await phase(tmp_path,"validate",validation)
    assert validated["state"]=="SUCCEEDED" and validated["reports"][0]["report"]["passed"]
    frozen=deepcopy(searched["selected"])
    validation["holdout_access"]={"state":"DENIED","prior_seen":True}
    denied=validation_phase(validation)
    assert denied["reports"]==[] and denied["reason"]=="HOLDOUT_PREVIOUSLY_SEEN"
    assert searched["selected"]==frozen
    validation["selected"][0]["selection"]["mapping"]["direction"]*=-1
    with pytest.raises(ValueError,match="changed after"):
        validation_phase(validation)


@pytest.mark.asyncio
async def test_zero_candidates_and_restart_trial_budget_are_preserved(tmp_path):
    config,payload,_,_,_=search_input()
    payload["bars"]=[{**row,"open":"10","high":"10.1","low":"9.9","close":"10"} for row in payload["bars"]]
    searched,_=await phase(tmp_path,"search",payload)
    assert searched["state"]=="SUCCEEDED" and not searched["selected"]
    payload["previous_attempts"]=config.budget.max_attempts-1
    events=[]
    exhausted=search_phase(payload,progress=events.append)
    assert exhausted["state"]=="BUDGET_EXHAUSTED" and exhausted["attempt_count"]==1
    assert events[0]["trial"]["sequence"]==config.budget.max_attempts


@pytest.mark.asyncio
@pytest.mark.parametrize("fault,expected",[("time","WALL_TIME_LIMIT"),("memory","MEMORY_LIMIT"),
                                          ("cancel","CANCEL_REQUESTED"),("lease","LEASE_LOST")])
async def test_watchdog_stops_owned_child_and_counts_started_trial(tmp_path,fault,expected):
    directory=tmp_path/fault
    directory.mkdir()
    # The helper is test-only; production compute CLI accepts two registered roles.
    script=tmp_path/"fault.py"
    script.write_text("import json,os,time\nfrom pathlib import Path\n"
        f"root=Path({str(directory)!r})\n"
        "(root/'progress.ndjson').write_text(json.dumps({'type':'START','trial':{'sequence':1}})+'\\n')\n"
        "(root/'pid').write_text(str(os.getpid()))\n"
        +( "memory=bytearray(200*1024**2)\nfor offset in range(0,len(memory),4096): memory[offset]=1\n" if fault=="memory" else "")+"time.sleep(30)\n")
    events=[]
    async def progress(item):
        events.append(item)
    async def heartbeat():
        if (directory/"pid").exists() and fault in {"cancel","lease"}:
            return "CANCELLED" if fault=="cancel" else "LEASE_LOST"
    start=time.monotonic()
    outcome=await run_process([sys.executable,str(script)],cwd=ROOT,environment=compute_environment(),
        directory=directory,seconds=1 if fault=="time" else 10,memory_mb=128,heartbeat=heartbeat,progress=progress)
    assert outcome.reason==expected and time.monotonic()-start<8
    assert events==[{"type":"START","trial":{"sequence":1}}]
    assert not psutil.pid_exists(int((directory/"pid").read_text()))


@pytest.mark.asyncio
async def test_slow_heartbeat_does_not_block_resource_watchdog(tmp_path):
    directory=tmp_path/"slow-db"
    async def heartbeat():
        await asyncio.sleep(30)
    start=time.monotonic()
    outcome=await run_process([sys.executable,"-c","import time; time.sleep(30)"],cwd=ROOT,
        environment=compute_environment(),directory=directory,seconds=0.5,memory_mb=512,heartbeat=heartbeat)
    assert outcome.reason=="WALL_TIME_LIMIT" and time.monotonic()-start<3
