#!/usr/bin/env python
"""
Comprehensive E2E Regression Suite: Edge Cases & Multi-Way Scheduling Interference.

Launches controller + 5 agents (LBNL-Q, UCB-Q, LBNL-SWITCH, UCB-SWITCH, LBNL-BSM)
with asymmetric multi-task calibration DAGs and verifies 8 sections:
  1_dag_boot_and_schedule_meta       - Parent->Child + Sibling DAG boot ordering & getSchedule metadata
  2_general_heterogeneous_wave       - Parallel EGP + SPG + BSM + PingPong + Calibrate + invalid arg check
  3_upfront_admission_matrix         - Rule 1 (seq > interval), Rule 2 (seq > local_gap), Policy 1b (cal > gap)
  4_three_way_coresident_interference - shared_monitor + shared_resident + short EGP/SPG/BSM/Calibrate + 3-task DAG
  5_harmonic_dual_periodic_bursts    - Two phase-offset harmonic shared periodic bursts co-existing on LBNL-Q
  6_asymmetric_exclusive_vs_shared   - Shared LBNL-Q + Exclusive UCB-Q allowing LBNL-Q single & blocking cross-node
  7_pause_yield_calibrate_resume     - Exclusive pause -> RESOURCE_BUSY -> yield -> EGP + Calibrate OK -> resume
  8_oos_fail_and_log_check           - on_out_of_spec='fail' releases lock + clean controller/agent logs

Prerequisites:
  - mosquitto running on localhost:1883
  - mongo running on localhost:27017
"""

import asyncio
import json
import logging
import os
import subprocess
import sys
import tempfile
import time
import uuid
from pymongo import MongoClient

from quantnet_mq import Code, EventType
from quantnet_mq.msgclient import MsgClient
from quantnet_mq.msgserver import MsgServer
from quantnet_mq.rpcclient import RPCClient
from quantnet_mq.schema.models import Schema, monitor

logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")
log = logging.getLogger(__name__)

WORKSPACE = os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", ".."))
AGENTS = {
    "LBNL-Q": "conf_lbnl-q.json",
    "UCB-Q": "conf_ucb-q.json",
    "LBNL-SWITCH": "conf_lbnl-switch.json",
    "UCB-SWITCH": "conf_ucb-switch.json",
    "LBNL-BSM": "conf_lbnl-bsm.json",
}


def _clean_env() -> dict:
    blocked = {"http_proxy", "https_proxy", "no_proxy", "all_proxy"}
    return {k: v for k, v in os.environ.items() if k.lower() not in blocked}


def _write_task_json(task_dict: dict, temp_files: list) -> str:
    f = tempfile.NamedTemporaryFile(mode="w", prefix=f"mtx_{task_dict['id']}_", suffix=".json", delete=False)
    json.dump(task_dict, f)
    f.close()
    temp_files.append(f.name)
    return f.name


def make_task_def(
    tid: str,
    name: str,
    periodicity: int,
    dur: int = 1,
    dep=None,
    early: int = 2,
    delay: int = 2,
    status_check: bool = False,
):
    sc = None
    if status_check:
        sc = {
            "Function": "experiments/Calibrations/cal_397_frequency.py",
            "Class": "Cal397Freq",
            "Scanning_parameters": "CF_frequency_397",
            "Result_parameters": [],
            "Experiment_parameters": {},
            "Maximum_duration": 1,
            "Analysis_function": None,
        }
    return {
        "id": tid,
        "Name": name,
        "Purpose": f"Matrix regression calibration {name}",
        "Derived_parameters": [f"param_{tid}"],
        "Periodicity": periodicity,
        "Early_shift_sec": early,
        "Max_delay_sec": delay,
        "Dependency": dep,
        "Status_check": sc,
        "Lightweight_calibration": None,
        "Full_scale_calibration": {
            "Function": "experiments/Calibrations/cal_397_frequency.py",
            "Class": "Cal397Freq",
            "Scanning_parameters": "CF_frequency_397",
            "Result_parameters": ["current_scan.plots.x", "current_scan.plots.y"],
            "Experiment_parameters": {},
            "Maximum_duration": dur,
            "Analysis_function": None,
        },
    }


def make_agent_cfg_for_tasks(template_cfg_path: str, task_defs: list, temp_files: list) -> str:
    with open(template_cfg_path, "r") as f:
        content = f.read()

    abs_cfg_dir = os.path.join(WORKSPACE, "qn-agent", "config") + "/"
    lines = []
    for line in content.splitlines():
        if "../qn-agent/config/" in line:
            line = line.replace("../qn-agent/config/", abs_cfg_dir)
        elif "/qn-agent/config/" in line:
            line = line.replace("/qn-agent/config/", abs_cfg_dir)
        lines.append(line)

    new_lines = []
    skip_until_next = False
    for line in lines:
        if line.startswith("[tasks]"):
            new_lines.append(line)
            for td in task_defs:
                tpath = _write_task_json(td, temp_files)
                new_lines.extend([f"[[{td['id']}]]", f"path={tpath}", ""])
            skip_until_next = True
        elif skip_until_next:
            if line.startswith("[") and not line.startswith("[["):
                skip_until_next = False
                new_lines.append(line)
        else:
            new_lines.append(line)

    tmp = tempfile.NamedTemporaryFile(mode="w", prefix="mtx_agent_cfg_", suffix=".cfg", delete=False)
    tmp.write("\n".join(new_lines) + "\n")
    tmp.close()
    temp_files.append(tmp.name)
    return tmp.name


def start_controller(log_files: list):
    lf = tempfile.NamedTemporaryFile(prefix="ctrl_mtx_", suffix=".log", delete=False)
    lf.close()
    log_files.append(("controller", lf.name))
    cmd = [
        sys.executable,
        "-m",
        "quantnet_controller.cli",
        "--mq-broker-host",
        "localhost",
        "--mq-mongo-host",
        "localhost",
        "-c",
        os.path.join(WORKSPACE, "etc", "quantnet.cfg"),
        "--plugin-path",
        os.path.join(WORKSPACE, "qn-plugins", "plugins"),
        "--schema-path",
        os.path.join(WORKSPACE, "qn-plugins", "plugins", "schema"),
    ]
    with open(lf.name, "w") as f:
        return subprocess.Popen(cmd, stdout=f, stderr=subprocess.STDOUT, env=_clean_env())


def start_agent(agent_id: str, node_config: str, task_defs: list, log_files: list, temp_files: list):
    lf = tempfile.NamedTemporaryFile(prefix=f"agent_mtx_{agent_id}_", suffix=".log", delete=False)
    lf.close()
    log_files.append((agent_id, lf.name))
    cfg_path = make_agent_cfg_for_tasks(
        os.path.join(WORKSPACE, "qn-agent", "config", "agent.cfg"), task_defs, temp_files
    )
    cmd = [
        sys.executable,
        "-m",
        "quantnet_agent.cli",
        "-a",
        agent_id,
        "-n",
        node_config,
        "-c",
        cfg_path,
        "--mq-broker-host",
        "localhost",
        "--no-repl",
        "--interpreter-path",
        os.path.join(WORKSPACE, "qn-plugins", "plugins", "pingpong", "interpreter"),
        "--schema-path",
        os.path.join(WORKSPACE, "qn-plugins", "plugins", "schema"),
    ]
    with open(lf.name, "w") as f:
        return subprocess.Popen(cmd, stdout=f, stderr=subprocess.STDOUT, env=_clean_env())


def terminate_procs(procs):
    for proc in procs:
        try:
            proc.terminate()
        except Exception:
            pass
    for proc in procs:
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()


def check_logs(log_files):
    error_patterns = ["Traceback", "FileNotFoundError", "Errno", "InvalidStateError"]
    false_positives = ["RPC timeout", "--no-repl", "Cannot load local task"]
    errors = []
    for name, path in log_files:
        try:
            with open(path, "r") as f:
                for line in f:
                    s = line.rstrip()
                    if any(p in s for p in error_patterns) and not any(fp in s for fp in false_positives):
                        errors.append((name, s))
        except Exception as exc:
            errors.append((name, f"Could not read log {path}: {exc}"))
    return errors


def clear_db():
    client = MongoClient("mongodb://localhost:27017")
    db = client["quantnet"]
    for name in ("Request", "ExperimentTick", "Monitor", "MonitorState", "Node", "LinkState", "Calibration"):
        db[name].drop()
    client.close()


def load_all_schemas():
    schema_dir = os.path.join(WORKSPACE, "qn-plugins", "plugins", "schema")
    for name in ("pingpong", "spg", "egp", "bsm", "longlived"):
        Schema.load_schema(os.path.join(schema_dir, f"{name}.yaml"), ns=name)


async def wait_nodes_in_spec(node_states: dict, nodes, timeout: float = 8.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if all(node_states.get(n) == "IN_SPEC" for n in nodes):
            return
        await asyncio.sleep(0.25)


async def wait_for_ticks(rpc, rid: str, min_completed: int = 1, timeout: float = 18.0) -> dict:
    deadline = time.monotonic() + timeout
    last_resp = {}
    while time.monotonic() < deadline:
        last_resp = json.loads(
            await rpc.call("longlivedQuery", {"rid": rid, "action": "ticks"}, timeout=10.0)
        )
        if (last_resp.get("summary") or {}).get("ticks_completed", 0) >= min_completed:
            return last_resp
        await asyncio.sleep(0.5)
    return last_resp


async def run_calibration_and_wait(rpc, src: str = "LBNL-Q", dst: str = "LBNL-BSM", timeout: float = 50.0):
    sub = json.loads(
        await rpc.call(
            "calibrate",
            {"type": "calibrate", "parameters": {"type": 1, "src": src, "dst": dst, "power": 0.1, "cal_light": "H"}},
            timeout=20.0,
        )
    )
    assert sub.get("status", {}).get("code") == Code.OK.value, sub
    cal_id = sub["calibrations"][0]["id"]
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        q = json.loads(await rpc.call("calibrate", {"type": "get", "parameters": {"id": cal_id}}, timeout=10.0))
        cals = q.get("calibrations") or []
        if cals:
            code = cals[0].get("status", {}).get("code")
            if code in (Code.OK.value, Code.FAILED.value, Code.RESOURCE_BUSY.value):
                return cals[0]
        await asyncio.sleep(0.5)
    raise AssertionError(f"Calibration {cal_id} did not finish within {timeout}s")


async def run_pingpong(rpc, dests: list, host: str = "localhost"):
    token = uuid.uuid4().hex
    pongs = {}

    async def on_pong(raw_msg):
        data = json.loads(raw_msg) if isinstance(raw_msg, (str, bytes)) else raw_msg
        if isinstance(data, dict) and data.get("agent"):
            pongs[data["agent"]] = data

    pong_srv = MsgServer(f"mtx-pong-{uuid.uuid4().hex[:8]}", host=host)
    pong_srv.subscribe(f"pong-{token}", on_pong)
    await pong_srv.start()
    try:
        resp = json.loads(
            await rpc.call(
                "pingpong",
                {"type": "ping", "destinations": dests, "iterations": 2, "token": token},
                timeout=20.0,
            )
        )
        assert resp.get("status", {}).get("code") == Code.OK.value, resp
        for _ in range(20):
            if len(pongs) >= len(dests):
                break
            await asyncio.sleep(0.5)
        assert len(pongs) == len(dests), f"Incomplete pongs: {pongs}"
    finally:
        await pong_srv.stop()


async def run_simple_agent_exp(rpc, agent_ids: list, *, expect_busy: bool = False):
    payload = {
        "type": "submit",
        "parameters": {"agentIds": agent_ids, "expName": "Simple Experiment", "expParameters": []},
    }
    resp = json.loads(await rpc.call("agentExperiment", payload, timeout=20.0))
    code = resp.get("status", {}).get("code")
    if expect_busy:
        assert code == Code.RESOURCE_BUSY.value, resp
        return resp
    assert code == Code.QUEUED.value, resp
    exp_id = resp["experiments"][0]["exp_id"]
    for _ in range(40):
        g = json.loads(await rpc.call("agentExperiment", {"type": "get", "parameters": {"id": exp_id}}, timeout=10.0))
        exps = g.get("experiments") or []
        if exps and exps[0].get("status", {}).get("code") == Code.OK.value:
            return g
        await asyncio.sleep(0.5)
    raise AssertionError(f"Simple experiment {exp_id} did not finish")


async def main():
    clear_db()
    procs = []
    log_files = []
    temp_files = []
    load_all_schemas()

    node_states = {}
    task_execs = []  # (ts, cid, task_name)

    rpc = RPCClient(f"mtx-rpc-{os.getpid()}", host="localhost")
    for cmd, cls_path in (
        ("longlivedRequest", "quantnet_mq.schema.models.longlived.longlivedRequest"),
        ("longlivedQuery", "quantnet_mq.schema.models.longlived.longlivedQuery"),
        ("spgRequest", "quantnet_mq.schema.models.spg.spgRequest"),
        ("egpRequest", "quantnet_mq.schema.models.egp.egpRequest"),
        ("bsmRequest", "quantnet_mq.schema.models.bsm.bsmRequest"),
        ("pingpong", "quantnet_mq.schema.models.pingpong.pingPongRequest"),
        ("calibrate", "quantnet_mq.schema.models.agentCalibration"),
        ("agentExperiment", "quantnet_mq.schema.models.agentExperiment"),
        ("scheduler.getSchedule", "quantnet_mq.schema.models.scheduler.getSchedule"),
        ("experiment.getState", "quantnet_mq.schema.models.experiment.getState"),
        ("experiment.pause", "quantnet_mq.schema.models.experimentControl"),
        ("experiment.resume", "quantnet_mq.schema.models.experimentControl"),
        ("experiment.cancel", "quantnet_mq.schema.models.experimentControl"),
        ("experiment.get_ticks", "quantnet_mq.schema.models.experimentControl"),
    ):
        rpc.set_handler(cmd, None, cls_path)

    async def on_monitor(raw_msg):
        try:
            data = json.loads(raw_msg) if isinstance(raw_msg, (str, bytes)) else raw_msg
            etype = data.get("eventType")
            rid = str(data.get("rid", ""))
            ts = float(data.get("ts") or time.time())
            val = data.get("value")
            if etype == EventType.AGENT_STATE.value:
                node_states[rid] = str(val)
            elif etype == "agentTaskSchedulerTask" and isinstance(val, str):
                task_execs.append((ts, rid, val))
            elif etype == EventType.AGENT_TASK_RESULT.value and isinstance(val, dict):
                task_execs.append((ts, rid, str(val.get("name", ""))))
        except Exception:
            pass

    mon_srv = MsgServer(f"mtx-mon-{os.getpid()}", host="localhost")
    mon_srv.subscribe("monitor", on_monitor)
    synth_msg = MsgClient("mtx-synth-mon", host="localhost")

    results = {}
    try:
        ctrl_proc = start_controller(log_files)
        procs.append(ctrl_proc)
        await asyncio.sleep(4)

        lbnl_tasks = [
            make_task_def(
                "lbnl_parent_397", "Parent397Freq", periodicity=12, dur=1, dep=None, early=3, delay=3, status_check=True
            ),
            make_task_def(
                "lbnl_child_att",
                "Child397Att",
                periodicity=12,
                dur=1,
                dep=["lbnl_parent_397", "lbnl_sibling_866"],
                early=3,
                delay=3,
            ),
            make_task_def("lbnl_sibling_866", "Sibling866", periodicity=14, dur=1, dep=None, early=3, delay=3),
        ]
        ucb_tasks = [
            make_task_def("ucb_cal_fast", "UCBCal8s", periodicity=10, dur=1, dep=None, early=3, delay=3),
            make_task_def("ucb_cal_slow", "UCBCal13s", periodicity=14, dur=1, dep=None, early=3, delay=3),
        ]
        bsm_tasks = [
            make_task_def("bsm_cal_pol", "BSMPolCal", periodicity=12, dur=1, dep=None, early=3, delay=3),
        ]
        per_agent_tasks = {"LBNL-Q": lbnl_tasks, "UCB-Q": ucb_tasks, "LBNL-BSM": bsm_tasks}

        await rpc.start()
        await mon_srv.start()
        await synth_msg.start()

        topo_dir = os.path.join(WORKSPACE, "qn-mq", "quantnet_mq", "schema", "examples", "topology")
        for aid, cfg_file in AGENTS.items():
            cfg_path = os.path.join(topo_dir, cfg_file)
            procs.append(start_agent(aid, cfg_path, per_agent_tasks.get(aid, []), log_files, temp_files))

        # ------------------------------------------------------------------
        # 1. DAG boot convergence + getSchedule localTasks metadata
        # ------------------------------------------------------------------
        deadline = time.monotonic() + 30.0
        while time.monotonic() < deadline:
            if all(node_states.get(a) == "IN_SPEC" for a in AGENTS):
                break
            await asyncio.sleep(0.5)
        for req_node in ("LBNL-Q", "UCB-Q", "LBNL-BSM"):
            assert node_states.get(req_node) == "IN_SPEC", f"{req_node} not IN_SPEC: {node_states}"
        await asyncio.sleep(2.0)  # allow registration & initial monitor DB writes to settle

        lbnl_task_names = [txt for _, cid, txt in task_execs if cid == "LBNL-Q"]
        parent_idx = next((i for i, t in enumerate(lbnl_task_names) if "Parent397Freq" in t), None)
        sibling_idx = next((i for i, t in enumerate(lbnl_task_names) if "Sibling866" in t), None)
        child_idx = next((i for i, t in enumerate(lbnl_task_names) if "Child397Att" in t), None)
        assert (
            parent_idx is not None
            and sibling_idx is not None
            and child_idx is not None
            and parent_idx < child_idx
            and sibling_idx < child_idx
        ), f"Diamond DAG child fired before both parents on LBNL-Q: {lbnl_task_names}"

        gs = json.loads(
            await rpc.call(
                "scheduler.getSchedule",
                {"startTime": time.time() + 1.0, "slotSize": 0.1, "numSlots": 100},
                topic="rpc/LBNL-Q",
                timeout=10.0,
            )
        )
        assert gs["status"]["code"] == Code.OK.value, gs
        assert str(gs["payload"].get("timeslots", "")).startswith("0x"), gs
        results["1_dag_boot_and_schedule_meta"] = "OK"

        # ------------------------------------------------------------------
        # 2. Heterogeneous general-experiment wave + 4-way parallel EGP burst
        # ------------------------------------------------------------------
        egp_res, spg_res, bsm_res, cal_res, _, _ = await asyncio.gather(
            rpc.call(
                "egpRequest",
                {"source": "LBNL-Q", "destination": "UCB-Q", "pairs": 1, "bellState": "∣Φ+⟩", "fidelity": 0.9},
                timeout=30.0,
            ),
            rpc.call("spgRequest", {"nodes": ["LBNL-Q", "UCB-Q"], "rate": 10, "duration": 1}, timeout=30.0),
            rpc.call("bsmRequest", {"nodes": ["LBNL-Q", "UCB-Q", "LBNL-BSM"]}, timeout=30.0),
            run_calibration_and_wait(rpc, src="LBNL-Q", dst="LBNL-BSM"),
            run_pingpong(rpc, ["LBNL-Q", "UCB-Q", "LBNL-BSM"]),
            run_simple_agent_exp(rpc, ["LBNL-Q"], expect_busy=False),
        )
        assert json.loads(egp_res)["status"]["code"] == Code.OK.value, egp_res
        assert json.loads(spg_res)["status"]["code"] == Code.OK.value, spg_res
        # Uninterruptible 60s short BSM cannot fit inside 7-9s local calibration gaps
        assert json.loads(bsm_res)["status"]["code"] == Code.FAILED.value, bsm_res
        assert cal_res["status"]["code"] == Code.OK.value, cal_res

        par_egps = await asyncio.gather(
            *(
                rpc.call(
                    "egpRequest",
                    {"source": "LBNL-Q", "destination": "UCB-Q", "pairs": 1, "bellState": "∣Φ+⟩", "fidelity": 0.9},
                    timeout=35.0,
                )
                for _ in range(4)
            )
        )
        assert all(json.loads(r)["status"]["code"] == Code.OK.value for r in par_egps), par_egps

        bad_spg = json.loads(
            await rpc.call("spgRequest", {"nodes": ["LBNL-BSM"], "rate": 10, "duration": 1}, timeout=15)
        )
        assert bad_spg["status"]["code"] == Code.INVALID_ARGUMENT.value, bad_spg
        results["2_general_heterogeneous_wave"] = "OK"

        # ------------------------------------------------------------------
        # 3. Rule 1, Rule 2 & Policy 1b upfront admission rejection matrix
        # ------------------------------------------------------------------
        r_seq_gt_int = json.loads(
            await rpc.call(
                "longlivedRequest",
                {
                    "nodes": ["LBNL-Q"],
                    "expType": "shared_monitor",
                    "sequenceDurationSec": 2.5,
                    "schedule": {"duration_sec": 20, "interval_sec": 2.0, "on_out_of_spec": "continue"},
                },
                timeout=15.0,
            )
        )
        assert r_seq_gt_int["status"]["code"] == Code.INVALID_ARGUMENT.value, r_seq_gt_int

        r_seq_gt_lgap = json.loads(
            await rpc.call(
                "longlivedRequest",
                {
                    "nodes": ["LBNL-Q"],
                    "expType": "shared_monitor",
                    "sequenceDurationSec": 11.5,
                    "schedule": {"duration_sec": 30, "interval_sec": 15.0, "on_out_of_spec": "continue"},
                },
                timeout=15.0,
            )
        )
        assert r_seq_gt_lgap["status"]["code"] == Code.RESOURCE_BUSY.value, r_seq_gt_lgap

        r_cal_gt_egap = json.loads(
            await rpc.call(
                "longlivedRequest",
                {
                    "nodes": ["LBNL-Q"],
                    "expType": "shared_monitor",
                    "sequenceDurationSec": 0.6,
                    "schedule": {"duration_sec": 25, "interval_sec": 1.5, "on_out_of_spec": "continue"},
                },
                timeout=15.0,
            )
        )
        assert r_cal_gt_egap["status"]["code"] == Code.RESOURCE_BUSY.value, r_cal_gt_egap
        results["3_upfront_admission_matrix"] = "OK"

        # ------------------------------------------------------------------
        # 4. 3-way co-resident interference: burst + resident + DAG + general wave
        # ------------------------------------------------------------------
        r_burst = json.loads(
            await rpc.call(
                "longlivedRequest",
                {
                    "nodes": ["LBNL-Q"],
                    "expType": "shared_monitor",
                    "rate": 10,
                    "sequenceDurationSec": 1.2,
                    "schedule": {"duration_sec": 45, "interval_sec": 6.0, "on_out_of_spec": "continue"},
                },
                timeout=20.0,
            )
        )
        r_res = json.loads(
            await rpc.call(
                "longlivedRequest",
                {
                    "nodes": ["LBNL-Q"],
                    "expType": "shared_resident",
                    "rate": 10,
                    "schedule": {"duration_sec": 45, "interval_sec": 2.0, "on_out_of_spec": "continue"},
                },
                timeout=20.0,
            )
        )
        assert r_burst["status"]["code"] == Code.RUNNING.value, r_burst
        assert r_res["status"]["code"] == Code.RUNNING.value, r_res
        rid_b, rid_r = r_burst["rid"], r_res["rid"]

        # Second shared_resident on same node is rejected
        r_res2 = json.loads(
            await rpc.call(
                "longlivedRequest",
                {
                    "nodes": ["LBNL-Q"],
                    "expType": "shared_resident",
                    "schedule": {"duration_sec": 20, "interval_sec": 2.0, "on_out_of_spec": "continue"},
                },
                timeout=15.0,
            )
        )
        assert r_res2["status"]["code"] == Code.RESOURCE_BUSY.value, r_res2

        # Coprime 1.7s (17 slots, width 5) vs 6.0s (60 slots, width 12) -> guaranteed collision
        r_coprime = json.loads(
            await rpc.call(
                "longlivedRequest",
                {
                    "nodes": ["LBNL-Q"],
                    "expType": "shared_monitor",
                    "sequenceDurationSec": 0.5,
                    "schedule": {"duration_sec": 45, "interval_sec": 1.7, "on_out_of_spec": "continue"},
                },
                timeout=15.0,
            )
        )
        assert r_coprime["status"]["code"] == Code.RESOURCE_BUSY.value, r_coprime

        wave_start = time.time()
        e_co, s_co, b_co, c_co, _ = await asyncio.gather(
            rpc.call(
                "egpRequest",
                {"source": "LBNL-Q", "destination": "UCB-Q", "pairs": 1, "bellState": "∣Φ+⟩", "fidelity": 0.9},
                timeout=30.0,
            ),
            rpc.call("spgRequest", {"nodes": ["LBNL-Q", "UCB-Q"], "rate": 10, "duration": 1}, timeout=30.0),
            rpc.call("bsmRequest", {"nodes": ["LBNL-Q", "UCB-Q", "LBNL-BSM"]}, timeout=30.0),
            run_calibration_and_wait(rpc, src="LBNL-Q", dst="LBNL-BSM"),
            run_simple_agent_exp(rpc, ["LBNL-Q"], expect_busy=False),
        )
        assert json.loads(e_co)["status"]["code"] == Code.OK.value, e_co
        assert json.loads(s_co)["status"]["code"] == Code.OK.value, s_co
        # 60s short BSM exceeds 3.4s inter-tick gap -> fast-rejected with RESOURCE_BUSY
        assert json.loads(b_co)["status"]["code"] == Code.RESOURCE_BUSY.value, b_co
        assert c_co["status"]["code"] == Code.OK.value, c_co

        s_wide = json.loads(
            await rpc.call("spgRequest", {"nodes": ["LBNL-Q", "UCB-Q"], "rate": 10, "duration": 5}, timeout=15.0)
        )
        assert s_wide["status"]["code"] == Code.RESOURCE_BUSY.value, s_wide

        tb = await wait_for_ticks(rpc, rid_b, min_completed=2, timeout=18.0)
        tr = await wait_for_ticks(rpc, rid_r, min_completed=2, timeout=18.0)
        assert tb["summary"]["ticks_completed"] >= 2, tb
        assert tr["summary"]["ticks_completed"] >= 2, tr
        assert any(t.get("agents", {}).get("LBNL-Q", {}).get("result", {}).get("yield_count", 0) >= 1
                   for t in tr.get("ticks", [])), tr
        assert any(ts > wave_start and cid == "LBNL-Q" for ts, cid, _ in task_execs), "LBNL-Q DAG stalled"

        await rpc.call("longlivedQuery", {"rid": rid_b, "action": "cancel"}, timeout=10.0)
        await rpc.call("longlivedQuery", {"rid": rid_r, "action": "cancel"}, timeout=10.0)
        results["4_three_way_coresident_interference"] = "OK"

        # ------------------------------------------------------------------
        # 5. Dual harmonic shared periodic_bursts on the same QNode
        # ------------------------------------------------------------------
        h1 = json.loads(
            await rpc.call(
                "longlivedRequest",
                {
                    "nodes": ["LBNL-Q"],
                    "expType": "shared_monitor",
                    "schedule": {"duration_sec": 24, "interval_sec": 4.0, "on_out_of_spec": "continue"},
                },
                timeout=15.0,
            )
        )
        h2 = json.loads(
            await rpc.call(
                "longlivedRequest",
                {
                    "nodes": ["LBNL-Q"],
                    "expType": "shared_monitor",
                    "schedule": {"duration_sec": 24, "interval_sec": 4.0, "on_out_of_spec": "continue"},
                },
                timeout=15.0,
            )
        )
        assert h1["status"]["code"] == Code.RUNNING.value and h2["status"]["code"] == Code.RUNNING.value, (h1, h2)
        h_egp = json.loads(
            await rpc.call(
                "egpRequest",
                {"source": "LBNL-Q", "destination": "UCB-Q", "pairs": 1, "bellState": "∣Φ+⟩", "fidelity": 0.9},
                timeout=25.0,
            )
        )
        assert h_egp["status"]["code"] == Code.OK.value, h_egp
        th1 = await wait_for_ticks(rpc, h1["rid"], min_completed=2, timeout=15.0)
        th2 = await wait_for_ticks(rpc, h2["rid"], min_completed=2, timeout=15.0)
        assert th1["summary"]["ticks_completed"] >= 2 and th2["summary"]["ticks_completed"] >= 2, (th1, th2)
        ag_sum = json.loads(await rpc.call("experiment.getState", {}, topic="rpc/LBNL-Q", timeout=5.0))
        active_ll = ag_sum.get("state", {}).get("active_long_lived", [])
        assert ag_sum["status"]["code"] == Code.OK.value and h1["rid"] in active_ll and h2["rid"] in active_ll, ag_sum
        await rpc.call("longlivedQuery", {"rid": h1["rid"], "action": "cancel"}, timeout=10.0)
        await rpc.call("longlivedQuery", {"rid": h2["rid"], "action": "cancel"}, timeout=10.0)
        results["5_harmonic_dual_periodic_bursts"] = "OK"

        # ------------------------------------------------------------------
        # 6. Asymmetric node locking: shared LBNL-Q + exclusive UCB-Q
        # ------------------------------------------------------------------
        a_sh = json.loads(
            await rpc.call(
                "longlivedRequest",
                {
                    "nodes": ["LBNL-Q"],
                    "expType": "shared_monitor",
                    "schedule": {"duration_sec": 45, "interval_sec": 5.5, "on_out_of_spec": "continue"},
                },
                timeout=15.0,
            )
        )
        a_ex = json.loads(
            await rpc.call(
                "longlivedRequest",
                {
                    "nodes": ["UCB-Q"],
                    "expType": "spg",
                    "schedule": {"duration_sec": 45, "interval_sec": 3.0, "on_out_of_spec": "continue"},
                },
                timeout=15.0,
            )
        )
        assert a_sh["status"]["code"] == Code.RUNNING.value and a_ex["status"]["code"] == Code.RUNNING.value, (
            f"a_sh={a_sh}, a_ex={a_ex}"
        )

        await run_simple_agent_exp(rpc, ["LBNL-Q"], expect_busy=False)
        busy_egp = json.loads(
            await rpc.call(
                "egpRequest",
                {"source": "LBNL-Q", "destination": "UCB-Q", "pairs": 1, "bellState": "∣Φ+⟩", "fidelity": 0.9},
                timeout=15.0,
            )
        )
        busy_spg = json.loads(
            await rpc.call("spgRequest", {"nodes": ["LBNL-Q", "UCB-Q"], "rate": 10, "duration": 1}, timeout=15.0)
        )
        assert busy_egp["status"]["code"] == Code.RESOURCE_BUSY.value, busy_egp
        assert busy_spg["status"]["code"] == Code.RESOURCE_BUSY.value, busy_spg

        # Pause UCB-Q exclusive with yield_nodes=True, restart controller, verify gap & yield survive recovery
        py_ex = json.loads(
            await rpc.call("experiment.pause", {"exp_id": a_ex["rid"], "yield_nodes": True}, timeout=10.0)
        )
        assert py_ex["status"]["code"] == Code.PAUSED.value, py_ex
        terminate_procs([ctrl_proc])
        procs.remove(ctrl_proc)
        ctrl_proc = start_controller(log_files)
        procs.append(ctrl_proc)
        await asyncio.sleep(6)

        spg_over_gap = json.loads(
            await rpc.call("spgRequest", {"nodes": ["LBNL-Q", "UCB-Q"], "rate": 10, "duration": 8}, timeout=15.0)
        )
        assert spg_over_gap["status"]["code"] == Code.RESOURCE_BUSY.value, spg_over_gap
        await run_simple_agent_exp(rpc, ["UCB-Q"], expect_busy=False)

        await rpc.call("longlivedQuery", {"rid": a_sh["rid"], "action": "cancel"}, timeout=10.0)
        await rpc.call("longlivedQuery", {"rid": a_ex["rid"], "action": "cancel"}, timeout=10.0)
        results["6_asymmetric_exclusive_vs_shared"] = "OK"

        # ------------------------------------------------------------------
        # 7. Exclusive pause -> yield (EGP + Calibrate) -> health-gated resume
        # ------------------------------------------------------------------
        await wait_nodes_in_spec(node_states, ("LBNL-Q", "UCB-Q"), timeout=8.0)
        e_ll = json.loads(
            await rpc.call(
                "longlivedRequest",
                {
                    "nodes": ["LBNL-Q", "UCB-Q"],
                    "expType": "entanglement",
                    "schedule": {"duration_sec": 40, "interval_sec": 5.5, "on_out_of_spec": "pause"},
                },
                timeout=20.0,
            )
        )
        assert e_ll["status"]["code"] in (Code.RUNNING.value, Code.PAUSED.value), e_ll
        e_rid = e_ll["rid"]
        t_ell = await wait_for_ticks(rpc, e_rid, min_completed=1, timeout=18.0)
        assert (t_ell.get("summary") or {}).get("ticks_completed", 0) >= 1, t_ell

        p1 = json.loads(await rpc.call("experiment.pause", {"exp_id": e_rid, "yield_nodes": False}, timeout=10.0))
        assert p1["status"]["code"] == Code.PAUSED.value
        egp_blk = json.loads(
            await rpc.call(
                "egpRequest",
                {"source": "LBNL-Q", "destination": "UCB-Q", "pairs": 1, "bellState": "∣Φ+⟩", "fidelity": 0.9},
                timeout=15.0,
            )
        )
        assert egp_blk["status"]["code"] == Code.RESOURCE_BUSY.value, egp_blk

        p2 = json.loads(await rpc.call("experiment.pause", {"exp_id": e_rid, "yield_nodes": True}, timeout=10.0))
        assert p2["status"]["code"] == Code.PAUSED.value
        st_p = json.loads(await rpc.call("longlivedQuery", {"rid": e_rid, "action": "status"}, timeout=10.0))
        assert st_p["summary"]["ticks_paused"] == 1, st_p

        e_yld, cal_yld = await asyncio.gather(
            rpc.call(
                "egpRequest",
                {"source": "LBNL-Q", "destination": "UCB-Q", "pairs": 1, "bellState": "∣Φ+⟩", "fidelity": 0.9},
                timeout=30.0,
            ),
            run_calibration_and_wait(rpc, src="LBNL-Q", dst="LBNL-BSM"),
        )
        assert json.loads(e_yld)["status"]["code"] == Code.OK.value, e_yld
        assert cal_yld["status"]["code"] == Code.OK.value, cal_yld

        pre_seq = st_p["summary"]["last_seq"]
        res_ll = json.loads(await rpc.call("experiment.resume", {"exp_id": e_rid}, timeout=10.0))
        assert res_ll["status"]["code"] in (Code.RUNNING.value, Code.PAUSED.value), res_ll
        post_tick_ok = False
        for _ in range(30):
            await asyncio.sleep(0.5)
            q = json.loads(await rpc.call("longlivedQuery", {"rid": e_rid, "action": "status"}, timeout=10.0))
            if q["status"]["code"] == Code.RUNNING.value and (q.get("summary") or {}).get("last_seq", -1) > pre_seq:
                post_tick_ok = True
                break
        assert post_tick_ok, "Paused experiment did not resume advancing"
        await rpc.call("experiment.cancel", {"exp_id": e_rid}, timeout=10.0)
        results["7_pause_yield_calibrate_resume"] = "OK"

        # ------------------------------------------------------------------
        # 8. Long-lived BSM under cal DAG, on_out_of_spec='fail' & log check
        # ------------------------------------------------------------------
        bsm_ll = json.loads(
            await rpc.call(
                "longlivedRequest",
                {
                    "nodes": ["LBNL-Q", "UCB-Q", "LBNL-BSM"],
                    "expType": "bsm",
                    "schedule": {"duration_sec": 20, "interval_sec": 2.0, "on_out_of_spec": "continue"},
                },
                timeout=15.0,
            )
        )
        assert bsm_ll["status"]["code"] == Code.RUNNING.value, bsm_ll
        t_bsm = await wait_for_ticks(rpc, bsm_ll["rid"], min_completed=1, timeout=15.0)
        assert (t_bsm.get("summary") or {}).get("ticks_completed", 0) >= 1, t_bsm
        c_bsm = json.loads(await rpc.call("experiment.cancel", {"exp_id": bsm_ll["rid"]}, timeout=10.0))
        assert c_bsm["status"]["code"] == Code.CANCELLED.value, c_bsm

        await wait_nodes_in_spec(node_states, ("LBNL-Q", "UCB-Q"), timeout=8.0)
        f_ll = json.loads(
            await rpc.call(
                "longlivedRequest",
                {
                    "nodes": ["LBNL-Q", "UCB-Q"],
                    "expType": "entanglement",
                    "schedule": {"duration_sec": 30, "interval_sec": 5.5, "on_out_of_spec": "fail"},
                },
                timeout=15.0,
            )
        )
        assert f_ll["status"]["code"] == Code.RUNNING.value, f_ll
        f_rid = f_ll["rid"]

        oos_evt = monitor.MonitorEvent(
            rid="LBNL-Q", ts=time.time(), eventType=EventType.AGENT_STATE.value, value="PARTIAL_OUT_OF_SPEC"
        )
        await synth_msg.publish("monitor", oos_evt.as_dict())
        failed_cleanly = False
        for _ in range(16):
            await asyncio.sleep(0.25)
            q_f = json.loads(await rpc.call("longlivedQuery", {"rid": f_rid, "action": "status"}, timeout=10.0))
            if q_f["status"]["code"] == Code.FAILED.value:
                failed_cleanly = True
                break
        in_spec_evt = monitor.MonitorEvent(
            rid="LBNL-Q", ts=time.time(), eventType=EventType.AGENT_STATE.value, value="IN_SPEC"
        )
        await synth_msg.publish("monitor", in_spec_evt.as_dict())
        assert failed_cleanly, "on_out_of_spec='fail' did not transition to FAILED"

        egp_after_fail = json.loads(
            await rpc.call(
                "egpRequest",
                {"source": "LBNL-Q", "destination": "UCB-Q", "pairs": 1, "bellState": "∣Φ+⟩", "fidelity": 0.9},
                timeout=20.0,
            )
        )
        assert egp_after_fail["status"]["code"] == Code.OK.value, egp_after_fail

        terminate_procs(procs)
        procs.clear()
        log_errors = check_logs(log_files)
        results["8_oos_fail_and_log_check"] = "OK" if not log_errors else f"FAIL ({len(log_errors)})"

        print("\n" + "=" * 72)
        print("SCHEDULING & INTERFERENCE MATRIX REGRESSION TEST")
        print("=" * 72)
        for k, v in results.items():
            print(f"{k:<38} {v}")
        print("=" * 72)
        if log_errors:
            for name, line in log_errors[:10]:
                print(f"LOG ERROR [{name}]: {line}")
            return False
        return True
    finally:
        await synth_msg.stop()
        await mon_srv.stop()
        await rpc.stop()
        terminate_procs(procs)
        for path in temp_files:
            try:
                os.remove(path)
            except OSError:
                pass


if __name__ == "__main__":
    ok = asyncio.run(main())
    sys.exit(0 if ok else 1)
