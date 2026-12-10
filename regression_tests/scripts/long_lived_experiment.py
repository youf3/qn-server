#!/usr/bin/env python
"""
Self-contained end-to-end regression test for long-lived experiments.

Tests:
  1. Launch two different long-lived experiment types concurrently:
       - shared_monitor (periodic_burst, allow_interleaving=True) on LBNL-Q
       - shared_resident (continuous_resident, allow_interleaving=True) on UCB-Q
     Verifies both run simultaneously, advance ticks, and emit experimentTick MQTT events.
  2. Periodic local calibration tasks (Periodicity=5s, Maximum_duration=1s) verified on EACH type:
       - agentTaskSchedulerTask and agentTaskResult MQTT events observed on both LBNL-Q and UCB-Q
         while both long-lived experiments are running.
       - periodic_burst negotiates free timeslots around calibrations with ticks_failed == 0.
       - continuous_resident yields via preemption hooks (yield_count >= 1) and resumes cleanly.
  3. Concurrent short experiments allowed while both long-lived types are active:
       - egpRequest, spgRequest, pingpong, and 1-node agentExperiment all return Code.OK while
         both long-lived experiments keep advancing ticks.
  4. Mixed exclusive vs. shared enforcement across simultaneously active nodes:
       - LBNL-Q (shared_monitor, allow_interleaving=True) still admits 1-node agentExperiment,
       - UCB-Q (spg, continuous_resident, allow_interleaving=False) rejects 1-node agentExperiment,
         2-node spgRequest, and conflicting long-lived entanglement with Code.RESOURCE_BUSY.
  5. Multi-node exclusive periodic_burst entanglement + pause/resume/cancel lifecycle controls.
  6. Multi-node continuous_resident BSM + controller restart crash recovery (recover_on_startup).
  7. Clean controller/agent logs with zero Tracebacks or unhandled errors.

Prerequisites:
  - mosquitto running on localhost:1883
  - mongo running on localhost:27017

Usage (from qn-server/):
  python -u regression_tests/scripts/long_lived_experiment.py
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
from quantnet_mq.msgserver import MsgServer
from quantnet_mq.rpcclient import RPCClient
from quantnet_mq.schema.models import Schema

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


def make_fast_calibration_task_file(temp_files: list) -> str:
    """Create a fast periodic local calibration JSON (Periodicity=5s, Duration=1s)."""
    calibration_json = {
        "id": "ll_periodic_calibration",
        "Name": "LL Periodic Calibration",
        "Purpose": "Fast periodic local calibration for long-lived regression (6s period, 1s duration)",
        "Derived_parameters": [],
        "Periodicity": 7,
        "Early_shift_sec": 2,
        "Max_delay_sec": 2,
        "Dependency": None,
        "Status_check": None,
        "Lightweight_calibration": None,
        "Full_scale_calibration": {
            "Function": "experiments/Calibrations/cal_397_frequency.py",
            "Class": "Cal397Freq",
            "Scanning_parameters": "CF_frequency_397",
            "Result_parameters": ["current_scan.plots.x", "current_scan.plots.y"],
            "Experiment_parameters": {},
            "Maximum_duration": 1,
            "Analysis_function": None,
        },
    }
    cal_file = tempfile.NamedTemporaryFile(mode="w", prefix="ll_cal_", suffix=".json", delete=False)
    json.dump(calibration_json, cal_file)
    cal_file.close()
    temp_files.append(cal_file.name)
    return cal_file.name


def make_local_agent_cfg(workspace: str, template_cfg_path: str, cal_task_path: str, temp_files: list) -> str:
    """Create a temporary agent.cfg referencing workspace paths and the fast calibration task."""
    with open(template_cfg_path, "r") as f:
        content = f.read()

    abs_cfg_dir = os.path.join(workspace, "qn-agent", "config") + "/"
    lines = []
    for line in content.splitlines():
        if "../qn-agent/config/" in line:
            line = line.replace("../qn-agent/config/", abs_cfg_dir)
        elif "/qn-agent/config/" in line:
            line = line.replace("/qn-agent/config/", abs_cfg_dir)
        lines.append(line)

    new_lines = []
    skip_until_next_section = False
    for line in lines:
        if line.startswith("[tasks]"):
            new_lines.append(line)
            new_lines.append("[[ll_periodic_calibration]]")
            new_lines.append(f"path={cal_task_path}")
            new_lines.append("")
            skip_until_next_section = True
        elif skip_until_next_section:
            if line.startswith("[") and not line.startswith("[["):
                skip_until_next_section = False
                new_lines.append(line)
        else:
            new_lines.append(line)

    tmp = tempfile.NamedTemporaryFile(mode="w", prefix="agent_ll_cfg_", suffix=".cfg", delete=False)
    tmp.write("\n".join(new_lines) + "\n")
    tmp.close()
    temp_files.append(tmp.name)
    return tmp.name


def _clean_env() -> dict:
    """Strip proxy env vars so ConfigParser(os.environ) never raises DuplicateOptionError."""
    blocked = {"http_proxy", "https_proxy", "no_proxy", "all_proxy"}
    return {k: v for k, v in os.environ.items() if k.lower() not in blocked}


def start_controller(log_files: list):
    log_file = tempfile.NamedTemporaryFile(prefix="ctrl_ll_", suffix=".log", delete=False)
    log_file.close()
    log_files.append(("controller", log_file.name))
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
    with open(log_file.name, "w") as f:
        return subprocess.Popen(cmd, stdout=f, stderr=subprocess.STDOUT, env=_clean_env())


def start_agent(agent_id: str, node_config: str, cal_task_path: str, log_files: list, temp_files: list):
    log_file = tempfile.NamedTemporaryFile(prefix=f"agent_ll_{agent_id}_", suffix=".log", delete=False)
    log_file.close()
    log_files.append((agent_id, log_file.name))
    local_cfg = make_local_agent_cfg(
        WORKSPACE,
        os.path.join(WORKSPACE, "qn-agent", "config", "agent.cfg"),
        cal_task_path,
        temp_files,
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
        local_cfg,
        "--mq-broker-host",
        "localhost",
        "--no-repl",
        "--interpreter-path",
        os.path.join(WORKSPACE, "qn-plugins", "plugins", "pingpong", "interpreter"),
        "--schema-path",
        os.path.join(WORKSPACE, "qn-plugins", "plugins", "schema"),
    ]
    with open(log_file.name, "w") as f:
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
            log.warning(f"Could not read log {path}: {exc}")
    return errors


def clear_db():
    client = MongoClient("mongodb://localhost:27017")
    db = client["quantnet"]
    for name in ("Request", "ExperimentTick", "Monitor", "MonitorState", "Node", "LinkState"):
        db[name].drop()
    client.close()


def load_all_schemas():
    schema_dir = os.path.join(WORKSPACE, "qn-plugins", "plugins", "schema")
    for name in ("pingpong", "spg", "egp", "bsm", "longlived"):
        Schema.load_schema(os.path.join(schema_dir, f"{name}.yaml"), ns=name)


async def wait_for_ticks(rpc, rid: str, min_completed: int = 1, timeout: float = 15.0) -> dict:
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


async def submit_simple_agent_exp(rpc, agent_ids: list, *, expect_busy: bool = False):
    payload = {
        "type": "submit",
        "parameters": {
            "agentIds": agent_ids,
            "expName": "Simple Experiment",
            "expParameters": [],
        },
    }
    resp = json.loads(await rpc.call("agentExperiment", payload, timeout=20.0))
    code = resp.get("status", {}).get("code")
    if expect_busy:
        assert code == Code.RESOURCE_BUSY.value, f"Expected RESOURCE_BUSY for {agent_ids}, got {resp}"
        return resp

    assert code == Code.QUEUED.value, f"Expected QUEUED for {agent_ids}, got {resp}"
    exp_id = resp["experiments"][0]["exp_id"]
    deadline = time.monotonic() + 20.0
    last_get = {}
    while time.monotonic() < deadline:
        last_get = json.loads(
            await rpc.call("agentExperiment", {"type": "get", "parameters": {"id": exp_id}}, timeout=10.0)
        )
        exps = last_get.get("experiments") or []
        if exps:
            st_code = exps[0].get("status", {}).get("code")
            if st_code == Code.OK.value:
                return last_get
            assert st_code != Code.FAILED.value, f"Short agentExperiment failed: {last_get}"
        await asyncio.sleep(0.5)
    raise AssertionError(f"Short agentExperiment {exp_id} did not finish: {last_get}")


async def run_pingpong(rpc, dests: list, host: str = "localhost"):
    token = uuid.uuid4().hex
    pongs = {}

    async def on_pong(raw_msg):
        data = json.loads(raw_msg) if isinstance(raw_msg, (str, bytes)) else raw_msg
        if isinstance(data, dict) and data.get("agent"):
            pongs[data["agent"]] = data

    pong_server = MsgServer(f"ll-pong-{uuid.uuid4().hex[:8]}", host=host)
    pong_server.subscribe(f"pong-{token}", on_pong)
    await pong_server.start()
    try:
        resp = json.loads(
            await rpc.call(
                "pingpong",
                {"type": "ping", "destinations": dests, "iterations": 2, "token": token},
                timeout=20.0,
            )
        )
        assert resp.get("status", {}).get("code") == Code.OK.value, f"PingPong RPC failed: {resp}"
        for _ in range(20):
            if len(pongs) >= len(dests):
                break
            await asyncio.sleep(0.5)
        assert len(pongs) == len(dests) and all(
            rec.get("phase") == "done_success" and rec.get("successes") == 2 for rec in pongs.values()
        ), f"Incomplete pingpong pongs: {pongs}"
    finally:
        await pong_server.stop()


async def main():
    clear_db()
    procs = []
    agent_procs = []
    agent_map = {}
    ctrl_proc = None
    log_files = []
    temp_files = []

    tick_events = []
    local_task_starts = []
    local_task_results = []

    load_all_schemas()

    rpc = RPCClient(f"ll-regression-{os.getpid()}", host="localhost")
    rpc.set_handler("longlivedRequest", None, "quantnet_mq.schema.models.longlived.longlivedRequest")
    rpc.set_handler("longlivedQuery", None, "quantnet_mq.schema.models.longlived.longlivedQuery")
    rpc.set_handler("spgRequest", None, "quantnet_mq.schema.models.spg.spgRequest")
    rpc.set_handler("egpRequest", None, "quantnet_mq.schema.models.egp.egpRequest")
    rpc.set_handler("pingpong", None, "quantnet_mq.schema.models.pingpong.pingPongRequest")
    rpc.set_handler("agentExperiment", None, "quantnet_mq.schema.models.agentExperiment")
    rpc.set_handler("experiment.pause", None, "quantnet_mq.schema.models.experimentControl")
    rpc.set_handler("experiment.resume", None, "quantnet_mq.schema.models.experimentControl")
    rpc.set_handler("experiment.cancel", None, "quantnet_mq.schema.models.experimentControl")
    rpc.set_handler("experiment.getState", None, "quantnet_mq.schema.models.experiment.getState")
    rpc.set_handler("experiment.get_ticks", None, "quantnet_mq.schema.models.experimentControl")

    async def on_monitor(msg):
        try:
            data = json.loads(msg) if isinstance(msg, (str, bytes)) else msg
            if not isinstance(data, dict):
                return
            ev_type = data.get("eventType")
            ts = float(data.get("ts", time.time()))
            rid = data.get("rid")
            if ev_type == EventType.EXPERIMENT_TICK.value:
                tick_events.append(data)
            elif ev_type == "agentTaskSchedulerTask":
                local_task_starts.append((ts, rid, data))
            elif ev_type == "agentTaskResult":
                local_task_results.append((ts, rid, data))
        except Exception:
            pass

    msgserver = MsgServer(f"ll-monitor-{os.getpid()}", host="localhost")
    msgserver.subscribe("monitor", on_monitor)

    results = {}
    try:
        cal_task_path = make_fast_calibration_task_file(temp_files)
        ctrl_proc = start_controller(log_files)
        procs.append(ctrl_proc)
        await asyncio.sleep(5)

        topo_dir = os.path.join(WORKSPACE, "qn-mq", "quantnet_mq", "schema", "examples", "topology")
        for agent_id, cfg_file in AGENTS.items():
            ap = start_agent(agent_id, os.path.join(topo_dir, cfg_file), cal_task_path, log_files, temp_files)
            agent_procs.append(ap)
            agent_map[agent_id] = ap
            procs.append(ap)
            await asyncio.sleep(0.5)

        log.info("Waiting 10s for agent registration and initial IN_SPEC calibration...")
        await asyncio.sleep(10)

        await rpc.start()
        await msgserver.start()

        # ------------------------------------------------------------------
        # 0. Up-front mutual-gap & Policy 1b admission rejections
        # ------------------------------------------------------------------
        too_long_seq = {
            "nodes": ["LBNL-Q"],
            "expType": "shared_monitor",
            "sequenceDurationSec": 6.5,
            "schedule": {"duration_sec": 20, "interval_sec": 10},
        }
        rej_seq = json.loads(await rpc.call("longlivedRequest", too_long_seq, timeout=15.0))
        assert rej_seq["status"]["code"] == Code.RESOURCE_BUSY.value, rej_seq
        assert "exceeds available" in (rej_seq["status"].get("message") or ""), rej_seq

        tight_gap_req = {
            "nodes": ["LBNL-Q"],
            "expType": "shared_monitor",
            "sequenceDurationSec": 1.5,
            "schedule": {"duration_sec": 20, "interval_sec": 2.0},
        }
        rej_gap = json.loads(await rpc.call("longlivedRequest", tight_gap_req, timeout=15.0))
        assert rej_gap["status"]["code"] == Code.RESOURCE_BUSY.value, rej_gap
        assert "inter-tick gap" in (rej_gap["status"].get("message") or ""), rej_gap
        results["0_mutual_gap_upfront_reject"] = "OK"

        # ------------------------------------------------------------------
        # 1. Launch TWO different long-lived experiment types concurrently:
        #      - LBNL-Q: shared_monitor (periodic_burst, allow_interleaving=True)
        #      - UCB-Q:  shared_resident (continuous_resident, allow_interleaving=True)
        # ------------------------------------------------------------------
        run_start_ts = time.time()
        burst_req = {
            "nodes": ["LBNL-Q"],
            "expType": "shared_monitor",
            "rate": 10,
            "schedule": {
                "duration_sec": 60,
                "interval_sec": 2,
                "on_out_of_spec": "continue",
                "tick_ttl_sec": 3600,
            },
        }
        res_req = {
            "nodes": ["UCB-Q"],
            "expType": "shared_resident",
            "rate": 10,
            "schedule": {
                "duration_sec": 60,
                "interval_sec": 2,
                "on_out_of_spec": "continue",
                "tick_ttl_sec": 3600,
            },
        }
        burst_resp = json.loads(await rpc.call("longlivedRequest", burst_req, timeout=20.0))
        res_resp = json.loads(await rpc.call("longlivedRequest", res_req, timeout=20.0))
        assert burst_resp["status"]["code"] == Code.RUNNING.value, f"Expected RUNNING, got {burst_resp}"
        assert res_resp["status"]["code"] == Code.RUNNING.value, f"Expected RUNNING, got {res_resp}"
        rid_burst = burst_resp["rid"]
        rid_res = res_resp["rid"]
        log.info(f"Started concurrent periodic_burst={rid_burst} (LBNL-Q) and continuous_resident={rid_res} (UCB-Q)")

        burst_ticks = await wait_for_ticks(rpc, rid_burst, min_completed=2, timeout=15.0)
        res_ticks = await wait_for_ticks(rpc, rid_res, min_completed=2, timeout=15.0)
        assert (burst_ticks.get("summary") or {}).get("ticks_completed", 0) >= 2, burst_ticks
        assert (res_ticks.get("summary") or {}).get("ticks_completed", 0) >= 2, res_ticks
        assert any(e.get("rid") == rid_burst for e in tick_events), "Missing experimentTick for periodic_burst"
        assert any(e.get("rid") == rid_res for e in tick_events), "Missing experimentTick for continuous_resident"
        results["1_two_ll_types_concurrent"] = "OK"

        # ------------------------------------------------------------------
        # 2. Verify periodic local calibration tasks fire and are handled on EACH type
        # ------------------------------------------------------------------
        log.info("Waiting for periodic local calibration tasks on LBNL-Q and UCB-Q during long-lived runs...")
        cal_deadline = time.monotonic() + 14.0
        while time.monotonic() < cal_deadline:
            lbnl_done = any(ts >= run_start_ts and aid == "LBNL-Q" for ts, aid, _ in local_task_results)
            ucb_done = any(ts >= run_start_ts and aid == "UCB-Q" for ts, aid, _ in local_task_results)
            if lbnl_done and ucb_done:
                break
            await asyncio.sleep(0.5)

        lbnl_starts = [e for ts, aid, e in local_task_starts if ts >= run_start_ts and aid == "LBNL-Q"]
        ucb_starts = [e for ts, aid, e in local_task_starts if ts >= run_start_ts and aid == "UCB-Q"]
        lbnl_results = [e for ts, aid, e in local_task_results if ts >= run_start_ts and aid == "LBNL-Q"]
        ucb_results = [e for ts, aid, e in local_task_results if ts >= run_start_ts and aid == "UCB-Q"]
        assert lbnl_starts and lbnl_results, "No local calibration observed on LBNL-Q during periodic_burst"
        assert ucb_starts and ucb_results, "No local calibration observed on UCB-Q during continuous_resident"

        # Wait one tick cycle so both long-lived types record post-calibration ticks
        await asyncio.sleep(2.5)
        burst_after_cal = json.loads(
            await rpc.call("longlivedQuery", {"rid": rid_burst, "action": "ticks"}, timeout=10.0)
        )
        res_after_cal = json.loads(
            await rpc.call("longlivedQuery", {"rid": rid_res, "action": "ticks"}, timeout=10.0)
        )

        burst_sum = burst_after_cal.get("summary") or {}
        assert burst_sum.get("ticks_completed", 0) >= 3, (
            f"periodic_burst stalled around calibrations: {burst_after_cal}"
        )
        assert burst_sum.get("ticks_failed", 0) == 0, f"periodic_burst failed ticks on calibration: {burst_after_cal}"
        assert burst_sum.get("total_photons_detected", 0) > 0, burst_after_cal

        res_sum = res_after_cal.get("summary") or {}
        res_tick_list = res_after_cal.get("ticks") or []
        max_yield = max(
            ((t.get("agents", {}).get("UCB-Q", {}).get("result") or {}).get("yield_count", 0))
            for t in res_tick_list
        )
        assert max_yield >= 1, (
            f"Expected UCB-Q yield_count >= 1 from local calibration preemption, got {res_tick_list}"
        )
        assert res_sum.get("ticks_completed", 0) >= 3, f"continuous_resident stalled: {res_after_cal}"
        assert res_sum.get("ticks_failed", 0) == 0, res_after_cal
        assert res_sum.get("total_photons_detected", 0) > 0, res_after_cal
        results["2_local_tasks_on_each_type"] = f"OK (yield_count={max_yield})"

        # ------------------------------------------------------------------
        # 3. Other short experiments allowed concurrently on interleavable nodes
        # ------------------------------------------------------------------
        pre_burst_seq = int((burst_after_cal.get("summary") or {}).get("last_seq", -1))
        pre_res_seq = int((res_after_cal.get("summary") or {}).get("last_seq", -1))

        egp_conc = json.loads(
            await rpc.call(
                "egpRequest",
                {
                    "source": "LBNL-Q",
                    "destination": "UCB-Q",
                    "pairs": 1,
                    "bellState": "∣Φ+⟩",
                    "fidelity": 0.9,
                },
                timeout=30.0,
            )
        )
        assert egp_conc["status"]["code"] == Code.OK.value, f"Concurrent EGP should be allowed: {egp_conc}"

        spg_conc = json.loads(
            await rpc.call("spgRequest", {"nodes": ["LBNL-Q", "UCB-Q"], "rate": 10, "duration": 1}, timeout=30.0)
        )
        assert spg_conc["status"]["code"] == Code.OK.value, f"Concurrent SPG should be allowed: {spg_conc}"

        # Oversized incoming short SPG exceeding 1.9s inter-tick gap must fail fast
        spg_too_wide = json.loads(
            await rpc.call("spgRequest", {"nodes": ["LBNL-Q", "UCB-Q"], "rate": 10, "duration": 5}, timeout=15.0)
        )
        assert spg_too_wide["status"]["code"] == Code.RESOURCE_BUSY.value, (
            f"Expected RESOURCE_BUSY for 5s SPG during 1.9s gap, got {spg_too_wide}"
        )

        await run_pingpong(rpc, ["LBNL-Q", "UCB-Q", "LBNL-BSM"])
        await submit_simple_agent_exp(rpc, ["LBNL-Q"], expect_busy=False)

        await asyncio.sleep(2.2)
        burst_st = json.loads(await rpc.call("longlivedQuery", {"rid": rid_burst, "action": "status"}, timeout=10.0))
        res_st = json.loads(await rpc.call("longlivedQuery", {"rid": rid_res, "action": "status"}, timeout=10.0))
        assert burst_st["status"]["code"] == Code.RUNNING.value, burst_st
        assert res_st["status"]["code"] == Code.RUNNING.value, res_st
        assert (burst_st.get("summary") or {}).get("last_seq", -1) > pre_burst_seq, burst_st
        assert (res_st.get("summary") or {}).get("last_seq", -1) > pre_res_seq, res_st
        results["3_other_exps_allowed_concurrent"] = "OK"

        # ------------------------------------------------------------------
        # 4. Mixed exclusive vs. shared enforcement on simultaneous active types
        # ------------------------------------------------------------------
        cancel_res = json.loads(await rpc.call("longlivedQuery", {"rid": rid_res, "action": "cancel"}, timeout=10.0))
        assert cancel_res["status"]["code"] == Code.CANCELLED.value, cancel_res

        excl_res_req = {
            "nodes": ["UCB-Q"],
            "expType": "spg",
            "rate": 10,
            "schedule": {"duration_sec": 45, "interval_sec": 2, "on_out_of_spec": "continue"},
        }
        excl_res_resp = json.loads(await rpc.call("longlivedRequest", excl_res_req, timeout=15.0))
        assert excl_res_resp["status"]["code"] == Code.RUNNING.value, excl_res_resp
        rid_excl_ucb = excl_res_resp["rid"]

        # LBNL-Q (shared_monitor) admits 1-node short exp; UCB-Q (exclusive resident) rejects it
        await submit_simple_agent_exp(rpc, ["LBNL-Q"], expect_busy=False)
        await submit_simple_agent_exp(rpc, ["UCB-Q"], expect_busy=True)

        spg_blocked = json.loads(
            await rpc.call("spgRequest", {"nodes": ["LBNL-Q", "UCB-Q"], "rate": 10, "duration": 1}, timeout=15.0)
        )
        assert spg_blocked["status"]["code"] == Code.RESOURCE_BUSY.value, spg_blocked

        ll_clash = json.loads(
            await rpc.call(
                "longlivedRequest",
                {
                    "nodes": ["LBNL-Q", "UCB-Q"],
                    "expType": "entanglement",
                    "pairs": 1,
                    "bellState": "∣Φ+⟩",
                    "fidelity": 0.9,
                    "schedule": {"duration_sec": 15, "interval_sec": 2},
                },
                timeout=15.0,
            )
        )
        assert ll_clash["status"]["code"] == Code.RESOURCE_BUSY.value, ll_clash

        await rpc.call("longlivedQuery", {"rid": rid_burst, "action": "cancel"}, timeout=10.0)
        await rpc.call("longlivedQuery", {"rid": rid_excl_ucb, "action": "cancel"}, timeout=10.0)
        results["4_mixed_exclusive_vs_shared"] = "OK"

        # ------------------------------------------------------------------
        # 5. Multi-node exclusive periodic_burst entanglement + manual controls
        # ------------------------------------------------------------------
        ll_egp_msg = {
            "nodes": ["LBNL-Q", "UCB-Q"],
            "expType": "entanglement",
            "pairs": 1,
            "bellState": "∣Φ+⟩",
            "fidelity": 0.9,
            "schedule": {"duration_sec": 30, "interval_sec": 2, "tick_ttl_sec": 3600},
        }
        ll_egp_resp = json.loads(await rpc.call("longlivedRequest", ll_egp_msg, timeout=20.0))
        assert ll_egp_resp["status"]["code"] == Code.RUNNING.value, ll_egp_resp
        egp_rid = ll_egp_resp["rid"]

        egp_ticks = await wait_for_ticks(rpc, egp_rid, min_completed=1, timeout=15.0)
        assert (egp_ticks.get("summary") or {}).get("total_bell_pairs", 0) > 0, egp_ticks

        egp_busy = json.loads(
            await rpc.call(
                "egpRequest",
                {"source": "LBNL-Q", "destination": "UCB-Q", "pairs": 1, "bellState": "∣Φ+⟩", "fidelity": 0.9},
                timeout=15.0,
            )
        )
        assert egp_busy["status"]["code"] == Code.RESOURCE_BUSY.value, egp_busy

        ag_run = json.loads(await rpc.call("experiment.getState", {"exp_id": egp_rid}, topic="rpc/LBNL-Q", timeout=5.0))
        assert ag_run["status"]["code"] == Code.OK.value and ag_run["state"].get("paused") is False, ag_run
        ag_sum = json.loads(await rpc.call("experiment.getState", {}, topic="rpc/LBNL-Q", timeout=5.0))
        assert ag_sum["status"]["code"] == Code.OK.value and egp_rid in ag_sum["state"].get("active_long_lived", []), (
            ag_sum
        )

        p_resp = json.loads(
            await rpc.call("longlivedQuery", {"rid": egp_rid, "action": "pause", "yield_nodes": False}, timeout=10.0)
        )
        assert p_resp["status"]["code"] == Code.PAUSED.value, p_resp
        ag_pause = json.loads(
            await rpc.call("experiment.getState", {"exp_id": egp_rid}, topic="rpc/LBNL-Q", timeout=5.0)
        )
        assert ag_pause["status"]["code"] == Code.OK.value and ag_pause["state"].get("paused") is True, ag_pause
        pre_p_last_seq = (
            json.loads(await rpc.call("longlivedQuery", {"rid": egp_rid, "action": "status"}, timeout=10.0))
            .get("summary") or {}
        ).get("last_seq", -1)
        await asyncio.sleep(2.2)
        during_p = json.loads(await rpc.call("longlivedQuery", {"rid": egp_rid, "action": "status"}, timeout=10.0))
        assert (during_p.get("summary") or {}).get("ticks_failed", 0) == 0, during_p
        assert (during_p.get("summary") or {}).get("last_seq", -1) == pre_p_last_seq, (
            f"Paused experiment advanced sequence unexpectedly: {during_p}"
        )
        # Re-pause with yield_nodes=True and verify short EGP can pass through transiently
        py_resp = json.loads(
            await rpc.call("longlivedQuery", {"rid": egp_rid, "action": "pause", "yield_nodes": True}, timeout=10.0)
        )
        assert py_resp["status"]["code"] == Code.PAUSED.value, py_resp
        yielded_egp = json.loads(
            await rpc.call(
                "egpRequest",
                {"source": "LBNL-Q", "destination": "UCB-Q", "pairs": 1, "bellState": "∣Φ+⟩", "fidelity": 0.9},
                timeout=30.0,
            )
        )
        assert yielded_egp["status"]["code"] == Code.OK.value, f"Expected EGP pass-through while yielded: {yielded_egp}"

        r_resp = json.loads(await rpc.call("longlivedQuery", {"rid": egp_rid, "action": "resume"}, timeout=10.0))
        assert r_resp["status"]["code"] == Code.RUNNING.value, r_resp
        c_resp = json.loads(await rpc.call("longlivedQuery", {"rid": egp_rid, "action": "cancel"}, timeout=10.0))
        assert c_resp["status"]["code"] == Code.CANCELLED.value, c_resp
        ag_gone = json.loads(
            await rpc.call("experiment.getState", {"exp_id": egp_rid}, topic="rpc/LBNL-Q", timeout=5.0)
        )
        assert ag_gone["status"]["code"] == Code.NOT_FOUND.value, ag_gone

        free_egp = json.loads(
            await rpc.call(
                "egpRequest",
                {"source": "LBNL-Q", "destination": "UCB-Q", "pairs": 1, "bellState": "∣Φ+⟩", "fidelity": 0.9},
                timeout=30.0,
            )
        )
        assert free_egp["status"]["code"] == Code.OK.value, free_egp
        results["5_multinode_burst_controls"] = "OK"

        # ------------------------------------------------------------------
        # 5b. max_iterations across pause/resume auto-completion & inactive cancel
        # ------------------------------------------------------------------
        mi_resp = json.loads(
            await rpc.call(
                "longlivedRequest",
                {
                    "nodes": ["LBNL-Q"],
                    "expType": "shared_monitor",
                    "schedule": {
                        "duration_sec": 30,
                        "interval_sec": 1.5,
                        "max_iterations": 3,
                        "on_out_of_spec": "continue",
                    },
                },
                timeout=15.0,
            )
        )
        assert mi_resp["status"]["code"] == Code.RUNNING.value, mi_resp
        mi_rid = mi_resp["rid"]
        await wait_for_ticks(rpc, mi_rid, min_completed=1, timeout=10.0)

        mi_p = json.loads(await rpc.call("experiment.pause", {"exp_id": mi_rid, "yield_nodes": True}, timeout=10.0))
        assert mi_p["status"]["code"] == Code.PAUSED.value, mi_p
        await asyncio.sleep(3.2)

        mi_r = json.loads(await rpc.call("experiment.resume", {"exp_id": mi_rid}, timeout=10.0))
        assert mi_r["status"]["code"] == Code.RUNNING.value, mi_r

        mi_done = False
        mi_st = {}
        for _ in range(24):
            await asyncio.sleep(0.5)
            mi_st = json.loads(await rpc.call("longlivedQuery", {"rid": mi_rid, "action": "status"}, timeout=10.0))
            if (
                mi_st["status"]["code"] == Code.OK.value
                and (mi_st.get("summary") or {}).get("ticks_completed") == 3
            ):
                mi_done = True
                break
        assert mi_done, f"max_iterations=3 did not auto-complete cleanly after pause/resume: {mi_st}"

        mi_c = json.loads(await rpc.call("experiment.cancel", {"exp_id": mi_rid}, timeout=10.0))
        assert mi_c["status"]["code"] == Code.INVALID_ARGUMENT.value, mi_c
        results["5b_max_iter_pause_resume_completion"] = "OK"

        # ------------------------------------------------------------------
        # 6. Multi-node continuous_resident BSM + controller restart recovery
        # ------------------------------------------------------------------
        res_bsm = {
            "nodes": ["LBNL-Q", "UCB-Q", "LBNL-BSM"],
            "expType": "bsm",
            "schedule": {"duration_sec": 45, "interval_sec": 2, "on_out_of_spec": "continue"},
        }
        bsm_ll = json.loads(await rpc.call("longlivedRequest", res_bsm, timeout=15.0))
        assert bsm_ll["status"]["code"] == Code.RUNNING.value, bsm_ll
        bsm_rid = bsm_ll["rid"]
        pre_last_seq = -1
        pre_ticks = {}
        for _ in range(30):
            await asyncio.sleep(0.5)
            pre_ticks = json.loads(await rpc.call("experiment.get_ticks", {"exp_id": bsm_rid}, timeout=10.0))
            pre_last_seq = (pre_ticks.get("summary") or {}).get("last_seq", -1)
            if pre_last_seq >= 1 and (pre_ticks.get("summary") or {}).get("total_coincidences", 0) > 0:
                break
        assert pre_last_seq >= 1, pre_ticks

        log.info("Restarting controller to test crash recovery...")
        terminate_procs([ctrl_proc])
        procs.remove(ctrl_proc)
        ctrl_proc = start_controller(log_files)
        procs.append(ctrl_proc)
        await asyncio.sleep(6)

        post_last_seq = pre_last_seq
        post_ticks = {}
        for _ in range(30):
            await asyncio.sleep(0.5)
            post_ticks = json.loads(await rpc.call("experiment.get_ticks", {"exp_id": bsm_rid}, timeout=10.0))
            post_last_seq = (post_ticks.get("summary") or {}).get("last_seq", -1)
            if post_last_seq > pre_last_seq:
                break
        assert post_last_seq > pre_last_seq, f"Did not recover ticks: {post_ticks}"
        cancel_bsm = json.loads(await rpc.call("experiment.cancel", {"exp_id": bsm_rid}, timeout=10.0))
        assert cancel_bsm["status"]["code"] == Code.CANCELLED.value, cancel_bsm
        results["6_resident_bsm_recovery"] = "OK"

        # ------------------------------------------------------------------
        # 6b. Single-agent restart & grid-aligned re-attach on multi-node entanglement
        # ------------------------------------------------------------------
        re_resp = json.loads(
            await rpc.call(
                "longlivedRequest",
                {
                    "nodes": ["LBNL-Q", "UCB-Q"],
                    "expType": "entanglement",
                    "pairs": 1,
                    "bellState": "∣Φ+⟩",
                    "fidelity": 0.9,
                    "schedule": {"duration_sec": 45, "interval_sec": 2.0, "on_out_of_spec": "pause"},
                },
                timeout=20.0,
            )
        )
        assert re_resp["status"]["code"] in (Code.RUNNING.value, Code.PAUSED.value), re_resp
        re_rid = re_resp["rid"]
        pre_re_ticks = await wait_for_ticks(rpc, re_rid, min_completed=1, timeout=15.0)
        pre_re_seq = int((pre_re_ticks.get("summary") or {}).get("last_seq", -1))
        pre_re_pairs = int((pre_re_ticks.get("summary") or {}).get("total_bell_pairs", 0))
        assert pre_re_seq >= 0 and pre_re_pairs > 0, pre_re_ticks

        log.info("Stopping UCB-Q to test single-agent crash & grid-aligned re-attach recovery...")
        ucb_proc = agent_map.pop("UCB-Q")
        terminate_procs([ucb_proc])
        if ucb_proc in procs:
            procs.remove(ucb_proc)

        auto_paused = False
        for _ in range(16):
            await asyncio.sleep(0.5)
            st = json.loads(await rpc.call("longlivedQuery", {"rid": re_rid, "action": "status"}, timeout=10.0))
            if st["status"]["code"] == Code.PAUSED.value:
                auto_paused = True
                break
        assert auto_paused, "Multi-node experiment did not auto-pause when UCB-Q stopped"

        ucb_new = start_agent(
            "UCB-Q", os.path.join(topo_dir, AGENTS["UCB-Q"]), cal_task_path, log_files, temp_files
        )
        agent_map["UCB-Q"] = ucb_new
        procs.append(ucb_new)

        reattached_ok = False
        post_re_st = {}
        for _ in range(44):
            await asyncio.sleep(0.5)
            post_re_st = json.loads(
                await rpc.call("longlivedQuery", {"rid": re_rid, "action": "status"}, timeout=10.0)
            )
            post_sum = post_re_st.get("summary") or {}
            if (
                post_re_st["status"]["code"] == Code.RUNNING.value
                and int(post_sum.get("last_seq", -1)) > pre_re_seq
                and int(post_sum.get("total_bell_pairs", 0)) > pre_re_pairs
            ):
                reattached_ok = True
                break
        assert reattached_ok, f"Single-agent UCB-Q restart did not resume & advance ticks: {post_re_st}"
        c_re = json.loads(await rpc.call("experiment.cancel", {"exp_id": re_rid}, timeout=10.0))
        assert c_re["status"]["code"] == Code.CANCELLED.value, c_re
        results["6b_single_agent_restart_multinode_recovery"] = "OK"

        # ------------------------------------------------------------------
        # 7. Log cleanliness check
        # ------------------------------------------------------------------
        log_errors = check_logs(log_files)
        results["7_log_check"] = "OK" if not log_errors else f"FAIL ({len(log_errors)})"

        print("\n" + "=" * 72)
        print("LONG-LIVED EXPERIMENT REGRESSION TEST")
        print("=" * 72)
        for k, v in results.items():
            print(f"{k:<38} {v}")
        print("=" * 72)
        if log_errors:
            for agent, line in log_errors[:10]:
                print(f"LOG ERROR {agent}: {line}")
        return len(log_errors) == 0

    finally:
        await msgserver.stop()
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
