#!/usr/bin/env python
"""
Self-contained end-to-end regression test for long-lived experiments.

Tests:
  1. periodic_burst EGP with LongLivedSchedule -> Code.RUNNING, experimentTick MQTT events,
     experiment.get_ticks pagination + summary aggregation on egpQuery.
  2. Exclusive lock (allow_interleaving=False) rejects conflicting short SPG with RESOURCE_BUSY.
  3. Manual lifecycle controls: pause -> resume -> cancel, freeing node reservation.
  4. Explicit interleaving (allow_interleaving=True) via "Background SPG Monitor" admits short SPG.
  5. continuous_resident SPG + controller restart recovery (recover_on_startup) + monotonic seq.
  6. Clean controller/agent logs with zero Tracebacks or unhandled errors.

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


def make_local_agent_cfg(workspace: str, template_cfg_path: str) -> str:
    with open(template_cfg_path, "r") as f:
        content = f.read()
    abs_cfg_dir = os.path.join(workspace, "qn-agent", "config") + "/"
    lines = []
    for line in content.splitlines(keepends=True):
        if "../qn-agent/config/" in line:
            line = line.replace("../qn-agent/config/", abs_cfg_dir)
        elif "/qn-agent/config/" in line:
            line = line.replace("/qn-agent/config/", abs_cfg_dir)
        lines.append(line)
    tmp = tempfile.NamedTemporaryFile(mode="w", prefix="agent_ll_cfg_", suffix=".cfg", delete=False)
    tmp.write("".join(lines))
    tmp.close()
    return tmp.name


def start_controller(log_files):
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
        return subprocess.Popen(cmd, stdout=f, stderr=subprocess.STDOUT)


def start_agent(agent_id: str, node_config: str, log_files):
    log_file = tempfile.NamedTemporaryFile(prefix=f"agent_ll_{agent_id}_", suffix=".log", delete=False)
    log_file.close()
    log_files.append((agent_id, log_file.name))
    local_cfg = make_local_agent_cfg(WORKSPACE, os.path.join(WORKSPACE, "qn-agent", "config", "agent.cfg"))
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
        return subprocess.Popen(cmd, stdout=f, stderr=subprocess.STDOUT)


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


async def main():
    clear_db()
    procs = []
    agent_procs = []
    ctrl_proc = None
    log_files = []
    tick_events = []

    Schema.load_schema(os.path.join(WORKSPACE, "qn-plugins", "plugins", "schema"))

    rpc = RPCClient(f"ll-regression-{os.getpid()}", host="localhost")
    rpc.set_handler("egpRequest", None, "quantnet_mq.schema.models.egp.egpRequest")
    rpc.set_handler("egpQuery", None, "quantnet_mq.schema.models.egp.egpQuery")
    rpc.set_handler("spgRequest", None, "quantnet_mq.schema.models.spg.spgRequest")
    rpc.set_handler("spgQuery", None, "quantnet_mq.schema.models.spg.spgQuery")
    rpc.set_handler("agentExperiment", None, "quantnet_mq.schema.models.agentExperiment")
    rpc.set_handler("experiment.pause", None, "quantnet_mq.schema.models.experimentControl")
    rpc.set_handler("experiment.resume", None, "quantnet_mq.schema.models.experimentControl")
    rpc.set_handler("experiment.cancel", None, "quantnet_mq.schema.models.experimentControl")
    rpc.set_handler("experiment.get_ticks", None, "quantnet_mq.schema.models.experimentControl")

    async def on_monitor(msg):
        try:
            data = json.loads(msg) if isinstance(msg, (str, bytes)) else msg
            if isinstance(data, dict) and data.get("eventType") == EventType.EXPERIMENT_TICK.value:
                tick_events.append(data)
        except Exception:
            pass

    msgserver = MsgServer(f"ll-monitor-{os.getpid()}", host="localhost")
    msgserver.subscribe("monitor", on_monitor)

    results = {}
    try:
        ctrl_proc = start_controller(log_files)
        procs.append(ctrl_proc)
        await asyncio.sleep(5)

        topo_dir = os.path.join(WORKSPACE, "qn-mq", "quantnet_mq", "schema", "examples", "topology")
        for agent_id, cfg_file in AGENTS.items():
            ap = start_agent(agent_id, os.path.join(topo_dir, cfg_file), log_files)
            agent_procs.append(ap)
            procs.append(ap)
            await asyncio.sleep(0.5)

        log.info("Waiting 15s for agent registration and IN_SPEC calibration...")
        await asyncio.sleep(15)

        await rpc.start()
        await msgserver.start()

        # 1. Start periodic_burst EGP long-lived experiment (exclusive)
        egp_msg = {
            "source": "LBNL-Q",
            "destination": "UCB-Q",
            "pairs": 1,
            "bellState": "∣Φ+⟩",
            "fidelity": 0.9,
            "schedule": {"duration_sec": 30, "interval_sec": 2, "tick_ttl_sec": 3600},
        }
        egp_resp = json.loads(await rpc.call("egpRequest", egp_msg, timeout=20.0))
        assert egp_resp["status"]["code"] == Code.RUNNING.value, f"Expected RUNNING, got {egp_resp}"
        egp_rid = egp_resp["rid"]
        log.info(f"Started periodic_burst EGP {egp_rid}")
        ticks_resp = None
        for _ in range(30):
            await asyncio.sleep(0.5)
            ticks_resp = json.loads(await rpc.call("experiment.get_ticks", {"exp_id": egp_rid}, timeout=10.0))
            if (ticks_resp.get("summary") or {}).get("ticks_completed", 0) >= 1:
                break
        assert ticks_resp["status"]["code"] == Code.OK.value
        assert (ticks_resp.get("summary") or {}).get("ticks_completed", 0) >= 1, (
            f"Expected >= 1 completed tick, got {ticks_resp}"
        )
        await asyncio.sleep(0.2)
        egp_query = json.loads(await rpc.call("egpQuery", {"rid": egp_rid}, timeout=10.0))
        assert egp_query.get("summary", {}).get("total_bell_pairs", 0) > 0, f"Missing summary: {egp_query}"
        assert any(e.get("rid") == egp_rid for e in tick_events), "Expected experimentTick MQTT event"
        results["1_periodic_burst_egp"] = "OK"

        # 2. Exclusive reservation blocks short SPG
        spg_short = {"nodes": ["LBNL-Q", "UCB-Q"], "rate": 10, "duration": 1}
        busy_resp = json.loads(await rpc.call("spgRequest", spg_short, timeout=15.0))
        assert busy_resp["status"]["code"] == Code.RESOURCE_BUSY.value, f"Expected RESOURCE_BUSY, got {busy_resp}"
        results["2_exclusive_lock"] = "OK"

        # 3. Manual pause -> resume -> cancel, then short SPG succeeds
        p_resp = json.loads(await rpc.call("experiment.pause", {"exp_id": egp_rid}, timeout=10.0))
        assert p_resp["status"]["code"] == Code.PAUSED.value, p_resp
        r_resp = json.loads(await rpc.call("experiment.resume", {"exp_id": egp_rid}, timeout=10.0))
        assert r_resp["status"]["code"] == Code.RUNNING.value, r_resp
        c_resp = json.loads(await rpc.call("experiment.cancel", {"exp_id": egp_rid}, timeout=10.0))
        assert c_resp["status"]["code"] == Code.CANCELLED.value, c_resp

        free_resp = json.loads(await rpc.call("spgRequest", spg_short, timeout=30.0))
        assert free_resp["status"]["code"] == Code.OK.value, f"Expected OK after cancel, got {free_resp}"
        results["3_controls_and_release"] = "OK"

        # 4. Explicit interleaving (allow_interleaving=True) admits short SPG
        bg_req = {
            "nodes": ["LBNL-Q"],
            "expName": "Background SPG Monitor",
            "rate": 10,
            "duration": 1,
            "schedule": {"duration_sec": 15, "interval_sec": 2},
        }
        bg_resp = json.loads(await rpc.call("spgRequest", bg_req, timeout=15.0))
        assert bg_resp["status"]["code"] == Code.RUNNING.value, bg_resp
        bg_rid = bg_resp["rid"]

        shared_spg = json.loads(await rpc.call("spgRequest", spg_short, timeout=30.0))
        assert shared_spg["status"]["code"] == Code.OK.value, f"Expected interleavable OK, got {shared_spg}"
        await rpc.call("experiment.cancel", {"exp_id": bg_rid}, timeout=10.0)
        results["4_explicit_interleaving"] = "OK"

        # 5. continuous_resident SPG + controller restart recovery
        res_spg = {
            "nodes": ["LBNL-Q", "UCB-Q"],
            "rate": 10,
            "duration": 1,
            "schedule": {"duration_sec": 45, "interval_sec": 2},
        }
        spg_ll = json.loads(await rpc.call("spgRequest", res_spg, timeout=15.0))
        assert spg_ll["status"]["code"] == Code.RUNNING.value, spg_ll
        spg_rid = spg_ll["rid"]
        pre_last_seq = -1
        pre_ticks = None
        for _ in range(30):
            await asyncio.sleep(0.5)
            pre_ticks = json.loads(await rpc.call("experiment.get_ticks", {"exp_id": spg_rid}, timeout=10.0))
            pre_last_seq = (pre_ticks.get("summary") or {}).get("last_seq", -1)
            if pre_last_seq >= 1:
                break
        assert pre_last_seq >= 1, pre_ticks

        # Restart controller while agents stay alive
        log.info("Restarting controller to test crash recovery...")
        terminate_procs([ctrl_proc])
        procs.remove(ctrl_proc)
        ctrl_proc = start_controller(log_files)
        procs.append(ctrl_proc)
        await asyncio.sleep(6)

        post_last_seq = pre_last_seq
        post_ticks = None
        for _ in range(30):
            await asyncio.sleep(0.5)
            post_ticks = json.loads(await rpc.call("experiment.get_ticks", {"exp_id": spg_rid}, timeout=10.0))
            post_last_seq = (post_ticks.get("summary") or {}).get("last_seq", -1)
            if post_last_seq > pre_last_seq:
                break
        assert post_last_seq > pre_last_seq, f"Did not recover ticks: {post_ticks}"
        await rpc.call("experiment.cancel", {"exp_id": spg_rid}, timeout=10.0)
        results["5_resident_and_recovery"] = "OK"

        log_errors = check_logs(log_files)
        results["6_log_check"] = "OK" if not log_errors else f"FAIL ({len(log_errors)})"

        print("\n" + "=" * 68)
        print("LONG-LIVED EXPERIMENT REGRESSION TEST")
        print("=" * 68)
        for k, v in results.items():
            print(f"{k:<32} {v}")
        print("=" * 68)
        if log_errors:
            for agent, line in log_errors[:10]:
                print(f"LOG ERROR {agent}: {line}")
        return len(log_errors) == 0

    finally:
        await msgserver.stop()
        await rpc.stop()
        terminate_procs(procs)


if __name__ == "__main__":
    ok = asyncio.run(main())
    sys.exit(0 if ok else 1)
