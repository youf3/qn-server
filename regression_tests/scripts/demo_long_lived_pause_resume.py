#!/usr/bin/env python
"""
Interactive & Scripted Dual-Stream Live Demo for Long-Lived Experiments.

Shows side-by-side in real time:
  - LEFT STREAM:  Long-lived experiment ticks (#seq, slot offset ms, OK / PAUSED, cumulative metrics, budget)
  - RIGHT STREAM: Agent local calibration tasks (start, preemption/yield, scan fit result) & interleaved EGPs

Interactive hotkeys (default when stdin is a TTY without --auto-demo):
  [p]  Manual Pause (keeps exclusive node reservation; local calibrations continue)
  [y]  Manual Pause + Yield Nodes (allows short EGP while paused)
  [r]  Manual Resume (resumes on next exact T_0 + k*dt grid with counters preserved)
  [e]  Inject Short EGP (demonstrates RESOURCE_BUSY vs yielded pass-through)
  [q]  Cancel experiment and shut down cleanly

Automated demo mode (--auto-demo):
  Runs a ~25s 3-act walkthrough and exits 0 iff all pause/resume & local-task assertions pass.

Prerequisites:
  - mosquitto running on localhost:1883
  - mongo running on localhost:27017
"""

import argparse
import asyncio
from collections import deque
import json
import os
import select
import shutil
import subprocess
import sys
import tempfile
import termios
import time
import tty
from pymongo import MongoClient

from quantnet_mq import Code, EventType
from quantnet_mq.msgserver import MsgServer
from quantnet_mq.rpcclient import RPCClient
from quantnet_mq.schema.models import Schema

WORKSPACE = os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", ".."))
AGENTS = {
    "LBNL-Q": "conf_lbnl-q.json",
    "UCB-Q": "conf_ucb-q.json",
    "LBNL-SWITCH": "conf_lbnl-switch.json",
    "UCB-SWITCH": "conf_ucb-switch.json",
    "LBNL-BSM": "conf_lbnl-bsm.json",
}


def make_demo_calibration_task(temp_files: list) -> str:
    """7s non-harmonic calibration (1s duration, +-2s shift budget) to demonstrate bounded gap shifting."""
    cal_json = {
        "id": "demo_397_cal",
        "Name": "Cal397Freq",
        "Purpose": "Demo periodic local calibration (7s period, 1s max duration, +-2s bounded shift)",
        "Derived_parameters": ["DC_freq_397"],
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
    f = tempfile.NamedTemporaryFile(mode="w", prefix="demo_cal_", suffix=".json", delete=False)
    json.dump(cal_json, f)
    f.close()
    temp_files.append(f.name)
    return f.name


def make_agent_cfg(template_cfg_path: str, cal_task_path: str, temp_files: list) -> str:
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
            new_lines.extend([line, "[[demo_397_cal]]", f"path={cal_task_path}", ""])
            skip_until_next = True
        elif skip_until_next:
            if line.startswith("[") and not line.startswith("[["):
                skip_until_next = False
                new_lines.append(line)
        else:
            new_lines.append(line)

    tmp = tempfile.NamedTemporaryFile(mode="w", prefix="demo_agent_cfg_", suffix=".cfg", delete=False)
    tmp.write("\n".join(new_lines) + "\n")
    tmp.close()
    temp_files.append(tmp.name)
    return tmp.name


def _clean_env() -> dict:
    """Strip proxy env vars so ConfigParser(os.environ) never raises DuplicateOptionError."""
    blocked = {"http_proxy", "https_proxy", "no_proxy", "all_proxy"}
    return {k: v for k, v in os.environ.items() if k.lower() not in blocked}


def start_controller(log_files: list):
    lf = tempfile.NamedTemporaryFile(prefix="demo_ctrl_", suffix=".log", delete=False)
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


def start_agent(agent_id: str, node_config: str, cal_task_path: str, log_files: list, temp_files: list):
    lf = tempfile.NamedTemporaryFile(prefix=f"demo_agent_{agent_id}_", suffix=".log", delete=False)
    lf.close()
    log_files.append((agent_id, lf.name))
    cfg_path = make_agent_cfg(os.path.join(WORKSPACE, "qn-agent", "config", "agent.cfg"), cal_task_path, temp_files)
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
    for name in ("Request", "ExperimentTick", "Monitor", "MonitorState", "Node", "LinkState"):
        db[name].drop()
    client.close()


def terminate_procs(procs):
    for p in procs:
        try:
            p.terminate()
        except Exception:
            pass
    for p in procs:
        try:
            p.wait(timeout=4)
        except subprocess.TimeoutExpired:
            p.kill()


def _ts_str(ts: float = None) -> str:
    t = time.localtime(ts or time.time())
    ms = int(((ts or time.time()) % 1.0) * 1000)
    return f"{t.tm_hour:02d}:{t.tm_min:02d}:{t.tm_sec:02d}.{ms:03d}"[:11]


class DualStreamDashboard:
    """Renders side-by-side Experiment & Local Calibration streams in either TTY TUI or plain lines."""

    def __init__(self, mode: str, interval_sec: float, interactive: bool):
        self.mode = mode
        self.interval_sec = interval_sec
        self.interactive = interactive and sys.stdout.isatty()
        self.rid = ""
        self.status_label = "STARTING"
        self.nodes_label = "LBNL-Q, UCB-Q (EXCLUSIVE)" if mode == "burst" else "UCB-Q (SHARED)"
        self.left_lines = deque(maxlen=14)
        self.right_lines = deque(maxlen=14)
        self.summary = {}
        self.active_elapsed = 0.0
        self.paused_total = 0.0
        self.duration_sec = 60.0
        self.last_action = "Booting QNCP..."

    def log_left(self, text: str) -> None:
        line = f"{_ts_str()}  {text}"
        self.left_lines.append(line)
        if not self.interactive:
            print(f"{line:<54} | ")

    def log_right(self, text: str) -> None:
        line = f"{_ts_str()}  {text}"
        self.right_lines.append(line)
        if not self.interactive:
            print(f"{'':<54} | {line}")

    def render_tui(self) -> None:
        if not self.interactive:
            return
        cols = max(100, min(124, shutil.get_terminal_size((110, 32)).columns))
        half = (cols - 3) // 2
        s = self.summary
        metric_str = (
            f"pairs={s.get('total_bell_pairs', 0)} fid={s.get('mean_fidelity', 0.0):.3f}"
            if self.mode == "burst"
            else f"photons={s.get('total_photons_detected', 0)} ok={s.get('ticks_completed', 0)}"
        )
        lines = [
            "\033[2J\033[H",
            "=" * cols,
            f" QUANT-NET LONG-LIVED DEMO | RID: {self.rid[:10]} | mode={self.mode} (dt={self.interval_sec:.2f}s)",
            f" Status: [{self.status_label:<18}] | Nodes: {self.nodes_label} | Paused={self.paused_total:.1f}s",
            f" Summary: ticks_ok={s.get('ticks_completed', 0)} paused={s.get('ticks_paused', 0)} "
            f"max_jit={s.get('max_slot_offset_ms', 0.0):.1f}ms {metric_str}",
            f" Controls: [p] Pause  [y] Pause+Yield  [r] Resume  [e] Run Short EGP  [q] Quit | {self.last_action}",
            "-" * half + "-+-" + "-" * (cols - half - 3),
            f"{' LONG-LIVED EXPERIMENT STREAM':<{half}} | {' AGENT LOCAL TASKS & INTERLEAVED EVENTS'}",
            "-" * half + "-+-" + "-" * (cols - half - 3),
        ]
        left_list = list(self.left_lines)
        right_list = list(self.right_lines)
        for i in range(14):
            l_txt = left_list[i] if i < len(left_list) else ""
            r_txt = right_list[i] if i < len(right_list) else ""
            lines.append(f" {l_txt:<{half - 1}} | {r_txt[:cols - half - 4]}")
        lines.append("=" * cols)
        sys.stdout.write("\n".join(lines) + "\n")
        sys.stdout.flush()


async def run_demo(args) -> bool:
    clear_db()
    procs = []
    log_files = []
    temp_files = []

    schema_dir = os.path.join(WORKSPACE, "qn-plugins", "plugins", "schema")
    for name in ("pingpong", "spg", "egp", "bsm", "longlived"):
        Schema.load_schema(os.path.join(schema_dir, f"{name}.yaml"), ns=name)

    dash = DualStreamDashboard(args.mode, args.interval, interactive=not args.auto_demo)
    rpc = RPCClient(f"ll-demo-{os.getpid()}", host="localhost")
    for cmd_name, cp in (
        ("longlivedRequest", "quantnet_mq.schema.models.longlived.longlivedRequest"),
        ("longlivedQuery", "quantnet_mq.schema.models.longlived.longlivedQuery"),
        ("egpRequest", "quantnet_mq.schema.models.egp.egpRequest"),
        ("experiment.pause", "quantnet_mq.schema.models.experimentControl"),
        ("experiment.resume", "quantnet_mq.schema.models.experimentControl"),
        ("experiment.cancel", "quantnet_mq.schema.models.experimentControl"),
    ):
        rpc.set_handler(cmd_name, None, cp)

    exp_ticks = []
    cal_results = []
    cal_starts = []
    rid_box = {"rid": None}

    async def on_monitor(msg):
        try:
            data = json.loads(msg) if isinstance(msg, (str, bytes)) else msg
            if not isinstance(data, dict):
                return
            ev_type = data.get("eventType")
            ts = float(data.get("ts", time.time()))
            rid = str(data.get("rid") or "")
            val = data.get("value")
            if ev_type == EventType.EXPERIMENT_TICK.value and rid == rid_box["rid"] and isinstance(val, dict):
                exp_ticks.append((ts, val))
                seq = val.get("seq", "?")
                st = val.get("status", "OK")
                jit = val.get("slot_offset_ms")
                jit_s = f"jit=+{jit:.0f}ms" if isinstance(jit, (int, float)) else ""
                ev = val.get("evaluated") or {}
                if "total_bell_pairs" in (val.get("summary") or {}):
                    dash.summary = val["summary"]
                elif val.get("summary"):
                    dash.summary = val["summary"]
                if st == "PAUSED":
                    dash.status_label = "PAUSED"
                    dash.log_left(f"#{seq:>03} PAUSED ({val.get('pause_reason', 'paused')})")
                else:
                    dash.status_label = "RUNNING"
                    metric = (
                        f"pairs={ev.get('bell_pairs_generated', 0)} fid={ev.get('fidelity', 0):.2f}"
                        if args.mode == "burst"
                        else f"photons={ev.get('photons_detected', 0)}"
                    )
                    dash.log_left(f"#{seq:>03} {st:<2} {jit_s:<10} {metric}")
                dash.render_tui()
            elif ev_type == "agentTaskSchedulerTask" and rid in ("LBNL-Q", "UCB-Q"):
                if "Cal397Freq" in str(val):
                    cal_starts.append((ts, rid, val))
                    dash.log_right(f"[{rid}] START Cal397Freq")
                    dash.render_tui()
            elif ev_type == "agentTaskSchedulerPhase" and rid in ("LBNL-Q", "UCB-Q"):
                if isinstance(val, dict) and val.get("phase") in ("preempt_enter", "preempt_exit"):
                    dash.log_right(f"[{rid}] RESIDENT {val['phase']} ({val.get('reason', 'cal')})")
                    dash.render_tui()
            elif ev_type == "agentTaskResult" and rid in ("LBNL-Q", "UCB-Q") and isinstance(val, dict):
                cal_results.append((ts, rid, val))
                res = val.get("result") or {}
                peak = res.get("fitted_peak_mhz")
                fit_s = f"peak={peak}MHz fwhm={res.get('fwhm_mhz')}MHz" if peak is not None else "done"
                dash.log_right(f"[{rid}] DONE  Cal397Freq {fit_s}")
                dash.render_tui()
            elif ev_type == "agentState" and rid in ("LBNL-Q", "UCB-Q"):
                dash.log_right(f"[{rid}] agentState -> {val}")
                dash.render_tui()
        except Exception:
            pass

    msgserver = MsgServer(f"ll-demo-mon-{os.getpid()}", host="localhost")
    msgserver.subscribe("monitor", on_monitor)

    try:
        cal_path = make_demo_calibration_task(temp_files)
        ctrl = start_controller(log_files)
        procs.append(ctrl)
        await asyncio.sleep(5)
        topo_dir = os.path.join(WORKSPACE, "qn-mq", "quantnet_mq", "schema", "examples", "topology")
        for aid, cfg_file in AGENTS.items():
            procs.append(start_agent(aid, os.path.join(topo_dir, cfg_file), cal_path, log_files, temp_files))
            await asyncio.sleep(0.5)

        print("Waiting 9s for initial calibration IN_SPEC convergence...")
        await asyncio.sleep(9)
        await rpc.start()
        await msgserver.start()

        if args.mode == "burst":
            req_payload = {
                "nodes": ["LBNL-Q", "UCB-Q"],
                "expType": "entanglement",
                "pairs": 1,
                "bellState": "∣Φ+⟩",
                "fidelity": 0.9,
                "schedule": {
                    "duration_sec": 90,
                    "interval_sec": args.interval,
                    "on_out_of_spec": "pause",
                    "pause_extends_duration": True,
                    "yield_nodes_on_pause": False,
                },
            }
        else:
            req_payload = {
                "nodes": ["UCB-Q"],
                "expType": "shared_resident",
                "rate": 10,
                "schedule": {
                    "duration_sec": 90,
                    "interval_sec": args.interval,
                    "on_out_of_spec": "pause",
                    "pause_extends_duration": True,
                },
            }

        resp = json.loads(await rpc.call("longlivedRequest", req_payload, timeout=20.0))
        if resp.get("status", {}).get("code") != Code.RUNNING.value:
            print(f"Failed to start demo experiment: {resp}")
            return False

        rid = resp["rid"]
        rid_box["rid"] = rid
        dash.rid = rid
        dash.status_label = "RUNNING"
        dash.last_action = f"Started {args.mode} experiment {rid[:10]}"

        if not args.auto_demo:
            dash.render_tui()
            fd = sys.stdin.fileno() if sys.stdin.isatty() else None
            old_term = termios.tcgetattr(fd) if fd is not None else None
            try:
                if fd is not None:
                    tty.setcbreak(fd)
                while True:
                    await asyncio.sleep(0.25)
                    dash.render_tui()
                    if fd is None or not select.select([sys.stdin], [], [], 0.0)[0]:
                        continue
                    ch = sys.stdin.read(1).lower()
                    if ch == "p":
                        dash.last_action = "User pressed [p] Pause"
                        dash.log_left(">>> USER PAUSE (exclusive lock held)")
                        await rpc.call("experiment.pause", {"exp_id": rid, "yield_nodes": False}, timeout=10.0)
                    elif ch == "y":
                        dash.last_action = "User pressed [y] Pause+Yield"
                        dash.log_left(">>> USER PAUSE (nodes yielded for short ops)")
                        await rpc.call("experiment.pause", {"exp_id": rid, "yield_nodes": True}, timeout=10.0)
                    elif ch == "r":
                        dash.last_action = "User pressed [r] Resume"
                        dash.log_left(">>> USER RESUME (snapping back to T_0 grid)")
                        res = json.loads(await rpc.call("experiment.resume", {"exp_id": rid}, timeout=10.0))
                        dash.status_label = res.get("status", {}).get("value", "RUNNING")
                    elif ch == "e":
                        dash.log_right(">>> Injecting short EGP(LBNL-Q->UCB-Q)")
                        egp_r = json.loads(
                            await rpc.call(
                                "egpRequest",
                                {
                                    "source": "LBNL-Q",
                                    "destination": "UCB-Q",
                                    "pairs": 1,
                                    "bellState": "∣Φ+⟩",
                                    "fidelity": 0.9,
                                },
                                timeout=20.0,
                            )
                        )
                        dash.log_right(f"Short EGP -> {egp_r.get('status', {}).get('value')}")
                    elif ch == "q":
                        await rpc.call("experiment.cancel", {"exp_id": rid}, timeout=10.0)
                        break
            finally:
                if fd is not None and old_term is not None:
                    termios.tcsetattr(fd, termios.TCSADRAIN, old_term)
            return True

        # --- Automated 3-act demo & verification ---
        print("\n=== ACT 1: RUNNING WITH ONGOING LOCAL CALIBRATIONS ===")
        print(f"{'TIME  LONG-LIVED EXPERIMENT STREAM':<54} | {'TIME  AGENT LOCAL TASKS & INTERLEAVED EVENTS'}")
        print("-" * 108)
        act1_start = time.time()
        for _ in range(30):
            ok_ticks = [t for _, t in exp_ticks if t.get("status") in ("OK", "DEGRADED")]
            if len(ok_ticks) >= 2 and any(ts >= act1_start for ts, _, _ in cal_results):
                break
            await asyncio.sleep(0.5)
        act1_ok = [t for _, t in exp_ticks if t.get("status") in ("OK", "DEGRADED")]
        assert len(act1_ok) >= 2, f"Expected >=2 Act 1 OK ticks, got {len(act1_ok)}"

        # Check Act 2: Manual pause (first exclusive check, then pause+yield while local cal keeps running)
        print("\n=== ACT 2: MANUAL PAUSE (EXPERIMENT HALTED; LOCAL CALIBRATIONS CONTINUE) ===")
        pause_ts = time.time()
        dash.log_left(">>> MANUAL PAUSE (yield_nodes=False -> True)")
        p_resp = json.loads(
            await rpc.call("experiment.pause", {"exp_id": rid, "yield_nodes": False}, timeout=10.0)
        )
        assert p_resp["status"]["code"] == Code.PAUSED.value, p_resp

        if args.mode == "burst":
            busy_egp = json.loads(
                await rpc.call(
                    "egpRequest",
                    {"source": "LBNL-Q", "destination": "UCB-Q", "pairs": 1, "bellState": "∣Φ+⟩", "fidelity": 0.9},
                    timeout=15.0,
                )
            )
            assert busy_egp["status"]["code"] == Code.RESOURCE_BUSY.value, busy_egp
            dash.log_right("Short EGP during exclusive pause -> RESOURCE_BUSY")

            # Re-pause with yield_nodes=True to demonstrate yielded short EGP pass-through
            await rpc.call("experiment.pause", {"exp_id": rid, "yield_nodes": True}, timeout=10.0)
            ok_egp = json.loads(
                await rpc.call(
                    "egpRequest",
                    {"source": "LBNL-Q", "destination": "UCB-Q", "pairs": 1, "bellState": "∣Φ+⟩", "fidelity": 0.9},
                    timeout=20.0,
                )
            )
            assert ok_egp["status"]["code"] == Code.OK.value, ok_egp
            dash.log_right("Short EGP after [y] Pause+Yield -> OK")

        # Wait through >= 1 full local calibration while experiment stays PAUSED
        pre_pause_seq = int(act1_ok[-1].get("seq", 0))
        for _ in range(18):
            if any(ts > pause_ts for ts, _, _ in cal_results):
                break
            await asyncio.sleep(0.5)
        await asyncio.sleep(1.5)
        stale_ok = [
            t for ts, t in exp_ticks
            if ts > pause_ts + 0.5 and t.get("status") in ("OK", "DEGRADED") and int(t.get("seq", -1)) > pre_pause_seq
        ]
        assert not stale_ok, f"Detected post-pause stale OK ticks: {stale_ok}"
        assert any(ts > pause_ts for ts, _, _ in cal_results), "No local calibration completed during manual pause"

        # Act 3: Manual Resume -> verify counter continuity & grid re-lock
        print("\n=== ACT 3: MANUAL RESUME (COUNTERS PRESERVED, PHASE LOCKED TO T_0) ===")
        resume_ts = time.time()
        dash.log_left(">>> MANUAL RESUME")
        r_resp = json.loads(await rpc.call("experiment.resume", {"exp_id": rid}, timeout=10.0))
        r_code = r_resp["status"]["code"]
        assert r_code == Code.RUNNING.value or (
            r_code == Code.PAUSED.value and "health recovery" in r_resp["status"].get("message", "")
        ), r_resp
        if r_code == Code.PAUSED.value:
            dash.log_left("Waiting for IN_SPEC recovery -> auto-resume")

        for _ in range(30):
            post_ok = [t for ts, t in exp_ticks if ts >= resume_ts and t.get("status") in ("OK", "DEGRADED")]
            if len(post_ok) >= 2:
                break
            await asyncio.sleep(0.5)
        post_ok = [t for ts, t in exp_ticks if ts >= resume_ts and t.get("status") in ("OK", "DEGRADED")]
        assert len(post_ok) >= 2, f"Expected >=2 post-resume OK ticks, got {post_ok}"

        status_q = json.loads(await rpc.call("longlivedQuery", {"rid": rid, "action": "status"}, timeout=10.0))
        final_sum = status_q.get("summary") or {}
        assert final_sum.get("ticks_completed", 0) >= len(act1_ok) + 2
        if args.mode == "burst":
            assert final_sum.get("total_bell_pairs", 0) > 0
        else:
            assert final_sum.get("total_photons_detected", 0) > 0

        await rpc.call("experiment.cancel", {"exp_id": rid}, timeout=10.0)
        terminate_procs(procs)
        log_errors = check_logs(log_files)
        assert not log_errors, f"Log errors found: {log_errors[:5]}"
        print("-" * 108)
        print(f"DEMO PASS ({args.mode}): summary={json.dumps(final_sum)}")
        return True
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
    parser = argparse.ArgumentParser(description="Live dual-stream long-lived pause/resume demo")
    parser.add_argument("--mode", default="burst", choices=["burst", "resident"])
    parser.add_argument("--interval", type=float, default=2.0)
    parser.add_argument("--auto-demo", action="store_true", help="Run scripted 3-act demo and verify assertions")
    args = parser.parse_args()
    ok = asyncio.run(run_demo(args))
    sys.exit(0 if ok else 1)
