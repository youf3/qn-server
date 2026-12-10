import asyncio
from datetime import datetime, timedelta, timezone
import importlib.util
import json
import os
import time
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from quantnet_controller.common.config import Config
from quantnet_controller.common.experimentdefinitions import AgentSequences, Experiment, Sequence
from quantnet_controller.common.long_lived_manager import LongLivedExperimentManager, NodeReservationTable
from quantnet_controller.common.request import RequestManager, RequestParameter, RequestType
from quantnet_controller.core import AbstractDatabase as DB, DBmodel
from quantnet_controller.core.managers import ControllerContextManager
from quantnet_controller.db.async_broker import init_async_broker_config
from quantnet_controller.db.broker import init_broker_config
from quantnet_controller.db.nosql.collection import init_collection_config
from quantnet_controller.db.nosql.collection.async_collection import init_async_collection_config
from quantnet_controller.db.nosql.collection.experiment_tick import ExperimentTick, sanitize_tick_doc
from quantnet_controller.plugins.protocols.agentExperiment import ExperimentProtocol
from quantnet_mq import Code
from quantnet_mq.schema.models import agentExperiment, Schema
from . import QuantnetTest


def _load_plugin_exp(rel_path: str, class_name: str):
    repo_root = os.path.normpath(os.path.join(os.path.dirname(__file__), "..", ".."))
    full = os.path.join(repo_root, "qn-plugins", "plugins", rel_path)
    spec = importlib.util.spec_from_file_location(f"test_mod_{class_name}", full)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return getattr(mod, class_name)


class _DummySeq(Sequence):
    name = "dummy.py"
    class_name = "Dummy"
    duration = timedelta(milliseconds=100)
    dependency = []


class _DummyAgentSeq(AgentSequences):
    name = "DummyQ"
    node_type = "QNode"
    sequences = [_DummySeq]


class _BurstExp(Experiment):
    name = "Test Burst Exp"
    exp_type = "egp"
    supports_long_lived = True
    execution_mode = "periodic_burst"
    allow_interleaving = False
    default_on_out_of_spec = "pause"
    agent_sequences = [_DummyAgentSeq]

    def get_sequence(self, agent_index):
        return self.agent_sequences[agent_index]

    @classmethod
    def evaluate_tick(cls, seq, agent_results, params):
        return cls._extract_agent_metrics(agent_results, ("bell_pairs_generated", "fidelity"))


class _ResidentExp(Experiment):
    name = "Test Resident Exp"
    exp_type = "spg"
    supports_long_lived = True
    execution_mode = "continuous_resident"
    allow_interleaving = True
    default_on_out_of_spec = "pause"
    agent_sequences = [_DummyAgentSeq]

    def get_sequence(self, agent_index):
        return self.agent_sequences[agent_index]

    @classmethod
    def evaluate_tick(cls, seq, agent_results, params):
        return cls._extract_agent_metrics(agent_results, ("photons_detected",))


class _FakeMsgClient:
    def __init__(self):
        self.published = []

    async def publish(self, topic, msg):
        self.published.append((topic, msg))


class _FakeRPCClient:
    def __init__(self):
        self._rpc_handlers = {}
        self.calls = []
        self.agent_statuses = {}

    def set_handler(self, cmd, cb, classpath):
        self._rpc_handlers[cmd] = (cb, classpath)

    async def call(self, cmd, payload, topic=None, timeout=15.0):
        assert "longLived" not in cmd, f"Legacy RPC {cmd} must not be called"
        self.calls.append((cmd, topic, payload))
        exp_id = payload.get("exp_id")
        if cmd == "experiment.submit" and "schedule" in payload:
            sched = payload["schedule"]
            self.agent_statuses[exp_id] = {"epoch": sched.get("epoch", 1), "paused": False}
            return json.dumps({
                "status": {"code": Code.OK.value, "value": "OK"},
                "expid": exp_id,
                "t0_ts": sched.get("t0_ts"),
            })
        if cmd == "experiment.pause":
            if exp_id in self.agent_statuses:
                self.agent_statuses[exp_id]["paused"] = True
                self.agent_statuses[exp_id]["epoch"] = payload.get("epoch")
            return json.dumps({
                "status": {"code": Code.OK.value, "value": "OK"},
                "exp_id": exp_id,
                "state": {"paused": True, "epoch": payload.get("epoch")},
            })
        if cmd == "experiment.resume":
            if exp_id in self.agent_statuses:
                self.agent_statuses[exp_id]["paused"] = False
                self.agent_statuses[exp_id]["epoch"] = payload.get("epoch")
            return json.dumps({
                "status": {"code": Code.OK.value, "value": "OK"},
                "exp_id": exp_id,
                "state": {"paused": False, "epoch": payload.get("epoch")},
            })
        if cmd == "experiment.cancel":
            self.agent_statuses.pop(exp_id, None)
            return json.dumps({
                "status": {"code": Code.OK.value, "value": "OK"},
                "exp_id": exp_id,
                "result": {"status": "stopped"},
            })
        if cmd == "experiment.getState":
            if exp_id in self.agent_statuses:
                return json.dumps({
                    "status": {"code": Code.OK.value, "value": "OK"},
                    "exp_id": exp_id,
                    "state": self.agent_statuses[exp_id],
                })
            return json.dumps({
                "status": {"code": Code.NOT_FOUND.value, "value": "NOT_FOUND"},
                "exp_id": exp_id,
                "state": {},
            })
        return json.dumps({"status": {"code": 0, "value": "OK"}})


class TestLongLivedExperiments(QuantnetTest):
    @pytest.fixture(autouse=True)
    def setup(self):
        super().setup()
        init_broker_config(None)
        init_async_broker_config(None)
        init_collection_config(None)
        init_async_collection_config(None)
        self.db.drop(DBmodel.Request)
        self.db.drop(DBmodel.ExperimentTick)
        ExperimentTick._indexes_created = False
        RequestManager._instances.clear()
        RequestManager._shared_active_requests.clear()
        RequestManager._shared_db_handler = None
        schema_dir = os.path.normpath(
            os.path.join(os.path.dirname(__file__), "..", "..", "qn-plugins", "plugins", "schema")
        )
        Schema.load_schema(schema_dir)

    def _make_ctx_and_rm(self):
        cfg = Config()
        cfg.default_tick_ttl_sec = 3600
        rm_mock = MagicMock()
        rm_mock.node_state = "IN_SPEC"

        def get_node_state(agent_id):
            return {"rid": agent_id, "value": rm_mock.node_state}

        def get_nodes(*nnames):
            now = time.time()
            return [
                SimpleNamespace(
                    systemSettings=SimpleNamespace(ID=str(n), type="QNode"),
                    last_seen=now,
                )
                for n in nnames
            ]

        rm_mock.get_node_state.side_effect = get_node_state
        rm_mock.get_nodes.side_effect = get_nodes

        ctx = ControllerContextManager(
            config=cfg,
            rm=rm_mock,
            rpcclient=_FakeRPCClient(),
            msgclient=_FakeMsgClient(),
        )
        res_table = NodeReservationTable()
        mgr = LongLivedExperimentManager(ctx, res_table)
        ctx.reservation_table = res_table
        ctx.long_lived_mgr = mgr

        req_mgr = RequestManager(ctx, plugin_schema=agentExperiment, request_type=RequestType.EXPERIMENT)
        req_mgr.translator.exp_defs.extend([_BurstExp, _ResidentExp])
        return ctx, mgr, req_mgr, rm_mock

    def test_reservation_table_exclusive_yield_and_gap_limits(self):
        table = NodeReservationTable()
        ok, _ = table.can_admit(["LBNL-Q"], is_long_lived=True)
        assert ok

        table.acquire("exp-excl", ["LBNL-Q"], exclusive=True, execution_mode="periodic_burst")
        ok, reason = table.can_admit(["LBNL-Q"], is_long_lived=False)
        assert not ok
        assert "exp-excl" in reason

        # Manual pause with yield_nodes=True allows short experiments transiently
        table.set_yielded("exp-excl", True)
        ok_yield, _ = table.can_admit(["LBNL-Q"], is_long_lived=False, required_duration_sec=0.5)
        assert ok_yield
        table.set_yielded("exp-excl", False)
        table.release("exp-excl")

        # Shared periodic_burst with inter_tick_gap_sec=1.8s rejects 5.0s short run with explicit message
        table.acquire(
            "exp-shared", ["LBNL-Q"], exclusive=False, execution_mode="periodic_burst", inter_tick_gap_sec=1.8
        )
        ok_short, _ = table.can_admit(["LBNL-Q"], is_long_lived=False, required_duration_sec=1.0)
        assert ok_short
        ok_big, big_reason = table.can_admit(["LBNL-Q"], is_long_lived=False, required_duration_sec=5.0)
        assert not ok_big
        assert "exceeds available 1.80s inter-tick gap" in big_reason

        ok_excl_ll, _ = table.can_admit(["LBNL-Q"], is_long_lived=True, allow_interleaving=False)
        assert not ok_excl_ll

    def test_plugin_aggregators_and_ttl_indexes(self):
        for rel, cls_name in (
            ("egp/egp/experiment.py", "EntanglementGeneration"),
            ("spg/spg/experiment.py", "SinglePhotonGeneration"),
            ("bsm/bsm/experiment.py", "BSMExperiment"),
        ):
            orig_cls = _load_plugin_exp(rel, cls_name)
            assert orig_cls.supports_long_lived is False

        egp_cls = _load_plugin_exp("longlived/longlived/experiment.py", "LongLivedEntanglement")
        spg_cls = _load_plugin_exp("longlived/longlived/experiment.py", "LongLivedPhotonSource")
        spg_single_cls = _load_plugin_exp("longlived/longlived/experiment.py", "LongLivedSinglePhotonSource")
        shared_cls = _load_plugin_exp("longlived/longlived/experiment.py", "LongLivedSharedMonitor")
        shared_res_cls = _load_plugin_exp("longlived/longlived/experiment.py", "LongLivedSharedResidentMonitor")
        bsm_cls = _load_plugin_exp("longlived/longlived/experiment.py", "LongLivedBSMStability")

        assert egp_cls.supports_long_lived is True
        assert egp_cls.execution_mode == "periodic_burst"
        assert egp_cls.allow_interleaving is False
        assert spg_cls.execution_mode == "continuous_resident"
        assert spg_single_cls.allow_interleaving is False
        assert shared_cls.allow_interleaving is True
        assert shared_res_cls.allow_interleaving is True
        assert bsm_cls.execution_mode == "continuous_resident"

        s = {}
        ev1 = egp_cls.evaluate_tick(
            0, {"LBNL-Q": {"result": {"bell_pairs_generated": 10, "fidelity": 0.90, "heralding_rate_hz": 100.0}}}, {}
        )
        s = egp_cls.aggregate_tick(s, {"seq": 0, "ts": 1.0, "status": "OK", "evaluated": ev1, "slot_offset_ms": 5.2})
        ev2 = egp_cls.evaluate_tick(
            1, {"LBNL-Q": {"result": {"bell_pairs_generated": 15, "fidelity": 0.96, "heralding_rate_hz": 150.0}}}, {}
        )
        s = egp_cls.aggregate_tick(s, {"seq": 1, "ts": 2.0, "status": "OK", "evaluated": ev2, "slot_offset_ms": 3.1})
        assert s["total_bell_pairs"] == 25
        assert s["mean_fidelity"] == pytest.approx(0.93)
        assert s["max_slot_offset_ms"] == pytest.approx(5.2)

        coll = ExperimentTick()
        coll.ensure_indexes()
        assert DB().handler(DBmodel.Request) is not None

        sanitized = sanitize_tick_doc({"_id": "x", "exp_id": "e1", "seq": 0, "expires_at": datetime.now(timezone.utc)})
        assert "_id" not in sanitized and "expires_at" not in sanitized
        json.dumps(sanitized)

    def test_policy_1b_admission_checks(self):
        async def _run():
            ctx, mgr, req_mgr, _ = self._make_ctx_and_rm()

            class _TwoNodeBurstExp(Experiment):
                name = "TwoNode Burst Exp"
                exp_type = "egp"
                supports_long_lived = True
                execution_mode = "periodic_burst"
                allow_interleaving = False
                default_on_out_of_spec = "pause"
                agent_sequences = [_DummyAgentSeq, _DummyAgentSeq]

                def get_sequence(self, agent_index):
                    return self.agent_sequences[agent_index]

            req_mgr.translator.exp_defs.append(_TwoNodeBurstExp)

            class _FakeSchedulerPlugin:
                async def get_timeslots(self, agent_ids, param, timeout=5.0):
                    n = int(param["numSlots"])
                    return {a: "1" * n for a in agent_ids}

            ctx.scheduler = _FakeSchedulerPlugin()

            # 1. Controller pre-check: seq_duration > interval_sec fails upfront (Rule 1)
            req_too_fast = req_mgr.new_request(
                payload={"cmd": "submit"},
                parameters=RequestParameter(
                    exp_name="Test Burst Exp",
                    path=["LBNL-Q"],
                    exp_params={"sequence_duration_sec": 3.0},
                    schedule={"duration_sec": 30, "interval_sec": 2.0},
                ),
            )
            rc_fast = await req_mgr.noSchedule(req_too_fast, blocking=True)
            assert rc_fast == Code.INVALID_ARGUMENT
            assert "exceeds cadence interval" in req_too_fast.error

            # 2. Agent-authoritative Policy 1b / Rule 2 rejection propagates cleanly & rolls back siblings
            orig_rpc = ctx.rpcclient

            class _RejectSecondAgentRPC(_FakeRPCClient):
                async def call(self, cmd, payload, topic=None, timeout=15.0):
                    if cmd == "experiment.submit" and "schedule" in payload and topic == "rpc/UCB-Q":
                        return json.dumps({
                            "status": {
                                "code": Code.RESOURCE_BUSY.value,
                                "value": "RESOURCE_BUSY",
                                "reason": "local task 'Cal397' exceeds available 1.90s inter-tick gap on UCB-Q",
                            },
                            "expid": payload.get("exp_id"),
                        })
                    return await super().call(cmd, payload, topic=topic, timeout=timeout)

            rpc_two = _RejectSecondAgentRPC()
            ctx.rpcclient = rpc_two
            req_rollback = req_mgr.new_request(
                payload={"cmd": "submit"},
                parameters=RequestParameter(
                    exp_name="TwoNode Burst Exp",
                    path=["LBNL-Q", "UCB-Q"],
                    schedule={"duration_sec": 30, "interval_sec": 2.0},
                ),
            )
            rc_rb = await req_mgr.noSchedule(req_rollback, blocking=True)
            assert rc_rb == Code.RESOURCE_BUSY
            assert "exceeds available 1.90s inter-tick gap" in req_rollback.error
            # LBNL-Q started first and must have been rolled back via experiment.cancel
            assert any(c == "experiment.cancel" and t == "rpc/LBNL-Q" for c, t, _ in rpc_two.calls)
            assert any(
                c == "experiment.submit" and "schedule" in p and t == "rpc/LBNL-Q" for c, t, p in rpc_two.calls
            )
            ctx.rpcclient = orig_rpc

            # 3. Valid admission succeeds and acquires reservation
            req_ok = req_mgr.new_request(
                payload={"cmd": "submit"},
                parameters=RequestParameter(
                    exp_name="Test Burst Exp",
                    path=["LBNL-Q"],
                    schedule={"duration_sec": 30, "interval_sec": 2.0},
                ),
            )
            assert await req_mgr.noSchedule(req_ok, blocking=True) == Code.RUNNING
            await mgr.cancel(req_ok.id)

        asyncio.run(_run())

    def test_autonomous_ticks_epoch_fenced_pause_resume_and_async_pagination(self):
        async def _run():
            ctx, mgr, req_mgr, rm_mock = self._make_ctx_and_rm()

            req = req_mgr.new_request(
                payload={"cmd": "submit"},
                parameters=RequestParameter(
                    exp_name="Test Burst Exp",
                    path=["LBNL-Q"],
                    schedule={
                        "duration_sec": 30,
                        "interval_sec": 1.0,
                        "tick_ttl_sec": 0,
                        "pause_extends_duration": True,
                        "yield_nodes_on_pause": False,
                    },
                ),
            )
            rc = await req_mgr.noSchedule(req, blocking=True)
            assert rc == Code.RUNNING
            assert "LBNL-Q" not in req.result
            assert "summary" in req.result and "lifecycle" in req.result

            # While running, short request on LBNL-Q is rejected
            short_rc = await req_mgr.translator.start_experiment(
                {"id": "short-1", "exp_name": "Test Burst Exp", "path": ["LBNL-Q"]}
            )
            assert short_rc == Code.RESOURCE_BUSY

            # Agent pushes 2 ticks under epoch 1
            for seq in (0, 1):
                await mgr.on_agent_tick({
                    "exp_id": req.id,
                    "agent_id": "LBNL-Q",
                    "seq": seq,
                    "epoch": 1,
                    "status": "OK",
                    "slot_offset_ms": 2.5,
                    "result": {"bell_pairs_generated": 5, "fidelity": 0.95},
                })
            assert req.result["summary"]["ticks_completed"] == 2

            # Manual pause with yield_nodes=True -> bumps epoch=2, emits PAUSED, yields node
            orig_exp = req.long_lived_state["expires_at"]
            p_rc, _ = await mgr.pause(req.id, yield_nodes=True)
            assert p_rc == Code.PAUSED
            assert req.long_lived_state["epoch"] == 2

            # Stale epoch=1 tick arriving mid-flight after pause MUST be ignored
            await mgr.on_agent_tick({
                "exp_id": req.id,
                "agent_id": "LBNL-Q",
                "seq": 2,
                "epoch": 1,
                "status": "OK",
                "result": {"bell_pairs_generated": 999},
            })
            assert req.result["summary"]["ticks_completed"] == 2
            assert req.result["summary"]["metrics"]["bell_pairs_generated"]["sum"] == pytest.approx(10.0)

            # Node yielded during pause admits short pass-through!
            ok_yield, _ = mgr.reservation_table.can_admit(["LBNL-Q"], is_long_lived=False)
            assert ok_yield

            # Health-gated resume: if OUT_OF_SPEC, clears manual_paused and stays PAUSED (auto_paused)
            await asyncio.sleep(0.15)
            rm_mock.node_state = "PARTIAL_OUT_OF_SPEC"
            r_rc, r_msg = await mgr.resume(req.id)
            assert r_rc == Code.PAUSED
            assert "health recovery" in r_msg
            assert req.long_lived_state["expires_at"] > orig_exp

            # Recover health and call on_health_event -> transitions back to RUNNING (epoch incremented)
            rm_mock.node_state = "IN_SPEC"
            await mgr.on_health_event("agentState", "LBNL-Q", "IN_SPEC")
            assert req.status.code == Code.RUNNING.value

            # AsyncDB get_ticks flushes buffer & paginates via count_documents
            code, ticks, total, summary = await mgr.get_ticks(req.id, limit=2, offset=1)
            assert code == Code.OK
            assert total == 3  # seq 0, 1 (OK) + seq 2 (PAUSED)
            assert len(ticks) == 2
            assert summary["last_seq"] == 2
            await mgr.cancel(req.id)

        asyncio.run(_run())

    def test_recover_on_startup_reattaches_and_handles_ttl_purge(self):
        async def _run():
            ctx, mgr, req_mgr, _ = self._make_ctx_and_rm()

            req = req_mgr.new_request(
                payload={"cmd": "submit"},
                parameters=RequestParameter(
                    exp_name="Test Resident Exp",
                    path=["LBNL-Q"],
                    schedule={"duration_sec": 30, "interval_sec": 1.0, "tick_ttl_sec": 600},
                ),
            )
            assert await req_mgr.noSchedule(req, blocking=True) == Code.RUNNING
            await mgr.on_agent_tick({
                "exp_id": req.id,
                "agent_id": "LBNL-Q",
                "seq": 0,
                "epoch": 1,
                "status": "OK",
                "result": {"photons_detected": 500},
            })
            assert req.long_lived_state["last_seq"] == 0

            # Simulate controller restart and TTL purge
            await mgr.shutdown()
            DB().handler(DBmodel.ExperimentTick).delete({"exp_id": req.id})
            RequestManager._shared_active_requests.clear()

            mgr2 = LongLivedExperimentManager(ctx, NodeReservationTable())
            ctx.long_lived_mgr = mgr2
            recovered = await mgr2.recover_on_startup()
            assert recovered == 1

            # Next tick seq=1 under epoch=1 seamlessly attaches onto recovered summary
            await mgr2.on_agent_tick({
                "exp_id": req.id,
                "agent_id": "LBNL-Q",
                "seq": 1,
                "epoch": 1,
                "status": "OK",
                "result": {"photons_detected": 300},
            })
            _, ticks, total, summary = await mgr2.get_ticks(req.id)
            assert total == 1 and ticks[0]["seq"] == 1
            assert summary["metrics"]["photons_detected"]["sum"] == pytest.approx(800.0)
            await mgr2.cancel(req.id)

        asyncio.run(_run())

    def test_experiment_protocol_non_blocking_returns_code_not_task(self):
        async def _run():
            ctx, mgr, req_mgr, _ = self._make_ctx_and_rm()
            ctx.router = MagicMock()

            async def fake_find_path(src, dst):
                p = MagicMock()
                p.to_node_ids.return_value = ["LBNL-Q"]
                return p

            ctx.router.find_path = fake_find_path
            proto = ExperimentProtocol(ctx)

            req_msg = agentExperiment(
                cmd="agentExperiment",
                agentId="test-client",
                payload={
                    "type": "submit",
                    "parameters": {
                        "agentIds": ["LBNL-Q"],
                        "expName": "Simple Experiment",
                        "expParameters": [],
                    },
                },
            )
            resp = await proto.handle_experiment(req_msg)
            assert resp.status.code == Code.QUEUED.value
            assert resp.status.value == "QUEUED"
            await asyncio.sleep(0.05)
            for t in list(proto._bg_tasks):
                t.cancel()

        asyncio.run(_run())
