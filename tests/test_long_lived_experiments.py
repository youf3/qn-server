import asyncio
from datetime import datetime, timedelta, timezone
import importlib.util
import json
import os
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from quantnet_controller.common.config import Config
from quantnet_controller.common.experimentdefinitions import AgentSequences, Experiment, Sequence
from quantnet_controller.common.long_lived_manager import LongLivedExperimentManager, NodeReservationTable
from quantnet_controller.common.request import RequestManager, RequestParameter, RequestType
from quantnet_controller.core import AbstractDatabase as DB, DBmodel
from quantnet_controller.core.managers import ControllerContextManager
from quantnet_controller.db.broker import init_broker_config
from quantnet_controller.db.nosql.collection import init_collection_config
from quantnet_controller.db.nosql.collection.experiment_tick import ExperimentTick, sanitize_tick_doc
from quantnet_controller.plugins.protocols.agentExperiment import ExperimentProtocol
from quantnet_mq import Code, EventType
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

    def set_handler(self, cmd, cb, classpath):
        self._rpc_handlers[cmd] = (cb, classpath)

    async def call(self, cmd, payload, topic=None, timeout=15.0):
        self.calls.append((cmd, topic, payload))
        if cmd == "experiment.startResident":
            return json.dumps({"status": {"code": 0, "value": "OK"}, "expid": payload["exp_id"]})
        if cmd == "experiment.checkResident":
            return json.dumps(
                {
                    "status": {"code": 0, "value": "OK"},
                    "result": {"photons_detected": 500, "resident_state": "running"},
                }
            )
        if cmd == "experiment.stopResident":
            return json.dumps({"status": {"code": 0, "value": "OK"}, "result": {"status": "stopped"}})
        if cmd == "experiment.cleanUp":
            return json.dumps({"status": {"code": 0, "value": "OK"}})
        return json.dumps({"status": {"code": 0, "value": "OK"}})


class TestLongLivedExperiments(QuantnetTest):
    @pytest.fixture(autouse=True)
    def setup(self):
        super().setup()
        init_broker_config(None)
        init_collection_config(None)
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

    def test_reservation_table_exclusive_vs_interleaving(self):
        table = NodeReservationTable()
        ok, _ = table.can_admit(["LBNL-Q"], is_long_lived=True)
        assert ok

        table.acquire("exp-excl", ["LBNL-Q"], exclusive=True, execution_mode="periodic_burst")
        ok, reason = table.can_admit(["LBNL-Q"], is_long_lived=False)
        assert not ok
        assert "exp-excl" in reason

        table.release("exp-excl")
        table.acquire("exp-shared", ["LBNL-Q"], exclusive=False, execution_mode="periodic_burst")
        ok_short, _ = table.can_admit(["LBNL-Q"], is_long_lived=False)
        assert ok_short

        ok_excl_ll, _ = table.can_admit(["LBNL-Q"], is_long_lived=True, allow_interleaving=False)
        assert not ok_excl_ll

    def test_plugin_aggregators_and_ttl_indexes(self):
        # Standard EGP/SPG/BSM plugins remain strictly non-long-lived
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
        assert spg_single_cls.execution_mode == "continuous_resident"
        assert spg_single_cls.allow_interleaving is False
        assert len(spg_single_cls.agent_sequences) == 1
        assert shared_cls.allow_interleaving is True
        assert shared_res_cls.execution_mode == "continuous_resident"
        assert shared_res_cls.allow_interleaving is True
        assert len(shared_res_cls.agent_sequences) == 1
        assert bsm_cls.execution_mode == "continuous_resident"

        s = {}
        ev1 = egp_cls.evaluate_tick(
            0, {"LBNL-Q": {"result": {"bell_pairs_generated": 10, "fidelity": 0.90, "heralding_rate_hz": 100.0}}}, {}
        )
        s = egp_cls.aggregate_tick(s, {"seq": 0, "ts": 1.0, "status": "OK", "evaluated": ev1})
        ev2 = egp_cls.evaluate_tick(
            1, {"LBNL-Q": {"result": {"bell_pairs_generated": 15, "fidelity": 0.96, "heralding_rate_hz": 150.0}}}, {}
        )
        s = egp_cls.aggregate_tick(s, {"seq": 1, "ts": 2.0, "status": "OK", "evaluated": ev2})
        assert s["total_bell_pairs"] == 25
        assert s["mean_fidelity"] == pytest.approx(0.93)
        assert s["min_fidelity"] == pytest.approx(0.90)
        assert s["max_fidelity"] == pytest.approx(0.96)
        assert s["mean_heralding_rate_hz"] == pytest.approx(125.0)

        spg_ev = spg_cls.evaluate_tick(
            0,
            {"LBNL-Q": {"result": {"photon_attempts": 1000, "photons_detected": 80, "mean_count_rate_hz": 800.0}}},
            {},
        )
        spg_sum = spg_cls.aggregate_tick({}, {"seq": 0, "ts": 1.0, "status": "OK", "evaluated": spg_ev})
        assert spg_sum["total_photon_attempts"] == 1000
        assert spg_sum["total_photons_detected"] == 80
        assert spg_sum["collection_efficiency"] == pytest.approx(0.08)

        bsm_payload = {
            "psi_plus_counts": 10,
            "psi_minus_counts": 20,
            "total_coincidences": 30,
            "coincidence_rate_hz": 300.0,
            "visibility": 0.95,
        }
        bsm_ev = bsm_cls.evaluate_tick(0, {"LBNL-BSM": {"result": bsm_payload}}, {})
        bsm_sum = bsm_cls.aggregate_tick({}, {"seq": 0, "ts": 1.0, "status": "OK", "evaluated": bsm_ev})
        assert bsm_sum["total_coincidences"] == 30
        assert bsm_sum["mean_visibility"] == pytest.approx(0.95)

        coll = ExperimentTick()
        coll.ensure_indexes()
        idx_info = DB().handler(DBmodel.Request)  # ensure broker initialized
        assert idx_info is not None

        sanitized = sanitize_tick_doc({"_id": "x", "exp_id": "e1", "seq": 0, "expires_at": datetime.now(timezone.utc)})
        assert "_id" not in sanitized
        assert "expires_at" not in sanitized
        json.dumps(sanitized)

    def test_periodic_burst_ttl_cleanup_pause_resume_and_recovery(self):
        async def _run():
            ctx, mgr, req_mgr, rm_mock = self._make_ctx_and_rm()

            burst_count = [0]

            async def fake_burst(exp_id, exp_def, exp_params, agents):
                burst_count[0] += 1
                agent_res = {
                    "agentId": "LBNL-Q",
                    "status": {"code": 0},
                    "result": {"bell_pairs_generated": 5, "fidelity": 0.95},
                }
                return Code.OK, {"LBNL-Q": agent_res}, None

            req_mgr.translator.execute_single_burst = fake_burst

            req = req_mgr.new_request(
                payload={"cmd": "submit"},
                parameters=RequestParameter(
                    exp_name="Test Burst Exp",
                    path=["LBNL-Q"],
                    schedule={"duration_sec": 30, "interval_sec": 0.15, "max_iterations": 2, "tick_ttl_sec": 0},
                ),
            )
            rc = await req_mgr.noSchedule(req, blocking=True)
            assert rc == Code.RUNNING

            # While running, short request on LBNL-Q is rejected with RESOURCE_BUSY
            short_rc = await req_mgr.translator.start_experiment(
                {"id": "short-1", "exp_name": "Test Burst Exp", "path": ["LBNL-Q"]}
            )
            assert short_rc == Code.RESOURCE_BUSY

            await asyncio.sleep(0.5)
            assert req.status.code == Code.OK.value
            assert req.result["summary"]["ticks_completed"] == 2
            assert req.experiment_data is not None
            assert req.experiment_data[0]["agentId"] == "LBNL-Q"

            # Check ticks stored without expires_at because tick_ttl_sec == 0
            code, ticks, total, summary = await mgr.get_ticks(req.id)
            assert code == Code.OK
            assert total == 2
            assert summary["last_seq"] == 1
            raw_tick = DB().handler(DBmodel.ExperimentTick).get({"exp_id": req.id, "seq": 0})
            assert "expires_at" not in raw_tick

            # Verify experiment.cleanUp RPC was sent for burst ticks
            cleanup_cmds = [c for c in ctx.rpcclient.calls if c[0] == "experiment.cleanUp"]
            assert len(cleanup_cmds) == 2

            # Verify EVENT_TICK monitor messages published
            tick_events = [
                m
                for t, m in ctx.msgclient.published
                if t == "monitor" and m.get("eventType") == EventType.EXPERIMENT_TICK.value
            ]
            assert len(tick_events) == 2

        asyncio.run(_run())

    def test_out_of_spec_pause_auto_resume_and_continue_modes(self):
        async def _run():
            ctx, mgr, req_mgr, rm_mock = self._make_ctx_and_rm()

            rm_mock.node_state = "OUT_OF_SPEC"
            req = req_mgr.new_request(
                payload={"cmd": "submit"},
                parameters=RequestParameter(
                    exp_name="Test Resident Exp",
                    path=["LBNL-Q"],
                    schedule={
                        "duration_sec": 30,
                        "interval_sec": 0.15,
                        "max_iterations": 1,
                        "on_out_of_spec": "pause",
                        "tick_ttl_sec": 600,
                    },
                ),
            )
            rc = await req_mgr.schedule(req, blocking=True)
            assert rc == Code.RUNNING
            await asyncio.sleep(0.2)
            assert req.status.code == Code.PAUSED.value

            # Should have recorded single PAUSED transition tick with expires_at
            raw_paused = DB().handler(DBmodel.ExperimentTick).get({"exp_id": req.id, "seq": 0})
            assert raw_paused["status"] == "PAUSED"
            assert isinstance(raw_paused["expires_at"], datetime)

            # Recover agent -> IN_SPEC auto-resumes and finishes max_iterations=1
            rm_mock.node_state = "IN_SPEC"
            await mgr.on_agent_registered("LBNL-Q")
            await asyncio.sleep(0.4)
            assert req.status.code == Code.OK.value
            assert req.result["summary"]["ticks_completed"] == 1
            assert req.result["summary"]["ticks_paused"] == 1

            # Test on_out_of_spec = "continue" produces DEGRADED ticks
            rm_mock.node_state = "OUT_OF_SPEC"
            req_cont = req_mgr.new_request(
                payload={"cmd": "submit"},
                parameters=RequestParameter(
                    exp_name="Test Resident Exp",
                    path=["LBNL-Q"],
                    schedule={
                        "duration_sec": 30,
                        "interval_sec": 0.15,
                        "max_iterations": 1,
                        "on_out_of_spec": "continue",
                    },
                ),
            )
            await req_mgr.schedule(req_cont, blocking=True)
            await asyncio.sleep(0.35)
            assert req_cont.status.code == Code.OK.value
            assert req_cont.result["summary"]["ticks_degraded"] == 1

        asyncio.run(_run())

    def test_recover_on_startup_preserves_seq_after_ttl_purge(self):
        async def _run():
            ctx, mgr, req_mgr, rm_mock = self._make_ctx_and_rm()

            req = req_mgr.new_request(
                payload={"cmd": "submit"},
                parameters=RequestParameter(
                    exp_name="Test Resident Exp",
                    path=["LBNL-Q"],
                    schedule={"duration_sec": 30, "interval_sec": 0.25},
                ),
            )
            await req_mgr.noSchedule(req, blocking=True)
            await asyncio.sleep(0.35)
            pre_seq = req.long_lived_state["last_seq"]
            assert pre_seq >= 0

            # Simulate controller shutdown (leaves active=True) and TTL deletion of old ticks
            await mgr.shutdown()
            DB().handler(DBmodel.ExperimentTick).delete({"exp_id": req.id})
            RequestManager._shared_active_requests.clear()

            # Fresh manager recovers from DB
            mgr2 = LongLivedExperimentManager(ctx, NodeReservationTable())
            ctx.long_lived_mgr = mgr2
            recovered = await mgr2.recover_on_startup()
            assert recovered == 1

            await asyncio.sleep(0.35)
            _, ticks, _, _ = await mgr2.get_ticks(req.id)
            assert len(ticks) >= 1
            assert ticks[0]["seq"] == pre_seq + 1
            await mgr2.cancel(req.id)

        asyncio.run(_run())

    def test_experiment_protocol_non_blocking_returns_code_not_task(self):
        async def _run():
            ctx, mgr, req_mgr, rm_mock = self._make_ctx_and_rm()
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
            # Wait briefly for background tasks cleanup
            await asyncio.sleep(0.05)
            for t in list(proto._bg_tasks):
                t.cancel()

        asyncio.run(_run())

    def test_two_different_long_lived_types_concurrent_and_short_interleaving(self):
        async def _run():
            ctx, mgr, req_mgr, _ = self._make_ctx_and_rm()

            class _SharedBurstExp(_BurstExp):
                name = "Test Shared Burst Exp"
                allow_interleaving = True

            req_mgr.translator.exp_defs.append(_SharedBurstExp)

            async def fake_burst(exp_id, exp_def, exp_params, agents):
                aid = agents[0]
                return (
                    Code.OK,
                    {aid: {"agentId": aid, "status": {"code": 0}, "result": {"bell_pairs_generated": 3}}},
                    None,
                )

            req_mgr.translator.execute_single_burst = fake_burst
            req_mgr.translator.translate_request = AsyncMock(return_value=Code.OK)

            req_burst = req_mgr.new_request(
                payload={"cmd": "submit"},
                parameters=RequestParameter(
                    exp_name="Test Shared Burst Exp",
                    path=["LBNL-Q"],
                    schedule={"duration_sec": 30, "interval_sec": 0.15},
                ),
            )
            req_res = req_mgr.new_request(
                payload={"cmd": "submit"},
                parameters=RequestParameter(
                    exp_name="Test Resident Exp",
                    path=["UCB-Q"],
                    schedule={"duration_sec": 30, "interval_sec": 0.15},
                ),
            )

            rc_b = await req_mgr.noSchedule(req_burst, blocking=True)
            rc_r = await req_mgr.noSchedule(req_res, blocking=True)
            assert rc_b == Code.RUNNING
            assert rc_r == Code.RUNNING

            await asyncio.sleep(0.45)
            assert req_burst.result["summary"]["ticks_completed"] >= 2
            assert req_res.result["summary"]["ticks_completed"] >= 2

            # Short experiment on interleavable LBNL-Q succeeds while both long-lived run
            short_ok = await req_mgr.translator.start_experiment(
                {"id": "short-ok", "exp_name": "Test Shared Burst Exp", "path": ["LBNL-Q"]}
            )
            assert short_ok == Code.OK

            # Exclusive long-lived experiment on already-shared LBNL-Q is rejected
            req_excl_clash = req_mgr.new_request(
                payload={"cmd": "submit"},
                parameters=RequestParameter(
                    exp_name="Test Burst Exp",
                    path=["LBNL-Q"],
                    schedule={"duration_sec": 30, "interval_sec": 0.15},
                ),
            )
            assert await req_mgr.noSchedule(req_excl_clash, blocking=True) == Code.RESOURCE_BUSY

            # Swap UCB-Q to exclusive long-lived: LBNL-Q stays interleavable while UCB-Q blocks short
            assert (await mgr.cancel(req_res.id))[0] == Code.CANCELLED
            req_excl_ucb = req_mgr.new_request(
                payload={"cmd": "submit"},
                parameters=RequestParameter(
                    exp_name="Test Burst Exp",
                    path=["UCB-Q"],
                    schedule={"duration_sec": 30, "interval_sec": 0.15},
                ),
            )
            assert await req_mgr.noSchedule(req_excl_ucb, blocking=True) == Code.RUNNING

            assert (
                await req_mgr.translator.start_experiment(
                    {"id": "short-lbnl", "exp_name": "Test Shared Burst Exp", "path": ["LBNL-Q"]}
                )
                == Code.OK
            )
            assert (
                await req_mgr.translator.start_experiment(
                    {"id": "short-ucb", "exp_name": "Test Burst Exp", "path": ["UCB-Q"]}
                )
                == Code.RESOURCE_BUSY
            )

            await mgr.cancel(req_burst.id)
            await mgr.cancel(req_excl_ucb.id)

        asyncio.run(_run())
