import asyncio
from datetime import timedelta
import json
import os
import time
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from quantnet_controller.common.config import Config
from quantnet_controller.common.constants import Constants
from quantnet_controller.common.experimentdefinitions import AgentSequences, Experiment, Sequence
from quantnet_controller.common.long_lived_manager import LongLivedExperimentManager, NodeReservationTable
from quantnet_controller.common.request import RequestManager, RequestParameter, RequestType
from quantnet_controller.common.request_translator import RequestTranslator
from quantnet_controller.core import DBmodel
from quantnet_controller.core.managers import ControllerContextManager
from quantnet_controller.db.async_broker import init_async_broker_config
from quantnet_controller.db.broker import init_broker_config
from quantnet_controller.db.nosql.collection import init_collection_config
from quantnet_controller.db.nosql.collection.async_collection import init_async_collection_config
from quantnet_controller.db.nosql.collection.experiment_tick import ExperimentTick
from quantnet_mq import Code
from quantnet_mq.schema.models import agentExperiment, Schema
from . import QuantnetTest
from .test_long_lived_experiments import (
    _BurstExp,
    _FakeMsgClient,
    _FakeRPCClient,
    _ResidentExp,
)


class _ShortSeq(Sequence):
    name = "experiments/short.py"
    class_name = "Short"
    duration = timedelta(milliseconds=200)
    dependency = []


class _ShortAgentSeq(AgentSequences):
    name = "ShortQ"
    node_type = "QNode"
    sequences = [_ShortSeq]


class _SharedBurstExp(_BurstExp):
    name = "Shared Monitor Exp"
    allow_interleaving = True


class _SharedResidentExp(_ResidentExp):
    name = "Shared Resident Exp"
    allow_interleaving = True


class _TwoNodeShortExp(Experiment):
    name = "TwoNodeShort"
    exp_type = "egp"
    supports_long_lived = False
    agent_sequences = [_ShortAgentSeq, _ShortAgentSeq]

    def get_sequence(self, agent_index):
        return self.agent_sequences[agent_index]


class TestInterferenceCombinations(QuantnetTest):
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
        cfg.schmanager_grace_period = timedelta(milliseconds=50)
        rm_mock = MagicMock()
        rm_mock.node_state = "IN_SPEC"
        rm_mock.node_states = {}

        def get_node_state(agent_id):
            return {"rid": agent_id, "value": rm_mock.node_states.get(str(agent_id), rm_mock.node_state)}

        def get_nodes(*nnames):
            now = time.time()
            return [
                SimpleNamespace(
                    systemSettings=SimpleNamespace(ID=str(n), type="BSMNode" if "BSM" in str(n) else "QNode"),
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
        req_mgr.translator.exp_defs.extend([_BurstExp, _ResidentExp, _SharedBurstExp, _SharedResidentExp])
        return ctx, mgr, req_mgr, rm_mock

    def test_deadlock_free_opposite_order_agent_alloc_locks_and_concurrent_short_wave(self):
        """Canonical per-agent lock ordering prevents deadlocks and slot double-booking."""
        async def _run():
            ctx, _, _, _ = self._make_ctx_and_rm()
            agent_slots = {
                "LBNL-Q": [1] * Constants.MAX_TIMESLOTS,
                "UCB-Q": [1] * Constants.MAX_TIMESLOTS,
                "LBNL-BSM": [1] * Constants.MAX_TIMESLOTS,
            }
            booked = []

            class _LockCheckingScheduler:
                async def get_timeslots(self, agent_ids, param):
                    return {aid: "".join(str(b) for b in agent_slots[aid]) for aid in agent_ids}

                async def cancel_tasks(self, exp_id, agents):
                    return None

            ctx.scheduler = _LockCheckingScheduler()
            tr = RequestTranslator(ctx, request_type=RequestType.EXPERIMENT)
            tr.exp_defs.append(_TwoNodeShortExp)

            async def fake_submit(aid, schedule_params, timeout=30.0):
                for alloc in schedule_params["allocations"]:
                    for s in alloc["timeSlot"]:
                        assert agent_slots[aid][s] == 1, f"Slot collision on {aid} slot {s}"
                        agent_slots[aid][s] = 0
                    booked.append((schedule_params["exp_id"], aid, tuple(alloc["timeSlot"])))
                return {"status": {"code": Code.OK.value}}

            async def fake_get_result(aid, param, timeout=600.0):
                return {"agentId": aid, "status": {"code": Code.OK.value}}

            tr.submit = fake_submit
            tr.getResult = fake_get_result

            r1, r2, r3 = await asyncio.gather(
                tr.execute_single_burst("exp-a", _TwoNodeShortExp, {}, ["LBNL-Q", "UCB-Q"]),
                tr.execute_single_burst("exp-b", _TwoNodeShortExp, {}, ["UCB-Q", "LBNL-Q"]),
                tr.execute_single_burst("exp-c", _TwoNodeShortExp, {}, ["LBNL-Q", "LBNL-BSM"]),
            )
            assert r1[0] == Code.OK and r2[0] == Code.OK and r3[0] == Code.OK
            lbnl_ranges = [set(slots) for _, aid, slots in booked if aid == "LBNL-Q"]
            assert len(lbnl_ranges) == 3
            assert len(lbnl_ranges[0] | lbnl_ranges[1] | lbnl_ranges[2]) == sum(len(s) for s in lbnl_ranges)

        asyncio.run(_run())

    def test_coresident_shared_matrix_and_active_short_blocks_resume(self):
        """Co-resident burst+resident share node cleanly; active yielded short blocks resume."""
        async def _run():
            ctx, mgr, req_mgr, _ = self._make_ctx_and_rm()

            class _FakeSchedulerPlugin:
                async def get_timeslots(self, agent_ids, param, timeout=5.0):
                    n = int(param["numSlots"])
                    return {a: "1" * n for a in agent_ids}

            ctx.scheduler = _FakeSchedulerPlugin()

            # 1. Start shared periodic_burst (interval=3.5s, seq=0.1s -> gap=3.4s) + shared_resident on LBNL-Q
            req_burst = req_mgr.new_request(
                payload={"cmd": "submit"},
                parameters=RequestParameter(
                    exp_name="Shared Monitor Exp",
                    path=["LBNL-Q"],
                    schedule={"duration_sec": 40, "interval_sec": 3.5},
                ),
            )
            req_res = req_mgr.new_request(
                payload={"cmd": "submit"},
                parameters=RequestParameter(
                    exp_name="Shared Resident Exp",
                    path=["LBNL-Q"],
                    schedule={"duration_sec": 40, "interval_sec": 2.0},
                ),
            )
            assert await req_mgr.noSchedule(req_burst, blocking=True) == Code.RUNNING
            assert await req_mgr.noSchedule(req_res, blocking=True) == Code.RUNNING

            # Second continuous_resident on same node is rejected
            req_res2 = req_mgr.new_request(
                payload={"cmd": "submit"},
                parameters=RequestParameter(
                    exp_name="Shared Resident Exp",
                    path=["LBNL-Q"],
                    schedule={"duration_sec": 40, "interval_sec": 2.0},
                ),
            )
            assert await req_mgr.noSchedule(req_res2, blocking=True) == Code.RESOURCE_BUSY

            # Short calibration of 3.0s fits in 3.4s gap; 5.0s short SPG fails with gap error
            ok_cal, _ = mgr.reservation_table.can_admit(["LBNL-Q"], is_long_lived=False, required_duration_sec=3.0)
            ok_big, err_big = mgr.reservation_table.can_admit(
                ["LBNL-Q"], is_long_lived=False, required_duration_sec=5.0
            )
            assert ok_cal is True
            assert ok_big is False and "3.40s inter-tick gap" in err_big

            await mgr.cancel(req_burst.id)
            await mgr.cancel(req_res.id)

            # 2. Exclusive burst paused with yield_nodes=True cannot resume while short run is active
            req_excl = req_mgr.new_request(
                payload={"cmd": "submit"},
                parameters=RequestParameter(
                    exp_name="Test Burst Exp",
                    path=["LBNL-Q"],
                    schedule={"duration_sec": 30, "interval_sec": 2.0},
                ),
            )
            assert await req_mgr.noSchedule(req_excl, blocking=True) == Code.RUNNING
            p_rc, _ = await mgr.pause(req_excl.id, yield_nodes=True)
            assert p_rc == Code.PAUSED

            with mgr.reservation_table.track_short_execution(["LBNL-Q"]):
                r_busy, msg_busy = await mgr.resume(req_excl.id)
                assert r_busy == Code.RESOURCE_BUSY
                assert "currently executing" in msg_busy

            r_ok, _ = await mgr.resume(req_excl.id)
            assert r_ok == Code.RUNNING
            await mgr.cancel(req_excl.id)

        asyncio.run(_run())

    def test_on_out_of_spec_modes_with_partial_out_of_spec_and_link_flap(self):
        """PARTIAL_OUT_OF_SPEC handles continue, pause/recovery, and fail cleanly."""
        async def _run():
            ctx, mgr, req_mgr, rm_mock = self._make_ctx_and_rm()

            def _submit_mode(oos_mode: str):
                return req_mgr.new_request(
                    payload={"cmd": "submit"},
                    parameters=RequestParameter(
                        exp_name="Test Burst Exp" if oos_mode != "continue" else "Shared Monitor Exp",
                        path=["LBNL-Q"],
                        schedule={"duration_sec": 30, "interval_sec": 2.0, "on_out_of_spec": oos_mode},
                    ),
                )

            # 1. continue mode ignores PARTIAL_OUT_OF_SPEC
            req_cont = _submit_mode("continue")
            assert await req_mgr.noSchedule(req_cont, blocking=True) == Code.RUNNING
            rm_mock.node_states["LBNL-Q"] = "PARTIAL_OUT_OF_SPEC"
            await mgr.on_health_event("agentState", "LBNL-Q", "PARTIAL_OUT_OF_SPEC")
            assert req_cont.status.code == Code.RUNNING.value
            await mgr.cancel(req_cont.id)

            # 2. pause mode auto-pauses on PARTIAL_OUT_OF_SPEC and auto-resumes on IN_SPEC
            rm_mock.node_states["LBNL-Q"] = "IN_SPEC"
            req_pause = _submit_mode("pause")
            assert await req_mgr.noSchedule(req_pause, blocking=True) == Code.RUNNING
            rm_mock.node_states["LBNL-Q"] = "PARTIAL_OUT_OF_SPEC"
            await mgr.on_health_event("agentState", "LBNL-Q", "PARTIAL_OUT_OF_SPEC")
            assert req_pause.status.code == Code.PAUSED.value
            rm_mock.node_states["LBNL-Q"] = "IN_SPEC"
            await mgr.on_health_event("agentState", "LBNL-Q", "IN_SPEC")
            assert req_pause.status.code == Code.RUNNING.value
            await mgr.cancel(req_pause.id)

            # 3. fail mode immediately terminates and releases node reservation on PARTIAL_OUT_OF_SPEC
            req_fail = _submit_mode("fail")
            assert await req_mgr.noSchedule(req_fail, blocking=True) == Code.RUNNING
            rm_mock.node_states["LBNL-Q"] = "PARTIAL_OUT_OF_SPEC"
            await mgr.on_health_event("agentState", "LBNL-Q", "PARTIAL_OUT_OF_SPEC")
            await asyncio.sleep(0.05)
            assert req_fail.status.code == Code.FAILED.value
            ok_free, _ = mgr.reservation_table.can_admit(["LBNL-Q"], is_long_lived=False)
            assert ok_free is True

        asyncio.run(_run())

    def test_multinode_tick_correlation_aggregates_degraded_status_and_deduplicates_early_paused(self):
        """Out-of-order DEGRADED+OK aggregates to DEGRADED; early PAUSED deduplicates late straggler."""
        async def _run():
            ctx, mgr, req_mgr, _ = self._make_ctx_and_rm()

            class _TwoNodeBurstExp(Experiment):
                name = "TwoNode Shared Monitor"
                exp_type = "spg"
                supports_long_lived = True
                execution_mode = "periodic_burst"
                allow_interleaving = True
                default_on_out_of_spec = "continue"
                agent_sequences = [_ShortAgentSeq, _ShortAgentSeq]

                def get_sequence(self, agent_index):
                    return self.agent_sequences[agent_index]

            req_mgr.translator.exp_defs.append(_TwoNodeBurstExp)
            req = req_mgr.new_request(
                payload={"cmd": "submit"},
                parameters=RequestParameter(
                    exp_name="TwoNode Shared Monitor",
                    path=["LBNL-Q", "UCB-Q"],
                    schedule={"duration_sec": 30, "interval_sec": 2.0, "on_out_of_spec": "continue"},
                ),
            )
            assert await req_mgr.noSchedule(req, blocking=True) == Code.RUNNING

            # seq=0: LBNL-Q DEGRADED (offset=8.5ms) arrives BEFORE UCB-Q OK (offset=1.2ms)
            await mgr.on_agent_tick({
                "exp_id": req.id, "agent_id": "LBNL-Q", "seq": 0, "epoch": 1,
                "status": "DEGRADED", "slot_offset_ms": 8.5, "result": {"photons_detected": 10},
            })
            await mgr.on_agent_tick({
                "exp_id": req.id, "agent_id": "UCB-Q", "seq": 0, "epoch": 1,
                "status": "OK", "slot_offset_ms": 1.2, "result": {"photons_detected": 20},
            })

            # seq=1: LBNL-Q emits PAUSED (finalizes immediately), followed by UCB-Q straggler for seq=1
            await mgr.on_agent_tick({
                "exp_id": req.id, "agent_id": "LBNL-Q", "seq": 1, "epoch": 1,
                "status": "PAUSED", "pause_reason": "OUT_OF_SPEC", "result": {},
            })
            await mgr.on_agent_tick({
                "exp_id": req.id, "agent_id": "UCB-Q", "seq": 1, "epoch": 1,
                "status": "OK", "result": {"photons_detected": 99},
            })

            _, ticks, total, summary = await mgr.get_ticks(req.id)
            assert total == 2
            assert ticks[0]["status"] == "DEGRADED"
            assert ticks[0]["slot_offset_ms"] == pytest.approx(8.5)
            assert ticks[1]["status"] == "PAUSED"
            assert summary["ticks_paused"] == 1
            assert summary["ticks_completed"] == 1
            assert not (mgr._pending_ticks.get(req.id) or {}).get(1)
            await mgr.cancel(req.id)

        asyncio.run(_run())

    def test_single_agent_restart_reattaches_aligned_seq_on_running_and_paused_multinode_experiment(self):
        """Restarted single agent in 2-node experiment rejoins on original t0_ts grid with aligned epoch & start_k."""
        async def _run():
            ctx, mgr, req_mgr, rm_mock = self._make_ctx_and_rm()

            class _PerAgentRPC(_FakeRPCClient):
                def __init__(self):
                    super().__init__()
                    self.per_agent = {}  # (aid, exp_id) -> state

                async def call(self, cmd, payload, topic=None, timeout=15.0):
                    assert "longLived" not in cmd, f"Legacy RPC {cmd} must not be called"
                    self.calls.append((cmd, topic, payload))
                    aid = str(topic or "").split("/")[-1]
                    exp_id = payload.get("exp_id")
                    if cmd == "experiment.submit" and "schedule" in payload:
                        sched = payload["schedule"]
                        self.per_agent[(aid, exp_id)] = {
                            "epoch": sched.get("epoch", 1),
                            "t0_ts": sched.get("t0_ts"),
                            "start_k": sched.get("start_k", 0),
                            "paused": False,
                        }
                        return json.dumps({
                            "status": {"code": Code.OK.value, "value": "OK"},
                            "expid": exp_id, "t0_ts": sched.get("t0_ts"),
                        })
                    if cmd == "experiment.resume":
                        st = self.per_agent.get((aid, exp_id))
                        if st is None:
                            return json.dumps({
                                "status": {"code": Code.NOT_FOUND.value, "value": "NOT_FOUND", "reason": "Unknown"},
                                "exp_id": exp_id, "state": {},
                            })
                        st["paused"] = False
                        st["epoch"] = payload.get("epoch")
                        return json.dumps({
                            "status": {"code": Code.OK.value, "value": "OK"}, "exp_id": exp_id, "state": st,
                        })
                    if cmd == "experiment.getState":
                        st = self.per_agent.get((aid, exp_id))
                        if st is not None:
                            return json.dumps({
                                "status": {"code": Code.OK.value, "value": "OK"}, "exp_id": exp_id, "state": st,
                            })
                        return json.dumps({
                            "status": {"code": Code.NOT_FOUND.value, "value": "NOT_FOUND"},
                            "exp_id": exp_id, "state": {},
                        })
                    return json.dumps({"status": {"code": 0, "value": "OK"}})

            class _TwoNodeBurstExp(Experiment):
                name = "TwoNode Reattach Exp"
                exp_type = "egp"
                supports_long_lived = True
                execution_mode = "periodic_burst"
                allow_interleaving = False
                default_on_out_of_spec = "pause"
                agent_sequences = [_ShortAgentSeq, _ShortAgentSeq]

                def get_sequence(self, agent_index):
                    return self.agent_sequences[agent_index]

            rpc = _PerAgentRPC()
            ctx.rpcclient = rpc
            req_mgr.translator.exp_defs.append(_TwoNodeBurstExp)

            # Subcase A: Auto-paused when UCB-Q goes UNKNOWN, loses session, then restarts & recovers IN_SPEC
            req_a = req_mgr.new_request(
                payload={"cmd": "submit"},
                parameters=RequestParameter(
                    exp_name="TwoNode Reattach Exp",
                    path=["LBNL-Q", "UCB-Q"],
                    schedule={"duration_sec": 30, "interval_sec": 2.0, "on_out_of_spec": "pause"},
                ),
            )
            assert await req_mgr.noSchedule(req_a, blocking=True) == Code.RUNNING
            orig_t0 = req_a.long_lived_state["t0_ts"]
            for seq in (0, 1):
                for aid in ("LBNL-Q", "UCB-Q"):
                    await mgr.on_agent_tick({
                        "exp_id": req_a.id, "agent_id": aid, "seq": seq, "epoch": 1,
                        "status": "OK", "result": {"ok": 1},
                    })

            rm_mock.node_states["UCB-Q"] = "UNKNOWN"
            rpc.per_agent.pop(("UCB-Q", req_a.id), None)  # Simulate UCB-Q restart losing memory
            await mgr.on_health_event("agentState", "UCB-Q", "UNKNOWN")
            assert req_a.status.code == Code.PAUSED.value

            rpc.calls.clear()
            rm_mock.node_states["UCB-Q"] = "IN_SPEC"
            await mgr.on_health_event("agentState", "UCB-Q", "IN_SPEC")
            assert req_a.status.code == Code.RUNNING.value

            ucb_starts = [
                p["schedule"]
                for c, t, p in rpc.calls
                if c == "experiment.submit" and "schedule" in p and t == "rpc/UCB-Q"
            ]
            assert len(ucb_starts) == 1
            assert ucb_starts[0]["t0_ts"] == pytest.approx(orig_t0)
            assert ucb_starts[0]["start_k"] >= 2
            assert ucb_starts[0]["completed_ticks"] == 2
            assert ucb_starts[0]["epoch"] == req_a.long_lived_state["epoch"]
            await mgr.cancel(req_a.id)

            # Subcase B: Restart while RUNNING under on_out_of_spec='continue'
            req_b = req_mgr.new_request(
                payload={"cmd": "submit"},
                parameters=RequestParameter(
                    exp_name="TwoNode Reattach Exp",
                    path=["LBNL-Q", "UCB-Q"],
                    schedule={"duration_sec": 30, "interval_sec": 2.0, "on_out_of_spec": "continue"},
                ),
            )
            assert await req_mgr.noSchedule(req_b, blocking=True) == Code.RUNNING
            orig_t0_b = req_b.long_lived_state["t0_ts"]
            for seq in (0, 1):
                for aid in ("LBNL-Q", "UCB-Q"):
                    await mgr.on_agent_tick({
                        "exp_id": req_b.id, "agent_id": aid, "seq": seq, "epoch": 1,
                        "status": "OK", "result": {"ok": 1},
                    })
            rpc.per_agent.pop(("UCB-Q", req_b.id), None)
            rpc.calls.clear()
            await mgr.on_agent_registered("UCB-Q")
            ucb_starts_b = [
                p["schedule"]
                for c, t, p in rpc.calls
                if c == "experiment.submit" and "schedule" in p and t == "rpc/UCB-Q"
            ]
            assert len(ucb_starts_b) == 1
            assert ucb_starts_b[0]["t0_ts"] == pytest.approx(orig_t0_b)
            assert ucb_starts_b[0]["start_k"] >= 2
            assert ucb_starts_b[0]["completed_ticks"] == 2
            await mgr.cancel(req_b.id)

        asyncio.run(_run())

    def test_recover_on_startup_restores_inter_tick_gap_and_yielded_state(self):
        """Controller restart preserves shared inter_tick_gap_sec and paused yielded node state."""
        async def _run():
            ctx, mgr, req_mgr, _ = self._make_ctx_and_rm()

            req_sh = req_mgr.new_request(
                payload={"cmd": "submit"},
                parameters=RequestParameter(
                    exp_name="Shared Monitor Exp",
                    path=["LBNL-Q"],
                    schedule={"duration_sec": 40, "interval_sec": 3.0},
                ),
            )
            req_ex = req_mgr.new_request(
                payload={"cmd": "submit"},
                parameters=RequestParameter(
                    exp_name="Test Burst Exp",
                    path=["UCB-Q"],
                    schedule={"duration_sec": 40, "interval_sec": 3.0},
                ),
            )
            assert await req_mgr.noSchedule(req_sh, blocking=True) == Code.RUNNING
            assert await req_mgr.noSchedule(req_ex, blocking=True) == Code.RUNNING
            p_rc, _ = await mgr.pause(req_ex.id, yield_nodes=True)
            assert p_rc == Code.PAUSED

            await mgr.shutdown()
            RequestManager._shared_active_requests.clear()

            res_table2 = NodeReservationTable()
            mgr2 = LongLivedExperimentManager(ctx, res_table2)
            ctx.reservation_table = res_table2
            ctx.long_lived_mgr = mgr2
            assert await mgr2.recover_on_startup() == 2

            ok_wide, reason_wide = res_table2.can_admit(
                ["LBNL-Q"], is_long_lived=False, required_duration_sec=5.0
            )
            assert ok_wide is False and "2.90s inter-tick gap" in reason_wide

            ok_yielded, _ = res_table2.can_admit(
                ["UCB-Q"], is_long_lived=False, required_duration_sec=0.5
            )
            assert ok_yielded is True
            await mgr2.cancel(req_sh.id)
            await mgr2.cancel(req_ex.id)

        asyncio.run(_run())

    def test_lifecycle_guards_idempotent_resume_cancel_inactive_and_pause_without_extension_expiry(self):
        """Resume while running is no-op; pause_extends_duration=False expires; cancel after DONE fails cleanly."""
        async def _run():
            ctx, mgr, req_mgr, _ = self._make_ctx_and_rm()
            req = req_mgr.new_request(
                payload={"cmd": "submit"},
                parameters=RequestParameter(
                    exp_name="Test Burst Exp",
                    path=["LBNL-Q"],
                    schedule={
                        "duration_sec": 0.4,
                        "interval_sec": 0.2,
                        "pause_extends_duration": False,
                    },
                ),
            )
            assert await req_mgr.noSchedule(req, blocking=True) == Code.RUNNING
            assert req.long_lived_state["epoch"] == 1

            # Idempotent resume while already running does not bump epoch
            r_idem, err_idem = await mgr.resume(req.id)
            assert r_idem == Code.RUNNING and err_idem is None
            assert req.long_lived_state["epoch"] == 1

            # Pause with pause_extends_duration=False still expires naturally after duration_sec
            p_rc, _ = await mgr.pause(req.id)
            assert p_rc == Code.PAUSED
            await asyncio.sleep(0.7)
            assert req.status.code == Code.OK.value
            assert req.long_lived_state["active"] is False
            ok_free, _ = mgr.reservation_table.can_admit(["LBNL-Q"], is_long_lived=False)
            assert ok_free is True

            # Cancelling already-completed experiment must return INVALID_ARGUMENT & keep OK status
            c_rc, c_err = await mgr.cancel(req.id)
            assert c_rc == Code.INVALID_ARGUMENT
            assert "not active" in c_err
            assert req.status.code == Code.OK.value

        asyncio.run(_run())
