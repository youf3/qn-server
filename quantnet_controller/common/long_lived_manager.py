"""Event-driven AsyncDB coordinator and recovery for long-lived experiments."""

import asyncio
from contextlib import contextmanager, nullcontext
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
import inspect
import json
import logging
import math
import os
import time
from typing import Any, Dict, List, Optional, Tuple

from quantnet_mq import Code, EventType
from quantnet_mq.schema.models import monitor

from quantnet_controller.common.constants import Constants
from quantnet_controller.common.experimentdefinitions import get_timeslot_mask
from quantnet_controller.common.plugin import Path
from quantnet_controller.common.request_translator import (
    extract_exp_params,
    find_common_slot_offset,
    match_agent_to_exp,
    to_rpc_params,
)
from quantnet_controller.core import AsyncAbstractDatabase as AsyncDB, DBmodel
from quantnet_controller.db.nosql.collection.experiment_tick import ExperimentTick, sanitize_tick_doc

logger = logging.getLogger(__name__)


async def _db_call(fn, *args, **kwargs):
    """Invoke either an async or sync DB handler method uniformly."""
    res = fn(*args, **kwargs)
    return await res if inspect.isawaitable(res) else res


@dataclass
class NodeReservation:
    """Represents node-level reservation held by a long-lived experiment."""

    exp_id: str
    nodes: List[str] = field(default_factory=list)
    exclusive: bool = True
    owner: Optional[str] = None
    execution_mode: str = "periodic_burst"
    yielded: bool = False
    inter_tick_gap_sec: Optional[float] = None


class NodeReservationTable:
    """Tracks node locks for active long-lived experiments and interleaving/yield policy."""

    def __init__(self):
        self._by_node: Dict[str, List[NodeReservation]] = {}
        self._by_exp: Dict[str, NodeReservation] = {}
        self._active_short: Dict[str, int] = {}

    @contextmanager
    def track_short_execution(self, nodes: List[str]):
        node_ids = [str(n) for n in (nodes or [])]
        for nid in node_ids:
            self._active_short[nid] = self._active_short.get(nid, 0) + 1
        try:
            yield
        finally:
            for nid in node_ids:
                cnt = self._active_short.get(nid, 0) - 1
                if cnt > 0:
                    self._active_short[nid] = cnt
                else:
                    self._active_short.pop(nid, None)

    def has_active_short_on_nodes(self, nodes: List[str]) -> bool:
        return any(self._active_short.get(str(n), 0) > 0 for n in (nodes or []))

    def set_yielded(self, exp_id: str, yielded: bool) -> None:
        res = self._by_exp.get(str(exp_id))
        if res is not None:
            res.yielded = bool(yielded)

    def can_admit(
        self,
        nodes: List[str],
        *,
        is_long_lived: bool = False,
        allow_interleaving: bool = False,
        execution_mode: str = "periodic_burst",
        required_duration_sec: Optional[float] = None,
        requester_exp_id: Optional[str] = None,
    ) -> Tuple[bool, Optional[str]]:
        for node in nodes or []:
            node_id = str(node)
            for res in self._by_node.get(node_id, []):
                if requester_exp_id and res.exp_id == requester_exp_id:
                    continue
                if res.exclusive:
                    if res.yielded and not is_long_lived:
                        continue
                    return False, f"Node {node_id} is exclusively reserved by long-lived experiment {res.exp_id}"
                if is_long_lived:
                    if not allow_interleaving:
                        return False, (
                            f"Exclusive long-lived experiment cannot share node {node_id} with {res.exp_id}"
                        )
                    if execution_mode == "continuous_resident" and res.execution_mode == "continuous_resident":
                        return False, (
                            f"Multiple continuous_resident experiments cannot share node {node_id} "
                            f"(active: {res.exp_id})"
                        )
                elif (
                    not res.yielded
                    and res.inter_tick_gap_sec is not None
                    and required_duration_sec is not None
                    and float(required_duration_sec) > float(res.inter_tick_gap_sec) + 1e-6
                ):
                    return False, (
                        f"Failed to allocate on {node_id}: sequence duration ({float(required_duration_sec):.2f}s) "
                        f"exceeds available {float(res.inter_tick_gap_sec):.2f}s inter-tick gap of active "
                        f"long-lived experiment {res.exp_id}"
                    )
        return True, None

    def acquire(
        self,
        exp_id: str,
        nodes: List[str],
        *,
        exclusive: bool = True,
        owner: Optional[str] = None,
        execution_mode: str = "periodic_burst",
        inter_tick_gap_sec: Optional[float] = None,
    ) -> NodeReservation:
        self.release(exp_id)
        node_ids = [str(n) for n in (nodes or [])]
        res = NodeReservation(
            exp_id=str(exp_id), nodes=node_ids, exclusive=exclusive, owner=owner,
            execution_mode=execution_mode, yielded=False, inter_tick_gap_sec=inter_tick_gap_sec,
        )
        self._by_exp[res.exp_id] = res
        for node_id in node_ids:
            self._by_node.setdefault(node_id, []).append(res)
        return res

    def release(self, exp_id: str) -> None:
        res = self._by_exp.pop(str(exp_id), None)
        if res is None:
            return
        for node_id in res.nodes:
            entries = [e for e in self._by_node.get(node_id, ()) if e.exp_id != res.exp_id]
            if entries:
                self._by_node[node_id] = entries
            else:
                self._by_node.pop(node_id, None)

    def get_reservations(self) -> Dict[str, NodeReservation]:
        return dict(self._by_exp)


class LongLivedExperimentManager:
    """Event-driven AsyncDB coordinator for strict-cadence long-lived experiments."""

    TICK_FLUSH_INTERVAL = 0.25
    TICK_BATCH_SIZE = 32
    REQUEST_CHECKPOINT_INTERVAL = 2.0

    def __init__(self, ctx, reservation_table: Optional[NodeReservationTable] = None):
        self.ctx = ctx
        self.reservation_table = reservation_table or NodeReservationTable()
        self._expiry_tasks: Dict[str, asyncio.Task] = {}
        self._lifecycle_locks: Dict[str, asyncio.Lock] = {}
        self._translators: Dict[str, Any] = {}
        self._exp_defs: Dict[str, Any] = {}
        self._pending_ticks: Dict[str, Dict[int, Dict[str, dict]]] = {}
        self._pending_tick_meta: Dict[str, Dict[int, Dict[str, dict]]] = {}
        self._finalized_ticks: Dict[str, set] = {}
        self._tick_buffer: List[dict] = []
        self._buffer_lock = asyncio.Lock()
        self._flush_task: Optional[asyncio.Task] = None
        self._last_req_checkpoint: Dict[str, float] = {}
        self._shutting_down = False
        self._rpc_registered = False
        self._indexes_ensured = False

    def _get_lifecycle_lock(self, exp_id: str) -> asyncio.Lock:
        return self._lifecycle_locks.setdefault(str(exp_id), asyncio.Lock())

    def _ensure_setup(self) -> None:
        rpcclient = getattr(self.ctx, "rpcclient", None)
        if rpcclient is not None and not self._rpc_registered:
            handlers = getattr(rpcclient, "_rpc_handlers", {})
            for suffix in ("submit", "pause", "resume", "cancel", "getState"):
                cmd = f"experiment.{suffix}"
                if cmd not in handlers:
                    rpcclient.set_handler(cmd, None, f"quantnet_mq.schema.models.{cmd}")
            self._rpc_registered = True

        if not self._indexes_ensured:
            try:
                ExperimentTick().ensure_indexes()
                self._indexes_ensured = True
            except Exception as exc:
                logger.debug(f"Could not ensure ExperimentTick indexes: {exc}")

        if self._flush_task is None or self._flush_task.done():
            try:
                self._flush_task = asyncio.create_task(self._flush_loop())
            except RuntimeError:
                pass

    def _get_req_db(self):
        return AsyncDB().handler(DBmodel.Request)

    def _get_tick_db(self):
        return AsyncDB().handler(DBmodel.ExperimentTick)

    def _get_active_request(self, exp_id: str):
        from quantnet_controller.common.request import RequestManager
        return RequestManager._shared_active_requests.get(str(exp_id))

    async def _persist_request(self, request, *, force: bool = True) -> None:
        now = time.monotonic()
        if not force and (now - self._last_req_checkpoint.get(request.id, 0.0)) < self.REQUEST_CHECKPOINT_INTERVAL:
            return
        self._last_req_checkpoint[request.id] = now
        try:
            await _db_call(self._get_req_db().upsert, {"id": request.id}, request.to_dict())
        except Exception as exc:
            logger.warning(f"Failed to persist request {request.id}: {exc}")

    async def _flush_loop(self) -> None:
        while not self._shutting_down:
            await asyncio.sleep(self.TICK_FLUSH_INTERVAL)
            await self._flush_tick_buffer()

    async def _flush_tick_buffer(self) -> None:
        async with self._buffer_lock:
            if not self._tick_buffer:
                return
            batch = self._tick_buffer[:]
            self._tick_buffer.clear()
        try:
            await _db_call(self._get_tick_db().add, batch)
        except TypeError:
            for doc in batch:
                try:
                    await _db_call(self._get_tick_db().add, doc)
                except Exception as exc:
                    logger.warning(f"Failed to persist buffered tick: {exc}")
        except Exception as exc:
            logger.warning(f"Failed to flush tick batch ({len(batch)} docs): {exc}")

    async def _publish_tick_event(self, exp_id: str, tick_doc: Dict[str, Any]) -> None:
        msgclient = getattr(self.ctx, "msgclient", None)
        if not msgclient:
            return
        try:
            evt = monitor.MonitorEvent(
                rid=str(exp_id), ts=float(tick_doc.get("ts", time.time())),
                eventType=EventType.EXPERIMENT_TICK.value, value=sanitize_tick_doc(tick_doc),
            )
            await msgclient.publish("monitor", evt.as_dict())
        except Exception as exc:
            logger.warning(f"Failed to publish experimentTick for {exp_id}: {exc}")

    async def _publish_status_update(self, request) -> None:
        msgclient = getattr(self.ctx, "msgclient", None)
        if not msgclient:
            return
        try:
            await msgclient.publish(
                f"experiment-{request.id}",
                {"rtype": "agentExperiment", "rid": request.id, "status": json.loads(request.status.serialize())},
            )
        except Exception as exc:
            logger.warning(f"Failed to publish status update for {request.id}: {exc}")

    async def _fail_request(self, request, code: Code, msg: str, *, publish: bool = False) -> Code:
        request.update_status(code, msg)
        await self._persist_request(request)
        if publish:
            await self._publish_status_update(request)
        return code

    @staticmethod
    def _sync_lifecycle(req) -> None:
        state = req.long_lived_state
        if not isinstance(req.result, dict):
            req.result = {}
        req.result["lifecycle"] = {
            "t0_ts": state["t0_ts"],
            "epoch": state["epoch"],
            "execution_mode": state["execution_mode"],
            "paused": bool(state.get("manual_paused") or state.get("auto_paused")),
            "yielded": bool(state.get("yielded")),
            "total_paused_sec": round(float(state.get("total_paused_sec", 0.0)), 3),
        }

    def _build_agent_submit_payload(
        self, exp_id: str, exp_def, exp_params: Dict[str, Any], agent_idx: int,
        t0_ts: float, interval_sec: float, duration_sec: float, epoch: int,
        execution_mode: str, allow_interleaving: bool, on_out_of_spec: str,
        max_iterations: Optional[int] = None,
        start_k: int = 0,
        completed_ticks: int = 0,
    ) -> Tuple[dict, float]:
        slot_sec = Constants.SLOTSIZE.total_seconds()
        seq_grp = exp_def.agent_sequences[min(agent_idx, len(exp_def.agent_sequences) - 1)]
        seq_override = exp_params.get("sequence_duration_sec") or exp_params.get("sequenceDurationSec")
        sdur = (
            float(seq_override)
            if isinstance(seq_override, (int, float)) and not isinstance(seq_override, bool) and seq_override > 0
            else max(1, len(get_timeslot_mask(seq_grp.sequences))) * slot_sec
        )
        rpc_params = to_rpc_params(exp_params)
        schedule_payload = {
            "execution_mode": execution_mode,
            "t0_ts": t0_ts,
            "interval_sec": interval_sec,
            "duration_sec": duration_sec,
            "seq_dur_sec": sdur,
            "epoch": int(epoch),
            "allow_interleaving": bool(allow_interleaving),
            "on_out_of_spec": on_out_of_spec,
        }
        if max_iterations is not None:
            schedule_payload["max_iterations"] = max_iterations
        if start_k > 0:
            schedule_payload["start_k"] = int(start_k)
        if completed_ticks > 0:
            schedule_payload["completed_ticks"] = int(completed_ticks)
        payload = {
            "type": "long_lived",
            "exp_id": exp_id,
            "allocations": [
                {
                    "expName": str(s.name),
                    "className": str(getattr(s, "class_name", "") or ""),
                    "parameters": rpc_params,
                }
                for s in seq_grp.sequences
            ],
            "schedule": schedule_payload,
        }
        return payload, sdur

    async def _check_health(self, agents: List[str], path_ids: List[str]) -> Tuple[bool, Optional[str]]:
        rm = getattr(self.ctx, "rm", None)
        if rm is None:
            return True, None
        for agent_id in agents:
            state = rm.get_node_state(agent_id)
            val = state.get("value") if isinstance(state, dict) else None
            if val != "IN_SPEC":
                return False, f"Agent {agent_id} state is {val or 'UNKNOWN'}"

        if os.environ.get("QUANTNET_LINK_ADJACENCY", "false").lower() == "true" and len(path_ids) > 1:
            try:
                link_db = AsyncDB().handler(DBmodel.LinkState)
            except Exception:
                link_db = None
            hop_pairs = [(str(path_ids[i]), str(path_ids[i + 1])) for i in range(len(path_ids) - 1)]
            docs_list = (
                await asyncio.gather(
                    *(_db_call(link_db.find, filter={"src_cid": s, "dst_cid": d}) for s, d in hop_pairs),
                    return_exceptions=True,
                )
                if link_db is not None
                else [[] for _ in hop_pairs]
            )
            for (src, dst), docs in zip(hop_pairs, docs_list):
                up = isinstance(docs, list) and any(
                    isinstance(d, dict) and d.get("state") in ("CONTROL_UP", "QUANTUM_UP") for d in docs
                )
                if not up and hasattr(rm, "_link_is_up") and rm._link_is_up(src, dst, is_quantum=False):
                    up = True
                if not up:
                    return False, f"Link {src} -> {dst} is DOWN"
        return True, None

    async def _rpc_call_agent(self, cmd: str, agent_id: str, payload: Dict[str, Any], timeout: float = 15.0) -> dict:
        resp_raw = await self.ctx.rpcclient.call(cmd, payload, topic=f"rpc/{agent_id}", timeout=timeout)
        return resp_raw if isinstance(resp_raw, dict) else json.loads(resp_raw)

    async def start_experiment(self, request, translator, schedule: Dict[str, Any]) -> Code:
        """Validate health + reservation, negotiate T_0 once, and delegate mutual-gap validation to agents."""
        self._ensure_setup()
        exp_name = request.parameters.get("exp_name")
        exp_def = translator.get_experiment_class(exp_name)
        if exp_def is None:
            return await self._fail_request(
                request, Code.INVALID_ARGUMENT, f"Unknown experiment definition: {exp_name}"
            )
        if not getattr(exp_def, "supports_long_lived", False):
            return await self._fail_request(
                request, Code.INVALID_ARGUMENT,
                f"Experiment '{exp_name}' does not support long-lived scheduled execution",
            )
        try:
            duration_sec = float(schedule["duration_sec"])
            interval_sec = float(schedule["interval_sec"])
        except (KeyError, TypeError, ValueError) as exc:
            return await self._fail_request(request, Code.INVALID_ARGUMENT, f"Invalid long-lived schedule: {exc}")
        if duration_sec <= 0 or interval_sec <= 0:
            return await self._fail_request(request, Code.INVALID_ARGUMENT, "duration_sec and interval_sec must be > 0")

        execution_mode = str(schedule.get("execution_mode") or getattr(exp_def, "execution_mode", "periodic_burst"))
        if execution_mode not in ("periodic_burst", "continuous_resident"):
            return await self._fail_request(
                request, Code.INVALID_ARGUMENT, f"Unsupported execution_mode: {execution_mode}"
            )

        on_out_of_spec = str(schedule.get("on_out_of_spec") or getattr(exp_def, "default_on_out_of_spec", "pause"))
        if on_out_of_spec not in ("pause", "continue", "fail"):
            return await self._fail_request(request, Code.INVALID_ARGUMENT, f"Invalid on_out_of_spec: {on_out_of_spec}")

        path_data = request.parameters.get("path")
        if isinstance(path_data, list):
            path = Path.from_node_ids(path_data, resource_manager=self.ctx.rm)
            path_ids = [str(x) for x in path_data]
        elif type(path_data) is Path:
            path = path_data
            path_ids = [str(x) for x in path.to_node_ids()]
        else:
            path, path_ids = Path.from_node_ids(None), []

        try:
            agents = [str(a) for a in match_agent_to_exp(exp_def, path, validate=True)]
        except ValueError as exc:
            return await self._fail_request(request, Code.INVALID_ARGUMENT, f"Invalid path for experiment: {exc}")

        allow_interleaving = bool(getattr(exp_def, "allow_interleaving", False))
        ok, reason = self.reservation_table.can_admit(
            agents, is_long_lived=True, allow_interleaving=allow_interleaving,
            execution_mode=execution_mode, requester_exp_id=request.id,
        )
        if not ok:
            return await self._fail_request(request, Code.RESOURCE_BUSY, reason, publish=True)

        healthy, health_reason = await self._check_health(agents, path_ids)
        if not healthy and on_out_of_spec == "fail":
            return await self._fail_request(request, Code.FAILED, health_reason, publish=True)

        exp_params = extract_exp_params(request.parameters.get("exp_params"), request.payload, exp_def)
        cfg = getattr(self.ctx, "config", None)
        grace_td = getattr(cfg, "schmanager_grace_period", timedelta(seconds=1))
        grace_sec = grace_td.total_seconds() if isinstance(grace_td, timedelta) else float(grace_td or 1.0)
        slot_sec = Constants.SLOTSIZE.total_seconds()
        raw_max_iter = schedule.get("max_iterations")
        max_iterations = int(raw_max_iter) if raw_max_iter is not None else None
        raw_ttl = schedule.get("tick_ttl_sec")
        tick_ttl_sec = max(0, int(raw_ttl if raw_ttl is not None else getattr(cfg, "default_tick_ttl_sec", 2592000)))

        # Fast controller-side Rule 1 sanity check before acquiring locks / querying agents
        seq_durations = [
            self._build_agent_submit_payload(
                request.id, exp_def, exp_params, idx, 0.0, interval_sec, duration_sec,
                1, execution_mode, allow_interleaving, on_out_of_spec, max_iterations,
            )[1]
            for idx in range(len(agents))
        ]
        max_seq_dur = max(seq_durations, default=0.1)
        if execution_mode == "periodic_burst":
            for aid, sdur in zip(agents, seq_durations):
                if sdur > interval_sec:
                    return await self._fail_request(
                        request,
                        Code.INVALID_ARGUMENT,
                        f"Failed to allocate on {aid}: sequence '{exp_def.name}' duration "
                        f"({sdur:.2f}s) exceeds cadence interval ({interval_sec:.2f}s).",
                        publish=True,
                    )

        lock_cm = (
            self.ctx.get_agent_alloc_locks(agents)
            if hasattr(self.ctx, "get_agent_alloc_locks")
            else nullcontext()
        )
        async with lock_cm:
            base_start_ts = math.ceil((time.time() + max(0.2, grace_sec)) / slot_sec) * slot_sec
            num_slots_query = min(Constants.MAX_TIMESLOTS, max(50, int(math.ceil((interval_sec * 2.0) / slot_sec))))
            scheduler_plugin = getattr(self.ctx, "scheduler", None)
            if scheduler_plugin is not None and hasattr(scheduler_plugin, "get_timeslots"):
                try:
                    bitstrings = await scheduler_plugin.get_timeslots(
                        agents, {"startTime": base_start_ts, "slotSize": slot_sec, "numSlots": num_slots_query}
                    )
                except Exception as exc:
                    return await self._fail_request(
                        request, Code.FAILED, f"Failed to query agent schedules: {exc}", publish=True
                    )
            else:
                bitstrings = {aid: "1" * num_slots_query for aid in agents}

            req_slots = max(1, int(math.ceil(max_seq_dur / slot_sec)))
            t0_ts = base_start_ts + max(0, find_common_slot_offset(agents, bitstrings, req_slots)) * slot_sec

            start_calls = [
                (
                    aid,
                    self._rpc_call_agent(
                        "experiment.submit",
                        aid,
                        self._build_agent_submit_payload(
                            request.id, exp_def, exp_params, idx, t0_ts, interval_sec, duration_sec,
                            1, execution_mode, allow_interleaving, on_out_of_spec, max_iterations,
                        )[0],
                    ),
                )
                for idx, aid in enumerate(agents)
            ]
            resps = await asyncio.gather(*(c for _, c in start_calls), return_exceptions=True)
            started_ok = []
            fail_code, fail_reason = Code.FAILED, None
            for (aid, _), resp in zip(start_calls, resps):
                if isinstance(resp, Exception):
                    fail_reason = f"Agent {aid} experiment.submit failed: {resp}"
                    break
                st = resp.get("status", {})
                if st.get("code") == Code.OK.value:
                    started_ok.append(aid)
                else:
                    try:
                        fail_code = Code(int(st.get("code", Code.FAILED.value)))
                    except ValueError:
                        fail_code = Code.FAILED
                    fail_reason = st.get("reason") or st.get("message") or f"Agent {aid} rejected experiment.submit"
                    break

            if fail_reason is not None:
                if started_ok:
                    await asyncio.gather(
                        *(
                            self._rpc_call_agent("experiment.cancel", a, {"exp_id": request.id}, timeout=5.0)
                            for a in started_ok
                        ),
                        return_exceptions=True,
                    )
                return await self._fail_request(request, fail_code, fail_reason, publish=True)

        exp_gap = (interval_sec - max_seq_dur) if execution_mode == "periodic_burst" else None
        self.reservation_table.acquire(
            request.id, agents, exclusive=not allow_interleaving, owner=request.owner,
            execution_mode=execution_mode, inter_tick_gap_sec=exp_gap,
        )
        request.long_lived_state = {
            "active": True, "exp_name": exp_name, "agents": agents, "path": path_ids,
            "execution_mode": execution_mode, "allow_interleaving": allow_interleaving,
            "on_out_of_spec": on_out_of_spec,
            "pause_extends_duration": bool(schedule.get("pause_extends_duration", True)),
            "yield_nodes_on_pause": bool(schedule.get("yield_nodes_on_pause", False)),
            "duration_sec": duration_sec, "interval_sec": interval_sec,
            "max_iterations": max_iterations, "tick_ttl_sec": tick_ttl_sec,
            "t0_ts": t0_ts, "started_at": time.time(), "expires_at": t0_ts + duration_sec,
            "last_seq": -1, "completed_target_count": 0, "epoch": 1,
            "manual_paused": False, "manual_paused_at": None, "auto_paused": False,
            "pause_reason": None, "total_paused_sec": 0.0, "yielded": False,
            "cancelled": False, "exp_params": exp_params, "schedule": dict(schedule),
        }
        request.result = {"summary": {}, "lifecycle": {}}
        self._sync_lifecycle(request)
        self._translators[request.id] = translator
        self._exp_defs[request.id] = exp_def
        from quantnet_controller.common.request import RequestManager
        RequestManager._shared_active_requests[request.id] = request

        if not healthy and on_out_of_spec == "pause":
            await self._apply_pause(request, manual=False, reason=health_reason, emit_tick=False)
        else:
            request.update_status(Code.RUNNING)
            await self._persist_request(request)
            await self._publish_status_update(request)
        self._launch_expiry_watcher(request)
        return Code.PAUSED if request.long_lived_state["auto_paused"] else Code.RUNNING

    async def _apply_pause(
        self, req, *, manual: bool, yield_nodes: bool = False, reason: Optional[str] = None, emit_tick: bool = False
    ) -> None:
        state = req.long_lived_state
        state["epoch"] = int(state.get("epoch", 1)) + 1
        was_manual = bool(state.get("manual_paused"))
        if manual:
            state["manual_paused"] = True
            if not was_manual or state.get("manual_paused_at") is None:
                state["manual_paused_at"] = time.time()
            state["yielded"] = bool(yield_nodes)
            self.reservation_table.set_yielded(req.id, bool(yield_nodes))
            release_slots = bool(yield_nodes) or bool(state.get("allow_interleaving", False))
        else:
            state["auto_paused"] = True
            release_slots = False
        state["pause_reason"] = reason
        self._pending_ticks.pop(req.id, None)
        self._pending_tick_meta.pop(req.id, None)

        await asyncio.gather(
            *(
                self._rpc_call_agent(
                    "experiment.pause",
                    aid,
                    {"exp_id": req.id, "epoch": state["epoch"], "release_slots": release_slots},
                    timeout=5.0,
                )
                for aid in state.get("agents", [])
            ),
            return_exceptions=True,
        )
        self._sync_lifecycle(req)
        if emit_tick and not was_manual:
            await self._finalize_tick(req, int(state.get("last_seq", -1)) + 1, "PAUSED", {}, pause_reason=reason)
        req.update_status(Code.PAUSED, "Paused by user" if manual else reason)
        await self._persist_request(req, force=True)
        await self._publish_status_update(req)

    async def _apply_resume(self, req, *, manual: bool = False) -> Tuple[Code, Optional[str]]:
        state = req.long_lived_state
        if not state.get("manual_paused") and not state.get("auto_paused"):
            return Code.RUNNING, None
        agents = list(state.get("agents", []))
        if manual and self.reservation_table.has_active_short_on_nodes(agents):
            return Code.RESOURCE_BUSY, "Short interleaved experiment currently executing on yielded node"

        now_ts = time.time()
        if manual:
            paused_at = state.get("manual_paused_at")
            if paused_at is not None:
                delta = max(0.0, now_ts - float(paused_at))
                state["total_paused_sec"] = float(state.get("total_paused_sec", 0.0)) + delta
                if state.get("pause_extends_duration", True):
                    state["expires_at"] = float(state["expires_at"]) + delta
            state["manual_paused"] = False
            state["manual_paused_at"] = None
            state["yielded"] = False
            self.reservation_table.set_yielded(req.id, False)

        healthy, health_reason = await self._check_health(agents, list(state.get("path", [])))
        if not healthy and state.get("on_out_of_spec", "pause") == "pause":
            state["auto_paused"] = True
            state["pause_reason"] = health_reason
            self._sync_lifecycle(req)
            req.update_status(Code.PAUSED, health_reason)
            await self._persist_request(req, force=True)
            await self._publish_status_update(req)
            msg = f"Manual pause cleared; waiting for health recovery: {health_reason}" if manual else health_reason
            return Code.PAUSED, msg

        next_epoch = int(state.get("epoch", 1)) + 1
        interval_sec, t0_ts = float(state["interval_sec"]), float(state["t0_ts"])
        lead_sec = 0.2 if state.get("execution_mode") == "periodic_burst" else 0.05
        k_res = max(int(state.get("last_seq", -1)) + 1, math.ceil((now_ts + lead_sec - t0_ts) / interval_sec))
        resps = await asyncio.gather(
            *(
                self._rpc_call_agent(
                    "experiment.resume",
                    aid,
                    {
                        "exp_id": req.id,
                        "epoch": next_epoch,
                        "resume_t0_ts": t0_ts + k_res * interval_sec,
                        "expires_at_ts": float(state["expires_at"]),
                    },
                    timeout=10.0,
                )
                for aid in agents
            ),
            return_exceptions=True,
        )
        # Re-attach any agent that restarted during pause (returned NOT_FOUND on experiment.resume)
        exp_def = self._exp_defs.get(req.id)
        if exp_def is not None:
            missing_idx = [
                i for i, resp in enumerate(resps)
                if not isinstance(resp, Exception)
                and resp.get("status", {}).get("code") == Code.NOT_FOUND.value
            ]
            if missing_idx:
                full_dur = max(interval_sec, float(state["expires_at"]) - t0_ts)
                restarts = await asyncio.gather(
                    *(
                        self._rpc_call_agent(
                            "experiment.submit",
                            agents[idx],
                            self._build_agent_submit_payload(
                                req.id, exp_def, state.get("exp_params") or {}, idx, t0_ts,
                                interval_sec, full_dur, next_epoch,
                                state.get("execution_mode", "periodic_burst"),
                                bool(state.get("allow_interleaving", False)),
                                state.get("on_out_of_spec", "pause"),
                                state.get("max_iterations"),
                                start_k=k_res,
                                completed_ticks=int(state.get("completed_target_count", 0)),
                            )[0],
                            timeout=10.0,
                        )
                        for idx in missing_idx
                    ),
                    return_exceptions=True,
                )
                resps = list(resps)
                for idx, r_resp in zip(missing_idx, restarts):
                    resps[idx] = r_resp
        state["epoch"] = next_epoch
        for aid, resp in zip(agents, resps):
            if isinstance(resp, Exception) or resp.get("status", {}).get("code") != Code.OK.value:
                msg = str(resp) if isinstance(resp, Exception) else (
                    resp.get("status", {}).get("reason") or f"Agent {aid} rejected resume"
                )
                if manual:
                    state["manual_paused"] = True
                    state["manual_paused_at"] = time.time()
                req.update_status(Code.PAUSED, msg)
                await self._persist_request(req, force=True)
                return Code.RESOURCE_BUSY, msg

        state["auto_paused"] = False
        state["pause_reason"] = None
        self._sync_lifecycle(req)
        req.update_status(Code.RUNNING)
        await self._persist_request(req, force=True)
        await self._publish_status_update(req)
        return Code.RUNNING, None

    def _launch_expiry_watcher(self, request) -> None:
        old = self._expiry_tasks.pop(request.id, None)
        if old is not None and not old.done():
            old.cancel()
        self._expiry_tasks[request.id] = asyncio.create_task(self._expiry_loop(request.id))

    async def _expiry_loop(self, exp_id: str) -> None:
        try:
            while not self._shutting_down:
                req = self._get_active_request(exp_id)
                state = getattr(req, "long_lived_state", None) if req is not None else None
                if not isinstance(state, dict) or not state.get("active") or state.get("cancelled"):
                    return
                if state.get("manual_paused") and state.get("pause_extends_duration", True):
                    await asyncio.sleep(0.25)
                    continue
                remaining = float(state.get("expires_at", 0.0)) - time.time()
                if remaining <= 0:
                    await self._complete_experiment(req, final_code=Code.OK)
                    return
                await asyncio.sleep(min(remaining, 1.0))
        except asyncio.CancelledError:
            return

    async def _complete_experiment(self, request, *, final_code: Code = Code.OK, error: Optional[str] = None) -> None:
        async with self._get_lifecycle_lock(request.id):
            state = request.long_lived_state or {}
            if not state.get("active"):
                return
            state["active"] = False
            self._pending_ticks.pop(request.id, None)
            self._pending_tick_meta.pop(request.id, None)
            self._finalized_ticks.pop(request.id, None)
            await self._flush_tick_buffer()
            await asyncio.gather(
                *(
                    self._rpc_call_agent("experiment.cancel", a, {"exp_id": request.id}, timeout=5.0)
                    for a in state.get("agents", [])
                ),
                return_exceptions=True,
            )
            self.reservation_table.release(request.id)
            request.update_status(final_code, error)
            if isinstance(request.result, dict) and isinstance(request.result.get("lifecycle"), dict):
                request.result["lifecycle"]["paused"] = False
            await self._persist_request(request, force=True)
            await self._publish_status_update(request)
            t = self._expiry_tasks.pop(request.id, None)
            if t is not None and t is not asyncio.current_task() and not t.done():
                t.cancel()

    async def on_agent_tick(self, payload: Dict[str, Any]) -> None:
        exp_id = str(payload.get("exp_id") or "")
        req = self._get_active_request(exp_id) if exp_id else None
        state = getattr(req, "long_lived_state", None) if req is not None else None
        if not isinstance(state, dict) or not state.get("active") or state.get("cancelled"):
            return
        epoch = int(payload.get("epoch", 0))
        if epoch != int(state.get("epoch", 1)):
            return

        seq = int(payload.get("seq", 0))
        fin_set = self._finalized_ticks.setdefault(exp_id, set())
        if (epoch, seq) in fin_set:
            return
        agent_id = str(payload.get("agent_id") or "")
        t_status = str(payload.get("status", "OK")).upper()
        bucket = self._pending_ticks.setdefault(exp_id, {}).setdefault(seq, {})
        meta_bucket = self._pending_tick_meta.setdefault(exp_id, {}).setdefault(seq, {})
        bucket[agent_id] = {
            "agentId": agent_id,
            "status": {"code": Code.OK.value if t_status in ("OK", "DEGRADED") else Code.FAILED.value},
            "result": payload.get("result") if isinstance(payload.get("result"), dict) else {},
        }
        meta_bucket[agent_id] = {
            "status": t_status,
            "error": payload.get("error"),
            "pause_reason": payload.get("pause_reason"),
            "offset_ms": payload.get("slot_offset_ms"),
            "completed": bool(payload.get("completed", False)),
        }
        if len(bucket) < len(state.get("agents", [])) and t_status not in ("PAUSED", "FAILED"):
            return
        agent_results = self._pending_ticks.get(exp_id, {}).pop(seq, bucket)
        metas = list(self._pending_tick_meta.get(exp_id, {}).pop(seq, meta_bucket).values())
        fin_set.add((epoch, seq))
        prio = {"FAILED": 3, "PAUSED": 2, "DEGRADED": 1, "OK": 0}
        agg_status = max((m["status"] for m in metas), key=lambda s: prio.get(s, 0), default=t_status)
        offsets = [float(m["offset_ms"]) for m in metas if m.get("offset_ms") is not None]
        agg_offset = max(offsets) if offsets else None
        agg_err = next((m["error"] for m in metas if m.get("error")), payload.get("error"))
        agg_pause = next((m["pause_reason"] for m in metas if m.get("pause_reason")), payload.get("pause_reason"))
        agg_completed = any(m.get("completed") for m in metas)
        await self._finalize_tick(
            req, seq, agg_status, agent_results,
            error=agg_err, pause_reason=agg_pause,
            offset_ms=agg_offset, completed=agg_completed,
        )

    async def _finalize_tick(
        self, request, seq: int, status_str: str, agent_results: Dict[str, Any], *,
        error: Optional[str] = None, pause_reason: Optional[str] = None,
        offset_ms: Optional[float] = None, completed: bool = False,
    ) -> None:
        state = request.long_lived_state
        exp_def = self._exp_defs.get(request.id)
        now_dt = datetime.now(timezone.utc)
        evaluated = {}
        if exp_def is not None and status_str in ("OK", "DEGRADED") and agent_results:
            ev_fn = getattr(exp_def, "evaluate_tick", None)
            if callable(ev_fn):
                res = ev_fn(seq, agent_results, state.get("exp_params") or {})
                if inspect.isawaitable(res):
                    res = await res
                if isinstance(res, dict):
                    evaluated = res

        tick_doc: Dict[str, Any] = {
            "id": f"{request.id}:{seq}", "exp_id": request.id, "seq": seq, "ts": now_dt.timestamp(),
            "status": status_str, "agents": agent_results, "evaluated": evaluated,
        }
        if offset_ms is not None:
            tick_doc["slot_offset_ms"] = float(offset_ms)
        if error:
            tick_doc["error"] = error
        if pause_reason:
            tick_doc["pause_reason"] = pause_reason
        ttl_sec = int(state.get("tick_ttl_sec", 0) or 0)
        if ttl_sec > 0:
            tick_doc["expires_at"] = now_dt + timedelta(seconds=ttl_sec)

        flush_now = status_str != "OK" or completed
        async with self._buffer_lock:
            self._tick_buffer.append(dict(tick_doc))
            flush_now = flush_now or len(self._tick_buffer) >= self.TICK_BATCH_SIZE
        if flush_now:
            await self._flush_tick_buffer()

        if status_str in ("OK", "DEGRADED"):
            state["completed_target_count"] = int(state.get("completed_target_count", 0)) + 1
        state["last_seq"] = max(int(state.get("last_seq", -1)), int(seq))
        if not isinstance(request.result, dict):
            request.result = {}
        prev_sum = request.result.get("summary") or {}
        if exp_def and hasattr(exp_def, "aggregate_tick"):
            new_sum = exp_def.aggregate_tick(prev_sum, tick_doc)
        else:
            new_sum = prev_sum
        new_sum["total_paused_sec"] = round(float(state.get("total_paused_sec", 0.0)), 3)
        request.result["summary"] = new_sum
        tick_doc["summary"] = new_sum
        await self._publish_tick_event(request.id, tick_doc)

        if status_str == "FAILED" and state.get("on_out_of_spec") == "fail":
            await self._complete_experiment(request, final_code=Code.FAILED, error=error)
            return
        max_iter = state.get("max_iterations")
        if completed or (max_iter is not None and state["completed_target_count"] >= int(max_iter)):
            await self._complete_experiment(request, final_code=Code.OK)
            return
        await self._persist_request(request, force=flush_now)

    async def on_health_event(self, event_type: str, node_id: str, state_val: str, dst_cid: str = None) -> None:
        from quantnet_controller.common.request import RequestManager

        for exp_id, req in list(RequestManager._shared_active_requests.items()):
            state = getattr(req, "long_lived_state", None)
            if not isinstance(state, dict) or not state.get("active") or state.get("manual_paused"):
                continue
            agents = [str(a) for a in state.get("agents", [])]
            path_ids = [str(p) for p in state.get("path", [])]
            on_path = str(node_id) in agents or str(node_id) in path_ids or (dst_cid and str(dst_cid) in path_ids)
            if not on_path:
                continue

            healthy, reason = await self._check_health(agents, path_ids)
            on_oos = state.get("on_out_of_spec", "pause")
            async with self._get_lifecycle_lock(exp_id):
                if not state.get("active") or state.get("manual_paused"):
                    continue
                if not healthy and not state.get("auto_paused"):
                    if on_oos == "fail":
                        asyncio.create_task(self._complete_experiment(req, final_code=Code.FAILED, error=reason))
                    elif on_oos == "pause":
                        await self._apply_pause(req, manual=False, reason=reason, emit_tick=False)
                elif healthy and state.get("auto_paused"):
                    await self._apply_resume(req, manual=False)

    async def pause(self, exp_id: str, yield_nodes: Optional[bool] = None) -> Tuple[Code, Optional[str]]:
        async with self._get_lifecycle_lock(exp_id):
            req = self._get_active_request(exp_id)
            state = getattr(req, "long_lived_state", None) if req is not None else None
            if req is None or not isinstance(state, dict):
                return Code.NOT_FOUND, f"Long-lived experiment {exp_id} not found"
            if not state.get("active"):
                return Code.INVALID_ARGUMENT, f"Experiment {exp_id} is not active"
            eff_yield = bool(state.get("yield_nodes_on_pause", False) if yield_nodes is None else yield_nodes)
            await self._apply_pause(req, manual=True, yield_nodes=eff_yield, reason="manual_pause", emit_tick=True)
            return Code.PAUSED, None

    async def resume(self, exp_id: str) -> Tuple[Code, Optional[str]]:
        async with self._get_lifecycle_lock(exp_id):
            req = self._get_active_request(exp_id)
            state = getattr(req, "long_lived_state", None) if req is not None else None
            if req is None or not isinstance(state, dict):
                return Code.NOT_FOUND, f"Long-lived experiment {exp_id} not found"
            if not state.get("active"):
                return Code.INVALID_ARGUMENT, f"Experiment {exp_id} is not active"
            return await self._apply_resume(req, manual=True)

    async def cancel(self, exp_id: str) -> Tuple[Code, Optional[str]]:
        req = self._get_active_request(exp_id)
        state = getattr(req, "long_lived_state", None) if req is not None else None
        if req is None or not isinstance(state, dict):
            return Code.NOT_FOUND, f"Long-lived experiment {exp_id} not found"
        if not state.get("active"):
            return Code.INVALID_ARGUMENT, f"Experiment {exp_id} is not active"
        state["cancelled"] = True
        await self._complete_experiment(req, final_code=Code.CANCELLED, error="Cancelled by user")
        return Code.CANCELLED, None

    async def get_ticks(
        self, exp_id: str, limit: int = 100, offset: int = 0, since_seq: Optional[int] = None,
    ) -> Tuple[Code, List[Dict[str, Any]], int, Optional[Dict[str, Any]]]:
        self._ensure_setup()
        await self._flush_tick_buffer()
        tick_filter: Dict[str, Any] = {"exp_id": str(exp_id)}
        if since_seq is not None:
            tick_filter["seq"] = {"$gt": int(since_seq)}

        db = self._get_tick_db()
        try:
            docs = await _db_call(
                db.find, filter=tick_filter, sort=[("seq", 1)],
                skip=max(0, int(offset)), limit=max(1, min(1000, int(limit))),
            )
            total = int(await _db_call(db.count, filter=tick_filter))
        except (TypeError, AttributeError):
            all_docs = [d for d in await _db_call(db.find, filter={"exp_id": str(exp_id)})]
            if since_seq is not None:
                all_docs = [d for d in all_docs if int(d.get("seq", -1)) > int(since_seq)]
            all_docs.sort(key=lambda d: int(d.get("seq", 0)))
            total = len(all_docs)
            docs = all_docs[max(0, int(offset)): max(0, int(offset)) + max(1, int(limit))]

        req = self._get_active_request(exp_id)
        if req is None:
            rec = await _db_call(self._get_req_db().get, {"id": str(exp_id)})
            res_dict = rec.get("result") if isinstance(rec, dict) else None
            summary = res_dict.get("summary") if isinstance(res_dict, dict) else None
        else:
            summary = req.result.get("summary") if isinstance(req.result, dict) else None
        return Code.OK, [sanitize_tick_doc(d) for d in (docs or [])], total, summary

    def _find_translator_and_exp_def(self, exp_name: str):
        from quantnet_controller.common.request import RequestManager
        for rm in RequestManager._instances.values():
            tr = getattr(rm, "translator", None)
            if tr is not None and (exp_def := tr.get_experiment_class(exp_name)) is not None:
                return tr, exp_def
        return None, None

    async def _reattach_or_restart_agent(self, req, exp_def, aid: str) -> None:
        state = req.long_lived_state
        try:
            st = await self._rpc_call_agent("experiment.getState", aid, {"exp_id": req.id}, timeout=5.0)
            if st.get("status", {}).get("code") == Code.OK.value:
                return
        except Exception:
            pass
        interval_sec, t0_ts = float(state["interval_sec"]), float(state["t0_ts"])
        k_next = max(int(state.get("last_seq", -1)) + 1, math.ceil((time.time() + 0.5 - t0_ts) / interval_sec))
        full_dur = max(interval_sec, float(state["expires_at"]) - t0_ts)
        agents = [str(a) for a in state.get("agents", [])]
        payload, _ = self._build_agent_submit_payload(
            req.id, exp_def, state.get("exp_params") or {}, agents.index(aid) if aid in agents else 0,
            t0_ts, interval_sec, full_dur, int(state.get("epoch", 1)),
            state.get("execution_mode", "periodic_burst"), bool(state.get("allow_interleaving", False)),
            state.get("on_out_of_spec", "pause"), state.get("max_iterations"),
            start_k=k_next, completed_ticks=int(state.get("completed_target_count", 0)),
        )
        try:
            await self._rpc_call_agent("experiment.submit", aid, payload, timeout=10.0)
        except Exception as exc:
            logger.warning(f"Failed to re-attach {aid} for {req.id}: {exc}")

    async def recover_on_startup(self) -> int:
        self._ensure_setup()
        from quantnet_controller.common.request import RequestManager
        recovered, now_ts = 0, time.time()
        try:
            records = await _db_call(self._get_req_db().find)
        except Exception as exc:
            logger.warning(f"Failed to scan Request DB during startup recovery: {exc}")
            return 0
        rm_any = next(iter(RequestManager._instances.values()), None)
        for rec in records or []:
            state = rec.get("long_lived_state") if isinstance(rec, dict) else None
            exp_id = rec.get("id") if isinstance(rec, dict) else None
            if not isinstance(state, dict) or not state.get("active") or not exp_id or exp_id in self._expiry_tasks:
                continue
            req = await rm_any.get_request(exp_id, include_result=True) if rm_any is not None else None
            if req is None:
                continue
            tr, exp_def = self._find_translator_and_exp_def(state.get("exp_name") or req.parameters.get("exp_name"))
            if tr is None or exp_def is None:
                continue
            if not state.get("manual_paused") and now_ts >= float(state.get("expires_at", 0)):
                state["active"] = False
                req.update_status(Code.OK)
                await self._persist_request(req, force=True)
                continue
            agents = [str(a) for a in state.get("agents", [])]
            exec_mode = state.get("execution_mode", "periodic_burst")
            exp_params = state.get("exp_params") or {}
            interval_sec = float(state.get("interval_sec", 1.0))
            duration_sec = float(state.get("duration_sec", interval_sec))
            seq_durations = [
                self._build_agent_submit_payload(
                    req.id, exp_def, exp_params, idx, float(state.get("t0_ts", 0.0)), interval_sec, duration_sec,
                    int(state.get("epoch", 1)), exec_mode, bool(state.get("allow_interleaving", False)),
                    state.get("on_out_of_spec", "pause"), state.get("max_iterations"),
                )[1]
                for idx in range(len(agents))
            ]
            exp_gap = (interval_sec - max(seq_durations, default=0.1)) if exec_mode == "periodic_burst" else None
            self.reservation_table.acquire(
                req.id, agents, exclusive=not bool(state.get("allow_interleaving", False)),
                owner=req.owner, execution_mode=exec_mode, inter_tick_gap_sec=exp_gap,
            )
            if state.get("yielded"):
                self.reservation_table.set_yielded(req.id, True)
            self._translators[req.id], self._exp_defs[req.id] = tr, exp_def
            RequestManager._shared_active_requests[req.id] = req
            if not state.get("manual_paused") and not state.get("auto_paused"):
                await asyncio.gather(
                    *(self._reattach_or_restart_agent(req, exp_def, a) for a in agents),
                    return_exceptions=True,
                )
            self._launch_expiry_watcher(req)
            recovered += 1
        return recovered

    async def on_agent_registered(self, agent_id: str) -> None:
        from quantnet_controller.common.request import RequestManager
        aid = str(agent_id)
        for exp_id, req in list(RequestManager._shared_active_requests.items()):
            state = getattr(req, "long_lived_state", None)
            if not isinstance(state, dict) or not state.get("active") or aid not in state.get("agents", []):
                continue
            exp_def = self._exp_defs.get(exp_id)
            if state.get("auto_paused"):
                await self.on_health_event("agentState", aid, "IN_SPEC")
            elif exp_def is not None and not state.get("manual_paused"):
                await self._reattach_or_restart_agent(req, exp_def, aid)

    async def shutdown(self) -> None:
        self._shutting_down = True
        await self._flush_tick_buffer()
        from quantnet_controller.common.request import RequestManager
        for req in list(RequestManager._shared_active_requests.values()):
            if isinstance(getattr(req, "long_lived_state", None), dict) and req.long_lived_state.get("active"):
                await self._persist_request(req, force=True)
        tasks = [t for t in self._expiry_tasks.values() if not t.done()]
        if self._flush_task is not None and not self._flush_task.done():
            tasks.append(self._flush_task)
        for t in tasks:
            t.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self._expiry_tasks.clear()
