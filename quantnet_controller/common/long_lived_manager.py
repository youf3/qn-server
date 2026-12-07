"""Supervisor, node reservation table, and crash recovery for long-lived experiments."""

import asyncio
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
import json
import logging
import os
import time
from typing import Any, Dict, List, Optional, Tuple

from quantnet_mq import Code, EventType
from quantnet_mq.schema.models import Parameter, monitor

from quantnet_controller.common.plugin import Path
from quantnet_controller.common.request_translator import match_agent_to_exp
from quantnet_controller.core import AbstractDatabase as DB, DBmodel
from quantnet_controller.db.nosql.collection.experiment_tick import ExperimentTick, sanitize_tick_doc

logger = logging.getLogger(__name__)


@dataclass
class NodeReservation:
    """Represents node-level reservation held by a long-lived experiment."""

    exp_id: str
    nodes: List[str] = field(default_factory=list)
    exclusive: bool = True
    owner: Optional[str] = None
    execution_mode: str = "periodic_burst"


class NodeReservationTable:
    """Tracks node locks for active long-lived experiments and interleaving policy."""

    def __init__(self):
        self._by_node: Dict[str, List[NodeReservation]] = {}
        self._by_exp: Dict[str, NodeReservation] = {}

    def can_admit(
        self,
        nodes: List[str],
        *,
        is_long_lived: bool = False,
        allow_interleaving: bool = False,
        execution_mode: str = "periodic_burst",
        requester_exp_id: Optional[str] = None,
    ) -> Tuple[bool, Optional[str]]:
        """Check whether an experiment requiring *nodes* can be admitted."""
        for node in nodes or []:
            node_id = str(node)
            for res in self._by_node.get(node_id, []):
                if requester_exp_id and res.exp_id == requester_exp_id:
                    continue
                if res.exclusive:
                    return (
                        False,
                        f"Node {node_id} is exclusively reserved by long-lived experiment {res.exp_id}",
                    )
                if is_long_lived:
                    if not allow_interleaving:
                        return (
                            False,
                            f"Exclusive long-lived experiment cannot share node {node_id} with {res.exp_id}",
                        )
                    if execution_mode == "continuous_resident" and res.execution_mode == "continuous_resident":
                        return (
                            False,
                            f"Multiple continuous_resident experiments cannot share node {node_id} "
                            f"(active: {res.exp_id})",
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
    ) -> NodeReservation:
        """Acquire or refresh node reservations for *exp_id*."""
        self.release(exp_id)
        node_ids = [str(n) for n in (nodes or [])]
        res = NodeReservation(
            exp_id=str(exp_id),
            nodes=node_ids,
            exclusive=exclusive,
            owner=owner,
            execution_mode=execution_mode,
        )
        self._by_exp[res.exp_id] = res
        for node_id in node_ids:
            self._by_node.setdefault(node_id, []).append(res)
        return res

    def release(self, exp_id: str) -> None:
        """Release all node reservations held by *exp_id*."""
        res = self._by_exp.pop(str(exp_id), None)
        if res is None:
            return
        for node_id in res.nodes:
            entries = self._by_node.get(node_id)
            if not entries:
                continue
            entries = [e for e in entries if e.exp_id != res.exp_id]
            if entries:
                self._by_node[node_id] = entries
            else:
                self._by_node.pop(node_id, None)

    def get_reservations(self) -> Dict[str, NodeReservation]:
        return dict(self._by_exp)


def _extract_exp_params(request, exp_def) -> Dict[str, Any]:
    """Merge RequestParameter.exp_params and primitive payload fields for agent RPCs."""
    exp_params = dict(request.parameters.get("exp_params") or {})
    payload_data = request.payload
    if payload_data is None:
        payload_data = request.parameters.get("payload_data")
    if payload_data is not None:
        raw_payload = getattr(payload_data, "payload", payload_data)
        if hasattr(raw_payload, "serialize"):
            try:
                raw_payload = json.loads(raw_payload.serialize())
            except Exception:
                raw_payload = {}
        elif hasattr(raw_payload, "as_dict"):
            try:
                raw_payload = raw_payload.as_dict()
            except Exception:
                raw_payload = {}
        if isinstance(raw_payload, dict):
            for k, v in raw_payload.items():
                if k in ("schedule", "id", "cmd"):
                    continue
                if isinstance(v, (str, int, float)) and not isinstance(v, bool):
                    exp_params.setdefault(k, v)
    exp_type = getattr(exp_def, "exp_type", None)
    if exp_type and "exp_type" not in exp_params:
        exp_params["exp_type"] = exp_type
    return exp_params


def _to_rpc_params(exp_params: Dict[str, Any]) -> List[Parameter]:
    rpc_params = []
    for k, v in exp_params.items():
        if isinstance(v, (str, int, float)) and not isinstance(v, bool):
            rpc_params.append(Parameter(name=str(k), value=v))
    return rpc_params


class LongLivedExperimentManager:
    """Supervises periodic_burst and continuous_resident long-lived experiments."""

    def __init__(self, ctx, reservation_table: Optional[NodeReservationTable] = None):
        self.ctx = ctx
        self.reservation_table = reservation_table or NodeReservationTable()
        self._tasks: Dict[str, asyncio.Task] = {}
        self._wake_events: Dict[str, asyncio.Event] = {}
        self._translators: Dict[str, Any] = {}
        self._shutting_down = False
        self._rpc_registered = False
        self._indexes_ensured = False

    def _ensure_setup(self) -> None:
        """Ensure RPC client handlers and ExperimentTick Mongo indexes exist."""
        rpcclient = getattr(self.ctx, "rpcclient", None)
        if rpcclient is not None and not self._rpc_registered:
            handlers = getattr(rpcclient, "_rpc_handlers", {})
            needed = [
                ("experiment.startResident", "quantnet_mq.schema.models.experiment.startResident"),
                ("experiment.checkResident", "quantnet_mq.schema.models.experiment.checkResident"),
                ("experiment.stopResident", "quantnet_mq.schema.models.experiment.stopResident"),
                ("experiment.cleanUp", "quantnet_mq.schema.models.experiment.cleanUp"),
            ]
            for cmd, classpath in needed:
                if cmd not in handlers:
                    rpcclient.set_handler(cmd, None, classpath)
            self._rpc_registered = True

        if not self._indexes_ensured:
            try:
                ExperimentTick().ensure_indexes()
                self._indexes_ensured = True
            except Exception as exc:
                logger.debug(f"Could not ensure ExperimentTick indexes: {exc}")

    def _get_req_db(self):
        return DB().handler(DBmodel.Request)

    def _get_tick_db(self):
        return DB().handler(DBmodel.ExperimentTick)

    def _persist_request(self, request) -> None:
        try:
            self._get_req_db().upsert({"id": request.id}, request.to_dict())
        except Exception as exc:
            logger.warning(f"Failed to persist request {request.id}: {exc}")

    async def _publish_tick_event(self, exp_id: str, tick_doc: Dict[str, Any]) -> None:
        msgclient = getattr(self.ctx, "msgclient", None)
        if not msgclient:
            return
        try:
            evt = monitor.MonitorEvent(
                rid=str(exp_id),
                ts=float(tick_doc.get("ts", time.time())),
                eventType=EventType.EXPERIMENT_TICK.value,
                value=sanitize_tick_doc(tick_doc),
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
                {
                    "rtype": "agentExperiment",
                    "rid": request.id,
                    "status": json.loads(request.status.serialize()),
                },
            )
        except Exception as exc:
            logger.warning(f"Failed to publish status update for {request.id}: {exc}")

    def _resolve_tick_ttl_sec(self, schedule: Dict[str, Any]) -> int:
        if schedule.get("tick_ttl_sec") is not None:
            return max(0, int(schedule["tick_ttl_sec"]))
        cfg = getattr(self.ctx, "config", None)
        return max(0, int(getattr(cfg, "default_tick_ttl_sec", 2592000)))

    def _check_health(self, agents: List[str], path_ids: List[str]) -> Tuple[bool, Optional[str]]:
        """Check that all participating nodes are IN_SPEC and path links are not DOWN."""
        rm = getattr(self.ctx, "rm", None)
        if rm is None:
            return True, None

        for agent_id in agents:
            state = rm.get_node_state(agent_id)
            val = state.get("value") if isinstance(state, dict) else None
            if val != "IN_SPEC":
                return False, f"Agent {agent_id} state is {val or 'UNKNOWN'}"

        link_adj_enabled = os.environ.get("QUANTNET_LINK_ADJACENCY", "false").lower() == "true"
        if link_adj_enabled and len(path_ids) > 1:
            try:
                link_db = DB().handler(DBmodel.LinkState)
            except Exception:
                link_db = None

            for idx in range(len(path_ids) - 1):
                src = str(path_ids[idx])
                dst = str(path_ids[idx + 1])
                up = False
                if link_db is not None:
                    try:
                        docs = link_db.find(filter={"src_cid": src, "dst_cid": dst}) or []
                        up = any(
                            isinstance(d, dict) and d.get("state") in ("CONTROL_UP", "QUANTUM_UP")
                            for d in docs
                        )
                    except Exception:
                        up = False
                if not up and rm._link_is_up(src, dst, is_quantum=False):
                    up = True
                if not up:
                    return False, f"Link {src} -> {dst} is DOWN"
        return True, None

    async def start_experiment(self, request, translator, schedule: Dict[str, Any]) -> Code:
        """Validate, reserve nodes, persist state, and start background supervisor loop."""
        self._ensure_setup()
        exp_name = request.parameters.get("exp_name")
        exp_def = translator.get_experiment_class(exp_name)
        if exp_def is None:
            request.update_status(Code.INVALID_ARGUMENT, f"Unknown experiment definition: {exp_name}")
            self._persist_request(request)
            return Code.INVALID_ARGUMENT

        if not getattr(exp_def, "supports_long_lived", False):
            msg = f"Experiment '{exp_name}' does not support long-lived scheduled execution"
            request.update_status(Code.INVALID_ARGUMENT, msg)
            self._persist_request(request)
            return Code.INVALID_ARGUMENT

        try:
            duration_sec = float(schedule["duration_sec"])
            interval_sec = float(schedule["interval_sec"])
        except (KeyError, TypeError, ValueError) as exc:
            request.update_status(Code.INVALID_ARGUMENT, f"Invalid long-lived schedule: {exc}")
            self._persist_request(request)
            return Code.INVALID_ARGUMENT

        if duration_sec <= 0 or interval_sec <= 0:
            request.update_status(Code.INVALID_ARGUMENT, "duration_sec and interval_sec must be > 0")
            self._persist_request(request)
            return Code.INVALID_ARGUMENT

        execution_mode = str(
            schedule.get("execution_mode") or getattr(exp_def, "execution_mode", "periodic_burst")
        )
        if execution_mode not in ("periodic_burst", "continuous_resident"):
            request.update_status(Code.INVALID_ARGUMENT, f"Unsupported execution_mode: {execution_mode}")
            self._persist_request(request)
            return Code.INVALID_ARGUMENT

        on_out_of_spec = str(
            schedule.get("on_out_of_spec") or getattr(exp_def, "default_on_out_of_spec", "pause")
        )
        if on_out_of_spec not in ("pause", "continue", "fail"):
            request.update_status(Code.INVALID_ARGUMENT, f"Invalid on_out_of_spec: {on_out_of_spec}")
            self._persist_request(request)
            return Code.INVALID_ARGUMENT

        max_iterations = schedule.get("max_iterations")
        if max_iterations is not None:
            max_iterations = int(max_iterations)

        tick_ttl_sec = self._resolve_tick_ttl_sec(schedule)

        path_data = request.parameters.get("path")
        if isinstance(path_data, list):
            path = Path.from_node_ids(path_data, resource_manager=self.ctx.rm)
            path_ids = [str(x) for x in path_data]
        elif type(path_data) is Path:
            path = path_data
            path_ids = [str(x) for x in path.to_node_ids()]
        else:
            path = Path.from_node_ids(None)
            path_ids = []

        try:
            agents = [str(a) for a in match_agent_to_exp(exp_def, path, validate=True)]
        except ValueError as exc:
            request.update_status(Code.INVALID_ARGUMENT, f"Invalid path for experiment: {exc}")
            self._persist_request(request)
            return Code.INVALID_ARGUMENT

        allow_interleaving = bool(getattr(exp_def, "allow_interleaving", False))
        ok, reason = self.reservation_table.can_admit(
            agents,
            is_long_lived=True,
            allow_interleaving=allow_interleaving,
            execution_mode=execution_mode,
            requester_exp_id=request.id,
        )
        if not ok:
            request.update_status(Code.RESOURCE_BUSY, reason)
            self._persist_request(request)
            await self._publish_status_update(request)
            return Code.RESOURCE_BUSY

        now_ts = time.time()
        self.reservation_table.acquire(
            request.id,
            agents,
            exclusive=not allow_interleaving,
            owner=request.owner,
            execution_mode=execution_mode,
        )

        request.long_lived_state = {
            "active": True,
            "exp_name": exp_name,
            "agents": agents,
            "path": path_ids,
            "execution_mode": execution_mode,
            "allow_interleaving": allow_interleaving,
            "on_out_of_spec": on_out_of_spec,
            "duration_sec": duration_sec,
            "interval_sec": interval_sec,
            "max_iterations": max_iterations,
            "tick_ttl_sec": tick_ttl_sec,
            "started_at": now_ts,
            "expires_at": now_ts + duration_sec,
            "last_seq": -1,
            "manual_paused": False,
            "auto_paused": False,
            "pause_reason": None,
            "cancelled": False,
            "resident_active_agents": [],
            "schedule": dict(schedule),
        }
        request.update_status(Code.RUNNING)
        self._persist_request(request)
        await self._publish_status_update(request)

        self._launch_supervisor(request, exp_def, translator)
        return Code.RUNNING

    def _launch_supervisor(self, request, exp_def, translator) -> None:
        from quantnet_controller.common.request import RequestManager

        # Ensure request is tracked in shared active requests
        RequestManager._shared_active_requests[request.id] = request
        self._translators[request.id] = translator
        self._wake_events[request.id] = asyncio.Event()
        task = asyncio.create_task(self._supervisor_loop(request, exp_def, translator))
        self._tasks[request.id] = task

    async def _rpc_call_agent(self, cmd: str, agent_id: str, payload: Dict[str, Any], timeout: float = 15.0) -> dict:
        resp_raw = await self.ctx.rpcclient.call(cmd, payload, topic=f"rpc/{agent_id}", timeout=timeout)
        if isinstance(resp_raw, dict):
            return resp_raw
        return json.loads(resp_raw)

    async def _start_residents(
        self, request, exp_def, agents: List[str], exp_params: Dict[str, Any]
    ) -> Tuple[bool, dict, Optional[str]]:
        state = request.long_lived_state
        active = set(state.get("resident_active_agents", []))
        rpc_params = _to_rpc_params(exp_params)
        missing = [aid for aid in agents if aid not in active]
        if not missing:
            return True, {}, None

        tasks = []
        for idx, aid in enumerate(agents):
            if aid not in missing:
                continue
            seq_grp = exp_def.agent_sequences[idx]
            seq = seq_grp.sequences[0]
            payload = {
                "exp_id": request.id,
                "expName": str(seq.name),
                "className": str(getattr(seq, "class_name", "") or ""),
                "parameters": rpc_params,
            }
            tasks.append((aid, self._rpc_call_agent("experiment.startResident", aid, payload)))

        results = await asyncio.gather(*(t for _, t in tasks), return_exceptions=True)
        for (aid, _), res in zip(tasks, results):
            if isinstance(res, Exception) or res.get("status", {}).get("code") != Code.OK.value:
                err = (
                    str(res)
                    if isinstance(res, Exception)
                    else res.get("status", {}).get("reason", "startResident failed")
                )
                return False, {}, f"Agent {aid} startResident failed: {err}"
            active.add(aid)
        state["resident_active_agents"] = [a for a in agents if a in active]
        return True, {}, None

    async def _check_residents(
        self, request, exp_def, agents: List[str], exp_params: Dict[str, Any]
    ) -> Tuple[bool, dict, Optional[str]]:
        tasks = [
            (aid, self._rpc_call_agent("experiment.checkResident", aid, {"exp_id": request.id}))
            for aid in agents
        ]
        results = await asyncio.gather(*(t for _, t in tasks), return_exceptions=True)
        agent_results = {}
        for (aid, _), res in zip(tasks, results):
            if isinstance(res, Exception) or res.get("status", {}).get("code") != Code.OK.value:
                err = (
                    str(res)
                    if isinstance(res, Exception)
                    else res.get("status", {}).get("reason", "checkResident failed")
                )
                # Force re-start if resident session vanished on agent restart
                not_found = (
                    not isinstance(res, Exception)
                    and res.get("status", {}).get("code") == Code.NOT_FOUND.value
                )
                if "Unknown resident" in err or not_found:
                    active = [a for a in request.long_lived_state.get("resident_active_agents", []) if a != aid]
                    request.long_lived_state["resident_active_agents"] = active
                return False, agent_results, f"Agent {aid} checkResident failed: {err}"
            res_copy = dict(res)
            res_copy["agentId"] = str(aid)
            agent_results[str(aid)] = res_copy
        return True, agent_results, None

    async def _stop_residents(self, request, agents: List[str]) -> Dict[str, Any]:
        state = request.long_lived_state or {}
        active = list(state.get("resident_active_agents") or [])
        if not active:
            return {}
        tasks = [
            (aid, self._rpc_call_agent("experiment.stopResident", aid, {"exp_id": request.id}))
            for aid in active
        ]
        results = await asyncio.gather(*(t for _, t in tasks), return_exceptions=True)
        final = {}
        for (aid, _), res in zip(tasks, results):
            if not isinstance(res, Exception):
                final[str(aid)] = res
        state["resident_active_agents"] = []
        return final

    async def _clean_up_burst_tick(self, tick_exp_id: str, agents: List[str]) -> None:
        """Best-effort cleanup of per-tick agent state so agent RAM stays O(1)."""
        tasks = [
            self._rpc_call_agent("experiment.cleanUp", aid, {"expid": tick_exp_id}, timeout=5.0)
            for aid in agents
        ]
        await asyncio.gather(*tasks, return_exceptions=True)

    async def _record_tick(
        self,
        request,
        exp_def,
        seq: int,
        status_str: str,
        agent_results: Dict[str, Any],
        exp_params: Dict[str, Any],
        *,
        error: Optional[str] = None,
        pause_reason: Optional[str] = None,
    ) -> Dict[str, Any]:
        state = request.long_lived_state
        now_dt = datetime.now(timezone.utc)
        ts = now_dt.timestamp()

        evaluated = {}
        if status_str in ("OK", "DEGRADED") and agent_results:
            ev_fn = getattr(exp_def, "evaluate_tick", None)
            if callable(ev_fn):
                res = ev_fn(seq, agent_results, exp_params)
                if asyncio.iscoroutine(res):
                    res = await res
                if isinstance(res, dict):
                    evaluated = res
            check_fn = getattr(exp_def, "resident_check_fn", None)
            if callable(check_fn):
                res = check_fn(seq, agent_results, exp_params)
                if asyncio.iscoroutine(res):
                    res = await res
                if isinstance(res, dict):
                    evaluated.update(res)

        tick_doc: Dict[str, Any] = {
            "id": f"{request.id}:{seq}",
            "exp_id": request.id,
            "seq": seq,
            "ts": ts,
            "status": status_str,
            "agents": agent_results,
            "evaluated": evaluated,
        }
        if error:
            tick_doc["error"] = error
        if pause_reason:
            tick_doc["pause_reason"] = pause_reason

        ttl_sec = int(state.get("tick_ttl_sec", 0) or 0)
        if ttl_sec > 0:
            tick_doc["expires_at"] = now_dt + timedelta(seconds=ttl_sec)

        try:
            self._get_tick_db().add(dict(tick_doc))
        except Exception as exc:
            logger.warning(f"Failed to persist ExperimentTick {request.id}:{seq}: {exc}")

        if agent_results:
            for aid, ares in agent_results.items():
                request.add_result(aid, ares)

        prev_summary = request.result.get("summary") if isinstance(request.result, dict) else {}
        summary = exp_def.aggregate_tick(prev_summary or {}, tick_doc)
        request.add_result("summary", summary)
        state["last_seq"] = seq
        self._persist_request(request)
        await self._publish_tick_event(request.id, tick_doc)
        return tick_doc

    async def _sleep_until(self, event: asyncio.Event, delay: float) -> None:
        if delay <= 0:
            return
        try:
            await asyncio.wait_for(event.wait(), timeout=delay)
        except asyncio.TimeoutError:
            pass
        finally:
            event.clear()

    async def _supervisor_loop(self, request, exp_def, translator) -> None:
        state = request.long_lived_state
        agents = list(state.get("agents", []))
        path_ids = list(state.get("path", []))
        exp_params = _extract_exp_params(request, exp_def)
        wake_evt = self._wake_events[request.id]
        mode = state["execution_mode"]
        interval_sec = float(state["interval_sec"])
        on_oos = state["on_out_of_spec"]
        expires_at = float(state["expires_at"])
        max_iter = state.get("max_iterations")
        completed_target_count = 0
        prev_summary = request.result.get("summary") if isinstance(request.result, dict) else {}
        if isinstance(prev_summary, dict):
            completed_target_count = int(prev_summary.get("ticks_completed", 0) or 0)

        pause_tick_logged = bool(state.get("auto_paused") or state.get("manual_paused"))

        try:
            while not self._shutting_down:
                if state.get("cancelled"):
                    await self._stop_residents(request, agents)
                    break

                now_ts = time.time()
                if now_ts >= expires_at or (max_iter is not None and completed_target_count >= max_iter):
                    await self._stop_residents(request, agents)
                    state["active"] = False
                    state["resident_active_agents"] = []
                    request.update_status(Code.OK)
                    self._persist_request(request)
                    await self._publish_status_update(request)
                    break

                if state.get("manual_paused"):
                    if state.get("resident_active_agents"):
                        await self._stop_residents(request, agents)
                    if not pause_tick_logged:
                        seq = int(state.get("last_seq", -1)) + 1
                        await self._record_tick(
                            request, exp_def, seq, "PAUSED", {}, exp_params,
                            pause_reason=state.get("pause_reason") or "manual_pause",
                        )
                        pause_tick_logged = True
                    wait_sec = min(interval_sec, max(0.2, expires_at - time.time()))
                    await self._sleep_until(wake_evt, wait_sec)
                    continue

                healthy, health_reason = self._check_health(agents, path_ids)
                if not healthy:
                    if on_oos == "fail":
                        await self._stop_residents(request, agents)
                        seq = int(state.get("last_seq", -1)) + 1
                        await self._record_tick(
                            request, exp_def, seq, "FAILED", {}, exp_params, error=health_reason
                        )
                        state["active"] = False
                        request.update_status(Code.FAILED, health_reason)
                        self._persist_request(request)
                        await self._publish_status_update(request)
                        break
                    elif on_oos == "pause":
                        state["auto_paused"] = True
                        state["pause_reason"] = health_reason
                        if request.status.code != Code.PAUSED.value:
                            request.update_status(Code.PAUSED, health_reason)
                            self._persist_request(request)
                            await self._publish_status_update(request)
                        if state.get("resident_active_agents"):
                            await self._stop_residents(request, agents)
                        if not pause_tick_logged:
                            seq = int(state.get("last_seq", -1)) + 1
                            await self._record_tick(
                                request, exp_def, seq, "PAUSED", {}, exp_params,
                                pause_reason=health_reason,
                            )
                            pause_tick_logged = True
                        poll_sec = min(interval_sec, 1.0, max(0.2, expires_at - time.time()))
                        await self._sleep_until(wake_evt, poll_sec)
                        continue
                else:
                    if state.get("auto_paused"):
                        state["auto_paused"] = False
                        state["pause_reason"] = None
                        pause_tick_logged = False
                        request.update_status(Code.RUNNING)
                        self._persist_request(request)
                        await self._publish_status_update(request)

                pause_tick_logged = False
                tick_start = time.time()
                seq = int(state.get("last_seq", -1)) + 1
                tick_status = "OK" if healthy else "DEGRADED"
                tick_err = health_reason if not healthy else None

                if mode == "periodic_burst":
                    tick_exp_id = f"{request.id}:{seq}"
                    rc, agent_results, err = await translator.execute_single_burst(
                        tick_exp_id, exp_def, exp_params, agents
                    )
                    await self._clean_up_burst_tick(tick_exp_id, agents)
                    if rc != Code.OK:
                        tick_status = "FAILED"
                        tick_err = err or f"Burst returned {rc.name}"
                    else:
                        completed_target_count += 1
                    await self._record_tick(
                        request, exp_def, seq, tick_status, agent_results, exp_params, error=tick_err
                    )
                else:
                    started_ok, _, start_err = await self._start_residents(request, exp_def, agents, exp_params)
                    if not started_ok:
                        await self._record_tick(
                            request, exp_def, seq, "FAILED", {}, exp_params, error=start_err
                        )
                    else:
                        chk_ok, agent_results, chk_err = await self._check_residents(
                            request, exp_def, agents, exp_params
                        )
                        if not chk_ok:
                            await self._record_tick(
                                request, exp_def, seq, "FAILED", agent_results, exp_params, error=chk_err
                            )
                        else:
                            completed_target_count += 1
                            await self._record_tick(
                                request, exp_def, seq, tick_status, agent_results, exp_params, error=tick_err
                            )

                elapsed = time.time() - tick_start
                sleep_for = min(max(0.05, interval_sec - elapsed), max(0.0, expires_at - time.time()))
                if max_iter is not None and completed_target_count >= max_iter:
                    continue
                if sleep_for > 0:
                    await self._sleep_until(wake_evt, sleep_for)

        except asyncio.CancelledError:
            if not self._shutting_down:
                await self._stop_residents(request, agents)
                state["active"] = False
                self._persist_request(request)
                raise
            # Graceful controller shutdown: leave active=True in DB for recover_on_startup()
            logger.info(f"Paused supervisor task for {request.id} on shutdown recovery checkpoint")
        finally:
            if not self._shutting_down:
                self.reservation_table.release(request.id)
                self._tasks.pop(request.id, None)
                self._wake_events.pop(request.id, None)
                self._translators.pop(request.id, None)

    def _get_active_request(self, exp_id: str):
        from quantnet_controller.common.request import RequestManager

        req = RequestManager._shared_active_requests.get(str(exp_id))
        if req is not None:
            return req
        return None

    async def pause(self, exp_id: str) -> Tuple[Code, Optional[str]]:
        req = self._get_active_request(exp_id)
        if req is None or not isinstance(getattr(req, "long_lived_state", None), dict):
            return Code.NOT_FOUND, f"Long-lived experiment {exp_id} not found"
        if not req.long_lived_state.get("active"):
            return Code.INVALID_ARGUMENT, f"Experiment {exp_id} is not active"
        req.long_lived_state["manual_paused"] = True
        req.long_lived_state["pause_reason"] = "manual_pause"
        req.update_status(Code.PAUSED, "Paused by user")
        self._persist_request(req)
        await self._publish_status_update(req)
        evt = self._wake_events.get(exp_id)
        if evt is not None:
            evt.set()
        return Code.PAUSED, None

    async def resume(self, exp_id: str) -> Tuple[Code, Optional[str]]:
        req = self._get_active_request(exp_id)
        if req is None or not isinstance(getattr(req, "long_lived_state", None), dict):
            return Code.NOT_FOUND, f"Long-lived experiment {exp_id} not found"
        if not req.long_lived_state.get("active"):
            return Code.INVALID_ARGUMENT, f"Experiment {exp_id} is not active"
        req.long_lived_state["manual_paused"] = False
        req.long_lived_state["auto_paused"] = False
        req.long_lived_state["pause_reason"] = None
        req.update_status(Code.RUNNING)
        self._persist_request(req)
        await self._publish_status_update(req)
        evt = self._wake_events.get(exp_id)
        if evt is not None:
            evt.set()
        return Code.RUNNING, None

    async def cancel(self, exp_id: str) -> Tuple[Code, Optional[str]]:
        req = self._get_active_request(exp_id)
        if req is None or not isinstance(getattr(req, "long_lived_state", None), dict):
            return Code.NOT_FOUND, f"Long-lived experiment {exp_id} not found"
        state = req.long_lived_state
        state["cancelled"] = True
        state["active"] = False
        req.update_status(Code.CANCELLED, "Cancelled by user")
        self._persist_request(req)
        await self._publish_status_update(req)
        await self._stop_residents(req, list(state.get("agents", [])))
        self.reservation_table.release(exp_id)
        evt = self._wake_events.get(exp_id)
        if evt is not None:
            evt.set()
        task = self._tasks.get(exp_id)
        if task is not None and not task.done():
            try:
                await asyncio.wait_for(task, timeout=3.0)
            except (asyncio.TimeoutError, asyncio.CancelledError):
                task.cancel()
        return Code.CANCELLED, None

    async def get_ticks(
        self,
        exp_id: str,
        limit: int = 100,
        offset: int = 0,
        since_seq: Optional[int] = None,
    ) -> Tuple[Code, List[Dict[str, Any]], int, Optional[Dict[str, Any]]]:
        """Query ExperimentTick history with pagination and parent rolling summary."""
        self._ensure_setup()
        tick_filter: Dict[str, Any] = {"exp_id": str(exp_id)}
        if since_seq is not None:
            tick_filter["seq"] = {"$gt": int(since_seq)}

        db = self._get_tick_db()
        try:
            docs = db.find(
                filter=tick_filter,
                sort=[("seq", 1)],
                skip=max(0, int(offset)),
                limit=max(1, min(1000, int(limit))),
            )
            total = len(db.find(filter=tick_filter)) if since_seq is not None or offset > 0 else len(docs)
        except TypeError:
            # Fallback if non-Mongo mock does not accept sort/skip/limit kwargs
            all_docs = [d for d in db.find(filter={"exp_id": str(exp_id)})]
            if since_seq is not None:
                all_docs = [d for d in all_docs if int(d.get("seq", -1)) > int(since_seq)]
            all_docs.sort(key=lambda d: int(d.get("seq", 0)))
            total = len(all_docs)
            docs = all_docs[max(0, int(offset)): max(0, int(offset)) + max(1, int(limit))]

        clean_ticks = [sanitize_tick_doc(d) for d in (docs or [])]

        summary = None
        req = self._get_active_request(exp_id)
        if req is None:
            rec = self._get_req_db().get({"id": str(exp_id)})
            if isinstance(rec, dict) and isinstance(rec.get("result"), dict):
                summary = rec["result"].get("summary")
        elif isinstance(req.result, dict):
            summary = req.result.get("summary")

        return Code.OK, clean_ticks, total, summary

    def _find_translator_and_exp_def(self, exp_name: str):
        from quantnet_controller.common.request import RequestManager

        for rm in RequestManager._instances.values():
            translator = getattr(rm, "translator", None)
            if translator is not None:
                exp_def = translator.get_experiment_class(exp_name)
                if exp_def is not None:
                    return translator, exp_def
        return None, None

    async def recover_on_startup(self) -> int:
        """Restore active/paused long-lived experiments from MongoDB after controller restart."""
        self._ensure_setup()
        from quantnet_controller.common.request import RequestManager

        recovered = 0
        try:
            records = self._get_req_db().find()
        except Exception as exc:
            logger.warning(f"Failed to scan Request DB during startup recovery: {exc}")
            return 0

        now_ts = time.time()
        rm_any = next(iter(RequestManager._instances.values()), None)
        for rec in records or []:
            if not isinstance(rec, dict):
                continue
            state = rec.get("long_lived_state")
            if not isinstance(state, dict) or not state.get("active"):
                continue
            exp_id = rec.get("id")
            if not exp_id or exp_id in self._tasks:
                continue

            if rm_any is not None:
                req = await rm_any.get_request(exp_id, include_result=True)
            else:
                req = None
            if req is None:
                continue

            exp_name = state.get("exp_name") or req.parameters.get("exp_name")
            translator, exp_def = self._find_translator_and_exp_def(exp_name)
            if translator is None or exp_def is None:
                logger.warning(f"Cannot recover long-lived experiment {exp_id}: unknown exp_name {exp_name}")
                continue

            if now_ts >= float(state.get("expires_at", 0)):
                state["active"] = False
                state["resident_active_agents"] = []
                req.update_status(Code.OK)
                self._persist_request(req)
                continue

            # Clear resident_active_agents on controller restart so controller re-verifies/starts if needed
            agents = list(state.get("agents", []))
            allow_interleaving = bool(state.get("allow_interleaving", False))
            self.reservation_table.acquire(
                req.id,
                agents,
                exclusive=not allow_interleaving,
                owner=req.owner,
                execution_mode=state.get("execution_mode", "periodic_burst"),
            )
            self._launch_supervisor(req, exp_def, translator)
            recovered += 1
            logger.info(
                f"Recovered long-lived experiment {req.id} ({exp_name}) starting from seq {state.get('last_seq', -1)}"
            )
        return recovered

    async def on_agent_registered(self, agent_id: str) -> None:
        """Handle agent reconnect/restart by triggering resident re-sync and wakeup."""
        from quantnet_controller.common.request import RequestManager

        aid = str(agent_id)
        for exp_id in list(self._tasks.keys()):
            req = RequestManager._shared_active_requests.get(exp_id)
            if req is None or not isinstance(req.long_lived_state, dict):
                continue
            state = req.long_lived_state
            if aid in state.get("agents", []):
                if aid in state.get("resident_active_agents", []):
                    state["resident_active_agents"] = [
                        a for a in state["resident_active_agents"] if a != aid
                    ]
                evt = self._wake_events.get(exp_id)
                if evt is not None:
                    evt.set()

    async def shutdown(self) -> None:
        """Stop supervisor tasks cleanly without marking persistent active state finished."""
        self._shutting_down = True
        tasks = [t for t in self._tasks.values() if not t.done()]
        for evt in self._wake_events.values():
            evt.set()
        for t in tasks:
            t.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self._tasks.clear()
