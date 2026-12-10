import json
import logging
import os
from quantnet_controller.common.plugin import ProtocolPlugin, PluginType
from quantnet_controller.common.request import RequestManager, RequestType, RequestParameter, Request
from quantnet_mq import Code
from quantnet_mq.schema.models import (
    agentExperiment,
    agentExperimentResponse,
    experimentControl,
    experimentControlResponse,
    Status as responseStatus,
)

logger = logging.getLogger(__name__)


def _unwrap(val, default=None):
    if val is None:
        return default
    return getattr(val, "_value", val)


def _to_plain(obj):
    if obj is None:
        return None
    if isinstance(obj, (str, int, float, bool)):
        return obj
    if isinstance(obj, dict):
        return {str(k): _to_plain(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [_to_plain(x) for x in obj]
    if hasattr(obj, "serialize"):
        return json.loads(obj.serialize())
    if hasattr(obj, "as_dict"):
        return _to_plain(obj.as_dict())
    try:
        return [_to_plain(x) for x in obj]
    except TypeError:
        return getattr(obj, "_value", obj)


class ExperimentProtocol(ProtocolPlugin):
    def __init__(self, context):
        super().__init__("experiment", PluginType.PROTOCOL, context)

        self._client_commands = [
            ("experiment.submit", None, "quantnet_mq.schema.models.experiment.submit"),
            ("experiment.getState", None, "quantnet_mq.schema.models.experiment.getState"),
            ("experiment.getInfo", None, "quantnet_mq.schema.models.experiment.getInfo"),
            ("experiment.setValue", None, "quantnet_mq.schema.models.experiment.setValue"),
            ("experiment.getResult", None, "quantnet_mq.schema.models.experiment.getResult"),
            ("experiment.cancel", None, "quantnet_mq.schema.models.experiment.cancel"),
            ("experiment.cleanUp", None, "quantnet_mq.schema.models.experiment.cleanUp"),
            ("experiment.pause", None, "quantnet_mq.schema.models.experiment.pause"),
            ("experiment.resume", None, "quantnet_mq.schema.models.experiment.resume"),
        ]

        self._server_commands = [
            ("agentExperiment", self.handle_experiment, "quantnet_mq.schema.models.agentExperiment"),
            ("experiment.pause", self.handle_pause, "quantnet_mq.schema.models.experimentControl"),
            ("experiment.resume", self.handle_resume, "quantnet_mq.schema.models.experimentControl"),
            ("experiment.cancel", self.handle_cancel, "quantnet_mq.schema.models.experimentControl"),
            ("experiment.get_ticks", self.handle_get_ticks, "quantnet_mq.schema.models.experimentControl"),
        ]
        self._msg_commands = [
            ("longlived/tick", self.handle_agent_tick),
        ]
        self.ctx = context
        self._bg_tasks = set()

        # Initialize RequestManager with experiment definitions
        exp_def_path = os.path.join(os.path.dirname(__file__), "exp_defs.py")
        self.request_manager = RequestManager(
            context, plugin_schema=agentExperiment, request_type=RequestType.EXPERIMENT, exp_def_path=exp_def_path
        )

    def initialize(self):
        pass

    def destroy(self):
        pass

    def reset(self):
        pass

    def _get_mgr(self):
        return getattr(self.ctx, "long_lived_mgr", None)

    async def handle_agent_tick(self, raw_msg):
        mgr = self._get_mgr()
        if mgr is None:
            return
        try:
            data = json.loads(raw_msg) if isinstance(raw_msg, (str, bytes)) else raw_msg
            if isinstance(data, dict) and isinstance(data.get("value"), dict):
                payload = data["value"]
            else:
                payload = data
            if isinstance(payload, dict):
                await mgr.on_agent_tick(payload)
        except Exception as exc:
            logger.warning(f"Failed to handle agentExperimentTick message: {exc}")

    async def _dispatch_control(self, action: str, request):
        ctrl = experimentControl(**request) if not isinstance(request, experimentControl) else request
        exp_id = str(_unwrap(ctrl.payload.exp_id, ""))
        mgr = self._get_mgr()
        if mgr is None:
            return experimentControlResponse(
                status=responseStatus(
                    code=Code.FAILED.value, value=Code.FAILED.name, message="Long-lived manager unavailable"
                ),
                exp_id=exp_id,
            )
        if action == "get_ticks":
            limit = int(_unwrap(getattr(ctrl.payload, "limit", None), 100) or 100)
            offset = int(_unwrap(getattr(ctrl.payload, "offset", None), 0) or 0)
            since_raw = _unwrap(getattr(ctrl.payload, "since_seq", None), None)
            rc, ticks, total, summary = await mgr.get_ticks(
                exp_id, limit=limit, offset=offset, since_seq=int(since_raw) if since_raw is not None else None
            )
            return experimentControlResponse(
                status=responseStatus(code=rc.value, value=rc.name), exp_id=exp_id,
                ticks=ticks, total=total, summary=summary if isinstance(summary, dict) else {},
            )
        if action == "pause":
            raw_yield = _unwrap(getattr(ctrl.payload, "yield_nodes", None), None)
            rc, err = await mgr.pause(exp_id, yield_nodes=bool(raw_yield) if raw_yield is not None else None)
        elif action == "resume":
            rc, err = await mgr.resume(exp_id)
        else:
            rc, err = await mgr.cancel(exp_id)
        return experimentControlResponse(
            status=responseStatus(code=rc.value, value=rc.name, message=err), exp_id=exp_id,
        )

    async def handle_pause(self, request):
        return await self._dispatch_control("pause", request)

    async def handle_resume(self, request):
        return await self._dispatch_control("resume", request)

    async def handle_cancel(self, request):
        return await self._dispatch_control("cancel", request)

    async def handle_get_ticks(self, request):
        return await self._dispatch_control("get_ticks", request)

    async def handle_experiment(self, request):
        """Handle Experiment submission, queries, and long-lived lifecycle controls."""
        req_type = str(_unwrap(request.payload.type, ""))

        if req_type == "submit":
            logger.info(f"Received experiment submit request: {request.serialize()}")

            # Create plugin-specific payload object
            payload = agentExperiment(**request)
            params_obj = payload.payload.parameters
            agent_ids = _to_plain(getattr(params_obj, "agentIds", None)) or []
            exp_name = _unwrap(getattr(params_obj, "expName", None), None)
            if not agent_ids or not exp_name:
                return agentExperimentResponse(
                    status=responseStatus(
                        code=Code.INVALID_ARGUMENT.value,
                        value=Code.INVALID_ARGUMENT.name,
                        message="submit requires agentIds and expName",
                    ),
                    experiments=[],
                )

            if len(agent_ids) == 1:
                src = dst = str(agent_ids[0])
            else:
                src, dst = str(agent_ids[0]), str(agent_ids[1])

            p = await self.ctx.router.find_path(src, dst)
            schedule_dict = _to_plain(getattr(params_obj, "schedule", None))
            exp_params_raw = _to_plain(getattr(params_obj, "expParameters", None)) or []
            if isinstance(exp_params_raw, dict):
                exp_params_dict = exp_params_raw
            else:
                exp_params_dict = {
                    str(item["name"]): item["value"]
                    for item in exp_params_raw
                    if isinstance(item, dict) and "name" in item and "value" in item
                }

            # Create experiment execution parameters
            parameters = RequestParameter(
                exp_name=str(exp_name),
                path=p.to_node_ids(),
                exp_params=exp_params_dict,
                schedule=schedule_dict,
            )

            owner = getattr(params_obj, "owner", None)
            if owner is not None:
                owner = str(_unwrap(owner, None))
            req = self.request_manager.new_request(payload=payload, parameters=parameters, owner=owner)

            if schedule_dict:
                rc = await self.request_manager.noSchedule(req, blocking=True)
                phase = rc.name.lower()
            else:
                res_table = getattr(self.ctx, "reservation_table", None)
                if res_table is not None:
                    req_dur_sec = exp_params_dict.get("duration") or exp_params_dict.get("sequence_duration_sec")
                    if req_dur_sec is not None:
                        req_dur_sec = float(req_dur_sec)
                    ok, reason = res_table.can_admit(
                        [str(a) for a in agent_ids],
                        is_long_lived=False,
                        required_duration_sec=req_dur_sec,
                    )
                    if not ok:
                        req.update_status(Code.RESOURCE_BUSY, reason)
                        self.request_manager.db_handler.upsert({"id": req.id}, req.to_dict())
                        return agentExperimentResponse(
                            status=responseStatus(
                                code=Code.RESOURCE_BUSY.value,
                                value=Code.RESOURCE_BUSY.name,
                                message=reason,
                            ),
                            experiments=[
                                {
                                    "phase": "rejected",
                                    "agentIds": [str(a) for a in agent_ids],
                                    "expName": str(exp_name),
                                    "exp_id": req.id,
                                }
                            ],
                        )
                task = await self.request_manager.schedule(req, blocking=False)
                self._bg_tasks.add(task)
                task.add_done_callback(self._bg_tasks.discard)
                rc = Code.QUEUED
                phase = "queued"

            msg = req.error if getattr(req, "error", None) else None
            return agentExperimentResponse(
                status=responseStatus(code=rc.value, value=rc.name, message=msg),
                experiments=[
                    {
                        "phase": phase,
                        "agentIds": [str(a) for a in agent_ids],
                        "expName": str(exp_name),
                        "param": exp_params_raw if isinstance(exp_params_raw, list) else [],
                        "exp_id": req.id,
                    }
                ],
            )

        elif req_type == "get":
            logger.info(f"Received experiment get request: {request.serialize()}")

            payload = agentExperiment(**request)
            params = payload.payload.parameters.as_dict()

            try:
                exp_id = params.get("id")

                # Get experiment using RequestManager
                if exp_id:
                    exp = await self.request_manager.get_request(exp_id, include_result=True, raw=True)
                    if exp:
                        exps = [exp.to_dict()] if isinstance(exp, Request) else [exp]
                    else:
                        exps = []
                else:
                    agent_ids_filter = params.get("agentIds", [])
                    # If "query" is the only id, it means searching all
                    if agent_ids_filter == ["query"]:
                        agent_ids_filter = []

                    exps = await self.request_manager.find_requests(raw=True)

                    if agent_ids_filter:
                        # Filter RequestManager results
                        exps = [
                            e
                            for e in exps
                            if any(aid in agent_ids_filter for aid in (e.get("agent_ids") or e.get("agentIds") or []))
                        ]

                    # Filter by owner if specified
                    owner_filter = params.get("owner")
                    if owner_filter:
                        exps = [e for e in exps if e.get("owner") == owner_filter]

                # Sort by created_at descending
                exps.sort(key=lambda x: x.get("created_at", 0), reverse=True)

                return agentExperimentResponse(
                    status=responseStatus(code=Code.OK.value, value=Code.OK.name), experiments=exps
                )

            except Exception as e:
                logger.error(f"Failed to get experiment: {e}")
                return agentExperimentResponse(
                    status=responseStatus(
                        code=Code.INVALID_ARGUMENT.value, value=Code.INVALID_ARGUMENT.name, message=f"{e}"
                    ),
                    experiments=[],
                )
        else:
            logger.error(f"Unknown experiment cmd type {request.payload.type}")
            return agentExperimentResponse(
                status=responseStatus(
                    code=Code.INVALID_ARGUMENT.value,
                    value=Code.INVALID_ARGUMENT.name,
                    message=f"Unknown type: {request.payload.type}",
                ),
                experiments=[],
            )
