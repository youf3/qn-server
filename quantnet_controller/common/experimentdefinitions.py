from abc import ABCMeta, abstractmethod
from quantnet_controller.common.constants import Constants
from datetime import timedelta
import math


class Sequence(metaclass=ABCMeta):

    @property
    @abstractmethod
    # Match with ARTIQ ExperimentInterface script name
    def name(self):
        pass

    @property
    @abstractmethod
    def duration(self) -> timedelta:
        pass

    @property
    @abstractmethod
    def dependency(self):
        pass


def get_num_timeslot(sequence: Sequence):
    num_slots = math.ceil(sequence.duration / Constants.SLOTSIZE)
    return num_slots


class AgentSequences(metaclass=ABCMeta):

    @property
    @abstractmethod
    def name(self):
        pass

    @property
    @abstractmethod
    # List of Sequence classes to be used in agent for an Experiment
    def sequences(self) -> list:
        pass


def get_timeslot_mask(sequences):
    mask = ''
    for sequence in sequences:
        mask += '1'*get_num_timeslot(sequence)
    return mask


class Experiment(metaclass=ABCMeta):
    exp_type = "generic"
    supports_long_lived = False
    execution_mode = "periodic_burst"
    allow_interleaving = False
    default_on_out_of_spec = "pause"
    resident_check_fn = None

    @property
    @abstractmethod
    def name(self):
        pass

    @property
    @abstractmethod
    # List of AgentSequences classes to be used for an Experiment
    def agent_sequences(self):
        pass

    @abstractmethod
    # Return AgentSequence class for each agent
    def get_sequence(self, agent_index):
        pass

    @staticmethod
    def _extract_agent_metrics(agent_results: dict, keys: tuple) -> dict:
        """Extract scalar numeric metrics matching *keys* from per-agent result payloads."""
        extracted = {}
        if not isinstance(agent_results, dict):
            return extracted
        for entry in agent_results.values():
            if not isinstance(entry, dict):
                continue
            payload = entry.get("result") if isinstance(entry.get("result"), dict) else entry
            for k in keys:
                if k in extracted:
                    continue
                val = payload.get(k)
                if isinstance(val, (int, float)) and not isinstance(val, bool):
                    extracted[k] = val
        return extracted

    @classmethod
    def evaluate_tick(cls, seq: int, agent_results: dict, params: dict) -> dict:
        """Compute optional real-time evaluation metrics from a tick's agent results."""
        return {}

    @classmethod
    def aggregate_tick(cls, prev_summary: dict, tick_doc: dict) -> dict:
        """Update O(1) bounded experiment summary from the newly completed tick."""
        summary = dict(prev_summary) if isinstance(prev_summary, dict) else {}
        status = str(tick_doc.get("status", "OK")).upper()
        seq = tick_doc.get("seq", summary.get("last_seq", -1))
        ts = tick_doc.get("ts")

        summary.setdefault("ticks_completed", 0)
        summary.setdefault("ticks_degraded", 0)
        summary.setdefault("ticks_paused", 0)
        summary.setdefault("ticks_failed", 0)
        if status == "OK":
            summary["ticks_completed"] += 1
        elif status == "DEGRADED":
            summary["ticks_completed"] += 1
            summary["ticks_degraded"] += 1
        elif status == "PAUSED":
            summary["ticks_paused"] += 1
        elif status == "FAILED":
            summary["ticks_failed"] += 1

        summary["last_seq"] = seq
        offset_ms = tick_doc.get("slot_offset_ms")
        if isinstance(offset_ms, (int, float)) and not isinstance(offset_ms, bool):
            summary["max_slot_offset_ms"] = max(float(summary.get("max_slot_offset_ms", 0.0)), float(offset_ms))
        if ts is not None:
            if "first_tick_ts" not in summary:
                summary["first_tick_ts"] = ts
            summary["last_tick_ts"] = ts

        if status in ("OK", "DEGRADED"):
            metrics = dict(summary.get("metrics", {}))
            evaluated = tick_doc.get("evaluated") or {}
            for key, val in evaluated.items():
                if isinstance(val, (int, float)) and not isinstance(val, bool):
                    fval = float(val)
                    entry = dict(metrics.get(key, {"count": 0, "sum": 0.0, "min": fval, "max": fval, "mean": fval}))
                    entry["count"] += 1
                    entry["sum"] += fval
                    entry["min"] = min(entry["min"], fval)
                    entry["max"] = max(entry["max"], fval)
                    entry["mean"] = entry["sum"] / entry["count"]
                    metrics[key] = entry
            if metrics:
                summary["metrics"] = metrics

        return summary
