"""
ExperimentTick — time-series collection storing per-tick results for long-lived experiments.

Documents optionally carry a UTC ``datetime.datetime`` ``expires_at`` field
governed by a MongoDB TTL index (``expireAfterSeconds=0``). When reading back
for JSON/RPC responses, :func:`sanitize_tick_doc` strips internal/BSON fields.
"""

from datetime import datetime
import logging
from pymongo import ASCENDING, DESCENDING

from quantnet_controller.db.nosql.collection import Collection

logger = logging.getLogger(__name__)


def sanitize_tick_doc(doc: dict) -> dict:
    """Convert a MongoDB ExperimentTick document into a JSON-serializable dict."""
    if not isinstance(doc, dict):
        return {}
    clean = {}
    for k, v in doc.items():
        if k in ("_id", "expires_at"):
            continue
        if isinstance(v, datetime):
            clean[k] = v.timestamp()
        else:
            clean[k] = v
    return clean


class ExperimentTick(Collection):
    _history = True
    _indexes_created = False

    def __init__(self):
        self._collection_name = "ExperimentTick"

    def ensure_indexes(self):
        """Create indexes on (exp_id, seq), (exp_id, ts), and TTL expires_at. Idempotent."""
        if ExperimentTick._indexes_created:
            return
        try:
            self.create_index(
                [("exp_id", ASCENDING), ("seq", ASCENDING)],
                unique=True,
                name="idx_exp_id_seq",
            )
            self.create_index(
                [("exp_id", ASCENDING), ("ts", DESCENDING)],
                name="idx_exp_id_ts",
            )
            self.create_index(
                [("expires_at", ASCENDING)],
                expireAfterSeconds=0,
                name="idx_ttl_expires_at",
            )
            ExperimentTick._indexes_created = True
            logger.info("ExperimentTick collection indexes created")
        except Exception as exc:
            logger.warning(f"Failed to create ExperimentTick indexes: {exc}")
