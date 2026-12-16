"""End-to-end orchestration: Bronze -> Silver -> Gold -> snapshot -> reconcile."""
from __future__ import annotations

import logging
from datetime import datetime
from typing import Any

from . import bronze, delta_io, dimensions, gold, silver
from .config import LakehouseConfig
from .meta import MetaStore, utcnow
from .reconcile import run_checks
from .silver_specs import ENTITY_ORDER

logger = logging.getLogger("lakehouse.pipeline")


def new_run_id() -> str:
    return utcnow().strftime("%Y%m%dT%H%M%S%fZ")


def run_bronze(config: LakehouseConfig, meta: MetaStore, run_id: str, entities: list[str] | None = None):
    return {e: bronze.load_source(config, meta, run_id, e) for e in (entities or ENTITY_ORDER)}


def run_gold(config: LakehouseConfig, meta: MetaStore, run_id: str, as_of: datetime | None = None,
             full_refresh: bool = False) -> dict[str, Any]:
    result: dict[str, Any] = {}
    result["dim_date"] = dimensions.build_dim_date(config, meta, run_id)
    result["dim_location"] = dimensions.build_dim_location(config, meta, run_id)
    result["dim_customers"] = dimensions.apply_scd2(config, meta, run_id, dimensions.CUSTOMERS_SCD, as_of)
    result["dim_products"] = dimensions.apply_scd2(config, meta, run_id, dimensions.PRODUCTS_SCD, as_of)
    result["facts"] = gold.build_facts(config, meta, run_id, full_refresh)
    return result


def run_all(config: LakehouseConfig, as_of: datetime | None = None, full_refresh: bool = False,
            entities: list[str] | None = None) -> dict[str, Any]:
    meta = MetaStore(config)
    run_id = new_run_id()
    logger.info("Lakehouse run %s starting", run_id)
    out: dict[str, Any] = {"run_id": run_id}
    out["bronze"] = run_bronze(config, meta, run_id, entities)
    out["silver"] = silver.run_all(config, meta, run_id, entities, full_refresh)
    out["gold"] = run_gold(config, meta, run_id, as_of, full_refresh)
    out["snapshot"] = meta.snapshot()
    out["checks"] = run_checks(config)
    delta_io.cleanup(config)
    return out
