from __future__ import annotations

from typing import Any, Dict, Optional, Tuple

from pyspark.sql import SparkSession

from data_foundry_brick.schemas.events import event_schema_v1
from data_foundry_brick.transformations.bronze_to_silver import transform_bronze_json_to_silver
from data_foundry_brick.utils.delta_io import read_delta, write_delta


def _get_sources_and_targets(config: Dict[str, Any]) -> Tuple[Dict[str, Optional[str]], Dict[str, Optional[str]]]:
    """
    Resolve bronze/silver sources/targets from config.

    Supported config shapes:
    - Table names via config["tables"]["bronze"] and config["tables"]["silver"]
    - Paths via config["paths"]["bronze"] and config["paths"]["silver"]
    You may provide either tables or paths; tables are preferred in Databricks.
    """
    tables = config.get("tables") or {}
    paths = config.get("paths") or {}

    bronze = {"table": tables.get("bronze"), "path": paths.get("bronze")}
    silver = {"table": tables.get("silver"), "path": paths.get("silver")}

    if bool(bronze["table"]) == bool(bronze["path"]):
        raise ValueError("Config must provide exactly one bronze source: tables.bronze OR paths.bronze")
    if bool(silver["table"]) == bool(silver["path"]):
        raise ValueError("Config must provide exactly one silver target: tables.silver OR paths.silver")

    return bronze, silver


def run_bronze_to_silver(spark: SparkSession, config: Dict[str, Any]) -> None:
    """
    Bronze → Silver pipeline.

    Requirements (per config dict):
    - tables.bronze / paths.bronze: bronze Delta source (table preferred)
    - tables.silver / paths.silver: silver Delta target (table preferred)
    - raw_json_col: name of the bronze column containing JSON string payload
    Optional:
    - write_mode: append|overwrite (default append)
    """
    bronze_ref, silver_ref = _get_sources_and_targets(config)

    raw_json_col = config.get("raw_json_col") or "raw_json"
    write_mode = (config.get("write_mode") or "append").lower()
    if write_mode not in {"append", "overwrite"}:
        raise ValueError(f"Invalid write_mode={write_mode!r}; expected 'append' or 'overwrite'")

    bronze_df = read_delta(spark, table=bronze_ref["table"], path=bronze_ref["path"])

    # Schema enforcement: parse payload column using an explicit StructType
    payload_schema = event_schema_v1()

    silver_df = transform_bronze_json_to_silver(
        bronze_df,
        raw_json_col=raw_json_col,
        payload_schema=payload_schema,
        drop_corrupt=True,
    )

    write_options: Dict[str, Any] = {"mergeSchema": "true"}
    if write_mode == "overwrite":
        write_options["overwriteSchema"] = "true"

    write_delta(
        silver_df,
        table=silver_ref["table"],
        path=silver_ref["path"],
        mode=write_mode,
        options=write_options,
    )

