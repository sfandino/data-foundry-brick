from __future__ import annotations

from typing import Any, Dict

from pyspark.sql import DataFrame, functions as F
from pyspark.sql.types import StructType


def transform_bronze_json_to_silver(
    bronze_df: DataFrame,
    *,
    raw_json_col: str,
    payload_schema: StructType,
    drop_corrupt: bool = True,
) -> DataFrame:
    """
    Parse a JSON string column, enforce schema, and apply basic cleaning.

    Assumptions:
    - Bronze is a Delta table with a column that contains raw JSON as a string.
    - Output is a flattened (top-level) Silver shape for analytics.
    """
    json_options: Dict[str, Any] = {
        "mode": "PERMISSIVE",
        "columnNameOfCorruptRecord": "_corrupt_record",
    }

    parsed = bronze_df.withColumn(
        "_payload",
        F.from_json(F.col(raw_json_col), payload_schema, json_options),
    )

    # Flatten payload columns (payload fields become top-level columns)
    out = parsed.select(
        "*",
        F.col("_payload.*"),
    ).drop("_payload")

    # Trim all string columns that come from the payload schema
    for field in payload_schema.fields:
        if field.name in out.columns and field.dataType.simpleString() == "string":
            out = out.withColumn(field.name, F.trim(F.col(field.name)))

    if drop_corrupt and "_corrupt_record" in out.columns:
        out = out.filter(F.col("_corrupt_record").isNull()).drop("_corrupt_record")

    # Basic hygiene: drop rows missing required identifiers if present
    if "event_id" in out.columns:
        out = out.filter(F.col("event_id").isNotNull() & (F.length(F.col("event_id")) > 0))

    # De-dup if a natural key exists
    if "event_id" in out.columns:
        out = out.dropDuplicates(["event_id"])

    # Add standard metadata
    out = out.withColumn("ingested_at", F.current_timestamp())

    return out

