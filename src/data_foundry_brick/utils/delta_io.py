from __future__ import annotations

from typing import Any, Dict, Optional

from pyspark.sql import DataFrame, SparkSession


def read_delta(spark: SparkSession, *, table: Optional[str] = None, path: Optional[str] = None) -> DataFrame:
    """
    Read a Delta source from either a table name or a storage path.
    Prefer tables in Databricks for governance/permissions.
    """
    if bool(table) == bool(path):
        raise ValueError("Provide exactly one of `table` or `path`.")
    if table:
        return spark.table(table)
    return spark.read.format("delta").load(path)  # type: ignore[arg-type]


def write_delta(
    df: DataFrame,
    *,
    table: Optional[str] = None,
    path: Optional[str] = None,
    mode: str = "append",
    options: Optional[Dict[str, Any]] = None,
) -> None:
    """
    Write a DataFrame to Delta, either as a managed/external table or to a storage path.
    """
    if bool(table) == bool(path):
        raise ValueError("Provide exactly one of `table` or `path`.")

    writer = df.write.format("delta").mode(mode)
    for k, v in (options or {}).items():
        writer = writer.option(k, v)

    if table:
        writer.saveAsTable(table)
    else:
        writer.save(path)  # type: ignore[arg-type]

