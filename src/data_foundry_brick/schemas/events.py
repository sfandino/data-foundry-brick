from __future__ import annotations

from pyspark.sql.types import (
    StringType,
    StructField,
    StructType,
    TimestampType,
)


def event_schema_v1() -> StructType:
    """
    Example schema for event payloads (adjust to your domain).

    Keep schemas versioned so you can evolve safely.
    """
    return StructType(
        [
            StructField("event_id", StringType(), nullable=False),
            StructField("event_type", StringType(), nullable=True),
            StructField("event_time", TimestampType(), nullable=True),
            StructField("source", StringType(), nullable=True),
        ]
    )

