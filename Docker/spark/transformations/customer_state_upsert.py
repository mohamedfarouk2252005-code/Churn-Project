"""Stable transformation-layer entry point for the database writer."""

from pyspark.sql import DataFrame

from utils.db_upsert import upsert_micro_batch

__all__ = ["upsert_micro_batch", "DataFrame"]
