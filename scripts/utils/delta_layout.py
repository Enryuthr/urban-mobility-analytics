"""Small helpers for handling local Delta tables during project migrations."""
import json
import logging
import shutil
from pathlib import Path


def get_delta_partition_columns(table_path: Path) -> list[str] | None:
    """Return Delta partition columns from the transaction log, or None if absent."""
    log_path = table_path / "_delta_log"
    if not log_path.exists():
        return None

    for log_file in sorted(log_path.glob("*.json"), reverse=True):
        with log_file.open("r", encoding="utf-8") as handle:
            for line in handle:
                record = json.loads(line)
                metadata = record.get("metaData")
                if metadata:
                    return metadata.get("partitionColumns", [])

    return None


def rebuild_if_partition_layout_differs(
    table_path: Path,
    expected_partition_columns: list[str],
    table_name: str,
    logger: logging.Logger,
) -> None:
    """
    Remove a derived Delta table when its partition layout does not match the
    current pipeline contract. Raw data is kept; Bronze/Silver can be rebuilt.
    """
    partition_columns = get_delta_partition_columns(table_path)
    if partition_columns is None:
        return

    if partition_columns != expected_partition_columns:
        logger.warning(
            "%s Delta layout is incompatible. Found partitions=%s, expected=%s. "
            "Rebuilding derived table at %s.",
            table_name,
            partition_columns,
            expected_partition_columns,
            table_path,
        )
        shutil.rmtree(table_path)
