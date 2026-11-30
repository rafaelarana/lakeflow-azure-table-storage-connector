"""Lakeflow community connector for Azure Table Storage.

Every table in the storage account is exposed as a source table, keyed by
``(PartitionKey, RowKey)``. Columns are inferred from a sample of entities (Table
Storage is schemaless) and the full property bag is kept in ``_raw_properties``.

Ingestion modes (table option ``ingestion_mode``):

``snapshot`` (default)
    Full read on every run; the framework applies it as a snapshot, so inserts,
    updates **and hard deletes** are reflected. Right for most reference tables.
``cdc``
    Incremental by the server-maintained ``Timestamp`` (cursor). Captures inserts
    and updates only. Table Storage has no change feed and ``Timestamp`` is not
    indexed, so each run still scans the table server-side; it saves transfer
    and target work, not source work.
``cdc_with_deletes``
    ``cdc`` plus a delete flow driven by a boolean soft-delete property (table
    option ``soft_delete_property``, e.g. ``IsDeleted``). Hard deletes remain
    invisible: pair with a periodic full refresh or an external reconciliation.

The mode can also be set per table on the connection with ``ingestion_modes``
(JSON object ``{"<table>": "<mode>"}``). Some managed runtimes do not forward
per-table options to the metadata call, so the connection-level entry for a
table takes precedence over the table-level ``ingestion_mode`` option, which
takes precedence over the ``snapshot`` default.
"""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from typing import Callable, Iterator

from pyspark.sql.types import StructType

from databricks.labs.community_connector.interface import LakeflowConnect
from databricks.labs.community_connector.sources.azure_table_storage._client import (
    MAX_PAGE_SIZE,
    TableServiceClient,
    odata_datetime,
)
from databricks.labs.community_connector.sources.azure_table_storage._schema import (
    build_schema,
    infer_property_types,
    parse_datetime,
    to_record,
)

INGESTION_MODES = ("snapshot", "cdc", "cdc_with_deletes")
PRIMARY_KEYS = ["PartitionKey", "RowKey"]
CURSOR_FIELD = "Timestamp"


def _truthy(value) -> bool:
    if isinstance(value, str):
        return value.strip().lower() in ("true", "1", "yes", "y")
    return bool(value)


def _int_option(options: dict[str, str], name: str, default: int) -> int:
    raw = options.get(name)
    if raw is None or str(raw).strip() == "":
        return default
    try:
        return int(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"Option '{name}' must be an integer, got {raw!r}") from exc


class AzureTableStorageLakeflowConnect(LakeflowConnect):
    """Read-only connector for the Azure Table service (Storage accounts)."""

    def __init__(self, options: dict[str, str]) -> None:
        super().__init__(options)
        self._client = TableServiceClient(
            account_name=options.get("account_name"),
            account_key=options.get("account_key"),
            sas_token=options.get("sas_token"),
            access_token=options.get("access_token"),
            endpoint=options.get("endpoint"),
            max_retries=_int_option(options, "max_retries", 6),
        )
        configured = options.get("tables") or ""
        self._configured_tables = [t.strip() for t in configured.split(",") if t.strip()]
        self._tables_cache: list[str] | None = None
        self._types_cache: dict[tuple, dict[str, str]] = {}
        try:
            self._table_modes: dict[str, str] = json.loads(options.get("ingestion_modes") or "{}")
        except json.JSONDecodeError as exc:
            raise ValueError(
                "Connection option 'ingestion_modes' must be a JSON object "
                '{"<table>": "snapshot|cdc|cdc_with_deletes"}'
            ) from exc
        if not isinstance(self._table_modes, dict):
            raise ValueError("Connection option 'ingestion_modes' must be a JSON object")
        # Termination cap: upper bound of every incremental window opened by this
        # instance (one trigger). Rows committed after it are picked up by the next
        # trigger. The safety lag absorbs clock skew between the driver and the
        # storage front-end, which stamps ``Timestamp``.
        lag = _int_option(options, "cursor_safety_lag_seconds", 5)
        self._init_time = datetime.now(timezone.utc) - timedelta(seconds=lag)

    # -- discovery -------------------------------------------------------------

    def list_tables(self) -> list[str]:
        if self._tables_cache is None:
            self._tables_cache = self._configured_tables or sorted(self._client.list_tables())
        return self._tables_cache

    def _validate_table(self, table_name: str) -> None:
        if table_name not in self.list_tables():
            raise ValueError(f"Table '{table_name}' is not available. Tables: {self.list_tables()}")

    def _mode(self, table_name: str, table_options: dict[str, str]) -> str:
        mode = (
            (self._table_modes.get(table_name) or table_options.get("ingestion_mode") or "snapshot")
            .strip()
            .lower()
        )
        if mode not in INGESTION_MODES:
            raise ValueError(f"ingestion_mode must be one of {INGESTION_MODES}, got '{mode}'")
        return mode

    def _property_types(self, table_name: str, table_options: dict[str, str]) -> dict[str, str]:
        user_filter = table_options.get("filter") or None
        sample = _int_option(table_options, "schema_sample_size", 1000)
        key = (table_name, user_filter, sample)
        if key not in self._types_cache:
            entities = self._client.query(table_name, user_filter, limit=sample)
            self._types_cache[key] = infer_property_types(entities)
        return self._types_cache[key]

    def get_table_schema(self, table_name: str, table_options: dict[str, str]) -> StructType:
        self._validate_table(table_name)
        include_raw = _truthy(table_options.get("include_raw_properties", "true"))
        return build_schema(self._property_types(table_name, table_options), include_raw)

    def read_table_metadata(self, table_name: str, table_options: dict[str, str]) -> dict:
        self._validate_table(table_name)
        return {
            "primary_keys": list(PRIMARY_KEYS),
            "cursor_field": CURSOR_FIELD,
            "ingestion_type": self._mode(table_name, table_options),
        }

    # -- reads -----------------------------------------------------------------

    @staticmethod
    def _soft_delete_property(table_options: dict[str, str]) -> str | None:
        return (table_options.get("soft_delete_property") or "").strip() or None

    def _converter(self, table_name: str, table_options: dict[str, str]) -> Callable:
        column_types = self._property_types(table_name, table_options)
        include_raw = _truthy(table_options.get("include_raw_properties", "true"))
        return lambda e: to_record(e, column_types, include_raw)

    def read_table(
        self, table_name: str, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        self._validate_table(table_name)
        mode = self._mode(table_name, table_options)
        convert = self._converter(table_name, table_options)
        soft_delete = self._soft_delete_property(table_options)

        def keep(entity: dict) -> bool:
            # Without a delete flow (plain cdc) or without a configured property,
            # soft-deleted rows are delivered as ordinary rows.
            if mode == "cdc" or not soft_delete:
                return True
            return not _truthy(entity.get(soft_delete, False))

        if mode == "snapshot":
            user_filter = table_options.get("filter") or None
            page_size = _int_option(table_options, "page_size", MAX_PAGE_SIZE)

            def snapshot() -> Iterator[dict]:
                pages = self._client.query_pages(table_name, user_filter, page_size=page_size)
                for entities, _ in pages:
                    for e in entities:
                        if keep(e):
                            yield convert(e)

            return snapshot(), {}

        return self._read_window(table_name, start_offset, table_options, keep, convert, None)

    def read_table_deletes(
        self, table_name: str, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        self._validate_table(table_name)
        soft_delete = self._soft_delete_property(table_options)
        if self._mode(table_name, table_options) != "cdc_with_deletes" or not soft_delete:
            raise ValueError(
                f"'{table_name}': deletes need ingestion_mode=cdc_with_deletes and the table "
                f"option 'soft_delete_property' (got options {sorted(table_options)}, "
                f"connection modes {self._table_modes})"
            )
        convert = self._converter(table_name, table_options)
        return self._read_window(
            table_name,
            start_offset,
            table_options,
            keep=lambda e: True,
            convert=convert,
            extra_filter=f"{soft_delete} eq true",
        )

    def _read_window(  # pylint: disable=too-many-arguments,too-many-positional-arguments
        self, table_name, start_offset, table_options, keep, convert, extra_filter
    ) -> tuple[Iterator[dict], dict]:
        """Timestamp-window read with checkpointable continuation.

        Offsets:
          ``{"watermark": ts}``                       window up to ``ts`` fully read
          ``{"watermark": ts, "window_end": te,
             "next_pk": pk, "next_rk": rk}``           mid-window, resume from the
                                                       service continuation token

        Table Storage returns rows ordered by (PartitionKey, RowKey), not by
        Timestamp, so a window can only be committed once fully read; the
        continuation token makes partial progress safe and lets
        ``max_records_per_batch`` bound every micro-batch. The window filter is
        rebuilt from the offset, so a continuation always resumes the same query.
        ``cursor_lookback_seconds`` re-reads a slice before the watermark to
        tolerate commits that become visible late; replays are idempotent
        because the target is keyed by (PartitionKey, RowKey) and sequenced by
        Timestamp.
        """
        start_offset = start_offset or {}
        watermark = start_offset.get("watermark")
        if "next_pk" in start_offset:
            window_end = start_offset["window_end"]
            continuation = (start_offset["next_pk"], start_offset.get("next_rk", ""))
        else:
            if watermark and parse_datetime(watermark) >= self._init_time:
                return iter([]), start_offset
            window_end = self._init_time.isoformat()
            continuation = None

        lookback = timedelta(seconds=_int_option(table_options, "cursor_lookback_seconds", 60))
        clauses = [f"Timestamp lt {odata_datetime(parse_datetime(window_end))}"]
        if watermark:
            clauses.append(f"Timestamp ge {odata_datetime(parse_datetime(watermark) - lookback)}")
        if table_options.get("filter"):
            clauses.append(f"({table_options['filter']})")
        if extra_filter:
            clauses.append(f"({extra_filter})")
        filter_expr = " and ".join(clauses)

        max_records = _int_option(table_options, "max_records_per_batch", 10000)
        page_size = _int_option(table_options, "page_size", MAX_PAGE_SIZE)
        records: list[dict] = []
        next_token = None
        for entities, next_token in self._client.query_pages(
            table_name, filter_expr, page_size=page_size, continuation=continuation
        ):
            records += [convert(e) for e in entities if keep(e)]
            if len(records) >= max_records:
                break

        if next_token:
            end_offset = {
                "watermark": watermark,
                "window_end": window_end,
                "next_pk": next_token[0],
                "next_rk": next_token[1],
            }
        else:
            end_offset = {"watermark": window_end}
        return iter(records), end_offset
