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
    ``cdc`` plus a delete flow driven by a soft-delete property (table option
    ``soft_delete_property``, e.g. ``IsDeleted``). A row counts as deleted when
    the property is boolean ``true``, the integer ``1`` (Int32 or Int64) or the string
    ``"true"`` / ``"True"`` / ``"TRUE"`` / ``"1"``: the same set is used to drop
    rows from the upsert flow and to select them (server-side) for the delete
    flow, so no row can fall between the two. Hard deletes remain invisible:
    pair with a periodic full refresh or an external reconciliation.

The mode can also be set per table on the connection with ``ingestion_modes``
(JSON object ``{"<table>": "<mode>"}``). Some managed runtimes do not forward
per-table options to the metadata call, so the connection-level entry for a
table takes precedence over the table-level ``ingestion_mode`` option, which
takes precedence over the ``snapshot`` default.
"""

from __future__ import annotations

import hashlib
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


# Soft-delete flag values treated as "deleted". Must match _soft_delete_filter() exactly.
_DELETED_STRINGS = ("true", "True", "TRUE", "1")


def _is_soft_deleted(value) -> bool:
    """``value`` is the JSON value of the property (Edm.Int64 arrives as a string, e.g. "1")."""
    if isinstance(value, bool):
        return value
    if isinstance(value, int):
        return value == 1
    return isinstance(value, str) and value in _DELETED_STRINGS


def _soft_delete_filter(prop: str) -> str:
    """OData filter selecting exactly the rows _is_soft_deleted() flags.

    The Table service compares a property only with a literal of its own type, so
    the typed alternatives don't interfere with each other."""
    alts = [f"{prop} eq true", f"{prop} eq 1", f"{prop} eq 1L"] + [
        f"{prop} eq '{v}'" for v in _DELETED_STRINGS
    ]
    return " or ".join(alts)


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


def _positive_int_option(options: dict[str, str], name: str, default: int, minimum: int = 1) -> int:
    value = _int_option(options, name, default)
    if value < minimum:
        raise ValueError(f"Option '{name}' must be >= {minimum}, got {value}")
    return value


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
            max_retries=_positive_int_option(options, "max_retries", 6, minimum=0),
            tenant_id=options.get("tenant_id"),
            client_id=options.get("client_id"),
            client_secret=options.get("client_secret"),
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
        #
        # With a continuous / processingTime trigger the same instance serves every
        # micro-batch, so a fixed cap would freeze ingestion after the first window.
        # ``cursor_refresh_seconds`` (connection option, default 0 = fixed cap, right
        # for triggered / availableNow runs) moves the cap forward to now − lag once
        # the current cap has been fully read and at least that many seconds passed.
        self._lag = timedelta(
            seconds=_positive_int_option(options, "cursor_safety_lag_seconds", 5, minimum=0)
        )
        self._refresh = _positive_int_option(options, "cursor_refresh_seconds", 0, minimum=0)
        self._init_time = datetime.now(timezone.utc) - self._lag

    # -- discovery -------------------------------------------------------------

    def list_tables(self) -> list[str]:
        if self._tables_cache is None:
            self._tables_cache = self._configured_tables or sorted(self._client.list_tables())
        return self._tables_cache

    def _validate_table(self, table_name: str) -> None:
        if table_name not in self.list_tables():
            raise ValueError(f"Table '{table_name}' is not available. Tables: {self.list_tables()}")

    def _mode(self, table_name: str, table_options: dict[str, str]) -> str:
        raw = self._table_modes.get(table_name) or table_options.get("ingestion_mode") or "snapshot"
        if not isinstance(raw, str):
            raise ValueError(
                f"ingestion_mode for '{table_name}' must be one of {INGESTION_MODES}, got {raw!r}"
            )
        mode = raw.strip().lower()
        if mode not in INGESTION_MODES:
            raise ValueError(f"ingestion_mode must be one of {INGESTION_MODES}, got '{mode}'")
        return mode

    def _property_types(self, table_name: str, table_options: dict[str, str]) -> dict[str, str]:
        user_filter = table_options.get("filter") or None
        sample = _positive_int_option(table_options, "schema_sample_size", 1000, minimum=0)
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
            return not _is_soft_deleted(entity.get(soft_delete))

        if mode == "snapshot":
            user_filter = table_options.get("filter") or None
            page_size = _positive_int_option(table_options, "page_size", MAX_PAGE_SIZE)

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
            extra_filter=_soft_delete_filter(soft_delete),
        )

    def _window_cap(self) -> datetime:
        """Upper bound of a new incremental window (see __init__).

        Fixed unless ``cursor_refresh_seconds`` > 0."""
        if self._refresh:
            now_cap = datetime.now(timezone.utc) - self._lag
            if (now_cap - self._init_time).total_seconds() >= self._refresh:
                self._init_time = now_cap
        return self._init_time

    @staticmethod
    def _fingerprint(filter_expr: str) -> str:
        return hashlib.sha256(filter_expr.encode("utf-8")).hexdigest()[:16]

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
        rebuilt from the offset plus the current options; a mid-window offset
        carries a fingerprint of that query, and if the options changed since
        (``filter``, ``cursor_lookback_seconds``) the continuation token is
        discarded and the window is re-read from its start instead of resuming a
        different query.
        ``cursor_lookback_seconds`` re-reads a slice before the watermark to
        tolerate commits that become visible late; replays are idempotent
        because the target is keyed by (PartitionKey, RowKey) and sequenced by
        Timestamp.
        """
        start_offset = start_offset or {}
        watermark = start_offset.get("watermark")
        lookback = timedelta(
            seconds=_positive_int_option(table_options, "cursor_lookback_seconds", 60, minimum=0)
        )

        def build_filter(window_end: str) -> str:
            clauses = [f"Timestamp lt {odata_datetime(parse_datetime(window_end))}"]
            if watermark:
                clauses.append(
                    f"Timestamp ge {odata_datetime(parse_datetime(watermark) - lookback)}"
                )
            if table_options.get("filter"):
                clauses.append(f"({table_options['filter']})")
            if extra_filter:
                clauses.append(f"({extra_filter})")
            return " and ".join(clauses)

        continuation = None
        if "next_pk" in start_offset:
            window_end = start_offset["window_end"]
            filter_expr = build_filter(window_end)
            # Offsets written before the fingerprint existed carry no "query":
            # resume them as before.
            if start_offset.get("query", self._fingerprint(filter_expr)) == self._fingerprint(
                filter_expr
            ):
                continuation = (start_offset["next_pk"], start_offset.get("next_rk", ""))
        else:
            cap = self._window_cap()
            if watermark and parse_datetime(watermark) >= cap:
                return iter([]), start_offset
            window_end = cap.isoformat()
            filter_expr = build_filter(window_end)

        max_records = _positive_int_option(table_options, "max_records_per_batch", 10000)
        page_size = _positive_int_option(table_options, "page_size", MAX_PAGE_SIZE)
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
                "query": self._fingerprint(filter_expr),
            }
        else:
            end_offset = {"watermark": window_end}
        return iter(records), end_offset
