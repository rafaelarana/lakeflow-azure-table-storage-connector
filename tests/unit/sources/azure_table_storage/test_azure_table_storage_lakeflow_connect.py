"""Tests for the Azure Table Storage LakeflowConnect connector.

Two layers:

* ``TestAzureTableStorageConnector`` runs the shared ``LakeflowConnectTests``
  contract suite against the simulator at
  ``source_simulator/specs/azure_table_storage/`` (tables Stores, Products,
  Events). This is what CI runs. For live runs, point
  ``CONNECTOR_TEST_CONFIG_PATH`` at a JSON file with ``account_name`` plus one
  credential (``account_key`` / ``sas_token``) and a ``tables`` allowlist.

* The module-level tests below pin connector-specific behaviour the contract
  suite doesn't cover: schema inference and type widening, drift handling,
  continuation-token offsets across micro-batches, soft-delete flows, filter
  pushdown, ingestion-mode precedence and Shared Key Lite signing. They run
  against the same simulator.
"""

from __future__ import annotations

import base64
import json
from pathlib import Path

import pytest
from pyspark.sql.types import StringType

from databricks.labs.community_connector import source_simulator as _sim_pkg
from databricks.labs.community_connector.libs.utils import parse_value
from databricks.labs.community_connector.source_simulator.modes import MODE_SIMULATE
from databricks.labs.community_connector.source_simulator.simulator import Simulator
from databricks.labs.community_connector.sources.azure_table_storage import (
    AzureTableStorageLakeflowConnect,
)
from databricks.labs.community_connector.sources.azure_table_storage._client import (
    TableServiceClient,
)
from databricks.labs.community_connector.sources.azure_table_storage._schema import (
    normalize_datetime,
)
from tests.unit.sources.test_suite import LakeflowConnectTests

# Stand-in credentials: the simulator never validates them. The key only has
# to be valid base64 because Shared Key Lite signing decodes it.
REPLAY_CONFIG = {
    "account_name": "simaccount",
    "account_key": base64.b64encode(b"simulator-fake-key").decode(),
}

TABLE_CONFIGS = {
    "Stores": {"ingestion_mode": "cdc_with_deletes", "soft_delete_property": "IsDeleted"},
    "Events": {"ingestion_mode": "cdc", "max_records_per_batch": "25", "page_size": "10"},
}


class TestAzureTableStorageConnector(LakeflowConnectTests):
    connector_class = AzureTableStorageLakeflowConnect
    simulator_source = "azure_table_storage"
    sample_records = 200
    replay_config = REPLAY_CONFIG
    # Simulate mode: Stores = cdc_with_deletes (soft-delete flag), Events = cdc
    # with small batches so reads span several continuation-token
    # micro-batches, Products = default snapshot. Live runs read the account's
    # own tables: put per-table options in configs/dev_table_config.json
    # (gitignored) and they replace these.

    @classmethod
    def _load_table_configs(cls):
        return super()._load_table_configs() or TABLE_CONFIGS


# ---------------------------------------------------------------------------
# Connector-specific tests (simulate mode)
# ---------------------------------------------------------------------------

_SPEC_DIR = Path(_sim_pkg.__file__).parent / "specs" / "azure_table_storage"


@pytest.fixture()
def simulator():
    sim = Simulator(
        mode=MODE_SIMULATE,
        spec_path=_SPEC_DIR / "endpoints.yaml",
        corpus_dir=_SPEC_DIR / "corpus",
    )
    with sim:
        yield sim


def _connector(**extra) -> AzureTableStorageLakeflowConnect:
    return AzureTableStorageLakeflowConnect({**REPLAY_CONFIG, **extra})


def _corpus(table: str) -> list[dict]:
    with open(_SPEC_DIR / "corpus" / f"{table}.json", encoding="utf-8") as f:
        return json.load(f)


def _drain(conn, table, opts, reader="read_table", start=None, max_calls=50):
    """Feed offsets back until convergence; return (records, calls, final offset)."""
    offset, out, calls = dict(start or {}), [], 0
    while calls < max_calls:
        records, new = getattr(conn, reader)(table, offset, opts)
        out += list(records)
        calls += 1
        if new == offset:
            return out, calls, new
        offset = new
    raise AssertionError(f"{table}: no convergence after {max_calls} calls")


def test_list_tables_follows_continuation(simulator):  # pylint: disable=unused-argument
    # The simulator pages Query Tables two names at a time.
    assert _connector().list_tables() == ["Events", "Products", "Stores"]


def test_tables_allowlist(simulator):  # pylint: disable=unused-argument
    conn = _connector(tables="Stores, Events")
    assert conn.list_tables() == ["Stores", "Events"]
    with pytest.raises(ValueError):
        conn.get_table_schema("Products", {})


def test_schema_maps_edm_types(simulator):  # pylint: disable=unused-argument
    schema = _connector().get_table_schema("Stores", {})
    types = {f.name: f.dataType.simpleString() for f in schema.fields}
    assert list(types)[:4] == ["PartitionKey", "RowKey", "Timestamp", "_etag"]
    assert types["Timestamp"] == "timestamp"
    assert types["Capacity"] == "bigint"  # Int32 widened up-front
    assert types["RevenueCents"] == "bigint"  # Int64
    assert types["AreaM2"] == "double"
    assert types["IsActive"] == "boolean"
    assert types["OpenedOn"] == "timestamp"
    assert types["StoreGuid"] == "string"
    assert types["Logo"] == "binary"
    assert types["_raw_properties"] == "string"
    assert not schema["PartitionKey"].nullable and not schema["RowKey"].nullable


def test_schema_widens_type_drift(simulator):  # pylint: disable=unused-argument
    types = {
        f.name: f.dataType.simpleString()
        for f in _connector().get_table_schema("Products", {}).fields
    }
    assert types["Stock"] == "bigint"  # Int32 + Int64
    assert types["Price"] == "double"  # Int32 + Double
    assert types["Rating"] == "string"  # Int32 + String


def test_case_variant_property_kept_in_raw_only(simulator):  # pylint: disable=unused-argument
    conn = _connector()
    names = [f.name for f in conn.get_table_schema("Stores", {}).fields]
    assert "City" in names and "city" not in names
    rows, _ = conn.read_table("Stores", {}, {})
    s007 = next(r for r in rows if r["RowKey"] == "S007")
    assert s007["City"] == "Braga"
    assert json.loads(s007["_raw_properties"])["city"] == "lowercase-variant"


def test_include_raw_properties_false_drops_column(simulator):  # pylint: disable=unused-argument
    conn = _connector()
    opts = {"include_raw_properties": "false"}
    assert "_raw_properties" not in conn.get_table_schema("Stores", opts).fieldNames()
    rows, _ = conn.read_table("Stores", {}, opts)
    assert all("_raw_properties" not in r for r in rows)


def test_record_values_are_json_shaped(simulator):  # pylint: disable=unused-argument
    rows, _ = _connector().read_table("Products", {}, {})
    by_key = {r["RowKey"]: r for r in rows}
    assert by_key["P0005"]["Rating"] == "n/a"
    # Ints in a widened string column stay JSON ints; the framework casts them.
    assert parse_value(by_key["P0001"]["Rating"], StringType()) == "1"
    assert by_key["P0000"]["Stock"] == "3000000000"  # Int64 arrives as a string
    assert by_key["P0000"]["Timestamp"].endswith("+00:00")
    assert by_key["P0000"]["_etag"].startswith('W/"datetime')


def test_normalize_datetime_trims_to_microseconds():
    assert normalize_datetime("2026-01-05T08:00:00.1234567Z") == "2026-01-05T08:00:00.123456+00:00"
    assert normalize_datetime("2026-01-05T08:00:00Z") == "2026-01-05T08:00:00.000000+00:00"


def test_snapshot_reads_everything_by_default(simulator):  # pylint: disable=unused-argument
    rows, offset = _connector().read_table("Stores", {}, {})
    assert len(list(rows)) == len(_corpus("Stores")) and offset == {}


def test_snapshot_excludes_soft_deleted_only_when_configured(simulator):  # pylint: disable=unused-argument
    rows, _ = _connector().read_table("Stores", {}, {"soft_delete_property": "IsDeleted"})
    keys = {r["RowKey"] for r in rows}
    assert "S004" not in keys and "S009" not in keys
    assert len(keys) == len(_corpus("Stores")) - 2


def test_filter_pushdown(simulator):  # pylint: disable=unused-argument
    rows, _ = _connector().read_table("Stores", {}, {"filter": "PartitionKey eq 'south'"})
    rows = list(rows)
    assert rows and {r["PartitionKey"] for r in rows} == {"south"}


def test_cdc_spans_batches_and_terminates(simulator):  # pylint: disable=unused-argument
    conn = _connector()
    rows, calls, final = _drain(conn, "Events", TABLE_CONFIGS["Events"])
    keys = [(r["PartitionKey"], r["RowKey"]) for r in rows]
    assert len(keys) == len(set(keys)) == len(_corpus("Events"))
    assert calls >= 5  # 120 rows / 25 per batch, + the converging call
    assert set(final) == {"watermark"}


def test_cdc_mid_window_offset_resumes(simulator):  # pylint: disable=unused-argument
    conn = _connector()
    opts = TABLE_CONFIGS["Events"]
    first, offset = conn.read_table("Events", {}, opts)
    first = list(first)
    assert len(first) == 30  # 3 pages of 10 reach max_records_per_batch=25
    assert {"next_pk", "next_rk", "window_end"} <= set(offset)
    # A new instance (e.g. after a driver restart) resumes from the checkpoint.
    first_keys = {r["RowKey"] for r in first}
    rest, _, _ = _drain(_connector(), "Events", opts, start=offset)
    rest_keys = {r["RowKey"] for r in rest}
    assert len(rest_keys) == len(_corpus("Events")) - 30
    assert not first_keys & rest_keys


def test_cdc_incremental_rereads_only_lookback(simulator):  # pylint: disable=unused-argument
    conn = _connector()
    opts = {**TABLE_CONFIGS["Events"], "cursor_lookback_seconds": "0"}
    _, _, final = _drain(conn, "Events", opts)
    # Next trigger: a new instance with a later init time; nothing changed at the
    # source, so the next window is empty.
    later, _, _ = _drain(_connector(), "Events", opts, start=final)
    assert later == []
    assert "watermark" in final


def test_cdc_with_deletes_splits_upserts_and_deletes(simulator):  # pylint: disable=unused-argument
    conn = _connector()
    opts = TABLE_CONFIGS["Stores"]
    upserts, _, _ = _drain(conn, "Stores", opts)
    deletes, _, _ = _drain(conn, "Stores", opts, reader="read_table_deletes")
    assert {r["RowKey"] for r in deletes} == {"S004", "S009"}
    assert not {r["RowKey"] for r in upserts} & {"S004", "S009"}
    assert all(r["PartitionKey"] and r["Timestamp"] for r in deletes)


def test_read_table_deletes_requires_soft_delete_property(simulator):  # pylint: disable=unused-argument
    with pytest.raises(ValueError, match="soft_delete_property"):
        _connector().read_table_deletes("Stores", {}, {"ingestion_mode": "cdc_with_deletes"})


def test_connection_ingestion_modes_take_precedence(simulator):  # pylint: disable=unused-argument
    conn = _connector(ingestion_modes=json.dumps({"Stores": "cdc"}))
    meta = conn.read_table_metadata("Stores", {"ingestion_mode": "snapshot"})
    assert meta["ingestion_type"] == "cdc"
    assert conn.read_table_metadata("Products", {})["ingestion_type"] == "snapshot"
    assert conn.read_table_metadata("Events", {"ingestion_mode": "cdc"})["ingestion_type"] == "cdc"


def test_invalid_options_raise():
    with pytest.raises(ValueError, match="ingestion_modes"):
        _connector(ingestion_modes="not-json")
    with pytest.raises(ValueError, match="credential"):
        AzureTableStorageLakeflowConnect({"account_name": "x"})
    with pytest.raises(ValueError, match="account_name"):
        AzureTableStorageLakeflowConnect({"sas_token": "sv=1"})


def test_invalid_ingestion_mode(simulator):  # pylint: disable=unused-argument
    with pytest.raises(ValueError, match="ingestion_mode"):
        _connector().read_table_metadata("Stores", {"ingestion_mode": "append"})


def test_shared_key_lite_signature():
    # Shared Key Lite for the Table service signs "<x-ms-date>\n/<account>/<path>".
    key = base64.b64encode(b"0123456789abcdef").decode()
    client = TableServiceClient(account_name="acct", account_key=key)
    sig = client.shared_key_lite(
        "https://acct.table.core.windows.net/Stores()?$top=1", "Wed, 05 Jan 2026 08:00:00 GMT"
    )
    expected = _expected_sig(key, "Wed, 05 Jan 2026 08:00:00 GMT\n/acct/Stores()")
    assert sig == "SharedKeyLite acct:" + expected


def _expected_sig(key: str, string_to_sign: str) -> str:
    import hashlib  # pylint: disable=import-outside-toplevel
    import hmac  # pylint: disable=import-outside-toplevel

    digest = hmac.new(base64.b64decode(key), string_to_sign.encode(), hashlib.sha256).digest()
    return base64.b64encode(digest).decode()


def test_auth_header_precedence():
    key = base64.b64encode(b"k").decode()
    url = "https://a.table.core.windows.net/T()"
    bearer = TableServiceClient("a", account_key=key, access_token="tok")._headers(
        url, "nometadata"
    )
    assert bearer["Authorization"] == "Bearer tok"
    sas = TableServiceClient("a", sas_token="?sv=1&sig=x")._headers(url, "nometadata")
    assert "Authorization" not in sas
    shared = TableServiceClient("a", account_key=key)._headers(url, "nometadata")
    assert shared["Authorization"].startswith("SharedKeyLite a:")


def test_client_is_picklable_for_executors():
    import pickle  # pylint: disable=import-outside-toplevel

    client = TableServiceClient("a", account_key=base64.b64encode(b"k").decode())
    _ = client.session
    clone = pickle.loads(pickle.dumps(client))
    assert clone._session is None and clone.account_name == "a"  # pylint: disable=protected-access
