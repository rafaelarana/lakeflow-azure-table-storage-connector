# Lakeflow Community Connector: Azure Table Storage

A [Lakeflow Community Connector](https://github.com/databrickslabs/lakeflow-community-connectors)
that ingests the tables of an **Azure Storage account (Table service)** into Delta tables in Unity
Catalog, with one destination table per source table.

- **Every table in the account** is a source object (or only the ones in an optional allowlist),
  keyed by `(PartitionKey, RowKey)`.
- **Schema inference** from a sample, with Edm type widening. The full property bag is kept in a
  `_raw_properties` JSON column, so properties added later are never lost.
- **Three ingestion modes per table**:
  - `snapshot` sees hard deletes.
  - `cdc` is incremental by `Timestamp`.
  - `cdc_with_deletes` is incremental plus soft deletes via a boolean flag.
- **Auth** with an account key, a SAS token (read + list) or a **Microsoft Entra ID service
  principal** (`Storage Table Data Reader` role, no shared secret on the storage side).
- Retries with backoff on throttling (429/503, honours `Retry-After`). The only dependency is
  `requests`.

> **Status:** community connector, v0.1.1. It is **not an official Databricks product** and comes
> with no support SLA. It was validated end to end on Azure Databricks: a managed ingestion
> pipeline produced row counts that matched the source for every table. It's planned for
> contribution to the upstream `databrickslabs/lakeflow-community-connectors` repo.

## Repository layout

The paths mirror the upstream repo, so this folder can be copied into an upstream checkout, and
tools that look for `src/databricks/labs/community_connector/sources/<source>/` work against this
repo directly.

```
src/databricks/labs/community_connector/
  sources/azure_table_storage/              # connector code, connector_spec.yaml, docs
  source_simulator/specs/azure_table_storage/  # offline simulator (OData $filter + continuation) + corpus
tests/unit/sources/azure_table_storage/     # unit tests (offline, simulate mode)
wheelhouse/
  _framework/          lakeflow_community_connectors-0.1.0-py3-none-any.whl   (upstream framework)
  azure_table_storage/ lakeflow_community_connectors_azure_table_storage-0.1.1-py3-none-any.whl
examples/pipeline_spec.yaml
```

- **[Connector documentation](src/databricks/labs/community_connector/sources/azure_table_storage/README.md)**:
  connection parameters, ingestion modes, table options, type mapping, troubleshooting.
- [API notes](src/databricks/labs/community_connector/sources/azure_table_storage/azure_table_storage_api_doc.md):
  the Table service REST behaviour the connector relies on.

## Quick start: deploy with the `community-connector` CLI

Prerequisites: a Unity Catalog-enabled Databricks workspace, the Databricks CLI authenticated
(`databricks auth login`), Python 3.10+, and network access from Databricks compute to
`https://<account>.table.core.windows.net`.

```bash
# 1. Install the upstream CLI (once)
git clone https://github.com/databrickslabs/lakeflow-community-connectors.git
pip install -e lakeflow-community-connectors/tools/community_connector build

# 2. Clone this repo (prebuilt wheels included, so no build step)
git clone https://github.com/rafaelarana/lakeflow-azure-table-storage-connector.git
cd lakeflow-azure-table-storage-connector
SPEC=src/databricks/labs/community_connector/sources/azure_table_storage/connector_spec.yaml

export DATABRICKS_CONFIG_PROFILE=<your-profile>

# 3. Create the Unity Catalog connection (choose one credential type)
#    SAS token with Table service scope, permissions read + list:
community-connector create_connection azure_table_storage my_azure_tables \
  -o '{"account_name":"<account>","sas_token":"<sas>"}' --spec "$SPEC"
#    or an Entra ID service principal with "Storage Table Data Reader" on the storage account:
community-connector create_connection azure_table_storage my_azure_tables \
  -o '{"account_name":"<account>","tenant_id":"<tenant>","client_id":"<app-id>","client_secret":"<secret>"}' --spec "$SPEC"

# 4. Target schema (the CLI creates the volume for the wheels, not the schema)
databricks schemas create <schema> <catalog>

# 5. Edit examples/pipeline_spec.yaml (table names are case-sensitive), then create the pipeline
community-connector create_pipeline azure_table_storage my_azure_tables_ingest \
  -ps examples/pipeline_spec.yaml -c <catalog> -t <schema> \
  -p wheelhouse/_framework/lakeflow_community_connectors-0.1.0-py3-none-any.whl \
  -p wheelhouse/azure_table_storage/lakeflow_community_connectors_azure_table_storage-0.1.1-py3-none-any.whl

# 6. Run, inspect, change tables
community-connector run_pipeline  my_azure_tables_ingest      # add --full-refresh to reload
community-connector show_pipeline my_azure_tables_ingest
community-connector update_pipeline my_azure_tables_ingest -ps examples/pipeline_spec.yaml
```

`create_connection` validates the options against `connector_spec.yaml` and sets the required
`externalOptionsAllowList` for you. Keep secrets out of shell history, for example by reading them
from a file or a secrets manager into an environment variable.

**Alternative (UI):** in the workspace, **+ New > Add or upload data > Community connectors >
+ Add Community Connector**, and point it to this repository.

## Choosing an ingestion mode

| Mode | Captures | Source cost |
|---|---|---|
| `snapshot` (default) | Inserts, updates **and hard deletes** | Full scan every run |
| `cdc` | Inserts and updates since last run (by `Timestamp`) | Server-side scan, only changed rows transferred |
| `cdc_with_deletes` | `cdc` + rows flagged by `soft_delete_property` (`true`, `1`, `"true"`/`"1"`) are removed | As `cdc` |

Azure Table Storage has no change feed, so a hard delete leaves no trace for incremental modes.
Use `snapshot` where hard deletes matter, schedule a periodic full refresh, or have writers
soft-delete.

## Running the tests

The tests use the upstream test harness and source simulator. To run them, copy this repo's `src/`
and `tests/` into an upstream checkout:

```bash
cp -R src tests ../lakeflow-community-connectors/
cd ../lakeflow-community-connectors
pip install -e ".[dev]"
pytest tests/unit/sources/azure_table_storage
```

## License

This connector is derived from the
[Lakeflow Community Connectors](https://github.com/databrickslabs/lakeflow-community-connectors)
project and is distributed under the same [Databricks License](LICENSE) (see [NOTICE](NOTICE)).
The bundled framework wheel is the unmodified upstream build.
