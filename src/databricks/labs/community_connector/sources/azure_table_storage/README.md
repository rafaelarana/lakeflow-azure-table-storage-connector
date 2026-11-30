# Lakeflow Azure Table Storage Community Connector

This documentation provides setup instructions and reference information for the Azure Table
Storage source connector. It ingests the tables of an Azure Storage account (Table service) into
Delta tables, one destination table per source table.

## Prerequisites

- An Azure Storage account with the Table service (general-purpose v2 or v1).
- Network access from Databricks serverless or classic compute to
  `https://<account>.table.core.windows.net` (or your private endpoint / custom endpoint).
- One of the following credentials:
  - a **storage account access key**,
  - a **SAS token** with Table service scope and read (`r`) + list (`l`) permissions, or
  - a **Microsoft Entra ID service principal** with the **Storage Table Data Reader** role on the
    storage account (recommended for production: no shared secret on the storage side, scoped
    read-only access).

## Setup

### Required Connection Parameters

Common parameters (all authentication methods):

| Name | Type | Required | Description | Example |
|---|---|---|---|---|
| `account_name` | string | Yes | Storage account name. | `mystorageacct` |
| `endpoint` | string | No | Override the Table service URL (sovereign clouds, private endpoint DNS, Azurite emulator). Defaults to `https://<account_name>.table.core.windows.net`. | `https://mystorageacct.table.core.chinacloudapi.cn` |
| `tables` | string | No | Comma-separated allowlist of tables to expose. Defaults to every table in the account. | `Stores,Products` |
| `ingestion_modes` | string | No | JSON object mapping tables to `snapshot`, `cdc` or `cdc_with_deletes`. Takes precedence over the table-level `ingestion_mode` option. Use it when your pipeline runtime does not pass per-table options to the metadata call. | `{"Events": "cdc"}` |
| `max_retries` | string | No | Retries for throttling (429/503) and transient errors, with exponential backoff that honours `Retry-After`. Default `6`. | `6` |
| `cursor_safety_lag_seconds` | string | No | Incremental reads stop at trigger start minus this lag, to absorb clock skew. Default `5`. | `5` |
| `cursor_refresh_seconds` | string | No | **Continuous / processingTime pipelines only.** The incremental upper bound is fixed when the reader starts, which is right for triggered runs. With a long-lived reader, set this so the bound moves to now − lag once the current one is fully read and at least this many seconds have passed. Default `0` (fixed). Keep `0` for triggered pipelines so they terminate. | `60` |
| `externalOptionsAllowList` | string | **Yes** | Must be set to the list below so the table options reach the connector. | see below |

Authentication, choose **one**:

| Method | Parameters |
|---|---|
| Account key | `account_key` (secret): key1 or key2 from the portal. |
| SAS token | `sas_token` (secret): the query string starting with `sv=`, with or without the leading `?`. |
| Service principal (Entra ID) | `tenant_id`, `client_id`, `client_secret` (secret). The connection obtains and refreshes the access token automatically; you never paste a token. |

`externalOptionsAllowList` is a required connection option and must be set to:

```
ingestion_mode,filter,page_size,max_records_per_batch,schema_sample_size,include_raw_properties,soft_delete_property,cursor_lookback_seconds
```

### Obtaining the credentials

- **Account key**: Azure portal > Storage account > *Security + networking* > *Access keys*, or
  `az storage account keys list -n <account> -g <resource-group> --query "[0].value" -o tsv`.
- **SAS token**: portal > *Shared access signature*: allowed services *Table*, resource types
  *Service, Container, Object*, permissions *Read, List*; or
  `az storage account generate-sas --account-name <account> --services t --resource-types sco --permissions rl --expiry <date> -o tsv`.
  Plan for rotation before the expiry date.
- **Service principal**: register an app in Microsoft Entra ID (*App registrations* > *New
  registration*), create a client secret under *Certificates & secrets*, then grant it the role:
  `az role assignment create --assignee <client-id> --role "Storage Table Data Reader" --scope <storage-account-resource-id>`.
  Role assignments can take a few minutes to propagate.

### Create a Unity Catalog Connection

A Unity Catalog connection for this connector can be created in two ways via the UI:

1. Follow the Lakeflow Community Connector UI flow from the "Add Data" page.
2. Select any existing Lakeflow Community Connector connection for this source or create a new one.
3. Set `externalOptionsAllowList` to the list above.

The connection can also be created with the standard Unity Catalog API (connection type
`COMMUNITY`).

## Supported Objects

Every table in the storage account (or in the `tables` allowlist) is a source object, under its
exact, case-sensitive table name. The list is discovered at runtime with the Query Tables API.

- **Primary key**: `PartitionKey`, `RowKey` (always).
- **Cursor**: `Timestamp`, maintained by the service on every write.
- **Schema**: Table Storage is schemaless, so columns are inferred from a sample of entities
  (`schema_sample_size`, default 1000). Every table has:

| Column | Description |
|---|---|
| `PartitionKey`, `RowKey` | Entity key (non-null strings). |
| `Timestamp` | Last-modified time, UTC. |
| `_etag` | Entity ETag. |
| one column per sampled property | Typed per the mapping below. |
| `_raw_properties` | JSON string with **all** properties of the entity. Captures properties added after the schema was inferred, case-variant names and values that do not fit their column. Disable with `include_raw_properties=false`. |

### Ingestion modes

Set per table with `ingestion_mode` (or on the connection with `ingestion_modes`):

| Mode | What it captures | Cost on the source |
|---|---|---|
| `snapshot` (default) | Inserts, updates **and hard deletes** (the full table is compared every run). | Full scan every run. |
| `cdc` | Inserts and updates since the last run, by `Timestamp`. | Still a server-side scan (`Timestamp` is not indexed), but only changed rows are transferred and merged. |
| `cdc_with_deletes` | `cdc` plus deletes flagged by a soft-delete property (`soft_delete_property`, e.g. `IsDeleted`). A row is deleted when the property is boolean `true`, the integer `1` (Int32/Int64) or the string `"true"`/`"True"`/`"TRUE"`/`"1"`. Flagged rows are removed from the target. | As `cdc`. |

**Hard deletes.** Table Storage has no change feed: an entity deleted with *Delete Entity* leaves no
trace, so `cdc` and `cdc_with_deletes` never see it. Use `snapshot` for tables where hard deletes
matter, run a periodic full refresh, or have the writing application soft-delete.

## Table Configurations

### Source & Destination

These are set directly under each `table` object in the pipeline spec:

| Option | Required | Description |
|---|---|---|
| `source_table` | Yes | Table name in the source system |
| `destination_catalog` | No | Target catalog (defaults to pipeline's default) |
| `destination_schema` | No | Target schema (defaults to pipeline's default) |
| `destination_table` | No | Target table name (defaults to `source_table`) |

### Common `table_configuration` options

These are set inside the `table_configuration` map alongside any source-specific options:

| Option | Required | Description |
|---|---|---|
| `scd_type` | No | `SCD_TYPE_1` (default) or `SCD_TYPE_2`. Only applicable to tables with CDC or SNAPSHOT ingestion mode; APPEND_ONLY tables do not support this option. |
| `primary_keys` | No | List of columns to override the connector's default primary keys |
| `sequence_by` | No | Column used to order records for SCD Type 2 change tracking |
| `cluster_by` | No | List of columns to cluster the destination Delta table by (Liquid Clustering). Consumed by the pipeline; not forwarded to the source. |

### Azure Table Storage `table_configuration` options

| Option | Default | Description |
|---|---|---|
| `ingestion_mode` | `snapshot` | `snapshot`, `cdc` or `cdc_with_deletes`. |
| `soft_delete_property` | none | Property marking soft-deleted entities (boolean `true`, `1`, or `"true"`/`"1"`; see `cdc_with_deletes`). Required for `cdc_with_deletes`; with `snapshot` it excludes flagged rows. |
| `filter` | none | OData `$filter` pushed to the service, e.g. `PartitionKey eq 'ES'`. Also scopes schema inference. |
| `schema_sample_size` | `1000` | Entities sampled to infer the schema. `0` skips inference: only the system columns and `_raw_properties`. |
| `include_raw_properties` | `true` | Add the `_raw_properties` JSON column. |
| `max_records_per_batch` | `10000` | Upper bound (page granularity) of rows per micro-batch for incremental reads. |
| `page_size` | `1000` | Entities per request (`$top`, 1–1000). |
| `cursor_lookback_seconds` | `60` | Incremental reads re-read this slice before the last watermark, to catch late-visible writes. Replays are idempotent. |

## Data Type Mapping

| Azure Table (Edm) type | Databricks type | Notes |
|---|---|---|
| `Edm.String` | `STRING` | |
| `Edm.Int32` | `BIGINT` | Widened up-front so Int32 and Int64 can coexist. |
| `Edm.Int64` | `BIGINT` | |
| `Edm.Double` | `DOUBLE` | |
| `Edm.Boolean` | `BOOLEAN` | |
| `Edm.DateTime` | `TIMESTAMP` | UTC; the service's 7 fractional digits are truncated to microseconds. |
| `Edm.Guid` | `STRING` | |
| `Edm.Binary` | `BINARY` | |

When the same property has different types across entities, the column is widened: integer types
to `BIGINT`, integer + double to `DOUBLE`, anything else to `STRING`. Property names that differ
only by case (allowed by Table Storage, not by Delta) keep the first spelling as a column; the
others are only in `_raw_properties`.

## How to Run

### Step 1: Clone/Copy the Source Connector Code

Follow the Lakeflow Community Connector UI, which will guide you through setting up a pipeline
using the selected source connector code.

### Step 2: Configure Your Pipeline

1. Update the `pipeline_spec` in the main pipeline file (e.g., `ingest.py`).
2. Configure each table. Example: a reference table as snapshot, a large log table incrementally,
   and a table whose writers soft-delete:

```json
{
  "pipeline_spec": {
    "connection_name": "my_azure_tables",
    "object": [
      {"table": {"source_table": "Stores"}},
      {
        "table": {
          "source_table": "Events",
          "table_configuration": {
            "ingestion_mode": "cdc",
            "filter": "PartitionKey ge '2026-01'",
            "max_records_per_batch": "50000"
          }
        }
      },
      {
        "table": {
          "source_table": "Products",
          "table_configuration": {
            "ingestion_mode": "cdc_with_deletes",
            "soft_delete_property": "IsDeleted"
          }
        }
      }
    ]
  }
}
```

3. (Optional) Customize the source connector code if needed for special use cases.

### Step 3: Run and Schedule the Pipeline

#### Best Practices

- **Start small**: begin with a `tables` allowlist or a `filter`, check the inferred schema, then
  widen.
- **Pick the mode per table**: `snapshot` for small and medium reference tables (it is the only mode
  that sees hard deletes); `cdc` for large tables where only a small fraction changes per run.
- **Mind the scan cost**: every run of every mode scans the table on the service side. For very
  large tables, prefer a less frequent schedule or a `PartitionKey` filter.
- **Throttling**: a storage account serves about 20,000 entities/s and a single partition about
  2,000/s. The connector backs off on `503 ServerBusy`; schedule heavy syncs away from peak
  application traffic.
- **Schema changes**: new properties land in `_raw_properties` until the schema is re-inferred by a
  full refresh of that table.

#### Troubleshooting

| Symptom | Cause / fix |
|---|---|
| `HTTP 403: AuthenticationFailed` | Wrong account key, expired SAS, or clock skew. Regenerate the credential. |
| `HTTP 403: AuthorizationPermissionMismatch` | The service principal lacks **Storage Table Data Reader** on the account, or the role has not propagated yet. |
| `HTTP 404: TableNotFound` | Table name is case-sensitive; check `tables` and `source_table`. |
| `request failed after retries` | Network path blocked (firewall, private endpoint DNS) or sustained throttling. Check the storage account networking rules for Databricks egress. |
| `HTTP 401` mentioning an expired token | A service-principal read outlived the Entra token (~60–90 min), which the UC connection injects once per reader. Restart the update or lower `max_records_per_batch`. If `tenant_id`/`client_id`/`client_secret` reach the connector, it re-mints the token once by itself. |
| A column is always null | The property changed to an incompatible type after the schema sample (e.g. a number in a boolean column); the value is in `_raw_properties`. Raise `schema_sample_size` and full-refresh, or read it from the JSON. |
| Deleted rows still in the target | Hard deletes in a `cdc` table. Use `snapshot`, soft deletes, or a full refresh. |

## References

- Table service REST API: https://learn.microsoft.com/rest/api/storageservices/table-service-rest-api
- Querying tables and entities: https://learn.microsoft.com/rest/api/storageservices/querying-tables-and-entities
- Query timeout and pagination: https://learn.microsoft.com/rest/api/storageservices/query-timeout-and-pagination
- Authorize access to tables with Microsoft Entra ID: https://learn.microsoft.com/azure/storage/tables/authorize-access-azure-active-directory
- Scalability targets for Table storage: https://learn.microsoft.com/azure/storage/tables/scalability-targets
