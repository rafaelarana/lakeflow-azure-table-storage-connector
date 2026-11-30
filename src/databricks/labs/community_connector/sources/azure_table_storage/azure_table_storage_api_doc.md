# **Azure Table Storage API Documentation**

Azure Table Storage is a schemaless key/attribute store in an Azure Storage
account. Data lives in **tables**; a table holds **entities** (rows) that are
property bags keyed by `(PartitionKey, RowKey)`. The connector reads it through
the Table service REST API (OData v3, JSON).

- Service endpoint: `https://{account}.table.core.windows.net` (sovereign clouds
  use another suffix, e.g. `table.core.chinacloudapi.cn`; private endpoints and
  the Azurite emulator use a custom URL).
- API version sent by the connector: `x-ms-version: 2020-12-06`.
- Read-only: the connector only issues `GET` requests.

## **Authorization**

The service accepts four schemes; the connector supports three, selected by
which credential is present (bearer token wins, then SAS, then account key):

| Method | Connector parameter | Where it goes |
|---|---|---|
| Microsoft Entra ID (OAuth 2.0) | `access_token` (injected by the UC connection, m2m flow) | `Authorization: Bearer <token>` |
| Shared Access Signature | `sas_token` | appended to the query string |
| Shared Key Lite | `account_key` | `Authorization: SharedKeyLite <account>:<signature>` |

**Entra ID.** Token scope `https://storage.azure.com/.default`, token endpoint
`https://login.microsoftonline.com/{tenant_id}/oauth2/v2.0/token`. The
principal needs the **Storage Table Data Reader** role (or a role with
`Microsoft.Storage/storageAccounts/tableServices/tables/entities/read`). The
connector never runs the OAuth exchange: the Unity Catalog connection
(`community_oauth_flow=m2m`) mints and refreshes the token and passes it in as
`access_token`.

**SAS.** An account SAS with `ss=t` (Table service), `srt=sco`, permissions
`r` (read) and `l` (list), or a table-scoped SAS per table. Example:

```
GET https://myaccount.table.core.windows.net/Stores()?$top=1&sv=2022-11-02&ss=t&srt=sco&sp=rl&se=...&sig=...
Accept: application/json;odata=fullmetadata
x-ms-version: 2020-12-06
```

**Shared Key Lite.** For the Table service the string to sign is
`<x-ms-date>\n/<account>/<path>` (plus `?comp=<value>` when that parameter is
present; the connector never sends it). The signature is
`Base64(HMAC-SHA256(Base64Decode(account_key), UTF8(string_to_sign)))`:

```
GET https://myaccount.table.core.windows.net/Stores()?$top=1
x-ms-date: Wed, 05 Jan 2026 08:00:00 GMT
x-ms-version: 2020-12-06
Authorization: SharedKeyLite myaccount:<signature>
Accept: application/json;odata=fullmetadata
DataServiceVersion: 3.0;NetFx
MaxDataServiceVersion: 3.0;NetFx
```

(Shared Key, the full variant, is not needed: Shared Key Lite is accepted for
every Table operation.)

## **Object List**

Every table in the storage account is an object. The list is dynamic and
retrieved with **Query Tables**:

```
GET https://myaccount.table.core.windows.net/Tables
Accept: application/json;odata=nometadata
```

```json
{"value": [{"TableName": "Events"}, {"TableName": "Products"}, {"TableName": "Stores"}]}
```

Results are paged: if the response carries the header
`x-ms-continuation-NextTableName`, repeat the request with
`?NextTableName=<value>` until the header is absent. Tables are flat (no
nesting). The connector exposes all tables, or the subset in the `tables`
connection parameter.

## **Object Schema**

There is no schema API: tables are schemaless and every entity may carry a
different set of properties (up to 252 custom properties plus the 3 system
properties, at most 1 MiB per entity). The same property name can hold
different types in different entities.

The connector therefore **infers** the schema from a sample (first
`schema_sample_size`, default 1000, entities matching the table `filter`) read
with `Accept: application/json;odata=fullmetadata`, which annotates each typed
value:

```json
{
  "odata.etag": "W/\"datetime'2026-01-05T08%3A00%3A00.0000000Z'\"",
  "PartitionKey": "north", "RowKey": "S000",
  "Timestamp@odata.type": "Edm.DateTime", "Timestamp": "2026-01-05T08:00:00.0000000Z",
  "Name": "Store 00", "Capacity": 50, "AreaM2": 120.5, "IsActive": false,
  "RevenueCents@odata.type": "Edm.Int64", "RevenueCents": "10000000000",
  "OpenedOn@odata.type": "Edm.DateTime", "OpenedOn": "2025-09-27T08:00:00.0000000Z",
  "StoreGuid@odata.type": "Edm.Guid", "StoreGuid": "00000000-0000-4000-8000-000000000000",
  "Logo@odata.type": "Edm.Binary", "Logo": "bG9nby0w"
}
```

Resulting columns: `PartitionKey`, `RowKey`, `Timestamp`, `_etag`, one column
per sampled property (sorted by name), and `_raw_properties` (JSON string with
every property of the entity, so properties outside the sample, case variants
and type drift are never lost). Rules:

- Conflicting types are widened: Int32/Int64 -> bigint, any numeric + Double ->
  double, anything else -> string.
- Property names that differ only by case (allowed by the service, not by
  Delta) keep the first spelling; the others survive only in `_raw_properties`.
- A value whose type does not fit its inferred column (drift after the sample)
  is null in that column and present in `_raw_properties`.
- The schema is fixed per (table, filter, sample size); properties that appear
  later only show up in `_raw_properties` until the schema is re-inferred
  (full refresh).

## **Get Object Primary Keys**

Static: every entity is uniquely identified by `PartitionKey` + `RowKey`
(strings, each up to 1 KiB, both required). No API call is needed.

## **Object's ingestion type**

Configurable per table (table option `ingestion_mode`, or connection parameter
`ingestion_modes`):

| Mode | Behaviour |
|---|---|
| `snapshot` (default) | Full read each run; inserts, updates **and hard deletes** are reflected in the target. |
| `cdc` | Incremental by `Timestamp`; inserts and updates only. |
| `cdc_with_deletes` | `cdc` plus deletes driven by a boolean soft-delete property (`soft_delete_property`). |
| `append` | Not offered: entities are mutable. |

Cursor: `Timestamp`, a server-maintained `Edm.DateTime` (7 fractional digits)
updated on every insert, update, merge or replace; clients cannot set it.

The service has **no change feed and no tombstones**: hard-deleted entities
leave no trace, so incremental modes cannot see them. Use `snapshot`, a
periodic full refresh, or soft deletes in the writing application.

## **Read API for Data Retrieval**

**Query Entities**:

```
GET https://myaccount.table.core.windows.net/{table}()?$filter=...&$top=1000&$select=...
Accept: application/json;odata=fullmetadata
```

| Parameter | Use |
|---|---|
| `$filter` | OData v3 expression: `eq ne gt ge lt le`, `and or not`, parentheses. Literals: `'string'`, `datetime'2026-01-05T08:00:00.000000Z'`, `guid'...'`, `true`/`false`, `123`, `123L` (Int64), `1.5`. At most 15 comparisons per filter. |
| `$top` | Page size, max 1000. |
| `$select` | Projection (not used by the connector; all properties are read). |
| `NextPartitionKey`, `NextRowKey` | Continuation, copied from the previous response headers. |

```json
{
  "odata.metadata": "https://myaccount.table.core.windows.net/$metadata#Stores",
  "value": [ { "...": "entities as shown above" } ]
}
```

**Pagination.** A response may end early (1000 entities, 4 MiB, a 5-second
server time slice, or a partition/range boundary) and then carries
`x-ms-continuation-NextPartitionKey` and usually
`x-ms-continuation-NextRowKey`. A page can be **empty and still carry a
continuation**, so the client must keep following the headers until they are
absent. Results are always ordered by `(PartitionKey, RowKey)`; there is no
`$orderby`.

**Incremental reads.** `Timestamp` is not indexed, so a filter on it is
evaluated by scanning the table server-side; it saves transfer, not source
work. Because results are ordered by key, not by `Timestamp`, the connector
reads a bounded window per trigger:

```
$filter=Timestamp lt datetime'<trigger start - safety lag>'
        and Timestamp ge datetime'<last watermark - lookback>'
        [and (<user filter>)] [and (<soft_delete_property> eq true)]   -- deletes flow only
```

The window is committed (new watermark = window end) only after it is fully
read; until then the offset stores the continuation token, so a micro-batch can
stop after `max_records_per_batch` rows and the next one resumes the same
query. `cursor_lookback_seconds` (default 60) re-reads a slice before the
watermark to catch writes that became visible late; replays are idempotent
because the target is keyed by `(PartitionKey, RowKey)` and sequenced by
`Timestamp`.

**Deleted records.** Only soft deletes: `read_table_deletes` queries the same
window with `<soft_delete_property> eq true`; upsert reads drop those rows.

**Rate limits and scalability targets.** A storage account supports up to
about 20,000 transactions/s (1 KiB entities) and a single partition about
2,000 entities/s. Throttling returns `503 ServerBusy` or
`500 OperationTimedOut`; the connector retries 408/429/5xx with exponential
backoff and jitter, honours `Retry-After`, and gives up after `max_retries`
(default 6). Each request uses a 10 s connect and 60 s read timeout.

## **Field Type Mapping**

| Edm type | JSON wire form (fullmetadata) | Spark type |
|---|---|---|
| `Edm.String` | string | `StringType` |
| `Edm.Int32` | number | `LongType` (widened up-front; Int32 and Int64 commonly coexist) |
| `Edm.Int64` | string + `@odata.type` | `LongType` |
| `Edm.Double` | number (may carry `@odata.type`, e.g. for `NaN` / `Infinity`) | `DoubleType` |
| `Edm.Boolean` | `true` / `false` | `BooleanType` |
| `Edm.DateTime` | ISO 8601 string, 7 fractional digits, UTC | `TimestampType` (trimmed to microseconds) |
| `Edm.Guid` | string + `@odata.type` | `StringType` |
| `Edm.Binary` | base64 string + `@odata.type` | `BinaryType` |
| system `Timestamp` | as `Edm.DateTime` | `TimestampType` |
| `odata.etag` | string | `_etag` (`StringType`) |

Constraints: `PartitionKey`/`RowKey` cannot contain `/ \ # ?` or control
characters; property names are case-sensitive C# identifiers; strings are
UTF-16 up to 64 KiB; DateTime values range from 1601-01-01 to 9999-12-31 UTC.

## **Sources and References**

| Source | Confidence |
|---|---|
| Table service REST API reference, Query Tables and Query Entities: https://learn.microsoft.com/rest/api/storageservices/table-service-rest-api | Official docs, highest |
| Query timeout and pagination: https://learn.microsoft.com/rest/api/storageservices/query-timeout-and-pagination | Official docs, highest |
| Querying tables and entities (`$filter` syntax, literals, 15-comparison limit): https://learn.microsoft.com/rest/api/storageservices/querying-tables-and-entities | Official docs, highest |
| Payload format and Edm types: https://learn.microsoft.com/rest/api/storageservices/payload-format-for-table-service-operations | Official docs, highest |
| Understanding the Table service data model (limits, system properties): https://learn.microsoft.com/rest/api/storageservices/understanding-the-table-service-data-model | Official docs, highest |
| Authorize with Shared Key (Shared Key Lite for Table): https://learn.microsoft.com/rest/api/storageservices/authorize-with-shared-key | Official docs, highest |
| Authorize access to tables using Microsoft Entra ID: https://learn.microsoft.com/azure/storage/tables/authorize-access-azure-active-directory | Official docs, highest |
| Scalability and performance targets for Table storage: https://learn.microsoft.com/azure/storage/tables/scalability-targets | Official docs, highest |
| Pre-release version of this connector validated against a live storage account (31 contract checks through the Spark data source path, cross-checked with the Azure SDK) | Empirical, high |
| Airbyte `source-azure-table` (exists; not used as a design reference) | Community, medium |

Where empirical behaviour and documentation differed, the documented contract
was kept and the empirical behaviour handled defensively (for example, empty
pages that still carry a continuation token are followed).
