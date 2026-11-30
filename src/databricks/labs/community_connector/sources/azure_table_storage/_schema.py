"""Edm type handling for Azure Table entities (JSON, odata=fullmetadata).

Table Storage is schemaless: every entity can carry different properties, and the same property
name can even hold different types in different entities. The connector infers a Spark schema
from a sample, widening conflicting types, and always keeps the full property bag in
``_raw_properties`` so nothing outside the sample is lost.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone

from pyspark.sql.types import (
    BinaryType,
    BooleanType,
    DataType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

SYSTEM_PROPERTIES = ("PartitionKey", "RowKey", "Timestamp")
ETAG_COLUMN = "_etag"
RAW_COLUMN = "_raw_properties"

_EDM_TO_SPARK: dict[str, DataType] = {
    "Edm.String": StringType(),
    "Edm.Int32": LongType(),  # widened up-front: Int32 and Int64 commonly coexist
    "Edm.Int64": LongType(),
    "Edm.Double": DoubleType(),
    "Edm.Boolean": BooleanType(),
    "Edm.DateTime": TimestampType(),
    "Edm.Guid": StringType(),
    "Edm.Binary": BinaryType(),
}
_NUMERIC_RANK = {"Edm.Int32": 0, "Edm.Int64": 1, "Edm.Double": 2}
# Column names the connector owns. A user property with one of these names (any case) gets no typed
# column; its value survives only in ``_raw_properties``.
RESERVED_COLUMNS = frozenset(n.lower() for n in (*SYSTEM_PROPERTIES, ETAG_COLUMN, RAW_COLUMN))


def property_type(entity: dict, name: str) -> str:
    annotated = entity.get(f"{name}@odata.type")
    if annotated:
        return annotated
    value = entity[name]
    if isinstance(value, bool):
        return "Edm.Boolean"
    if isinstance(value, int):
        return "Edm.Int32" if -(2**31) <= value < 2**31 else "Edm.Int64"
    if isinstance(value, float):
        return "Edm.Double"
    return "Edm.String"


def user_properties(entity: dict) -> list[str]:
    return [
        k
        for k in entity
        if "@" not in k and not k.startswith("odata.") and k not in SYSTEM_PROPERTIES
    ]


def widen(a: str | None, b: str) -> str:
    if a is None or a == b:
        return b
    if a in _NUMERIC_RANK and b in _NUMERIC_RANK:
        return a if _NUMERIC_RANK[a] > _NUMERIC_RANK[b] else b
    return "Edm.String"


def fits(column_edm: str, value_edm: str) -> bool:
    """True if a ``value_edm`` value fits a column inferred as ``column_edm``.

    It fits when the widened type maps to the same Spark type, e.g. Int64 into an
    Int32-inferred LongType column, or String into a Guid-inferred StringType column."""
    return _EDM_TO_SPARK[widen(column_edm, value_edm)] == _EDM_TO_SPARK[column_edm]


def infer_property_types(entities) -> dict[str, str]:
    types: dict[str, str] = {}
    lowered: dict[str, str] = {}
    for e in entities:
        for name in user_properties(e):
            # Delta column names are case-insensitive; Table property names are not.
            # Keep the first spelling; case-variants survive only in _raw_properties.
            if name.lower() in RESERVED_COLUMNS:
                continue
            first = lowered.setdefault(name.lower(), name)
            if first != name:
                continue
            types[name] = widen(types.get(name), property_type(e, name))
    return types


def build_schema(property_types: dict[str, str], include_raw: bool = True) -> StructType:
    fields = [
        StructField("PartitionKey", StringType(), False),
        StructField("RowKey", StringType(), False),
        StructField("Timestamp", TimestampType(), True),
        StructField(ETAG_COLUMN, StringType(), True),
    ]
    for name in sorted(property_types):
        if name.lower() in RESERVED_COLUMNS:
            continue
        fields.append(StructField(name, _EDM_TO_SPARK[property_types[name]], True))
    if include_raw:
        fields.append(StructField(RAW_COLUMN, StringType(), True))
    return StructType(fields)


def normalize_datetime(value: str) -> str:
    """Table service returns up to 7 fractional digits; Python and Spark want at most 6."""
    v = value.strip()
    if v.endswith("Z"):
        v = v[:-1]
    elif v.endswith("+00:00"):
        v = v[:-6]
    if "." in v:
        head, frac = v.split(".", 1)
        v = f"{head}.{frac[:6].ljust(6, '0')}"
    else:
        v = f"{v}.000000"
    return v + "+00:00"


def parse_datetime(value: str) -> datetime:
    return datetime.fromisoformat(normalize_datetime(value)).astimezone(timezone.utc)


def to_record(entity: dict, column_types: dict[str, str], include_raw: bool = True) -> dict:
    """Convert a fullmetadata entity into a JSON-compatible record for the framework.

    Values stay JSON-shaped (the framework casts them to the schema). DateTime values are
    normalized so the cast cannot fail on 7-digit precision. A value whose Edm type does not fit
    its inferred column (drift outside the schema sample) is set to null in the typed column and
    preserved in ``_raw_properties`` instead of failing the pipeline."""
    record: dict = {
        "PartitionKey": entity["PartitionKey"],
        "RowKey": entity["RowKey"],
        "Timestamp": normalize_datetime(entity["Timestamp"]) if entity.get("Timestamp") else None,
        ETAG_COLUMN: entity.get("odata.etag"),
    }
    raw = {}
    for name in user_properties(entity):
        value = entity[name]
        edm = property_type(entity, name) if value is not None else None
        if edm == "Edm.DateTime":
            value = normalize_datetime(value)
        raw[name] = value
        column_edm = column_types.get(name)
        if column_edm is None or name.lower() in RESERVED_COLUMNS:
            continue
        if edm is None or fits(column_edm, edm):
            if (
                _EDM_TO_SPARK[column_edm] == StringType()
                and value is not None
                and not isinstance(value, str)
            ):
                value = ("true" if value else "false") if isinstance(value, bool) else str(value)
            record[name] = value
        else:
            record[name] = None
    if include_raw:
        record[RAW_COLUMN] = json.dumps(raw, ensure_ascii=False, sort_keys=True)
    return record
