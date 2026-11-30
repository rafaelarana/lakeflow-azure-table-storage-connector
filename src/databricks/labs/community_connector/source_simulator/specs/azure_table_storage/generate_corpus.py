"""Regenerate ``corpus/*.json`` -- synthetic Azure Table Storage tables.

Each corpus file is one table; each record is an entity exactly as the Table
service returns it with ``Accept: application/json;odata=fullmetadata``:
``odata.etag``, system properties (``PartitionKey``, ``RowKey``, ``Timestamp``)
and ``<Property>@odata.type`` annotations for the types JSON cannot express
natively (Int64, DateTime, Guid, Binary). All names and values are invented.

Tables cover the behaviours the connector has to handle:

* ``Stores`` -- every Edm type, sparse properties (online stores have no
  coordinates), a case-variant property name, and a few rows with
  ``IsDeleted=true`` (exercises ``cdc_with_deletes``).
* ``Products`` -- type drift (``Rating`` is Int32 on some entities, String on
  others) and Int32/Int64/Double mixes that must be widened.
* ``Events`` -- 120 entities across 4 partitions with spread timestamps, so
  paged, continuation-token and ``max_records_per_batch`` reads span several
  micro-batches.

Run: ``python generate_corpus.py``.
"""

from __future__ import annotations

import base64
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

BASE = datetime(2026, 1, 5, 8, 0, 0, tzinfo=timezone.utc)


def _ts(minutes: float) -> str:
    # The Table service emits 7 fractional digits; keep that shape.
    value = BASE + timedelta(minutes=minutes)
    return value.strftime("%Y-%m-%dT%H:%M:%S.%f") + "0Z"


def _entity(pk: str, rk: str, minutes: float, **props) -> dict:
    ts = _ts(minutes)
    etag = "W/\"datetime'" + ts.replace(":", "%3A") + "'\""
    out = {
        "odata.etag": etag,
        "PartitionKey": pk,
        "RowKey": rk,
        "Timestamp@odata.type": "Edm.DateTime",
        "Timestamp": ts,
    }
    for name, value in props.items():
        if isinstance(value, tuple):
            edm, raw = value
            out[f"{name}@odata.type"] = edm
            out[name] = raw
        else:
            out[name] = value
    return out


def _i64(v: int) -> tuple:
    return ("Edm.Int64", str(v))


def _dt(minutes: float) -> tuple:
    return ("Edm.DateTime", _ts(minutes))


def _guid(i: int) -> tuple:
    return ("Edm.Guid", f"00000000-0000-4000-8000-{i:012d}")


def _bin(text: str) -> tuple:
    return ("Edm.Binary", base64.b64encode(text.encode()).decode())


def stores() -> list[dict]:
    rows = []
    cities = ["Lisbon", "Porto", "Braga", "Faro", "Coimbra"]
    for i in range(12):
        region = "north" if i % 2 == 0 else "south"
        online = i % 4 == 3
        props = {
            "Name": f"Store {i:02d}",
            "City": cities[i % len(cities)],
            "OpenedOn": _dt(-60 * 24 * (100 + i)),
            "Capacity": 50 + i,
            "AreaM2": 120.5 + i,
            "RevenueCents": _i64(10_000_000_000 + i),
            "IsActive": i % 5 != 0,
            "StoreGuid": _guid(i),
            "Logo": _bin(f"logo-{i}"),
            "IsDeleted": i in (4, 9),
        }
        if online:
            props["Url"] = f"https://shop.example.com/s{i}"
        else:
            props["Latitude"] = 38.7 + i / 100
            props["Longitude"] = -9.1 - i / 100
        if i == 7:
            # Case variant of "City": Table property names are case-sensitive,
            # Delta column names are not. Survives only in _raw_properties.
            props["city"] = "lowercase-variant"
        rows.append(_entity(region, f"S{i:03d}", i * 7.5, **props))
    return rows


def products() -> list[dict]:
    rows = []
    for i in range(20):
        props = {
            "Sku": f"SKU-{i:04d}",
            "Title": f"Product {i}",
            # Int32 for most rows, Int64 for large ones -> widened to bigint.
            "Stock": _i64(3_000_000_000 + i) if i % 7 == 0 else i * 3,
            # Int32 and Double mixed -> widened to double.
            "Price": 9.99 + i if i % 3 else 10 + i,
            # Int32 on some, String on others -> widened to string.
            "Rating": "n/a" if i % 6 == 5 else i % 5,
        }
        if i % 4 == 0:
            props["Discontinued"] = True
        rows.append(_entity(f"cat{i % 3}", f"P{i:04d}", 30 + i * 3, **props))
    return rows


def events() -> list[dict]:
    rows = []
    kinds = ["view", "click", "purchase"]
    for i in range(120):
        pk = f"2026-01-0{5 + i % 4}"
        rows.append(
            _entity(
                pk,
                f"E{i:05d}",
                60 + i * 2.25,
                Kind=kinds[i % 3],
                Amount=round(1.5 * i, 2),
                Seq=_i64(i),
                OccurredAt=_dt(60 + i * 2.25),
            )
        )
    return rows


def main() -> None:
    out = Path(__file__).resolve().parent / "corpus"
    out.mkdir(exist_ok=True)
    for name, rows in (("Stores", stores()), ("Products", products()), ("Events", events())):
        rows.sort(key=lambda e: (e["PartitionKey"], e["RowKey"]))
        with open(out / f"{name}.json", "w", encoding="utf-8") as f:
            json.dump(rows, f, indent=1, ensure_ascii=False)
            f.write("\n")


if __name__ == "__main__":
    main()
