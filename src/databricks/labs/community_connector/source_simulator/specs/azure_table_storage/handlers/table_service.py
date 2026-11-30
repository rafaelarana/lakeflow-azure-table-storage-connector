"""Custom simulator handlers for the Azure Table service REST API.

Two endpoints:

* ``GET /Tables`` -- Query Tables. Returns every corpus file stem as a table,
  paged with the ``x-ms-continuation-NextTableName`` header.
* ``GET /{table}()`` -- Query Entities. Implements just enough of the Table
  service semantics to exercise the connector:

  - ``$filter``: OData v3 boolean expressions -- comparisons
    (``eq ne gt ge lt le``) on a property against a literal, joined with
    ``and`` / ``or``, ``not``, and parentheses. Literals: ``'string'``
    (``''`` escape), ``datetime'...'``, ``guid'...'``, ``true``/``false``,
    integers (optional ``L`` suffix) and doubles. Comparisons on a property
    an entity lacks are false, as in the real service.
  - ``$top``: page size, capped at 1000 like the real service.
  - ``$select``: projection (system properties always kept).
  - Continuation: rows are served in ``(PartitionKey, RowKey)`` order; when a
    page does not exhaust the result, ``x-ms-continuation-NextPartitionKey`` /
    ``-NextRowKey`` point at the next row, and the request parameters
    ``NextPartitionKey`` / ``NextRowKey`` resume from it.

Unknown tables return the service's ``404 TableNotFound`` error body.
"""

from __future__ import annotations

import json
import re
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Optional, Tuple
from urllib.parse import parse_qs, unquote, urlsplit

from requests.models import PreparedRequest, Response

from databricks.labs.community_connector.source_simulator.cassette import ResponseRecord
from databricks.labs.community_connector.source_simulator.interceptor import (
    response_from_record,
)

_MAX_PAGE = 1000
_TABLES_PAGE = 2  # small, so the NextTableName continuation is exercised
_SYSTEM = ("PartitionKey", "RowKey", "Timestamp")


# ---------------------------------------------------------------------------
# Endpoints
# ---------------------------------------------------------------------------


def serve_tables(prep: PreparedRequest, spec: Any, corpus: Any) -> Response:  # noqa: ARG001
    query = _query(prep)
    names = sorted(corpus.tables)
    start = 0
    if "NextTableName" in query:
        start = names.index(query["NextTableName"]) if query["NextTableName"] in names else 0
    page = names[start : start + _TABLES_PAGE]
    headers = {}
    if start + _TABLES_PAGE < len(names):
        headers["x-ms-continuation-NextTableName"] = names[start + _TABLES_PAGE]
    return _json(prep, {"value": [{"TableName": n} for n in page]}, headers)


def serve_entities(prep: PreparedRequest, spec: Any, corpus: Any) -> Response:  # noqa: ARG001
    path = unquote(urlsplit(prep.url or "").path)
    table = path.rstrip("/").rsplit("/", 1)[-1]
    table = table[:-2] if table.endswith("()") else table
    rows = corpus.get(table)
    if rows is None:
        return _error(prep, 404, "TableNotFound", "The table specified does not exist.")

    query = _query(prep)
    rows = sorted(rows, key=lambda e: (e["PartitionKey"], e["RowKey"]))
    if query.get("$filter"):
        try:
            predicate = _parse_filter(query["$filter"])
        except ValueError as exc:
            return _error(prep, 400, "InvalidInput", str(exc))
        rows = [e for e in rows if predicate(e)]

    if "NextPartitionKey" in query:
        token = (query["NextPartitionKey"], query.get("NextRowKey", ""))
        rows = [e for e in rows if (e["PartitionKey"], e["RowKey"]) >= token]

    top = min(int(query.get("$top", _MAX_PAGE)), _MAX_PAGE)
    page, rest = rows[:top], rows[top:]
    if query.get("$select"):
        wanted = {c.strip() for c in query["$select"].split(",")} | set(_SYSTEM)
        page = [_project(e, wanted) for e in page]

    headers = {}
    if rest:
        headers["x-ms-continuation-NextPartitionKey"] = rest[0]["PartitionKey"]
        headers["x-ms-continuation-NextRowKey"] = rest[0]["RowKey"]
    body = {"odata.metadata": f"https://sim/$metadata#{table}", "value": page}
    return _json(prep, body, headers)


# ---------------------------------------------------------------------------
# $filter: tokenizer + recursive-descent parser -> predicate
# ---------------------------------------------------------------------------

_TOKEN_RE = re.compile(
    r"\s*(?:"
    r"(?P<lparen>\()|(?P<rparen>\))"
    r"|(?P<datetime>datetime'[^']*')"
    r"|(?P<guid>guid'[^']*')"
    r"|(?P<string>'(?:''|[^'])*')"
    r"|(?P<number>-?\d+(?:\.\d+)?(?:[eE][-+]?\d+)?L?)"
    r"|(?P<word>[A-Za-z_][A-Za-z0-9_]*)"
    r")"
)
_OPS = {
    "eq": lambda a, b: a == b,
    "ne": lambda a, b: a != b,
    "gt": lambda a, b: a > b,
    "ge": lambda a, b: a >= b,
    "lt": lambda a, b: a < b,
    "le": lambda a, b: a <= b,
}
Predicate = Callable[[Dict[str, Any]], bool]


def _tokenize(expr: str) -> List[Tuple[str, str]]:
    tokens, pos = [], 0
    while pos < len(expr):
        if expr[pos:].strip() == "":
            break
        m = _TOKEN_RE.match(expr, pos)
        if not m or m.end() == pos:
            raise ValueError(f"Invalid $filter near: {expr[pos : pos + 30]!r}")
        kind = m.lastgroup or ""
        tokens.append((kind, m.group(kind)))
        pos = m.end()
    return tokens


def _parse_filter(expr: str) -> Predicate:
    tokens = _tokenize(expr)
    pos = 0

    def peek() -> Optional[Tuple[str, str]]:
        return tokens[pos] if pos < len(tokens) else None

    def take() -> Tuple[str, str]:
        nonlocal pos
        if pos >= len(tokens):
            raise ValueError("Unexpected end of $filter")
        pos += 1
        return tokens[pos - 1]

    def is_word(tok, *words) -> bool:
        return tok is not None and tok[0] == "word" and tok[1].lower() in words

    def parse_or() -> Predicate:
        terms = [parse_and()]
        while is_word(peek(), "or"):
            take()
            terms.append(parse_and())
        return terms[0] if len(terms) == 1 else lambda e: any(t(e) for t in terms)

    def parse_and() -> Predicate:
        terms = [parse_not()]
        while is_word(peek(), "and"):
            take()
            terms.append(parse_not())
        return terms[0] if len(terms) == 1 else lambda e: all(t(e) for t in terms)

    def parse_not() -> Predicate:
        if is_word(peek(), "not"):
            take()
            inner = parse_not()
            return lambda e: not inner(e)
        return parse_atom()

    def parse_atom() -> Predicate:
        tok = take()
        if tok[0] == "lparen":
            inner = parse_or()
            if take()[0] != "rparen":
                raise ValueError("Unbalanced parentheses in $filter")
            return inner
        if tok[0] != "word":
            raise ValueError(f"Expected a property name, got {tok[1]!r}")
        prop = tok[1]
        op = take()
        if op[0] != "word" or op[1].lower() not in _OPS:
            raise ValueError(f"Unsupported operator {op[1]!r}")
        literal = _literal(take())
        compare = _OPS[op[1].lower()]

        def predicate(entity: Dict[str, Any]) -> bool:
            if prop not in entity or entity[prop] is None:
                return False
            value = _typed(entity, prop)
            try:
                return compare(value, literal)
            except TypeError:
                return False

        return predicate

    pred = parse_or()
    if pos != len(tokens):
        raise ValueError(f"Unexpected token {tokens[pos][1]!r} in $filter")
    return pred


def _literal(tok: Tuple[str, str]) -> Any:
    kind, text = tok
    if kind == "string":
        return text[1:-1].replace("''", "'")
    if kind == "datetime":
        return _parse_dt(text[len("datetime'") : -1])
    if kind == "guid":
        return text[len("guid'") : -1].lower()
    if kind == "number":
        text = text.rstrip("L")
        return float(text) if any(c in text for c in ".eE") else int(text)
    if kind == "word" and text.lower() in ("true", "false"):
        return text.lower() == "true"
    raise ValueError(f"Unsupported literal {text!r}")


def _typed(entity: Dict[str, Any], prop: str) -> Any:
    value = entity[prop]
    edm = entity.get(f"{prop}@odata.type")
    if edm == "Edm.DateTime":
        return _parse_dt(value)
    if edm == "Edm.Int64":
        return int(value)
    if edm == "Edm.Guid":
        return str(value).lower()
    return value


def _parse_dt(text: str) -> datetime:
    v = text.strip().rstrip("Z")
    if "." in v:
        head, frac = v.split(".", 1)
        v = f"{head}.{frac[:6].ljust(6, '0')}"
    return datetime.fromisoformat(v).replace(tzinfo=timezone.utc)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _query(prep: PreparedRequest) -> Dict[str, str]:
    parsed = urlsplit(prep.url or "")
    return {k: v[-1] for k, v in parse_qs(parsed.query, keep_blank_values=True).items()}


def _project(entity: Dict[str, Any], wanted: set) -> Dict[str, Any]:
    out = {}
    for key, value in entity.items():
        base = key.split("@", 1)[0]
        if key.startswith("odata.") or base in wanted:
            out[key] = value
    return out


def _json(prep: PreparedRequest, body: Any, headers: Dict[str, str]) -> Response:
    rec = ResponseRecord(
        status_code=200,
        headers={"Content-Type": "application/json;odata=fullmetadata;charset=utf-8", **headers},
        body_text=json.dumps(body, ensure_ascii=False),
        body_b64=None,
        encoding="utf-8",
        url=prep.url,
    )
    return response_from_record(rec, prep)


def _error(prep: PreparedRequest, status: int, code: str, message: str) -> Response:
    body = {"odata.error": {"code": code, "message": {"lang": "en-US", "value": message}}}
    rec = ResponseRecord(
        status_code=status,
        headers={"Content-Type": "application/json;odata=minimalmetadata;charset=utf-8"},
        body_text=json.dumps(body),
        body_b64=None,
        encoding="utf-8",
        url=prep.url,
    )
    return response_from_record(rec, prep)
