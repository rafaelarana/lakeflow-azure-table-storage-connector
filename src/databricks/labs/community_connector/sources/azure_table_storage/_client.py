"""Minimal read-only client for the Azure Table service REST API.

Uses only ``requests`` (available on every Databricks runtime) so the connector wheel has no
extra dependencies on executors. Supports three credentials, in priority order:

* ``access_token`` – Entra ID bearer token, injected by a UC COMMUNITY connection with
  ``community_oauth_flow=m2m`` (scope ``https://storage.azure.com/.default``). The token is fixed
  for the life of the client. If ``tenant_id`` / ``client_id`` / ``client_secret`` are also present,
  an expired token (HTTP 401) is re-minted once with the client-credentials flow; otherwise the 401
  is raised with an explanation.
* ``sas_token``    – account or table SAS (``sv=...&sig=...``)
* ``account_key``  – Shared Key Lite signing
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import random
import time
from datetime import datetime, timezone
from email.utils import formatdate
from typing import Iterator
from urllib.parse import quote, urlencode, urlparse

import requests
from requests.exceptions import RequestException

API_VERSION = "2020-12-06"
USER_AGENT = "lakeflow-community-connector-azure-table-storage/0.1.1"
MAX_PAGE_SIZE = 1000
RETRIABLE_STATUS = {408, 429, 500, 502, 503, 504}


class TableServiceError(RuntimeError):
    def __init__(self, status: int, message: str):
        super().__init__(f"Azure Table service returned HTTP {status}: {message}")
        self.status = status


def odata_datetime(value: datetime) -> str:
    """Render a datetime as an OData v3 literal accepted by the Table service $filter."""
    value = value.astimezone(timezone.utc)
    return "datetime'" + value.strftime("%Y-%m-%dT%H:%M:%S.%f") + "Z'"


class TableServiceClient:
    def __init__(
        self,
        account_name: str,
        account_key: str | None = None,
        sas_token: str | None = None,
        access_token: str | None = None,
        endpoint: str | None = None,
        max_retries: int = 6,
        timeout_seconds: float = 60.0,
        tenant_id: str | None = None,
        client_id: str | None = None,
        client_secret: str | None = None,
    ):
        if not account_name:
            raise ValueError("Connection option 'account_name' is required")
        if not (account_key or sas_token or access_token):
            raise ValueError(
                "No credential configured: set 'account_key', 'sas_token', or use a UC OAuth "
                "connection that injects 'access_token'"
            )
        self.account_name = account_name
        self.account_key = account_key
        self.sas_token = (sas_token or "").lstrip("?")
        self.access_token = access_token
        self.endpoint = (endpoint or f"https://{account_name}.table.core.windows.net").rstrip("/")
        self.max_retries = max_retries
        self.timeout_seconds = timeout_seconds
        self._sp = (
            (tenant_id, client_id, client_secret)
            if (tenant_id and client_id and client_secret)
            else None
        )
        self._session = None

    def __getstate__(self):
        state = self.__dict__.copy()
        state["_session"] = None
        return state

    @property
    def session(self):
        if self._session is None:
            self._session = requests.Session()
        return self._session

    # -- auth -----------------------------------------------------------------

    def _canonicalized_resource(self, url: str) -> str:
        path = urlparse(url).path or "/"
        return f"/{self.account_name}{path}"

    def shared_key_lite(self, url: str, x_ms_date: str) -> str:
        string_to_sign = f"{x_ms_date}\n{self._canonicalized_resource(url)}"
        digest = hmac.new(
            base64.b64decode(self.account_key), string_to_sign.encode("utf-8"), hashlib.sha256
        ).digest()
        return f"SharedKeyLite {self.account_name}:{base64.b64encode(digest).decode()}"

    def _headers(self, url: str, metadata: str) -> dict[str, str]:
        x_ms_date = formatdate(usegmt=True)
        headers = {
            "Accept": f"application/json;odata={metadata}",
            "x-ms-version": API_VERSION,
            "x-ms-date": x_ms_date,
            "DataServiceVersion": "3.0;NetFx",
            "MaxDataServiceVersion": "3.0;NetFx",
            "User-Agent": USER_AGENT,
        }
        if self.access_token:
            headers["Authorization"] = f"Bearer {self.access_token}"
        elif not self.sas_token:
            headers["Authorization"] = self.shared_key_lite(url, x_ms_date)
        return headers

    def _refresh_access_token(self) -> bool:
        """Mint a new Entra token (client-credentials flow). False if not configured."""
        if not self._sp:
            return False
        tenant, client, secret = self._sp
        resp = self.session.post(
            f"https://login.microsoftonline.com/{tenant}/oauth2/v2.0/token",
            data={
                "grant_type": "client_credentials",
                "client_id": client,
                "client_secret": secret,
                "scope": "https://storage.azure.com/.default",
            },
            timeout=(10, self.timeout_seconds),
        )
        if resp.status_code >= 300:
            raise TableServiceError(
                resp.status_code, f"Entra token refresh failed: {resp.text[:300]}"
            )
        self.access_token = resp.json()["access_token"]
        return True

    # -- transport ------------------------------------------------------------

    def _get(self, path: str, params: dict[str, str], metadata: str = "fullmetadata"):
        url = f"{self.endpoint}/{path}"
        query = urlencode(params, quote_via=quote, safe="$'(),")
        if self.sas_token:
            query = f"{query}&{self.sas_token}" if query else self.sas_token
        full_url = f"{url}?{query}" if query else url

        delay = 1.0
        refreshed = False
        for attempt in range(self.max_retries + 1):
            try:
                resp = self.session.get(
                    full_url,
                    headers=self._headers(url, metadata),
                    timeout=(10, self.timeout_seconds),
                )
            except RequestException as exc:  # connection reset, DNS, read timeout
                if attempt == self.max_retries:
                    raise TableServiceError(0, f"request failed after retries: {exc}") from exc
                time.sleep(delay + random.uniform(0, delay / 2))
                delay = min(delay * 2, 30)
                continue
            if resp.status_code < 300:
                return resp
            if resp.status_code == 401 and self.access_token:
                if not refreshed and self._refresh_access_token():
                    refreshed = True
                    continue
                raise TableServiceError(
                    401,
                    f"{self._error_message(resp)} (the Entra access token was rejected, "
                    "typically because it expired during a long read; the token injected by "
                    "the UC connection is fixed for the life of the reader. Restart the "
                    "update, lower max_records_per_batch, or provide tenant_id/client_id/"
                    "client_secret so the connector can re-mint it)",
                )
            if resp.status_code in RETRIABLE_STATUS and attempt < self.max_retries:
                retry_after = resp.headers.get("Retry-After")
                wait = float(retry_after) if retry_after and retry_after.isdigit() else delay
                time.sleep(wait + random.uniform(0, wait / 2))
                delay = min(delay * 2, 30)
                continue
            raise TableServiceError(resp.status_code, self._error_message(resp))
        raise TableServiceError(0, "unreachable")

    @staticmethod
    def _error_message(resp) -> str:
        try:
            err = resp.json().get("odata.error", {})
            return f"{err.get('code')}: {err.get('message', {}).get('value')}"
        except Exception:
            return resp.text[:500]

    # -- API ------------------------------------------------------------------

    def list_tables(self) -> list[str]:
        names, params = [], {}
        while True:
            resp = self._get("Tables", params, metadata="nometadata")
            names += [t["TableName"] for t in resp.json().get("value", [])]
            nxt = resp.headers.get("x-ms-continuation-NextTableName")
            if not nxt:
                return names
            params = {"NextTableName": nxt}

    def query_pages(
        self,
        table: str,
        filter_expr: str | None = None,
        select: list[str] | None = None,
        page_size: int = MAX_PAGE_SIZE,
        continuation: tuple[str, str] | None = None,
    ) -> Iterator[tuple[list[dict], tuple[str, str] | None]]:
        """Yield ``(entities, next_continuation)`` per page. ``next_continuation`` is None on the
        last page. Continuation tokens are (NextPartitionKey, NextRowKey) and are stable, so they
        can be checkpointed in a streaming offset."""
        if page_size is None or int(page_size) < 1:
            raise ValueError(f"page_size must be a positive integer, got {page_size!r}")
        params: dict[str, str] = {"$top": str(min(page_size, MAX_PAGE_SIZE))}
        if filter_expr:
            params["$filter"] = filter_expr
        if select:
            params["$select"] = ",".join(select)
        token = continuation
        while True:
            page_params = dict(params)
            if token:
                page_params["NextPartitionKey"], page_params["NextRowKey"] = token
                if not token[1]:
                    page_params.pop("NextRowKey")
            resp = self._get(f"{table}()", page_params)
            nxt_pk = resp.headers.get("x-ms-continuation-NextPartitionKey")
            nxt_rk = resp.headers.get("x-ms-continuation-NextRowKey", "")
            token = (nxt_pk, nxt_rk) if nxt_pk else None
            yield resp.json().get("value", []), token
            if token is None:
                return

    def query(
        self, table: str, filter_expr: str | None = None, limit: int | None = None
    ) -> Iterator[dict]:
        """Yield entities; ``limit=None`` = all, ``limit=0`` = none (no request is sent)."""
        if limit is not None and limit < 0:
            raise ValueError(f"limit must be >= 0 or None, got {limit!r}")
        if limit == 0:
            return
        seen = 0
        page_size = min(limit, MAX_PAGE_SIZE) if limit is not None else MAX_PAGE_SIZE
        for entities, _ in self.query_pages(table, filter_expr, page_size=page_size):
            for e in entities:
                yield e
                seen += 1
                if limit is not None and seen >= limit:
                    return
