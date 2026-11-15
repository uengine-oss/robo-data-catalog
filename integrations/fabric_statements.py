"""SourceQuery for deployment variant 1 (Ontological DB alone): the source is read with fabric statements over Bolt.

Since 2026-10-27 robo-data-fabric main sends only Cypher to the engine, and the engine takes no arbitrary SQL over
Bolt except as a fabric statement. So the Catalog's SQL to ``/api/query`` was refused (G3) and discovery came back
``degraded`` with no columns and no samples (D12). In this variant the Catalog speaks the engine's own statements,
on the same Bolt it already uses for the graph (or ``ONTOLOGICAL_FABRIC_URI`` when that is set):

    SHOW DATASOURCES                       which datasources exist (availability, 404)
    SHOW TABLES FROM <ds>                  the source's relations, as ``<ds>.<table>``
    SHOW COLUMNS FROM <ds>.<table>         column, type, nullable (``key`` is a virtual node's key, not the source's)
    QUERY FABRIC WITH {datasource, max_rows} <SELECT>
                                           one read-only SELECT over the datasource's foreign tables (engine patch
                                           0010: read-only role, rolled-back subtransaction, row cap, ``truncated``)

The surface is the one ``DataFabricQueryGateway`` (variant 2, SQL over HTTP) offers, so callers take either
(``integrations.data_fabric.source_query``). Nothing here writes, and no password passes through this module.

Engine work this cannot do (noted for the engine, G5): ``SHOW TABLES`` does not say whether a source relation is a
view, and ``SHOW COLUMNS`` does not report the source's primary key. The Catalog takes both from the Analyzer's DDL
where it has them.
"""
from __future__ import annotations

import logging
import re
from dataclasses import dataclass
from typing import Any, Dict, List, Optional

from graph.connection import get_request_graph_connection
from integrations.data_fabric import (
    DataFabricDatasourceNotFoundError,
    DataFabricQueryError,
    DataFabricUnavailableError,
)
from shared.config.settings import CATALOG_SETTINGS

logger = logging.getLogger(__name__)

# the grammar takes bare names (robo-data-fabric fabric/statements.py): letters, digits, underscore
_BARE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,63}$")
_NOT_FOUND = re.compile(r"(no|unknown) datasource|datasource .{0,80}(does not exist|not found)|"
                        r"relation .{0,120} does not exist", re.IGNORECASE)


@dataclass(frozen=True)
class FabricConnection:
    uri: str
    user: str
    password: str
    database: str


def fabric_connection() -> FabricConnection:
    """``ONTOLOGICAL_FABRIC_URI`` when set, else this request's graph connection (the same Ontological)."""
    ri = CATALOG_SETTINGS.relationship_inference
    if ri.fabric_uri:
        return FabricConnection(ri.fabric_uri, ri.fabric_user, ri.fabric_password, ri.fabric_graph)
    graph = CATALOG_SETTINGS.graph_database
    request = get_request_graph_connection()
    if request is not None:
        return FabricConnection(request.uri, request.user, request.password, request.database or graph.database)
    return FabricConnection(graph.uri, graph.user, graph.password, graph.database)


_DRIVERS: Dict[tuple, Any] = {}


def _driver(conn: FabricConnection):
    from neo4j import AsyncGraphDatabase

    key = (conn.uri, conn.user, conn.password)
    driver = _DRIVERS.get(key)
    if driver is None:
        driver = _DRIVERS[key] = AsyncGraphDatabase.driver(conn.uri, auth=(conn.user, conn.password))
    return driver


async def run_statement(conn: FabricConnection, statement: str, params: Optional[dict] = None) -> List[dict]:
    """One fabric statement, auto-commit. Engine refusals and transport failures are told apart."""
    from neo4j.exceptions import Neo4jError, ServiceUnavailable, SessionExpired

    try:
        async with _driver(conn).session(database=conn.database) as session:
            result = await session.run(statement, params or {})
            return [record.data() async for record in result]
    except (ServiceUnavailable, SessionExpired, OSError) as exc:
        raise DataFabricUnavailableError(f"Ontological fabric is unreachable ({type(exc).__name__})") from exc
    except Neo4jError as exc:
        message = str(exc.message or exc)
        if _NOT_FOUND.search(message):
            raise DataFabricDatasourceNotFoundError(message[:300]) from exc
        raise DataFabricQueryError(f"fabric statement refused: {message[:300]}") from exc


def ident(name: str) -> str:
    """A name as a fabric statement takes it: bare when plain, else in backticks (as relinfer/fabric.py)."""
    return name if _BARE.fullmatch(name) else "`" + name.replace("`", "``") + "`"


def _quote_sql(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


class FabricStatementGateway:
    """Read-only access to one datasource through the Ontological fabric (variant 1)."""

    kind = "fabric"
    dialect = "postgres"   # QUERY FABRIC runs PostgreSQL over the foreign tables, whatever the source engine is

    def __init__(self, datasource: str = "", connection: Optional[FabricConnection] = None):
        if datasource and not _BARE.fullmatch(datasource):
            raise ValueError("datasource must be a bare identifier (letters, digits, underscore) for the fabric")
        self._datasource = datasource or ""
        self._conn = connection or fabric_connection()

    @property
    def datasource(self) -> str:
        return self._datasource

    @property
    def is_configured(self) -> bool:
        return bool(self._datasource)

    async def _run(self, statement: str, params: Optional[dict] = None) -> List[dict]:
        return await run_statement(self._conn, statement, params)

    async def check_available(self, session=None) -> bool:
        """The engine answers fabric statements and knows this datasource."""
        try:
            names = {str(r.get("name")) for r in await self._run("SHOW DATASOURCES")}
        except Exception as exc:  # noqa: BLE001 — a boolean probe, logged
            logger.debug("[FABRIC] unavailable | %s", type(exc).__name__)
            return False
        return not self._datasource or self._datasource in names

    async def _require_datasource(self) -> None:
        names = {str(r.get("name")) for r in await self._run("SHOW DATASOURCES")}
        if self._datasource not in names:
            raise DataFabricDatasourceNotFoundError(f"datasource not registered in the fabric ({self._datasource})")

    async def list_tables(self, session=None) -> List[str]:
        if not self.is_configured:
            raise DataFabricUnavailableError("a datasource is required")
        await self._require_datasource()
        prefix = self._datasource + "."
        names = []
        for row in await self._run(f"SHOW TABLES FROM {ident(self._datasource)}"):
            name = str(row.get("table") or "")
            if name:
                names.append(name[len(prefix):] if name.startswith(prefix) else name)
        return names

    async def table_columns(self, session, table: str) -> List[Dict[str, Any]]:
        """``SHOW COLUMNS`` — its ``key`` is a virtual node's key, so it is not passed on as the source's key."""
        rows = await self._run(f"SHOW COLUMNS FROM {ident(self._datasource)}.{ident(table)}")
        return [{"name": str(r["column"]), "type": r.get("type"), "data_type": r.get("type"),
                 "nullable": _bool(r.get("nullable")), "key": None} for r in rows]

    async def fetch_rows(self, session, sql: str, max_rows: int = 1000, max_retries: int = 1) -> List[Dict[str, Any]]:
        """``QUERY FABRIC`` — one read-only SELECT; the datasource's tables are found unqualified."""
        if not self.is_configured:
            raise DataFabricUnavailableError("a datasource is required")
        if not 1 <= max_rows <= 1000:
            raise ValueError("max_rows must be between 1 and 1000")
        text = sql.strip().rstrip(";").strip()
        if not text:
            raise ValueError("sql must not be empty")
        rows = await self._run("QUERY FABRIC WITH {datasource: $datasource, max_rows: $max_rows}\n" + text,
                               {"datasource": self._datasource, "max_rows": max_rows})
        if not rows:
            return []
        answer = rows[0]
        columns = list(answer.get("columns") or [])
        data = answer.get("rows") or []
        out = []
        for row in data:
            if not isinstance(row, (list, tuple)) or len(row) != len(columns):
                raise DataFabricQueryError("QUERY FABRIC row does not match its columns")
            out.append(dict(zip(columns, row)))
        return out

    async def sample_rows(self, session, table: str, schema: Optional[str] = None, limit: int = 5,
                          catalog: Optional[str] = None) -> List[Dict[str, Any]]:
        """First rows of a source table. The fabric imports a datasource's tables into the schema named after it,
        so the source schema (``public`` …) does not take part in the name."""
        limit = max(1, min(int(limit), 1000))
        return await self.fetch_rows(
            session, f"SELECT * FROM {_quote_sql(self._datasource)}.{_quote_sql(table)} LIMIT {limit}", max_rows=limit)

    async def relation_kinds(self, session=None) -> Optional[Dict[str, str]]:
        """Not known: SHOW TABLES has no kind column (G5 — engine work)."""
        return None


def _bool(value: Any) -> Optional[bool]:
    if isinstance(value, bool):
        return value
    if value is None:
        return None
    return str(value).strip().lower() in {"true", "t", "yes", "1"}
