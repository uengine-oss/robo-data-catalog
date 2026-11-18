"""Relationship (foreign key) inference — relinfer, served by the Catalog.

One judgement (relinfer/relinfer.py), two ways to measure, chosen by the deployment's capabilities
(``shared/config/capabilities.py``; DESIGN.md SourceStats port):

  fabric  variant 1 (Ontological DB alone, the default): the engine's own statements over Bolt —
          SHOW COLUMN STATS / SHOW VALUE OVERLAP on its datasources (relinfer/fabric.py). Bolt is
          ONTOLOGICAL_FABRIC_URI when set, else the Catalog's graph connection (the same engine).
          What the Analyzer's DDL knows and the engine does not report — which relations are views,
          declared key columns, declared FKs — goes along as hints (G5, caller side).
  sql     the Analyzer's TABLE/COLUMN nodes of the requested datasources, measured with plain SQL
          through the SourceQuery port (relinfer/sql.py): variant 2 robo-data-fabric over MindsDB
          (DATA_FABRIC_URL, POST /api/query), whose source also says which relations are views
          (information_schema); variant 1 QUERY FABRIC; variant age-fabric the fabric service og-fabric
          (DATA_FABRIC_URL + DATA_FABRIC_TOKEN, POST /api/query in PostgreSQL, views from its table listing).
          Already-known relationships are the graph's declared FK edges either way.

The result has the same shape either way (relationships, composites, unverified, composite_review,
rejected, junctions, tables, options, timing, queries, ...). With ``persist`` (either source) the
result is written to the graph by ``enrichment/fk_store.py``: accepted relationships as Catalog-owned
``FK`` edges (``inferred: true``, ``description: 'inferred'``), review entries as ``FK_CANDIDATE``.
FK edges the Analyzer declared (DDL) or a user created are never overwritten — they are given to
relinfer as already known and come back in ``already``. ``fk`` in the result is the datasources'
declared / inferred / review lists in one shape for the UI.
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Tuple

import aiohttp

from graph.database import CatalogGraphDatabase
from graph.scope import ANALYZER_OWNER, CATALOG_OWNER
from enrichment import fk_store
from integrations.data_fabric import DataFabricQueryGateway, source_query
from relinfer import fabric as relinfer_fabric
from relinfer import sql as relinfer_sql
from shared.config.capabilities import current as current_capabilities
from shared.config.settings import CATALOG_SETTINGS


logger = logging.getLogger(__name__)

INFERRED = "inferred"
SOURCES = ("fabric", "sql")
BadRequest = relinfer_fabric.BadRequest

CATALOG_TABLES_QUERY = """
MATCH (table:TABLE)
WHERE table._owner = $owner AND table.datasource IN $datasources
  AND ($schema IS NULL OR table.schema = $schema)
OPTIONAL MATCH (table)-[:HAS_COLUMN]->(column:COLUMN {_owner: $owner})
WITH table, column ORDER BY column.name
RETURN table.datasource AS datasource, table.schema AS schema, table.name AS name,
       table.table_type AS table_type,
       [c IN collect({name: column.name, data_type: column.data_type, nullable: column.nullable,
                      primary_key: column.primary_key, unique: column.unique}) WHERE c.name IS NOT NULL] AS columns
ORDER BY datasource, schema, name
"""

# FK edges that count as declared: the Analyzer's (DDL) and the ones a user made in the Catalog
DECLARED_FK_QUERY = """
MATCH (source:TABLE)-[relationship:FK]->(target:TABLE)
WHERE source._owner = $owner AND target._owner = $owner
  AND source.datasource IN $datasources AND target.datasource IN $datasources
  AND NOT (relationship._owner = $catalog_owner AND relationship.description = $inferred)
RETURN source.datasource AS from_datasource, source.schema AS from_schema, source.name AS from_table,
       relationship.from_column AS from_column,
       target.datasource AS to_datasource, target.schema AS to_schema, target.name AS to_table,
       relationship.to_column AS to_column
"""

class InferenceUnavailable(RuntimeError):
    """The chosen way to measure is not configured or cannot be reached (HTTP 503)."""


def choose_source(requested: Optional[str]) -> str:
    """The requested source, else what this deployment measures with: the engine's statements where the source
    is the Ontological fabric (``source.kind == "fabric"``), SQL through robo-data-fabric otherwise."""
    if requested:
        if requested not in SOURCES:
            raise BadRequest(f"unknown source {requested!r} (fabric or sql)")
        return requested
    return "fabric" if current_capabilities().source.kind == "fabric" else "sql"


def _table_id(datasource: str, schema: Optional[str], name: str) -> str:
    return ".".join(p for p in (datasource, schema, name) if p)


def _kind_word(raw: Any) -> Optional[str]:
    kind = str(raw or "").strip().lower()
    if not kind:
        return None
    if "view" in kind:
        return "materialized view" if "materialized" in kind else "view"
    return "table"


def catalog_tables(rows: Iterable[Dict[str, Any]], kinds: Optional[Dict[str, str]] = None) -> List[Dict[str, Any]]:
    """CATALOG_TABLES_QUERY rows as the SQL adapter's tables (ids datasource.schema.table).

    ``kinds`` (``schema.table`` or ``table``, lower case → table/view) is what the source itself says (G5): it wins
    over the Analyzer's ``table_type``, so relinfer leaves views out instead of judging them as tables."""
    out = []
    for r in rows:
        columns = [c for c in (r.get("columns") or []) if c and c.get("name")]
        if not r.get("name") or not columns:
            continue
        entry = {
            "table": _table_id(r.get("datasource") or "", r.get("schema"), r["name"]),
            "datasource": r.get("datasource") or "", "schema": r.get("schema") or None, "name": r["name"],
            "columns": [{"name": c["name"], "type": c.get("data_type") or "",
                         "nullable": c.get("nullable") is not False,
                         "key": bool(c.get("primary_key"))} for c in columns],
        }
        kind = None
        if kinds:
            kind = kinds.get(f"{r.get('schema') or ''}.{r['name']}".lower()) or kinds.get(str(r["name"]).lower())
        kind = kind or _kind_word(r.get("table_type"))
        if kind:
            entry["kind"] = kind
        out.append(entry)
    return out


def declared_pairs(rows: Iterable[Dict[str, Any]]) -> List[Tuple[str, str, str, str]]:
    return [(_table_id(r["from_datasource"] or "", r.get("from_schema"), r["from_table"]), r["from_column"],
             _table_id(r["to_datasource"] or "", r.get("to_schema"), r["to_table"]), r["to_column"])
            for r in rows if r.get("from_column") and r.get("to_column")]


def fabric_hints(table_rows: Iterable[Dict[str, Any]], fk_rows: Iterable[Dict[str, Any]]) -> Dict[str, Any]:
    """What the Analyzer's DDL knows and the engine does not report (G5): per engine table ``ds.table`` its kind
    and declared key columns, and the declared FKs (given to relinfer as already known)."""
    tables: Dict[str, Dict[str, Any]] = {}
    for r in table_rows:
        if not r.get("name"):
            continue
        hint: Dict[str, Any] = {}
        kind = _kind_word(r.get("table_type"))
        if kind and kind != "table":
            hint["kind"] = kind
        keys = [c["name"] for c in r.get("columns") or [] if c and c.get("name") and c.get("primary_key")]
        if keys:
            hint["keys"] = keys
        if hint:
            tables[f"{r.get('datasource') or ''}.{r['name']}".lower()] = hint
    existing = [[f"{r['from_datasource']}.{r['from_table']}", r["from_column"],
                 f"{r['to_datasource']}.{r['to_table']}", r["to_column"]]
                for r in fk_rows if r.get("from_column") and r.get("to_column")]
    return {"tables": tables, "existing": existing}


def fk_from_result(out: Dict[str, Any]) -> Dict[str, List[Dict[str, Any]]]:
    """The UI's three lists from relinfer's result alone (no graph write)."""
    def split(table_id: str):
        parts = table_id.split(".")
        return parts[0], (parts[1] if len(parts) == 3 else None), parts[-1]

    def rel(entry: Dict[str, Any], kind: str) -> Dict[str, Any]:
        cols = entry.get("child_columns") or [entry.get("child_column")]
        pcols = entry.get("parent_columns") or [entry.get("parent_column")]
        fd, fs, ft = split(entry["child_table"])
        td, ts, tt = split(entry["parent_table"])
        ev = entry.get("evidence") or {}
        return {"from_datasource": fd, "from_schema": fs, "from_table": ft, "from_columns": list(cols),
                "to_datasource": td, "to_schema": ts, "to_table": tt, "to_columns": list(pcols), "kind": kind,
                "confidence": entry.get("confidence"), "cardinality": entry.get("cardinality"),
                "name_rule": ev.get("name_rule"), "ratio": ev.get("ratio"), "matched": ev.get("matched"),
                "sampled": ev.get("sampled"), "composite": len(cols) > 1,
                "review": (ev.get("review") or "unverified") if kind == "review" else None,
                "alternatives": None}

    declared = [rel({"child_table": a[0], "child_column": a[1], "parent_table": a[2], "parent_column": a[3]},
                    "declared") for a in out.get("already") or []]
    inferred = [rel(e, "inferred") for e in (out.get("relationships") or []) + (out.get("composites") or [])]
    review = [rel(e, "review") for e in (out.get("unverified") or []) + (out.get("composite_review") or [])]
    return {"declared": declared, "inferred": inferred, "review": review}


async def persist_relationships(client: CatalogGraphDatabase, out: Dict[str, Any],
                                datasources: Sequence[str]) -> Dict[str, Any]:
    return await fk_store.persist(client, out, datasources,
                                  inferred_by=f"relinfer {relinfer_fabric.relinfer.__version__}")


def openai_llm(api_key: str, loop: asyncio.AbstractEventLoop) -> Callable[[str], str]:
    """relinfer's llm (called from a worker thread): one JSON answer from the Catalog's LLM."""
    from integrations.llm import create_metadata_llm_client

    client = create_metadata_llm_client(api_key)
    settings = CATALOG_SETTINGS

    async def ask(prompt: str) -> str:
        response = await client.chat.completions.create(
            model=settings.llm.model,
            messages=[{"role": "system", "content": "Answer with JSON only."}, {"role": "user", "content": prompt}],
            temperature=0,
            max_completion_tokens=1500,
            response_format={"type": "json_object"},
        )
        return response.choices[0].message.content or ""

    def llm(prompt: str) -> str:
        return asyncio.run_coroutine_threadsafe(ask(prompt), loop).result(
            timeout=settings.relationship_inference.llm_timeout)

    return llm


def _measurement_connection():
    """Bolt for the engine's statements: ``ONTOLOGICAL_FABRIC_URI`` when set, else the Catalog's own graph
    connection (variant 1: the graph store is the Ontological engine)."""
    from integrations.fabric_statements import fabric_connection

    return fabric_connection()


async def _catalog_rows(client: CatalogGraphDatabase, datasources: Sequence[str],
                        schema: Optional[str] = None) -> Tuple[List[dict], List[dict]]:
    results = await client.execute_queries([
        {"query": CATALOG_TABLES_QUERY, "parameters": {"owner": ANALYZER_OWNER, "datasources": list(datasources),
                                                       "schema": schema}},
        {"query": DECLARED_FK_QUERY, "parameters": {"owner": ANALYZER_OWNER, "datasources": list(datasources),
                                                    "catalog_owner": CATALOG_OWNER, "inferred": INFERRED}},
    ])
    return (results[0] if results else []), (results[1] if len(results) > 1 else [])


async def _infer_fabric(req: Dict[str, Any], options, llm, *, persist: bool = False,
                        client: Optional[CatalogGraphDatabase] = None) -> Dict[str, Any]:
    """The engine measures (SHOW COLUMN STATS / SHOW VALUE OVERLAP) over its datasources; what the Analyzer's DDL
    knows (views, declared keys, declared FKs) goes along as hints."""
    caps = current_capabilities()
    if caps.source.kind != "fabric" and not CATALOG_SETTINGS.relationship_inference.fabric_configured:
        raise InferenceUnavailable("ONTOLOGICAL_FABRIC_URI is not set and this deployment has no Ontological fabric "
                                   "(DEPLOY_VARIANT=neo4j-mindsdb measures with source=sql)")
    cfg = CATALOG_SETTINGS.relationship_inference
    conn = _measurement_connection()
    datasources = [d for d in req.get("datasources") or [] if isinstance(d, str)]

    own_client = client is None
    hints, hint_note = None, None
    if datasources:
        client = client or CatalogGraphDatabase()
    try:
        if client is not None and datasources:
            try:
                table_rows, fk_rows = await _catalog_rows(client, datasources)
                hints = fabric_hints(table_rows, fk_rows)
            except Exception as exc:  # the engine still measures; what the DDL would add is missing — said so
                if persist:
                    raise
                hint_note = f"the Analyzer's tables could not be read ({type(exc).__name__}): no DDL hints"

        def run() -> Dict[str, Any]:
            bolt = relinfer_fabric.Bolt(conn.uri, conn.user, conn.password, cfg.fabric_graph
                                        if cfg.fabric_configured else conn.database, cfg.workers)
            try:
                return relinfer_fabric.suggest(bolt, req, options=options, llm=llm, workers=cfg.workers, hints=hints)
            finally:
                bolt.close()

        try:
            out = await asyncio.to_thread(run)
        except relinfer_fabric.BadRequest:
            raise
        except Exception as exc:
            raise InferenceUnavailable(f"the Ontological fabric could not be measured ({type(exc).__name__}: "
                                       f"{str(exc)[:200]})") from exc
        out["source"] = "fabric"
        if hint_note:
            out.setdefault("notes", []).append(hint_note)
        out["hints"] = {"tables": len((hints or {}).get("tables") or {}),
                        "declared_fks": len((hints or {}).get("existing") or [])}
        if persist:
            if not datasources:
                raise BadRequest("persist: name the datasources whose Analyzer tables hold the edges")
            out["persisted"] = await persist_relationships(client, out, datasources)
        return out
    finally:
        if own_client and client is not None:
            await client.close()


async def _infer_sql(req: Dict[str, Any], options, llm, *, persist: bool,
                     client: Optional[CatalogGraphDatabase] = None) -> Dict[str, Any]:
    """The Analyzer's tables, measured with plain SQL through the SourceQuery port (variant 2: robo-data-fabric
    over MindsDB; variant 1: QUERY FABRIC — PostgreSQL over the foreign tables)."""
    cfg = CATALOG_SETTINGS.relationship_inference
    fabric_kind = current_capabilities().source.kind == "fabric"
    # og-fabric (variant age-fabric): one dialect, a datasource's tables unqualified in its own schema
    service_kind = current_capabilities().source.kind == "service"
    fabric_url = CATALOG_SETTINGS.metadata_enrichment.data_fabric_url
    if not fabric_kind and not fabric_url:
        raise InferenceUnavailable("DATA_FABRIC_URL is not set: no way to read the sources")
    datasources = [d for d in req.get("datasources") or [] if isinstance(d, str)]
    if not datasources:
        raise BadRequest("datasources: name at least one datasource (the sql source reads the Catalog's tables)")
    dialect = "postgres" if fabric_kind or service_kind else str(req.get("dialect") or cfg.sql_dialect).strip().lower()
    if dialect not in relinfer_sql.DIALECTS:
        dialect = relinfer_sql.normalize_dialect(dialect)

    own_client = client is None
    client = client or CatalogGraphDatabase()
    try:
        t0 = asyncio.get_running_loop().time()
        table_rows, fk_rows = await _catalog_rows(client, datasources, req.get("schema") or None)
        existing = declared_pairs(fk_rows)
        catalog_ms = int((asyncio.get_running_loop().time() - t0) * 1000)

        loop = asyncio.get_running_loop()
        gateways = {ds: (source_query(ds) if fabric_kind else DataFabricQueryGateway(base_url=fabric_url, datasource=ds))
                    for ds in datasources}
        wait = CATALOG_SETTINGS.metadata_enrichment.timeout_request * 4 + 10
        async with aiohttp.ClientSession() as session:
            if not await next(iter(gateways.values())).check_available(session):
                raise InferenceUnavailable("the source (Data Fabric) is unavailable or disconnected")
            kinds: Dict[str, str] = {}
            for gateway in gateways.values():
                kinds.update(await gateway.relation_kinds(session) or {})
            tables = catalog_tables(table_rows, kinds or None)
            discovered = False
            if not tables:
                # nothing analysed yet for these datasources: take the relations the source itself lists
                tables = await _source_tables(gateways, session, kinds)
                discovered = bool(tables)
            if fabric_kind or service_kind:  # QUERY FABRIC and og-fabric find a datasource's tables unqualified
                tables = [{**t, "schema": None} for t in tables]  # (they live in schema <ds>)
            if not tables:
                raise BadRequest("no tables with columns in the Catalog or the source for datasources "
                                 + ", ".join(datasources))

            def query(datasource: str, sql: str) -> List[Dict[str, Any]]:
                gateway = gateways[datasource]
                return asyncio.run_coroutine_threadsafe(gateway.fetch_rows(session, sql, max_rows=1000), loop).result(timeout=wait)

            source = relinfer_sql.SqlSource(query, dialect, child_rows=cfg.sql_child_rows, workers=cfg.workers)
            out = await asyncio.to_thread(
                source.suggest, tables,
                sample=min(int(req.get("sample") or cfg.sample_rows), 1000),
                overlap_sample=int(req.get("overlap_sample") or cfg.overlap_sample),
                options=options, existing=existing, llm=llm)
        out["timing"]["catalog_ms"] = catalog_ms
        out["datasources"] = datasources
        out["source"] = "sql"
        out["dialect"] = dialect
        out["relation_kinds"] = "source" if kinds else "analyzer"
        out["tables_from"] = "source" if discovered else "catalog"
        if persist:
            out["persisted"] = await persist_relationships(client, out, datasources)
        return out
    finally:
        if own_client:
            await client.close()


async def _source_tables(gateways: Dict[str, Any], session, kinds: Dict[str, str]) -> List[Dict[str, Any]]:
    """The SQL adapter's tables from the source's own listing (SourceQuery ``list_tables`` / ``table_columns``),
    for datasources the Analyzer has not described yet. Keys are not known this way (none declared)."""
    out: List[Dict[str, Any]] = []
    for ds, gateway in gateways.items():
        for name in await gateway.list_tables(session):
            schema, _, table = name.rpartition(".")
            columns = await gateway.table_columns(session, name)
            cols = [{"name": str(c.get("name") or c.get("column") or c.get("COLUMN_NAME") or ""),
                     "type": str(c.get("type") or c.get("data_type") or c.get("DATA_TYPE") or ""),
                     "nullable": c.get("nullable") is not False, "key": bool(c.get("key"))}
                    for c in columns]
            cols = [c for c in cols if c["name"]]
            if not cols:
                continue
            entry = {"table": _table_id(ds, schema or None, table), "datasource": ds, "schema": schema or None,
                     "name": table, "columns": cols}
            kind = kinds.get(f"{schema}.{table}".lower()) or kinds.get(table.lower())
            if kind:
                entry["kind"] = kind
            out.append(entry)
    return out


async def infer_relationships(body: Dict[str, Any], *, api_key: str = "",
                              client: Optional[CatalogGraphDatabase] = None) -> Dict[str, Any]:
    """POST /schema/infer-relationships. BadRequest: 400; InferenceUnavailable: 503.

    With ``persist`` the result also has ``fk`` — the datasources' declared, inferred and review lists as they now
    stand in the graph (the same shape GET /schema/inferred-relationships answers)."""
    options = relinfer_fabric.request_options(body)
    source = choose_source(body.get("source"))
    persist = bool(body.get("persist"))
    llm = None
    if body.get("llm"):
        key = api_key or CATALOG_SETTINGS.llm.api_key
        if key:
            llm = openai_llm(key, asyncio.get_running_loop())
    req = {k: body.get(k) for k in ("datasources", "sample", "overlap_sample", "graph", "schema", "dialect")
           if body.get(k) is not None}
    own_client = client is None and persist
    client = client or (CatalogGraphDatabase() if persist else None)
    try:
        if source == "fabric":
            out = await _infer_fabric(req, options, llm, persist=persist, client=client)
        else:
            out = await _infer_sql(req, options, llm, persist=persist, client=client)
        out["relinfer"] = relinfer_fabric.relinfer.__version__
        if persist:
            out["fk"] = await fk_store.read(client, req.get("datasources") or [])
        else:
            out["fk"] = fk_from_result(out)
        return out
    finally:
        if own_client and client is not None:
            await client.close()


async def foreign_key_events(*, datasource_name: str, client: CatalogGraphDatabase):
    """enrich-metadata's FK phase: relinfer over the datasource (this deployment's source), stored."""
    source = choose_source(None)
    yield {"event": "fk_start", "datasource": datasource_name, "source": source,
           "relinfer": relinfer_fabric.relinfer.__version__}
    req = {"datasources": [datasource_name]}
    if source == "fabric":
        out = await _infer_fabric(req, None, None, persist=True, client=client)
    else:
        out = await _infer_sql(req, None, None, persist=True, client=client)
    yield {
        "event": "fk_persisted",
        "fk": out["persisted"]["persisted"],
        "removed": out["persisted"]["removed"],
        "accepted": len(out["relationships"]) + len(out.get("composites") or []),
        "unverified": len(out["unverified"]) + len(out.get("composite_review") or []),
        "rejected": len(out["rejected"]),
        "checks": out["checks"],
        "queries": out["queries"],
        "timing": out["timing"],
        "notes": out.get("notes") or [],
    }
