"""Relationship (foreign key) inference — relinfer, served by the Catalog.

One judgement (relinfer/relinfer.py), two ways to measure:

  fabric  the Ontological fabric over Bolt (ONTOLOGICAL_FABRIC_URI): SHOW COLUMN STATS and
          SHOW VALUE OVERLAP on the engine's datasources (relinfer/fabric.py). Preferred: the engine
          measures, across datasources, one statement per measurement.
  sql     the Analyzer's TABLE/COLUMN nodes of the requested datasources, measured with plain SQL
          through robo-data-fabric (DATA_FABRIC_URL, POST /api/query; relinfer/sql.py). For stacks
          without an Ontological engine, such as Robo Architect's analyzer pack.

The result has the same shape either way (relationships, unverified, rejected, junctions, tables,
options, timing, queries, ...). With ``persist`` (sql source only) the accepted relationships become
Catalog-owned ``FK`` edges marked ``description: 'inferred'``; FK edges the Analyzer declared (DDL)
or a user created are never overwritten — they are given to relinfer as already known and come back
in ``already``. Earlier inferred edges between the judged tables that this run no longer accepts
are removed.
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Tuple

import aiohttp

from graph.database import CatalogGraphDatabase
from graph.scope import ANALYZER_OWNER, CATALOG_OWNER
from integrations.data_fabric import DataFabricQueryGateway
from relinfer import fabric as relinfer_fabric
from relinfer import sql as relinfer_sql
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

REMOVE_STALE_QUERY = """
MATCH (source:TABLE)-[relationship:FK]->(target:TABLE)
WHERE source._owner = $owner AND target._owner = $owner
  AND source.datasource IN $datasources AND target.datasource IN $datasources
  AND relationship._owner = $catalog_owner AND relationship.description = $inferred
  AND NOT [source.datasource, source.schema, source.name, relationship.from_column,
           target.datasource, target.schema, target.name, relationship.to_column] IN $keep
DELETE relationship
RETURN count(*) AS removed
"""

PERSIST_QUERY = """
UNWIND $items AS item
MATCH (source:TABLE {datasource: item.from_datasource, name: item.from_table})
MATCH (target:TABLE {datasource: item.to_datasource, name: item.to_table})
WHERE source._owner = $owner AND target._owner = $owner
  AND coalesce(source.schema, '') = coalesce(item.from_schema, '')
  AND coalesce(target.schema, '') = coalesce(item.to_schema, '')
  AND NOT EXISTS {
    MATCH (source)-[declared:FK {from_column: item.from_column, to_column: item.to_column}]->(target)
    WHERE NOT (declared._owner = $catalog_owner AND declared.description = $inferred)
  }
MERGE (source)-[relationship:FK {_owner: $catalog_owner, from_column: item.from_column, to_column: item.to_column}]->(target)
SET relationship.description = $inferred,
    relationship.confidence = item.confidence,
    relationship.cardinality = item.cardinality,
    relationship.name_rule = item.name_rule,
    relationship.overlap_ratio = item.ratio,
    relationship.matched = item.matched,
    relationship.sampled = item.sampled,
    relationship.suggested_name = item.suggested_name,
    relationship.junction = item.junction,
    relationship.inferred_by = $inferred_by
RETURN count(relationship) AS persisted
"""


class InferenceUnavailable(RuntimeError):
    """The chosen way to measure is not configured or cannot be reached (HTTP 503)."""


def choose_source(requested: Optional[str]) -> str:
    """The requested source, else the Ontological fabric when configured, else SQL."""
    if requested:
        if requested not in SOURCES:
            raise BadRequest(f"unknown source {requested!r} (fabric or sql)")
        return requested
    return "fabric" if CATALOG_SETTINGS.relationship_inference.fabric_configured else "sql"


def _table_id(datasource: str, schema: Optional[str], name: str) -> str:
    return ".".join(p for p in (datasource, schema, name) if p)


def catalog_tables(rows: Iterable[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """CATALOG_TABLES_QUERY rows as the SQL adapter's tables (ids datasource.schema.table)."""
    out = []
    for r in rows:
        columns = [c for c in (r.get("columns") or []) if c and c.get("name")]
        if not r.get("name") or not columns:
            continue
        kind = str(r.get("table_type") or "").strip().lower()
        entry = {
            "table": _table_id(r.get("datasource") or "", r.get("schema"), r["name"]),
            "datasource": r.get("datasource") or "", "schema": r.get("schema") or None, "name": r["name"],
            "columns": [{"name": c["name"], "type": c.get("data_type") or "",
                         "nullable": c.get("nullable") is not False,
                         "key": bool(c.get("primary_key"))} for c in columns],
        }
        if "view" in kind:
            entry["kind"] = "materialized view" if "materialized" in kind else "view"
        elif kind:
            entry["kind"] = "table"
        out.append(entry)
    return out


def declared_pairs(rows: Iterable[Dict[str, Any]]) -> List[Tuple[str, str, str, str]]:
    return [(_table_id(r["from_datasource"] or "", r.get("from_schema"), r["from_table"]), r["from_column"],
             _table_id(r["to_datasource"] or "", r.get("to_schema"), r["to_table"]), r["to_column"])
            for r in rows if r.get("from_column") and r.get("to_column")]


def persist_items(out: Dict[str, Any]) -> List[Dict[str, Any]]:
    """The accepted relationships as PERSIST_QUERY items (unverified ones are never stored)."""
    tables = out.get("tables") or {}
    junctions = {j.get("table") for j in out.get("junctions") or []}
    items = []
    for r in out.get("relationships") or []:
        child, parent = tables.get(r["child_table"]), tables.get(r["parent_table"])
        if not child or not parent:
            continue
        ev = r.get("evidence") or {}
        items.append({
            "from_datasource": child["datasource"], "from_schema": child.get("schema"), "from_table": child["name"],
            "from_column": r["child_column"],
            "to_datasource": parent["datasource"], "to_schema": parent.get("schema"), "to_table": parent["name"],
            "to_column": r["parent_column"],
            "confidence": r.get("confidence"), "cardinality": r.get("cardinality"),
            "name_rule": ev.get("name_rule"), "ratio": ev.get("ratio"), "matched": ev.get("matched"),
            "sampled": ev.get("sampled"), "suggested_name": r.get("suggested_name"),
            "junction": r["child_table"] in junctions,
        })
    return items


async def persist_relationships(client: CatalogGraphDatabase, out: Dict[str, Any],
                                datasources: Sequence[str]) -> Dict[str, int]:
    items = persist_items(out)
    keep = [[i["from_datasource"], i["from_schema"], i["from_table"], i["from_column"],
             i["to_datasource"], i["to_schema"], i["to_table"], i["to_column"]] for i in items]
    common = {"owner": ANALYZER_OWNER, "catalog_owner": CATALOG_OWNER, "inferred": INFERRED}
    results = await client.execute_queries([
        {"query": REMOVE_STALE_QUERY, "parameters": {**common, "datasources": list(datasources), "keep": keep}},
        {"query": PERSIST_QUERY, "parameters": {**common, "items": items,
                                                "inferred_by": f"relinfer {relinfer_fabric.relinfer.__version__}"}},
    ])
    removed = int(results[0][0]["removed"]) if results and results[0] else 0
    persisted = int(results[1][0]["persisted"]) if len(results) > 1 and results[1] else 0
    return {"persisted": persisted, "removed": removed, "accepted": len(items)}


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


async def _infer_fabric(req: Dict[str, Any], options, llm) -> Dict[str, Any]:
    cfg = CATALOG_SETTINGS.relationship_inference
    if not cfg.fabric_configured:
        raise InferenceUnavailable("ONTOLOGICAL_FABRIC_URI is not set: no Ontological fabric to measure with")

    def run() -> Dict[str, Any]:
        bolt = relinfer_fabric.Bolt(cfg.fabric_uri, cfg.fabric_user, cfg.fabric_password,
                                    cfg.fabric_graph, cfg.workers)
        try:
            return relinfer_fabric.suggest(bolt, req, options=options, llm=llm, workers=cfg.workers)
        finally:
            bolt.close()

    out = await asyncio.to_thread(run)
    out["source"] = "fabric"
    return out


async def _infer_sql(req: Dict[str, Any], options, llm, *, persist: bool,
                     client: Optional[CatalogGraphDatabase] = None) -> Dict[str, Any]:
    cfg = CATALOG_SETTINGS.relationship_inference
    fabric_url = CATALOG_SETTINGS.metadata_enrichment.data_fabric_url
    if not fabric_url:
        raise InferenceUnavailable("DATA_FABRIC_URL is not set: no way to read the sources")
    datasources = [d for d in req.get("datasources") or [] if isinstance(d, str)]
    if not datasources:
        raise BadRequest("datasources: name at least one datasource (the sql source reads the Catalog's tables)")
    dialect = str(req.get("dialect") or cfg.sql_dialect).strip().lower()
    if dialect not in relinfer_sql.DIALECTS:
        dialect = relinfer_sql.normalize_dialect(dialect)

    own_client = client is None
    client = client or CatalogGraphDatabase()
    try:
        t0 = asyncio.get_running_loop().time()
        results = await client.execute_queries([
            {"query": CATALOG_TABLES_QUERY, "parameters": {"owner": ANALYZER_OWNER, "datasources": datasources,
                                                           "schema": req.get("schema") or None}},
            {"query": DECLARED_FK_QUERY, "parameters": {"owner": ANALYZER_OWNER, "datasources": datasources,
                                                        "catalog_owner": CATALOG_OWNER, "inferred": INFERRED}},
        ])
        tables = catalog_tables(results[0] if results else [])
        existing = declared_pairs(results[1] if len(results) > 1 else [])
        catalog_ms = int((asyncio.get_running_loop().time() - t0) * 1000)
        if not tables:
            raise BadRequest("no tables with columns in the Catalog for datasources " + ", ".join(datasources))

        loop = asyncio.get_running_loop()
        gateways = {ds: DataFabricQueryGateway(base_url=fabric_url, datasource=ds) for ds in datasources}
        wait = CATALOG_SETTINGS.metadata_enrichment.timeout_request * 4 + 10
        async with aiohttp.ClientSession() as session:
            if not await next(iter(gateways.values())).check_available(session):
                raise InferenceUnavailable("Data Fabric is unavailable or disconnected")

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
        if persist:
            out["persisted"] = await persist_relationships(client, out, datasources)
        return out
    finally:
        if own_client:
            await client.close()


async def infer_relationships(body: Dict[str, Any], *, api_key: str = "",
                              client: Optional[CatalogGraphDatabase] = None) -> Dict[str, Any]:
    """POST /schema/infer-relationships. BadRequest: 400; InferenceUnavailable: 503."""
    options = relinfer_fabric.request_options(body)
    source = choose_source(body.get("source"))
    persist = bool(body.get("persist"))
    if persist and source != "sql":
        raise BadRequest("persist: only the sql source writes FK edges (the Catalog's tables)")
    llm = None
    if body.get("llm"):
        key = api_key or CATALOG_SETTINGS.llm.api_key
        if key:
            llm = openai_llm(key, asyncio.get_running_loop())
    req = {k: body.get(k) for k in ("datasources", "sample", "overlap_sample", "graph", "schema", "dialect")
           if body.get(k) is not None}
    if source == "fabric":
        out = await _infer_fabric(req, options, llm)
    else:
        out = await _infer_sql(req, options, llm, persist=persist, client=client)
    return out


async def foreign_key_events(*, datasource_name: str, client: CatalogGraphDatabase):
    """enrich-metadata's FK phase: relinfer over the datasource's Catalog tables (sql source), stored."""
    yield {"event": "fk_start", "datasource": datasource_name, "source": "sql",
           "relinfer": relinfer_fabric.relinfer.__version__}
    out = await _infer_sql({"datasources": [datasource_name]}, None, None, persist=True, client=client)
    yield {
        "event": "fk_persisted",
        "fk": out["persisted"]["persisted"],
        "removed": out["persisted"]["removed"],
        "accepted": len(out["relationships"]),
        "unverified": len(out["unverified"]),
        "rejected": len(out["rejected"]),
        "checks": out["checks"],
        "queries": out["queries"],
        "timing": out["timing"],
        "notes": out.get("notes") or [],
    }
