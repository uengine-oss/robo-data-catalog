"""Variant age-fabric: Apache AGE behind the Bolt gateway (agent ``age-bolt``) + the fabric service og-fabric.

No graph, no og-fabric: a small aiohttp server stands in for og-fabric (the paths and answer shapes of
og-fabric's contracts/openapi.yaml, a service token it checks, SQL run on SQLite files standing in for the
sources' foreign tables). The real DataFabricQueryGateway talks to it, so the token, the relation kinds from
the table listing and the unqualified table names are what goes over the wire.

The default paths (variant ontological / neo4j-mindsdb, no token) are checked to stay as they were.
"""
from __future__ import annotations

import dataclasses
import json
import os
import tempfile
import unittest
from unittest import mock

import aiohttp
from aiohttp import web

import enrichment.relationships as relationships
import integrations.data_fabric as data_fabric
from integrations.data_fabric import DataFabricQueryGateway
from relinfer.test_relinfer import erp_db, run
from relinfer.test_sql import SqliteSources
from shared.config import capabilities
from shared.config.settings import (
    CATALOG_SETTINGS,
    VARIANTS,
    DeploymentSettings,
    MetadataEnrichmentSettings,
    RelationshipInferenceSettings,
)
from tests.unit.test_relationship_inference_api import FakeGraph, pairs

TOKEN = "svc-token-0123456789abcdef"


def variant(name):
    return mock.patch.object(capabilities, "_CURRENT", capabilities.unprobed(name))


class FabricStandIn:
    """og-fabric over HTTP: capabilities, status, table listing (with kind), schema, query — and its token check."""

    def __init__(self, src: SqliteSources | None = None, *, token: str = TOKEN, kinds=None, capabilities_status=200,
                 capabilities_body=None):
        self.src, self.token, self.kinds = src, token, dict(kinds or {})
        self.capabilities_status = capabilities_status
        self.capabilities_body = capabilities_body or {
            "kind": "service", "backend": "og_fabric", "available": True, "dialect": "postgres",
            "version": {"extension": "0.1.0", "service": "0.1.0"}}
        self.seen: list[tuple[str, str, str | None]] = []   # (method, path, authorization)
        self.queries: list[tuple[str, str]] = []
        self.runner = None
        self.url = ""

    def _auth(self, request) -> bool:
        if not self.token:   # robo-data-fabric: no authentication
            return True
        return request.headers.get("Authorization") == f"Bearer {self.token}"

    async def _handle(self, request: web.Request):
        self.seen.append((request.method, request.path, request.headers.get("Authorization")))
        if not self._auth(request):
            return web.json_response({"detail": "a service token is needed", "error": {"code": "unauthorized"}},
                                     status=401)
        path = request.path
        if path == "/api/capabilities":
            if self.capabilities_status != 200:
                return web.json_response({"detail": "no"}, status=self.capabilities_status)
            return web.json_response(self.capabilities_body)
        if path == "/api/query/status":
            return web.json_response({"connected": True, "version": "0.1.0", "error": None})
        if path == "/api/query":
            body = await request.json()
            ds, sql = body["datasource"], body["query"]
            self.queries.append((ds, sql))
            try:
                rows = self.src.query(ds, sql)[: int(body.get("max_rows") or 1000)]
            except Exception as exc:  # noqa: BLE001 — og-fabric answers a failed statement with 4xx
                return web.json_response({"detail": str(exc), "error": {"code": "undefined_table"}}, status=400)
            cols = list(rows[0].keys()) if rows else []
            data = [[r[c] for c in cols] for r in rows]
            return web.json_response({"columns": cols, "rows": data, "data": data, "type": "table",
                                      "row_count": len(data), "truncated": False})
        parts = path.strip("/").split("/")
        if parts[:2] == ["api", "datasources"] and len(parts) == 4 and parts[3] == "tables":
            ds = parts[2]
            names = sorted({t.split(".", 1)[1] for t in self.src_tables() if t.split(".")[0] == ds})
            return web.json_response({"tables": [{"name": n, "qualified": f"{ds}.{n}", "kind": self.kinds.get(n, "table"),
                                                  "primary_key": None, "columns": None} for n in names]})
        return web.json_response({"detail": "not found"}, status=404)

    def src_tables(self):
        return list(self.db.tables) if getattr(self, "db", None) else []

    async def __aenter__(self):
        app = web.Application()
        app.router.add_route("*", "/{tail:.*}", self._handle)
        self.runner = web.AppRunner(app)
        await self.runner.setup()
        site = web.TCPSite(self.runner, "127.0.0.1", 0)
        await site.start()
        port = site._server.sockets[0].getsockname()[1]
        self.url = f"http://127.0.0.1:{port}"
        return self

    async def __aexit__(self, *exc):
        await self.runner.cleanup()


def settings_with(url: str, token: str = TOKEN, variant_name: str = "age-fabric", **inference):
    return dataclasses.replace(
        CATALOG_SETTINGS,
        metadata_enrichment=dataclasses.replace(MetadataEnrichmentSettings(), data_fabric_url=url,
                                                data_fabric_token=token),
        relationship_inference=RelationshipInferenceSettings(**inference),
        deployment=dataclasses.replace(DeploymentSettings(), variant=variant_name),
    )


class SettingsTest(unittest.TestCase):
    def test_variant_and_token(self):
        self.assertIn("age-fabric", VARIANTS)
        with mock.patch.dict(os.environ, {"DEPLOY_VARIANT": "age-fabric"}):
            self.assertEqual(DeploymentSettings().variant, "age-fabric")
        with mock.patch.dict(os.environ, {"DATA_FABRIC_TOKEN": "abc"}):
            self.assertEqual(MetadataEnrichmentSettings().data_fabric_token, "abc")
            self.assertNotIn("abc", repr(MetadataEnrichmentSettings()))      # never in a repr / log line
        with tempfile.NamedTemporaryFile("w", delete=False) as f:
            f.write("from-file\n")
        try:
            with mock.patch.dict(os.environ, {"DATA_FABRIC_TOKEN_FILE": f.name, "DATA_FABRIC_TOKEN": "env"}):
                self.assertEqual(MetadataEnrichmentSettings().data_fabric_token, "from-file")
        finally:
            os.unlink(f.name)
        with mock.patch.dict(os.environ, {}, clear=True):
            self.assertEqual(MetadataEnrichmentSettings().data_fabric_token, "")

    def test_unprobed_age_fabric(self):
        caps = capabilities.unprobed("age-fabric")
        self.assertEqual((caps.variant, caps.graph.engine, caps.source.kind, caps.source.dialect),
                         ("age-fabric", "age", "service", "postgres"))
        self.assertFalse(caps.graph.virtual_nodes)
        self.assertTrue(caps.source.relation_kind)
        self.assertTrue(capabilities.is_age_agent("Neo4j/4.4.0 (age-bolt/0.1.0)"))
        self.assertFalse(capabilities.is_age_agent("Neo4j/4.4.0 (ontological-bolt)"))
        self.assertFalse(capabilities.is_age_agent("Neo4j/5.26.0"))


class ProbeTest(unittest.IsolatedAsyncioTestCase):
    async def probe(self, fabric: FabricStandIn, agent="Neo4j/4.4.0 (age-bolt/0.1.0)", variant_name="age-fabric",
                    token=TOKEN, url=None):
        async def graph_agent():
            return agent

        with mock.patch.object(capabilities, "CATALOG_SETTINGS",
                               settings_with(url if url is not None else fabric.url, token, variant_name)), \
                mock.patch.object(capabilities, "_graph_agent", graph_agent):
            return await capabilities.probe()

    async def test_age_agent_and_og_fabric(self):
        async with FabricStandIn() as fabric:
            caps = await self.probe(fabric)
        self.assertEqual((caps.variant, caps.graph.engine, caps.source.kind), ("age-fabric", "age", "service"))
        self.assertTrue(caps.source.available)
        self.assertEqual(fabric.seen, [("GET", "/api/capabilities", f"Bearer {TOKEN}")])
        self.assertIn("og-fabric service 0.1.0", caps.notes[0])

    async def test_auto_finds_age_fabric(self):
        async with FabricStandIn() as fabric:
            caps = await self.probe(fabric, variant_name="auto")
        self.assertEqual(caps.variant, "age-fabric")

    async def test_wrong_token_stops(self):
        async with FabricStandIn() as fabric:
            with self.assertRaises(capabilities.DeploymentMismatch) as e:
                await self.probe(fabric, token="not-the-token-at-all")
        self.assertIn("DATA_FABRIC_TOKEN", str(e.exception))
        self.assertNotIn("not-the-token-at-all", str(e.exception))

    async def test_robo_data_fabric_is_not_og_fabric(self):
        async with FabricStandIn(capabilities_status=404) as fabric:
            with self.assertRaises(capabilities.DeploymentMismatch) as e:
                await self.probe(fabric)
        self.assertIn("not og-fabric", str(e.exception))

    async def test_other_source_kind_stops(self):
        async with FabricStandIn(capabilities_body={"kind": "fabric", "backend": "ontological"}) as fabric:
            with self.assertRaises(capabilities.DeploymentMismatch):
                await self.probe(fabric)

    async def test_age_graph_under_the_default_variant_stops(self):
        async with FabricStandIn() as fabric:
            with self.assertRaises(capabilities.DeploymentMismatch) as e:
                await self.probe(fabric, variant_name="ontological")
        self.assertIn("DEPLOY_VARIANT=ontological", str(e.exception))

    async def test_unreachable_fabric_is_reported_not_skipped(self):
        caps = await self.probe(FabricStandIn(), url="http://127.0.0.1:9")     # nothing listens on 9
        self.assertEqual(caps.variant, "age-fabric")
        self.assertFalse(caps.source.available)
        self.assertIn("not reachable", caps.notes[0])

    async def test_ontological_fabric_uri_with_age_stops(self):
        async with FabricStandIn() as fabric:
            s = settings_with(fabric.url)
            s = dataclasses.replace(s, relationship_inference=RelationshipInferenceSettings(fabric_uri="bolt://x"))

            async def graph_agent():
                return "Neo4j/4.4.0 (age-bolt/0.1.0)"

            with mock.patch.object(capabilities, "CATALOG_SETTINGS", s), \
                    mock.patch.object(capabilities, "_graph_agent", graph_agent):
                with self.assertRaises(capabilities.DeploymentMismatch):
                    await capabilities.probe()
        self.assertEqual(fabric.seen, [])


class GatewayTest(unittest.IsolatedAsyncioTestCase):
    async def test_default_gateway_sends_no_token_and_qualifies_names(self):
        """Variant neo4j-mindsdb with robo-data-fabric (no token): what it sent before."""
        db = erp_db()
        src = SqliteSources(db)
        try:
            async with FabricStandIn(src, token="") as fabric:
                fabric.db = db
                s = settings_with(fabric.url, token="", variant_name="neo4j-mindsdb", sql_dialect="sqlite")
                with mock.patch.object(data_fabric, "CATALOG_SETTINGS", s), variant("neo4j-mindsdb"):
                    gw = DataFabricQueryGateway(base_url=fabric.url, datasource="erp")
                    self.assertEqual((gw.kind, gw.dialect), ("mindsdb", "sqlite"))
                    async with aiohttp.ClientSession() as session:
                        self.assertTrue(await gw.check_available(session))
                        with self.assertRaises(data_fabric.DataFabricQueryError):   # SQLite has no schema "main2"
                            await gw.sample_rows(session, "customer", schema="main2", limit=2)
                        await gw.relation_kinds(session)        # information_schema through /api/query (fails: None)
        finally:
            src.close()
        self.assertTrue(all(auth is None for _, _, auth in fabric.seen), fabric.seen)
        self.assertIn(("erp", 'SELECT * FROM "main2"."customer" LIMIT 2'), fabric.queries)
        self.assertTrue(any("information_schema.tables" in q for _, q in fabric.queries))

    async def test_service_gateway_token_kinds_and_unqualified_names(self):
        db = erp_db()
        src = SqliteSources(db)
        some = sorted(t.split(".", 1)[1] for t in db.tables)
        kinds = {some[0]: "view", some[1]: "materialized", some[2]: "foreign"}
        try:
            async with FabricStandIn(src, kinds=kinds) as fabric:
                fabric.db = db
                with mock.patch.object(data_fabric, "CATALOG_SETTINGS", settings_with(fabric.url)), variant("age-fabric"):
                    gw = DataFabricQueryGateway(base_url=fabric.url, datasource="erp")
                    self.assertEqual((gw.kind, gw.dialect), ("service", "postgres"))
                    async with aiohttp.ClientSession() as session:
                        rows = await gw.sample_rows(session, some[3], schema="public", catalog="erp", limit=2)
                        got = await gw.relation_kinds(session)
                        listed = await gw.list_tables(session)
        finally:
            src.close()
        self.assertEqual(len(rows), 2)
        self.assertEqual(fabric.queries, [("erp", f'SELECT * FROM "{some[3]}" LIMIT 2')])   # no schema, no catalog
        self.assertEqual(got[some[0]], "view")
        self.assertEqual(got[some[1]], "materialized view")
        self.assertEqual(got[some[2]], "table")
        self.assertEqual(got[f"erp.{some[3]}"], "table")
        self.assertEqual(sorted(listed), some)
        self.assertTrue(fabric.seen and all(auth == f"Bearer {TOKEN}" for _, _, auth in fabric.seen), fabric.seen)
        self.assertFalse(any("information_schema" in q for _, q in fabric.queries))


class InferenceOverOgFabricTest(unittest.IsolatedAsyncioTestCase):
    async def test_sql_inference_persists_like_the_other_variants(self):
        """relinfer's own judgement of the same rows, measured through og-fabric; the graph's declared FK is known."""
        db = erp_db()
        direct = run(erp_db())
        declared = pairs(direct["relationships"])[:1]
        graph = FakeGraph(db, declared=declared)
        src = SqliteSources(db)
        try:
            async with FabricStandIn(src) as fabric:
                fabric.db = db
                s = settings_with(fabric.url, workers=2)
                with mock.patch.object(relationships, "CATALOG_SETTINGS", s), \
                        mock.patch.object(data_fabric, "CATALOG_SETTINGS", s), variant("age-fabric"):
                    self.assertEqual(relationships.choose_source(None), "sql")
                    body = await relationships.infer_relationships({"datasources": ["erp"], "persist": True,
                                                                    "dialect": "mysql"}, client=graph)
        finally:
            src.close()
        self.assertEqual((body["source"], body["dialect"], body["relation_kinds"]), ("sql", "postgres", "source"))
        expected = [p for p in pairs(direct["relationships"]) if p not in declared]
        self.assertEqual(pairs(body["relationships"]), expected)
        self.assertEqual([tuple(a) for a in body["already"]], declared)
        self.assertEqual(body["persisted"]["persisted"], len(expected))
        stored = [e for e in graph.edges if e["type"] == "FK" and e["props"].get("inferred")]
        self.assertEqual(len(stored), len(expected))
        self.assertTrue(all(auth == f"Bearer {TOKEN}" for _, _, auth in fabric.seen))
        # og-fabric finds a datasource's tables unqualified: no statement names a schema
        self.assertTrue(fabric.queries)
        self.assertFalse(any('"main".' in q or '"public".' in q for _, q in fabric.queries))
        json.dumps(body, default=str)


if __name__ == "__main__":
    unittest.main()
