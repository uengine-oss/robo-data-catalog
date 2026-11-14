"""POST /robo/schema/infer-relationships — relinfer through the Catalog's HTTP boundary.

No Neo4j, no Ontological engine, no Data Fabric: the fabric path runs over a stand-in Bolt driver
(the engine's statements answered from in-memory tables), the sql path over SQLite files standing in
for Data Fabric datasources and a recording stand-in for the Catalog graph. Both must give relinfer's
own judgement of the same rows.
"""
from __future__ import annotations

import dataclasses
import json
import re
import sys
import types
import unittest
from unittest import mock

from fastapi.testclient import TestClient

import enrichment.relationships as relationships
from enrichment.orchestrator import _EnrichmentProgress, _foreign_key_events
from relinfer.test_relinfer import FakeDB, erp_db, run
from relinfer.test_sql import SqliteSources
from shared.config.settings import CATALOG_SETTINGS, MetadataEnrichmentSettings, RelationshipInferenceSettings


def fake_neo4j(db: FakeDB, seen: list):
    """A neo4j module whose driver answers the fabric statements from `db`."""

    class Rec(dict):
        def data(self):
            return dict(self)

    class Session:
        def run(self, q, **params):
            seen.append(q)
            if q == "SHOW DATASOURCES":
                return [Rec(name=n) for n in sorted({t.split(".")[0] for t in db.tables})]
            m = re.match(r"SHOW TABLES FROM (\w+)$", q)
            if m:
                return [Rec(table=t, columns=len(db.tables[t]["columns"])) for t in sorted(db.tables)
                        if t.split(".")[0] == m.group(1)]
            m = re.match(r"SHOW COLUMN STATS FROM ([\w.]+) SAMPLE (\d+)$", q)
            if m:
                st = db.stats(int(m.group(2)))[m.group(1)]
                return [Rec(column=c, type=ty, nullable=not key, key=key, **st[c]) for c, ty, key in db.tables[m.group(1)]["columns"]]
            if q == "SHOW GRAPHS":
                return [Rec(graph="g")]
            if q.startswith("SHOW VIRTUAL"):
                return []
            m = re.match(r"SHOW VALUE OVERLAP FROM ([\w.]+)\((\w+)\) IN ([\w.]+)\((\w+)\) SAMPLE \d+$", q)
            if m:
                return [Rec(**db.overlap(*m.groups()))]
            raise RuntimeError("unexpected statement " + q)

        def close(self):
            pass

    class Driver:
        def session(self, database=None):
            return Session()

        def close(self):
            pass

    mod = types.ModuleType("neo4j")
    mod.GraphDatabase = types.SimpleNamespace(driver=lambda uri, auth=None: Driver())
    return mod


class FakeGraph:
    """The Catalog graph: Analyzer TABLE/COLUMN rows for the db, FK edges, and what was written."""

    def __init__(self, db: FakeDB, declared=()):
        self.db = db
        self.declared = list(declared)
        self.written = []

    async def execute_queries(self, queries, params=None):
        out = []
        for q in queries:
            text, p = q["query"], q.get("parameters") or {}
            if text == relationships.CATALOG_TABLES_QUERY:
                out.append([{"datasource": t.split(".")[0], "schema": None, "name": t.split(".", 1)[1], "table_type": "BASE TABLE",
                             "columns": [{"name": c, "data_type": ty, "nullable": not key, "primary_key": key, "unique": key}
                                         for c, ty, key in self.db.tables[t]["columns"]]}
                            for t in sorted(self.db.tables) if t.split(".")[0] in p["datasources"]])
            elif text == relationships.DECLARED_FK_QUERY:
                out.append([{"from_datasource": c.split(".")[0], "from_schema": None, "from_table": c.split(".", 1)[1], "from_column": cc,
                             "to_datasource": pt.split(".")[0], "to_schema": None, "to_table": pt.split(".", 1)[1], "to_column": pc}
                            for c, cc, pt, pc in self.declared])
            elif text == relationships.REMOVE_STALE_QUERY:
                self.written.append(("remove", p["keep"]))
                out.append([{"removed": 0}])
            elif text == relationships.PERSIST_QUERY:
                self.written.append(("persist", p["items"]))
                out.append([{"persisted": len(p["items"])}])
            else:
                raise AssertionError("unexpected graph query")
        return out

    async def close(self):
        pass


def settings(**inference):
    return dataclasses.replace(
        CATALOG_SETTINGS,
        relationship_inference=RelationshipInferenceSettings(**inference),
        metadata_enrichment=dataclasses.replace(MetadataEnrichmentSettings(), data_fabric_url="http://fabric.test"),
    )


def gateway_over(src: SqliteSources):
    class Gateway:
        def __init__(self, base_url, datasource=""):
            self.datasource = datasource

        async def check_available(self, session):
            return True

        async def fetch_rows(self, session, sql, max_rows=1000, max_retries=3):
            return src.query(self.datasource, sql)[:max_rows]

    return Gateway


def pairs(rows):
    return [(r["child_table"], r["child_column"], r["parent_table"], r["parent_column"]) for r in rows]


class RelationshipInferenceApiTest(unittest.TestCase):
    def setUp(self):
        from main import app
        self.client = TestClient(app)

    def post(self, body):
        return self.client.post("/robo/schema/infer-relationships", json=body)

    def test_fabric_source_gives_relinfers_judgement(self):
        seen = []
        with mock.patch.dict(sys.modules, {"neo4j": fake_neo4j(erp_db(), seen)}), \
                mock.patch.object(relationships, "CATALOG_SETTINGS", settings(fabric_uri="bolt://engine.test", workers=4)):
            r = self.post({"datasources": ["erp"], "options": {"max_checks": 600}})
        self.assertEqual(r.status_code, 200, r.text)
        body = r.json()
        direct = run(erp_db(), options={"max_checks": 600})
        self.assertEqual(body["source"], "fabric")
        self.assertEqual(body["relationships"], json.loads(json.dumps(direct["relationships"])))
        self.assertEqual(body["rejected"], json.loads(json.dumps(direct["rejected"])))
        self.assertEqual(body["options"], {"max_checks": 600})
        for key in ("unverified", "tables", "timing", "queries", "checks", "already", "elapsed_ms"):
            self.assertIn(key, body)
        self.assertEqual(body["queries"]["overlap"], direct["checks"])
        self.assertTrue(any(q.startswith("SHOW VALUE OVERLAP") for q in seen))

    def test_bad_options_are_400_before_anything_is_measured(self):
        seen = []
        with mock.patch.dict(sys.modules, {"neo4j": fake_neo4j(erp_db(), seen)}), \
                mock.patch.object(relationships, "CATALOG_SETTINGS", settings(fabric_uri="bolt://engine.test")):
            for options in ({"max_check": 5}, {"include_audit": "maybe"}, {"max_checks": 2.5}, {"min_ratio": 3}, [1, 2]):
                r = self.post({"datasources": ["erp"], "options": options})
                self.assertEqual(r.status_code, 400, options)
        self.assertEqual(seen, [])

    def test_fabric_without_an_engine_is_503(self):
        with mock.patch.object(relationships, "CATALOG_SETTINGS", settings()):
            r = self.post({"source": "fabric", "datasources": ["erp"]})
        self.assertEqual(r.status_code, 503)
        self.assertIn("ONTOLOGICAL_FABRIC_URI", r.json()["detail"])

    def test_persist_is_for_the_sql_source(self):
        with mock.patch.object(relationships, "CATALOG_SETTINGS", settings(fabric_uri="bolt://engine.test")):
            r = self.post({"source": "fabric", "datasources": ["erp"], "persist": True})
        self.assertEqual(r.status_code, 400)

    def test_unknown_fields_and_bad_names_are_refused(self):
        self.assertEqual(self.post({"datasources": ["erp"], "max_checks": 5}).status_code, 422)
        self.assertEqual(self.post({"datasources": ["erp; DROP"]}).status_code, 400)

    def test_sql_source_reads_the_catalog_and_stores_inferred_fks(self):
        db = erp_db()
        direct = run(erp_db())
        declared = pairs(direct["relationships"])[:1]
        graph = FakeGraph(db, declared=declared)
        src = SqliteSources(db)
        try:
            with mock.patch.object(relationships, "CATALOG_SETTINGS", settings(workers=2)), \
                    mock.patch.object(relationships, "CatalogGraphDatabase", lambda: graph), \
                    mock.patch.object(relationships, "DataFabricQueryGateway", gateway_over(src)):
                r = self.post({"source": "sql", "datasources": ["erp"], "dialect": "sqlite", "persist": True})
        finally:
            src.close()
        self.assertEqual(r.status_code, 200, r.text)
        body = r.json()
        self.assertEqual(body["source"], "sql")
        expected = [p for p in pairs(direct["relationships"]) if p not in declared]
        self.assertEqual(pairs(body["relationships"]), expected)        # the declared one is not suggested again
        self.assertEqual([tuple(a) for a in body["already"]], declared)
        stored = dict(graph.written)["persist"]
        self.assertEqual(len(stored), len(expected))
        self.assertEqual(body["persisted"], {"persisted": len(expected), "removed": 0, "accepted": len(expected)})
        first = stored[0]
        self.assertEqual((first["from_datasource"], first["from_schema"]), ("erp", None))
        self.assertIn(first["name_rule"], {r["evidence"]["name_rule"] for r in direct["relationships"]})

    def test_sql_source_needs_datasources(self):
        with mock.patch.object(relationships, "CATALOG_SETTINGS", settings()):
            r = self.post({"source": "sql"})
        self.assertEqual(r.status_code, 400)


class EnrichmentForeignKeyPhaseTest(unittest.IsolatedAsyncioTestCase):
    async def test_fk_phase_counts_what_was_stored(self):
        db = erp_db()
        graph = FakeGraph(db)
        src = SqliteSources(db)
        progress = _EnrichmentProgress()
        try:
            with mock.patch.object(relationships, "CATALOG_SETTINGS", settings(sql_dialect="sqlite")), \
                    mock.patch.object(relationships, "DataFabricQueryGateway", gateway_over(src)):
                events = [json.loads(e) async for e in _foreign_key_events(client=graph, datasource_name="erp", progress=progress)]
        finally:
            src.close()
        self.assertEqual([e["event"] for e in events], ["fk_start", "fk_persisted"])
        self.assertEqual(events[1]["fk"], len(run(erp_db())["relationships"]))
        self.assertEqual(progress.fk_persisted, events[1]["fk"])
        self.assertEqual(progress.error_count, 0)

    async def test_fk_phase_failure_is_visible(self):
        progress = _EnrichmentProgress()
        with mock.patch.object(relationships, "CATALOG_SETTINGS", dataclasses.replace(
                CATALOG_SETTINGS, metadata_enrichment=dataclasses.replace(MetadataEnrichmentSettings(), data_fabric_url=""))):
            events = [json.loads(e) async for e in _foreign_key_events(client=FakeGraph(FakeDB()), datasource_name="erp", progress=progress)]
        self.assertEqual(events[-1]["event"], "fk_error")
        self.assertEqual(progress.error_count, 1)


if __name__ == "__main__":
    unittest.main()
