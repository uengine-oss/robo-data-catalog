"""SourceQuery for variant 1 (fabric statements), the capability check, and inferred-FK review (D12, D13, G3/G4).

No engine: the fabric adapter runs over a stand-in Bolt session that answers the engine's statements the way the
Ontological engine does (SHOW DATASOURCES / SHOW TABLES / SHOW COLUMNS / QUERY FABRIC, measured 2026-11-15).
"""
from __future__ import annotations

import asyncio
import unittest
from unittest import mock

import enrichment.fk_store as fk_store
from integrations import fabric_statements
from integrations.data_fabric import DataFabricDatasourceNotFoundError, DataFabricQueryGateway, source_query
from samples.discovery import DiscoverySnapshotStore, TableDiscoveryService
from shared.config import capabilities
from tests.unit.test_relationship_inference_api import FakeGraph
from relinfer.test_relinfer import erp_db


class _Record(dict):
    def data(self):
        return dict(self)


class _Result:
    def __init__(self, rows):
        self._rows = rows

    def __aiter__(self):
        self._it = iter(self._rows)
        return self

    async def __anext__(self):
        try:
            return _Record(next(self._it))
        except StopIteration:
            raise StopAsyncIteration


class _Session:
    def __init__(self, seen):
        self.seen = seen

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def run(self, statement, params):
        self.seen.append((statement, dict(params)))
        if statement == "SHOW DATASOURCES":
            return _Result([{"name": "jp", "engine": "postgres", "tables": 2}])
        if statement == "SHOW TABLES FROM jp":
            return _Result([{"table": "jp.account", "columns": 2, "virtual_node": None},
                            {"table": "jp.signon", "columns": 2, "virtual_node": None}])
        if statement in ("SHOW COLUMNS FROM jp.account", "SHOW COLUMNS FROM jp.signon"):
            return _Result([{"column": "userid", "type": "character varying(80)", "nullable": False, "key": False},
                            {"column": "email", "type": "character varying(80)", "nullable": True, "key": False}])
        if statement.startswith("QUERY FABRIC WITH {datasource: $datasource, max_rows: $max_rows}\n"):
            return _Result([{"columns": ["userid", "email"], "types": ["text", "text"],
                             "rows": [["j2ee", "a@b"], ["ACID", "c@d"]], "row_count": 2, "truncated": False}])
        raise AssertionError("unexpected statement " + statement)


class _Driver:
    def __init__(self, seen):
        self.seen = seen

    def session(self, database=None):
        return _Session(self.seen)


def _gateway(seen, datasource="jp"):
    conn = fabric_statements.FabricConnection("bolt://og.test", "og", "pw", "g")
    gw = fabric_statements.FabricStatementGateway(datasource, connection=conn)
    return mock.patch.object(fabric_statements, "_driver", lambda c: _Driver(seen)), gw


class FabricStatementGatewayTest(unittest.IsolatedAsyncioTestCase):
    async def test_tables_columns_and_samples_come_from_fabric_statements(self):
        seen = []
        patch, gw = _gateway(seen)
        with patch:
            self.assertTrue(await gw.check_available())
            self.assertEqual(await gw.list_tables(None), ["account", "signon"])
            columns = await gw.table_columns(None, "account")
            rows = await gw.sample_rows(None, "account", schema="public", limit=5)
        self.assertEqual([c["name"] for c in columns], ["userid", "email"])
        self.assertIsNone(columns[0]["key"])          # SHOW COLUMNS' key is a virtual node's key, not the source's
        self.assertEqual(rows, [{"userid": "j2ee", "email": "a@b"}, {"userid": "ACID", "email": "c@d"}])
        query, params = seen[-1]
        self.assertTrue(query.endswith('SELECT * FROM "jp"."account" LIMIT 5'))   # the source schema plays no part
        self.assertEqual(params, {"datasource": "jp", "max_rows": 5})
        self.assertFalse(any("SELECT" in q and not q.startswith("QUERY FABRIC") for q, _ in seen))

    async def test_unknown_datasource_is_not_found(self):
        seen = []
        patch, gw = _gateway(seen, datasource="other")
        with patch:
            self.assertFalse(await gw.check_available())
            with self.assertRaises(DataFabricDatasourceNotFoundError):
                await gw.list_tables(None)

    def test_names_that_the_grammar_cannot_take_are_refused(self):
        with self.assertRaises(ValueError):
            fabric_statements.FabricStatementGateway("my-ds", connection=fabric_statements.FabricConnection(
                "bolt://x", "u", "p", "g"))

    async def test_discovery_returns_columns_and_samples_not_degraded(self):
        seen = []
        patch, gw = _gateway(seen)
        with patch:
            page = await TableDiscoveryService(gw, DiscoverySnapshotStore(ttl_seconds=60, capacity=4)).fetch_page(
                sample_limit=2, page_size=10)
        account = next(t for t in page["tables"] if t["name"] == "account")
        self.assertFalse(account["degraded"])
        self.assertEqual([c["name"] for c in account["columns"]], ["userid", "email"])
        self.assertEqual(len(account["sample_rows"]), 2)


class SourceQueryFactoryTest(unittest.TestCase):
    def test_adapter_follows_the_capability_not_the_variant_name(self):
        with mock.patch.object(capabilities, "_CURRENT", capabilities.unprobed("ontological")):
            self.assertIsInstance(source_query("jp"), fabric_statements.FabricStatementGateway)
        with mock.patch.object(capabilities, "_CURRENT", capabilities.unprobed("neo4j-mindsdb")):
            self.assertIsInstance(source_query("jp", base_url="http://fabric.test"), DataFabricQueryGateway)


class CapabilityProbeTest(unittest.IsolatedAsyncioTestCase):
    async def _probe(self, agent, wanted, *, fabric_ok=True, fabric_uri=""):
        import dataclasses
        from shared.config.settings import CATALOG_SETTINGS, DeploymentSettings, RelationshipInferenceSettings

        settings = dataclasses.replace(
            CATALOG_SETTINGS, deployment=DeploymentSettings(variant=wanted, probe=True),
            relationship_inference=RelationshipInferenceSettings(fabric_uri=fabric_uri))

        async def agent_of():
            return agent

        async def fabric():
            return fabric_ok, []

        async def mindsdb():
            return True

        with mock.patch.object(capabilities, "CATALOG_SETTINGS", settings), \
                mock.patch.object(capabilities, "_graph_agent", agent_of), \
                mock.patch.object(capabilities, "_fabric_statements_work", fabric), \
                mock.patch.object(capabilities, "_mindsdb_fabric_connected", mindsdb):
            return await capabilities.probe()

    async def test_matching_variants(self):
        caps = await self._probe("Ontological/0.9", "ontological")
        self.assertEqual((caps.variant, caps.source.kind, caps.graph.virtual_nodes), ("ontological", "fabric", True))
        caps = await self._probe("Neo4j/5.26.28", "neo4j-mindsdb")
        self.assertEqual((caps.variant, caps.source.kind, caps.graph.time_travel), ("neo4j-mindsdb", "mindsdb", False))
        caps = await self._probe("Neo4j/5.26.28", "auto")
        self.assertEqual(caps.variant, "neo4j-mindsdb")

    async def test_a_mismatch_stops_the_start(self):
        with self.assertRaises(capabilities.DeploymentMismatch):
            await self._probe("Neo4j/5.26.28", "ontological")
        with self.assertRaises(capabilities.DeploymentMismatch):
            await self._probe("Ontological/0.9", "neo4j-mindsdb")
        with self.assertRaises(capabilities.DeploymentMismatch):
            await self._probe("Ontological/0.9", "ontological", fabric_ok=False)
        with self.assertRaises(capabilities.DeploymentMismatch):
            await self._probe("Neo4j/5.26.28", "neo4j-mindsdb", fabric_uri="bolt://og")


def _out_with_review():
    """relinfer-shaped result: one accepted link, one composite, one link left for review."""
    return {
        "relationships": [{"child_table": "erp.orders", "child_column": "customer_id", "parent_table": "erp.customer",
                           "parent_column": "id", "confidence": 0.9, "cardinality": "N:1",
                           "evidence": {"name_rule": "table_key", "ratio": 1.0, "matched": 20, "sampled": 20}}],
        "composites": [{"child_table": "erp.order_line", "child_columns": ["ol_o_id", "ol_w_id"],
                        "parent_table": "erp.orders", "parent_columns": ["o_id", "o_w_id"], "confidence": 0.8,
                        "cardinality": "N:1", "evidence": {"name_rule": "composite:prefix", "ratio": 1.0}}],
        "unverified": [{"child_table": "erp.orders", "child_column": "status_id", "parent_table": "erp.status",
                        "parent_column": "id", "confidence": 0.25,
                        "evidence": {"review": "low_cardinality", "alternatives": [["erp.state", "id"]]}}],
        "composite_review": [], "junctions": [], "tables": {}, "already": [],
    }


class _Db:
    tables = {t: {"columns": [("id", "int", True)]} for t in
              ("erp.orders", "erp.customer", "erp.order_line", "erp.status", "erp.state")}


class FkStoreTest(unittest.IsolatedAsyncioTestCase):
    async def test_persist_review_accept_and_dismiss(self):
        graph = FakeGraph(_Db(), declared=[("erp.orders", "region_id", "erp.state", "id")])
        result = await fk_store.persist(graph, _out_with_review(), ["erp"], inferred_by="relinfer test")
        self.assertEqual(result["persisted"], 3)          # one single + a composite of two edges
        fk = await fk_store.read(graph, ["erp"])
        self.assertEqual([r["kind"] for r in fk["declared"]], ["declared"])
        self.assertEqual(sorted((r["from_table"], tuple(r["from_columns"]), r["composite"]) for r in fk["inferred"]),
                         [("order_line", ("ol_o_id", "ol_w_id"), True), ("orders", ("customer_id",), False)])
        self.assertEqual(len(fk["review"]), 1)
        review = fk["review"][0]
        self.assertEqual((review["review"], review["alternatives"]), ("low_cardinality",
                                                                      [{"to_table": "state", "to_columns": ["id"]}]))

        ref = {"datasource": "erp", "from_table": "orders", "from_columns": ["status_id"],
               "to_table": "status", "to_columns": ["id"]}
        self.assertEqual(await fk_store.accept(graph, ref, accepted_by="kim"), 1)
        fk = await fk_store.read(graph, ["erp"])
        self.assertEqual(fk["review"], [])
        accepted = [r for r in fk["inferred"] if r["kind"] == "accepted"]
        self.assertEqual([r["from_columns"] for r in accepted], [["status_id"]])
        self.assertEqual(await fk_store.accept(graph, ref), 0)       # nothing left to accept

        # a later run that no longer proposes it keeps what a person accepted, and does not re-propose dismissed
        await fk_store.persist(graph, _out_with_review(), ["erp"], inferred_by="relinfer test")
        out = _out_with_review()
        out["unverified"][0]["child_column"] = "kind_id"
        await fk_store.persist(graph, out, ["erp"], inferred_by="relinfer test")
        ref2 = dict(ref, from_columns=["kind_id"])
        self.assertEqual(await fk_store.dismiss(graph, ref2), 1)
        await fk_store.persist(graph, out, ["erp"], inferred_by="relinfer test")
        fk = await fk_store.read(graph, ["erp"])
        self.assertEqual(fk["review"], [])
        self.assertEqual(len([r for r in fk["inferred"] if r["kind"] == "accepted"]), 1)

    async def test_declared_fks_are_never_duplicated(self):
        graph = FakeGraph(_Db(), declared=[("erp.orders", "customer_id", "erp.customer", "id")])
        await fk_store.persist(graph, _out_with_review(), ["erp"], inferred_by="relinfer test")
        fk = await fk_store.read(graph, ["erp"])
        self.assertNotIn(("orders", ["customer_id"]), [(r["from_table"], r["from_columns"]) for r in fk["inferred"]])
        self.assertEqual(len(fk["declared"]), 1)


if __name__ == "__main__":
    unittest.main()
