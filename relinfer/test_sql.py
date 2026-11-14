"""SQL adapter (sql.py) over SQLite: the same judgement as relinfer over the same rows, measured
with plain SQL statements — one SQLite file per datasource, a connection per statement (the
adapter measures side by side from several threads).

    cd relinfer && python3 -m unittest test_sql
"""

import os
import sqlite3
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import sql as relsql  # noqa: E402
from test_relinfer import FakeDB, erp_db, run, shop_db  # noqa: E402

_SQLITE_TYPES = {"int": "INTEGER", "text": "TEXT"}


class SqliteSources:
    """FakeDB's tables as SQLite databases: datasource = the part of the table name before the dot."""

    def __init__(self, db: FakeDB):
        self.dir = tempfile.TemporaryDirectory()
        self.statements = []
        for name, t in db.tables.items():
            ds, table = name.split(".", 1)
            con = sqlite3.connect(self.path(ds))
            cols = ", ".join(f'"{c}" {_SQLITE_TYPES.get(relsql.relinfer.type_family(ty), "TEXT")}' for c, ty, _ in t["columns"])
            con.execute(f'CREATE TABLE "{table}" ({cols})')
            names = [c for c, _, _ in t["columns"]]
            con.executemany(f'INSERT INTO "{table}" VALUES ({", ".join("?" for _ in names)})',
                            [tuple(r[c] for c in names) for r in t["rows"]])
            con.commit()
            con.close()

    def path(self, ds):
        return os.path.join(self.dir.name, f"{ds}.sqlite")

    def query(self, ds, sql):
        self.statements.append((ds, sql))
        con = sqlite3.connect(self.path(ds))
        try:
            cur = con.execute(sql)
            cols = [d[0] for d in cur.description]
            return [dict(zip(cols, row)) for row in cur.fetchall()]
        finally:
            con.close()

    def tables(self, db: FakeDB):
        out = []
        for entry in db.catalog():
            ds, table = entry["table"].split(".", 1)
            out.append({**entry, "datasource": ds, "schema": None, "name": table})
        return out

    def close(self):
        self.dir.cleanup()


class SqlAdapterTests(unittest.TestCase):
    def judge(self, db, workers=4, **kw):
        src = SqliteSources(db)
        try:
            out = relsql.SqlSource(src.query, "sqlite", workers=workers).suggest(src.tables(db), **kw)
        finally:
            src.close()
        return out, src.statements

    def assertSameJudgement(self, out, direct):
        for key in ("relationships", "unverified", "rejected", "junctions", "checks"):
            self.assertEqual(out[key], direct[key], key)

    def test_same_as_relinfer_on_the_same_rows(self):
        for make in (erp_db, shop_db):
            with self.subTest(db=make.__name__):
                out, _ = self.judge(make())
                self.assertSameJudgement(out, run(make()))

    def test_workers_do_not_change_the_answer(self):
        out4, _ = self.judge(erp_db(), workers=4)
        out1, _ = self.judge(erp_db(), workers=1)
        self.assertSameJudgement(out4, out1)
        self.assertEqual((out4["workers"], out1["workers"]), (4, 1))

    def test_result_shape(self):
        out, statements = self.judge(erp_db(), options={"max_checks": 600})
        for key in ("relationships", "unverified", "rejected", "tables", "options", "timing", "queries",
                    "already", "llm_used", "workers", "elapsed_ms"):
            self.assertIn(key, out)
        for key in ("catalog_ms", "stats_ms", "checks_ms", "llm_ms", "judging_ms"):
            self.assertIn(key, out["timing"])
        self.assertEqual(out["options"], {"max_checks": 600})
        self.assertEqual(out["queries"]["stats"], len(erp_db().tables))
        self.assertEqual(sum(out["queries"].values()), len(statements))
        po = out["tables"]["erp.purchase_order"]
        self.assertEqual((po["datasource"], po["schema"], po["name"]), ("erp", None, "purchase_order"))
        self.assertEqual(po["key_candidates"][0], "po_id")
        self.assertTrue(all(sql.startswith("SELECT") for _, sql in statements))  # read only

    def test_existing_links_are_not_suggested_again(self):
        direct = run(erp_db())
        first = direct["relationships"][0]
        pair = (first["child_table"], first["child_column"], first["parent_table"], first["parent_column"])
        out, _ = self.judge(erp_db(), existing=[pair])
        self.assertNotIn(pair, {(r["child_table"], r["child_column"], r["parent_table"], r["parent_column"])
                                for r in out["relationships"]})
        self.assertIn(list(pair), out["already"])

    def test_a_table_that_cannot_be_read_is_left_out_with_a_note(self):
        db = erp_db()
        src = SqliteSources(db)
        try:
            tables = src.tables(db) + [{"table": "erp.missing", "datasource": "erp", "schema": None, "name": "missing",
                                        "columns": [{"name": "id", "type": "integer", "nullable": False, "key": True}]}]
            out = relsql.SqlSource(src.query, "sqlite").suggest(tables)
        finally:
            src.close()
        self.assertNotIn("erp.missing", out["tables"])
        self.assertTrue(any("erp.missing" in n for n in out["notes"]))

    def test_value_text_matches_the_engine(self):
        import datetime
        import decimal
        t = relsql.value_text
        self.assertEqual([t(None), t(True), t(12), t(12.0), t(12.5), t(decimal.Decimal("12")), t(decimal.Decimal("12.50"))],
                         [None, "true", "12", "12", "12.5", "12", "12.50"])
        self.assertEqual(t(datetime.date(2024, 1, 2)), "2024-01-02")
        self.assertEqual(t({"a": 1}), '{"a":1}')

    def test_column_stats(self):
        rows = [{"c": "A"}, {"c": "B"}, {"c": "A"}, {"c": None}, {"C": "x" * 41}]
        st = relsql.column_stats(rows, "c")
        self.assertEqual((st["sampled"], st["nulls"], st["distinct"], st["unique"]), (5, 1, 3, False))
        self.assertEqual(st["top_values"][0], ["A", 2])
        self.assertEqual(st["samples"], ["A", "B"])  # longer than 40 characters: not shown

    def test_dialects(self):
        self.assertEqual(relsql.select_limited("*", "t", 5, "mssql"), "SELECT TOP 5 * FROM t")
        self.assertEqual(relsql.select_limited("*", "t", 5, "oracle"), "SELECT * FROM t FETCH FIRST 5 ROWS ONLY")
        self.assertEqual(relsql.select_limited("*", "t", 5, "postgres", "a IS NOT NULL"), "SELECT * FROM t WHERE a IS NOT NULL LIMIT 5")
        self.assertEqual(relsql.quote_ident('a"b'), '"a""b"')
        self.assertEqual(relsql.quote_ident("a`b", "mysql"), "`a``b`")
        self.assertEqual(relsql.quote_ident("a]b", "mssql"), "[a]]b]")
        self.assertEqual(relsql.string_literal("o'k\\", "mysql"), "'o''k\\\\'")
        self.assertEqual(relsql.normalize_dialect("MariaDB"), "mysql")
        self.assertEqual(relsql.normalize_dialect(None), "postgres")
        with self.assertRaises(ValueError):
            relsql.SqlSource(lambda ds, q: [], "db2")

    def test_child_values_sample_is_fixed_and_bounded(self):
        db = FakeDB()
        db.add("a.parent", [("pid", "integer", True)], [(i,) for i in range(1, 501)])
        db.add("a.child", [("cid", "integer", True), ("pid", "integer", False)], [(i, i) for i in range(1, 401)])
        src = SqliteSources(db)
        try:
            s = relsql.SqlSource(src.query, "sqlite")
            for t in src.tables(db):
                s._where[t["table"]] = t
                s._types[t["table"]] = {c["name"]: c["type"] for c in t["columns"]}
            got = s.overlap("a.child", "pid", "a.parent", "pid", 200)
            again = relsql.SqlSource(src.query, "sqlite")
            again._where, again._types = s._where, s._types
            self.assertEqual(got, again.overlap("a.child", "pid", "a.parent", "pid", 200))
            self.assertEqual((got["sampled"], got["matched"], got["parent_unique"]), (200, 200, True))
            self.assertEqual(s.child_values("a.child", "pid", 200), relsql.md5_order(str(i) for i in range(1, 401))[:200])
        finally:
            src.close()


if __name__ == "__main__":
    unittest.main()
