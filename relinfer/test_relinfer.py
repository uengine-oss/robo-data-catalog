"""Tests for relinfer. Standard library only:

    python3 -m unittest test_relinfer          (from this directory)
    python3 -m pytest test_relinfer.py         (also works when pytest is around)
"""

import os
import random
import sys
import unittest
from collections import Counter

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import relinfer  # noqa: E402
from relinfer import infer, name_tokens, suggest_name, type_family  # noqa: E402


# ---------------------------------------------------------------------------
# A tiny in-memory database: catalog, first-N-rows stats and an overlap check.
# ---------------------------------------------------------------------------

def _text(v):
    if v is None:
        return None
    if isinstance(v, bool):
        return "true" if v else "false"
    return str(v)


class FakeDB:
    def __init__(self):
        self.tables = {}
        self.calls = []

    def add(self, table, columns, rows, label=None):
        """columns: [(name, type, key)], rows: list of tuples in column order."""
        names = [c[0] for c in columns]
        self.tables[table] = {
            "columns": columns,
            "rows": [dict(zip(names, r)) for r in rows],
            "label": label,
        }

    def catalog(self):
        out = []
        for name, t in self.tables.items():
            entry = {"table": name, "columns": [
                {"name": c, "type": ty, "nullable": not key, "key": key} for c, ty, key in t["columns"]]}
            if t["label"]:
                entry["label"] = t["label"]
            out.append(entry)
        return out

    def stats(self, n=1000):
        out = {}
        for name, t in self.tables.items():
            rows = t["rows"][:n]
            per = {}
            for col, _, _ in t["columns"]:
                vals = [_text(r[col]) for r in rows]
                nonnull = [v for v in vals if v is not None]
                counts = Counter(nonnull)
                samples = []
                for v in nonnull:
                    if v not in samples:
                        samples.append(v)
                    if len(samples) == 10:
                        break
                per[col] = {
                    "sampled": len(rows),
                    "nulls": len(vals) - len(nonnull),
                    "distinct": len(counts),
                    "unique": len(counts) == len(nonnull),
                    "top_values": [[v, c] for v, c in sorted(counts.items(), key=lambda kv: (-kv[1], kv[0]))[:5]],
                    "samples": samples,
                }
            out[name] = per
        return out

    def overlap(self, ct, cc, pt, pc):
        self.calls.append((ct, cc, pt, pc))
        child = sorted({_text(r[cc]) for r in self.tables[ct]["rows"] if r[cc] is not None})[:200]
        parent_vals = [_text(r[pc]) for r in self.tables[pt]["rows"] if r[pc] is not None]
        parent = set(parent_vals)
        matched = sum(1 for v in child if v in parent)
        return {
            "sampled": len(child),
            "matched": matched,
            "ratio": matched / len(child) if child else 0.0,
            "parent_unique": len(parent) == len(parent_vals),
        }


def erp_db():
    db = FakeDB()
    db.add("erp.supplier", [("supplier_id", "integer", True), ("supplier_code", "character varying(10)", False),
                            ("name", "text", False), ("status", "character(1)", False),
                            ("created_at", "timestamp without time zone", False)],
           [(i, f"S{i:03d}", f"Supplier {i}", "A" if i % 3 else "I", f"2024-01-{i % 28 + 1:02d} 10:00:00")
            for i in range(1, 31)])
    db.add("erp.customer", [("customer_id", "integer", True), ("customer_name", "text", False),
                            ("grade", "text", False), ("use_yn", "character(1)", False)],
           [(i, f"Customer {i}", "ABC"[i % 3], "Y" if i % 4 else "N") for i in range(1, 51)])
    db.add("erp.customer_profile", [("customer_id", "integer", True), ("loyalty_tier", "text", False)],
           [(i, ["gold", "silver"][i % 2]) for i in range(1, 21)])
    db.add("erp.purchase_order", [
        ("po_id", "integer", True), ("supplier_id", "integer", False),
        ("vendor_code", "character varying(10)", False), ("status", "character varying(10)", False),
        ("priority", "integer", False), ("use_yn", "character(1)", False),
        ("created_at", "timestamp without time zone", False), ("total_amount", "numeric(12,2)", False)],
        [(i, i % 30 + 1, f"S{(i * 7) % 30 + 1:03d}", ["OPEN", "CLOSED", "SHIPPED"][i % 3], i % 3 + 1,
          "Y" if i % 2 else "N", f"2024-02-{i % 28 + 1:02d} 09:00:00", f"{i * 10.5:.2f}") for i in range(1, 101)])
    db.add("erp.sales_order", [("so_id", "integer", True), ("customer_no", "integer", False),
                               ("note", "text", False)],
           [(i, i % 50 + 1, None) for i in range(1, 81)])
    db.add("erp.status_code", [("code", "character varying(10)", True), ("description", "text", False)],
           [("OPEN", "open"), ("CLOSED", "closed"), ("SHIPPED", "shipped"), ("CANCELLED", "cancelled")])
    db.add("erp.yn_code", [("yn", "character(1)", True), ("meaning", "text", False)],
           [("Y", "yes"), ("N", "no")])
    db.add("erp.region", [("id", "integer", True), ("region_name", "text", False)],
           [(i, f"Region {i}") for i in range(1, 26)])
    db.add("erp.branch", [("id", "integer", True), ("branch_name", "text", False)],
           [(i, f"Branch {i}") for i in range(1, 26)])
    db.add("erp.legacy_map", [("map_key", "integer", True), ("id", "integer", False)],
           [(i, i % 20 + 1) for i in range(1, 26)])
    db.add("erp.event_log", [("logged_at", "timestamp without time zone", True), ("message", "text", False)],
           [(f"2024-03-{i:02d} 00:00:00", f"event {i}") for i in range(1, 21)])
    db.add("erp.plant", [("plant_code", "character varying(4)", True), ("plant_name", "text", False)],
           [("P1", "one"), ("P1", "one again"), ("P2", "two"), ("P3", "three")])
    db.add("erp.work_center", [("wc_id", "integer", True), ("plant_code", "character varying(4)", False)],
           [(i, f"P{i % 3 + 1}") for i in range(1, 13)])
    db.add("erp.product", [("product_id", "integer", True), ("product_name", "text", False)],
           [(i, f"Product {i}") for i in range(1, 21)])
    db.add("erp.product_supplier", [("product_id", "integer", False), ("supplier_id", "integer", False),
                                    ("lead_days", "integer", False),
                                    ("created_at", "timestamp without time zone", False)],
           [(p, (p * 3 + k) % 30 + 1, (p + k) % 10 + 3, "2024-01-01 00:00:00") for p in range(1, 21) for k in (0, 1)])
    db.add("erp.warehouse", [("warehouse_id", "integer", True), ("wh_name", "text", False)],
           [(i, f"WH {i}") for i in range(1, 5)])
    db.add("erp.shipment", [("shipment_id", "integer", True), ("ship_from_wh_id", "integer", False),
                            ("ship_to_wh_id", "integer", False), ("po_id", "integer", False),
                            ("carrier", "text", False), ("tracking_no", "character varying(12)", False),
                            ("logged_at", "timestamp without time zone", False)],
           [(i, i % 4 + 1, (i + 1) % 4 + 1, i % 100 + 1, ["DHL", "UPS", "FEDEX"][i % 3], f"TRK{i:06d}",
             f"2024-03-{i % 20 + 1:02d} 00:00:00") for i in range(1, 61)])
    return db


def run(db, **kw):
    return infer(db.catalog(), db.stats(), db.overlap, **kw)


def rel(result, child_table, child_column):
    for r in result["relationships"]:
        if (r["child_table"], r["child_column"]) == (child_table, child_column):
            return r
    return None


def rejections(result, child_table, child_column, reason=None):
    return [r for r in result["rejected"]
            if (r["child_table"], r["child_column"]) == (child_table, child_column)
            and (reason is None or r["reason"] == reason)]


# ---------------------------------------------------------------------------
# Units
# ---------------------------------------------------------------------------

class HelperTests(unittest.TestCase):
    def test_type_family(self):
        cases = {
            "integer": "int", "bigint": "int", "numeric(10,0)": "int", "number(10)": "int",
            "numeric(12,2)": "float", "double precision": "float", "real": "float",
            "character varying(40)": "text", "text": "text", "varchar2(20)": "text", "char(1)": "text",
            "date": "temporal", "timestamp without time zone": "temporal", "time with time zone": "temporal",
            "boolean": "bool", "tinyint(1)": "bool", "uuid": "uuid", "jsonb": "json",
            "integer[]": "other", "bytea": "other", "int unsigned": "int", "": None, None: None,
        }
        for t, fam in cases.items():
            self.assertEqual(type_family(t), fam, t)

    def test_name_tokens_and_suggested_name(self):
        self.assertEqual(name_tokens("customerID"), ["customer", "id"])
        self.assertEqual(name_tokens("CustomerIds"), ["customer", "id"])
        self.assertEqual(name_tokens("PONo"), ["po", "no"])
        self.assertEqual(name_tokens("categories"), ["category"])
        self.assertEqual(name_tokens("warehouses"), ["warehouse"])
        self.assertEqual(suggest_name("supplier_id"), "SUPPLIER")
        self.assertEqual(suggest_name("ship_to_wh_id"), "SHIP_TO_WH")
        self.assertEqual(suggest_name("id", "erp.customers"), "CUSTOMER")
        self.assertEqual(suggest_name("parentId", "x.category"), "PARENT")


# ---------------------------------------------------------------------------
# Inference on the ERP fixture
# ---------------------------------------------------------------------------

class ErpInferenceTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.db = erp_db()
        cls.result = run(cls.db)

    def test_exact_name_fk(self):
        r = rel(self.result, "erp.purchase_order", "supplier_id")
        self.assertIsNotNone(r)
        self.assertEqual((r["parent_table"], r["parent_column"]), ("erp.supplier", "supplier_id"))
        self.assertEqual(r["evidence"]["name_rule"], "table_key")
        self.assertEqual(r["evidence"]["name_score"], 1.0)
        self.assertEqual(r["cardinality"], "N:1")
        self.assertEqual(r["suggested_name"], "SUPPLIER")
        self.assertTrue(r["primary"])
        self.assertGreaterEqual(r["confidence"], 0.95)
        self.assertEqual(r["evidence"]["ratio"], 1.0)
        self.assertTrue(r["evidence"]["parent_unique"])
        self.assertFalse(r["evidence"]["llm"])

    def test_fk_with_different_name(self):
        r = rel(self.result, "erp.sales_order", "customer_no")
        self.assertEqual((r["parent_table"], r["parent_column"]), ("erp.customer", "customer_id"))
        self.assertEqual(r["evidence"]["name_rule"], "table_suffix")
        r = rel(self.result, "erp.purchase_order", "vendor_code")
        self.assertEqual((r["parent_table"], r["parent_column"]), ("erp.supplier", "supplier_code"))
        self.assertTrue(r["evidence"]["name_rule"].startswith("abbrev:"))
        self.assertEqual(r["evidence"]["name_score"], 0.75)
        self.assertEqual(r["suggested_name"], "VENDOR")
        r = rel(self.result, "erp.shipment", "po_id")
        self.assertEqual((r["parent_table"], r["parent_column"]), ("erp.purchase_order", "po_id"))

    def test_id_to_id_rejected(self):
        for t in ("erp.region", "erp.branch", "erp.legacy_map"):
            self.assertIsNone(rel(self.result, t, "id"))
        for r in self.result["relationships"]:
            self.assertFalse(r["child_column"] == "id" and r["parent_column"] == "id")
        # a table's own key named "id" is never even value-checked against another "id"
        self.assertFalse([c for c in self.db.calls if c[1] == "id"])
        # a non-key generic "id" column is reported
        self.assertTrue(rejections(self.result, "erp.legacy_map", "id", "generic_name"))

    def test_status_and_yn_rejected(self):
        for col in ("status", "use_yn"):
            self.assertIsNone(rel(self.result, "erp.purchase_order", col))
            self.assertTrue(rejections(self.result, "erp.purchase_order", col, "trap_name"), col)
        self.assertIsNone(rel(self.result, "erp.customer", "use_yn"))
        self.assertIsNone(rel(self.result, "erp.supplier", "status"))

    def test_small_integer_codes_rejected(self):
        self.assertIsNone(rel(self.result, "erp.purchase_order", "priority"))
        self.assertTrue(rejections(self.result, "erp.purchase_order", "priority", "low_cardinality"))
        self.assertIsNone(rel(self.result, "erp.customer", "grade"))

    def test_timestamps_never_related(self):
        for r in self.result["relationships"]:
            self.assertNotIn(r["child_column"], ("created_at", "logged_at"))
            self.assertNotEqual(r["parent_column"], "logged_at")
        for call in self.db.calls:
            self.assertNotIn("logged_at", (call[1], call[3]))
            self.assertNotIn("created_at", (call[1], call[3]))

    def test_parent_not_unique_rejected(self):
        self.assertIsNone(rel(self.result, "erp.work_center", "plant_code"))
        rej = rejections(self.result, "erp.work_center", "plant_code", "parent_not_unique")
        self.assertEqual([(r["parent_table"], r["parent_column"]) for r in rej], [("erp.plant", "plant_code")])

    def test_junction(self):
        j = [x for x in self.result["junctions"] if x["table"] == "erp.product_supplier"]
        self.assertEqual(len(j), 1)
        self.assertEqual(j[0]["links"], [["product_id", "erp.product", "product_id"],
                                         ["supplier_id", "erp.supplier", "supplier_id"]])
        self.assertEqual(j[0]["suggested_name"], "PRODUCT_SUPPLIER")
        # the links stay in relationships, and the value-only payload column is not linked
        self.assertIsNotNone(rel(self.result, "erp.product_supplier", "product_id"))
        self.assertIsNone(rel(self.result, "erp.product_supplier", "lead_days"))
        self.assertTrue(rejections(self.result, "erp.product_supplier", "lead_days", "ambiguous"))
        tables = [x["table"] for x in self.result["junctions"]]
        self.assertNotIn("erp.shipment", tables)
        self.assertNotIn("erp.purchase_order", tables)

    def test_role_playing(self):
        a = rel(self.result, "erp.shipment", "ship_from_wh_id")
        b = rel(self.result, "erp.shipment", "ship_to_wh_id")
        for r in (a, b):
            self.assertEqual((r["parent_table"], r["parent_column"]), ("erp.warehouse", "warehouse_id"))
            self.assertEqual(r["evidence"]["name_rule"], "abbrev:table_token")
        self.assertTrue(a["primary"])
        self.assertFalse(b["primary"])
        self.assertEqual(b["suggested_name"], "SHIP_TO_WH")

    def test_one_to_one(self):
        r = rel(self.result, "erp.customer_profile", "customer_id")
        self.assertEqual((r["parent_table"], r["parent_column"]), ("erp.customer", "customer_id"))
        self.assertEqual(r["cardinality"], "1:1")
        self.assertIsNone(rel(self.result, "erp.customer", "customer_id"))
        self.assertTrue(rejections(self.result, "erp.customer", "customer_id", "low_overlap"))

    def test_exactly_the_expected_relationships(self):
        got = sorted((r["child_table"], r["child_column"], r["parent_table"], r["parent_column"])
                     for r in self.result["relationships"])
        self.assertEqual(got, sorted([
            ("erp.customer_profile", "customer_id", "erp.customer", "customer_id"),
            ("erp.product_supplier", "product_id", "erp.product", "product_id"),
            ("erp.product_supplier", "supplier_id", "erp.supplier", "supplier_id"),
            ("erp.purchase_order", "supplier_id", "erp.supplier", "supplier_id"),
            ("erp.purchase_order", "vendor_code", "erp.supplier", "supplier_code"),
            ("erp.sales_order", "customer_no", "erp.customer", "customer_id"),
            ("erp.shipment", "po_id", "erp.purchase_order", "po_id"),
            ("erp.shipment", "ship_from_wh_id", "erp.warehouse", "warehouse_id"),
            ("erp.shipment", "ship_to_wh_id", "erp.warehouse", "warehouse_id"),
        ]))
        self.assertEqual(self.result["checks"], len(self.db.calls))
        for r in self.result["relationships"]:
            self.assertTrue(0.0 <= r["confidence"] <= 1.0)

    def test_deterministic(self):
        again = run(erp_db())
        self.assertEqual(again, self.result)
        db = erp_db()
        catalog = db.catalog()
        random.Random(7).shuffle(catalog)
        for t in catalog:
            random.Random(3).shuffle(t["columns"])
        shuffled = infer(catalog, db.stats(), db.overlap)
        self.assertEqual(shuffled["relationships"], self.result["relationships"])
        self.assertEqual(shuffled["rejected"], self.result["rejected"])

    def test_existing_skipped(self):
        db = erp_db()
        res = run(db, existing=[("erp.purchase_order", "supplier_id", "erp.supplier", "supplier_id")])
        self.assertIsNone(rel(res, "erp.purchase_order", "supplier_id"))
        self.assertNotIn(("erp.purchase_order", "supplier_id", "erp.supplier", "supplier_id"), db.calls)
        self.assertTrue(any("declared relationship" in n for n in res["notes"]))


class BudgetAndErrorTests(unittest.TestCase):
    def test_max_checks_budget(self):
        db = erp_db()
        res = run(db, options={"max_checks": 2})
        self.assertEqual(res["checks"], 2)
        self.assertEqual(len(db.calls), 2)
        self.assertTrue([r for r in res["rejected"] if r["reason"] == "budget"])
        # the two checks went to the strongest name evidence (score 1.0)
        self.assertTrue(all(r["evidence"]["name_score"] == 1.0 for r in res["relationships"]))

    def test_overlap_error(self):
        db = erp_db()

        def overlap(ct, cc, pt, pc):
            if (ct, cc) == ("erp.purchase_order", "supplier_id"):
                raise RuntimeError("connection reset")
            return db.overlap(ct, cc, pt, pc)

        res = infer(db.catalog(), db.stats(), overlap)
        self.assertIsNone(rel(res, "erp.purchase_order", "supplier_id"))
        rej = rejections(res, "erp.purchase_order", "supplier_id", "overlap_error")
        self.assertEqual(len(rej), 1)
        self.assertIn("connection reset", rej[0]["detail"])
        self.assertIsNotNone(rel(res, "erp.sales_order", "customer_no"))

    def test_overlap_reports_parent_not_unique(self):
        db = erp_db()

        def overlap(ct, cc, pt, pc):
            res = db.overlap(ct, cc, pt, pc)
            if pt == "erp.warehouse":
                res["parent_unique"] = False  # duplicates beyond the sampled rows
            return res

        res = infer(db.catalog(), db.stats(), overlap)
        self.assertIsNone(rel(res, "erp.shipment", "ship_to_wh_id"))
        self.assertTrue(rejections(res, "erp.shipment", "ship_to_wh_id", "parent_not_unique"))

    def test_low_overlap_and_too_few_matches(self):
        db = FakeDB()
        db.add("s.customer", [("customer_id", "integer", True)], [(i,) for i in range(1, 11)])
        db.add("s.membership", [("membership_id", "integer", True), ("customer_id", "integer", False)],
               [(i, i + 100) for i in range(1, 21)])
        db.add("s.note", [("note_id", "integer", True), ("customer_id", "integer", False)],
               [(1, 1), (2, 1)])
        res = run(db, options={"min_matched": 3})
        self.assertTrue(rejections(res, "s.membership", "customer_id", "low_overlap"))
        # one sampled value that matches: fewer than min_matched sampled, all matched -> accepted
        self.assertIsNotNone(rel(res, "s.note", "customer_id"))
        res = run(db, options={"min_ratio": 0.5, "min_matched": 3})
        self.assertIsNone(rel(res, "s.membership", "customer_id"))


class LlmTests(unittest.TestCase):
    def db(self):
        db = FakeDB()
        db.add("hr.employee", [("employee_id", "integer", True), ("full_name", "text", False),
                               ("manager_id", "integer", False)],
               [(i, f"E{i}", None if i <= 3 else i % 3 + 1) for i in range(1, 21)])
        db.add("crm.customer", [("customer_id", "integer", True), ("label", "text", False)],
               [(i, f"C{i}") for i in range(1, 51)], label="Customer")
        db.add("crm.order", [("order_id", "integer", True), ("buyer", "integer", False),
                             ("approver", "integer", False)],
               [(i, i % 12 + 1, i % 10 + 1) for i in range(1, 41)])
        return db

    def test_without_llm_value_only_is_ambiguous(self):
        res = run(self.db())
        self.assertIsNone(rel(res, "crm.order", "buyer"))
        self.assertTrue(rejections(res, "crm.order", "buyer", "ambiguous"))

    def test_self_reference(self):
        res = run(self.db())
        r = rel(res, "hr.employee", "manager_id")
        self.assertEqual((r["parent_table"], r["parent_column"]), ("hr.employee", "employee_id"))
        self.assertEqual(r["evidence"]["name_rule"], "self_parent")

    def test_llm_choice_validated(self):
        prompts = []

        def llm(prompt):
            prompts.append(prompt)
            return ('```json\n{"choices": ['
                    '{"child_table": "crm.order", "child_column": "buyer", '
                    '"parent_table": "crm.customer", "parent_column": "customer_id"},'
                    '{"child_table": "crm.order", "child_column": "approver", '
                    '"parent_table": "hr.person", "parent_column": "person_id"},'
                    '{"child_table": "crm.order", "child_column": "order_id", '
                    '"parent_table": "crm.customer", "parent_column": "customer_id"}'
                    ']}\n```')

        res = run(self.db(), llm=llm)
        self.assertEqual(len(prompts), 1)
        self.assertIn("crm.order . buyer", prompts[0])
        self.assertIn("crm.customer [Customer] . customer_id", prompts[0])
        self.assertNotIn("manager_id", prompts[0])  # strong-name children never go to the LLM
        r = rel(res, "crm.order", "buyer")
        self.assertEqual((r["parent_table"], r["parent_column"]), ("crm.customer", "customer_id"))
        self.assertTrue(r["evidence"]["llm"])
        self.assertLessEqual(r["confidence"], 0.6)
        self.assertEqual(r["evidence"]["name_rule"], "value_only")
        self.assertTrue(rejections(res, "crm.order", "buyer", "weaker_than"))
        # the invalid choice (hr.person was never offered) is ignored -> deterministic fallback
        self.assertIsNone(rel(res, "crm.order", "approver"))
        self.assertTrue(rejections(res, "crm.order", "approver", "ambiguous"))
        self.assertIsNone(rel(res, "crm.order", "order_id"))
        self.assertTrue(any("not among the offered candidates" in n for n in res["notes"]))
        for r in res["relationships"]:
            self.assertNotEqual(r["parent_table"], "hr.person")

    def test_llm_decline_and_failure(self):
        res = run(self.db(), llm=lambda p: '{"choices": [{"child_table": "crm.order", "child_column": "buyer",'
                                           ' "parent_table": null, "parent_column": null}]}')
        self.assertTrue(rejections(res, "crm.order", "buyer", "llm_declined"))

        def broken(prompt):
            raise TimeoutError("slow")

        res = run(self.db(), llm=broken)
        self.assertTrue(rejections(res, "crm.order", "buyer", "ambiguous"))
        self.assertTrue(any("llm call failed" in n for n in res["notes"]))
        res = run(self.db(), llm=lambda p: "I think buyer is a customer.")
        self.assertTrue(any("not the expected JSON" in n for n in res["notes"]))


class EdgeCaseTests(unittest.TestCase):
    def test_reverse_pair_keeps_one_direction(self):
        db = FakeDB()
        db.add("a.order", [("order_id", "integer", True), ("amount_total", "numeric(10,2)", False)],
               [(i, "1.50") for i in range(1, 31)])
        db.add("a.order_summary", [("order_id", "integer", True), ("lines", "integer", False)],
               [(i, 1) for i in range(1, 31)])
        res = run(db)
        r = rel(res, "a.order_summary", "order_id")
        self.assertEqual((r["parent_table"], r["parent_column"]), ("a.order", "order_id"))
        self.assertIsNone(rel(res, "a.order", "order_id"))
        self.assertTrue(rejections(res, "a.order", "order_id", "reverse_of"))

    def test_missing_stats_and_types(self):
        db = FakeDB()
        db.add("x.customer", [("customer_id", "", True)], [(i,) for i in range(1, 11)])
        db.add("x.membership", [("membership_id", "integer", True), ("customer_id", None, False)],
               [(i, i % 10 + 1) for i in range(1, 31)])
        res = infer(db.catalog(), db.stats(), db.overlap)
        self.assertIsNotNone(rel(res, "x.membership", "customer_id"))
        self.assertTrue(any("inferred from samples" in n for n in res["notes"]))
        # no stats at all: declared keys are trusted as parents, overlap still decides
        typed = [{"table": "x.customer", "columns": [{"name": "customer_id", "type": "integer", "key": True}]},
                 {"table": "x.membership", "columns": [{"name": "membership_id", "type": "integer", "key": True},
                                                       {"name": "customer_id", "type": "integer", "key": False}]}]
        res = infer(typed, {}, db.overlap)
        self.assertIsNotNone(rel(res, "x.membership", "customer_id"))
        # without a type and without stats the family is unknown: nothing is guessed
        res = infer(db.catalog(), {}, db.overlap)
        self.assertEqual(res["relationships"], [])

    def test_options_and_empty_input(self):
        res = infer([], {}, lambda *a: {}, options={"bogus": 1})
        self.assertEqual(res["relationships"], [])
        self.assertEqual(res["checks"], 0)
        self.assertTrue(any("unknown option" in n for n in res["notes"]))
        self.assertEqual(relinfer.DEFAULT_OPTIONS["max_checks"], 600)



# ---------------------------------------------------------------------------
# Copies, audit columns, run-together names, extension tables, budget, options
# (the names below are made up for these tests; no real catalog is copied)
# ---------------------------------------------------------------------------

def shop_db():
    db = FakeDB()
    db.add("shop.customers", [("customerid", "integer", False), ("name", "text", False)],
           [(i, f"Customer {i}") for i in range(1, 31)])
    order_cols = [("orderid", "integer", False), ("customerid", "integer", False),
                  ("orderdate", "date", False), ("total", "numeric(10,2)", False)]
    orders = [(i, i % 30 + 1, f"2025-01-{i % 28 + 1:02d}", f"{i}.50") for i in range(1, 61)]
    db.add("shop.orders", order_cols, orders)
    # history copies of orders: same columns (plus when it was archived), same values
    db.add("shop.orders_archive", order_cols + [("archived_at", "timestamp", False)],
           [r + ("2025-02-01 00:00:00",) for r in orders])
    db.add("shop.ordersarchive", order_cols, orders)
    # named like a history table, but its own thing (different columns): stays a table
    db.add("shop.customerhistory", [("customerhistoryid", "integer", False), ("customerid", "integer", False),
                                    ("event", "text", False)],
           [(i, i % 30 + 1, ["joined", "moved"][i % 2]) for i in range(1, 41)])
    # views: the catalog says so / the name says so / a subset of orders' columns with no key
    db.add("shop.order_summary", [("orderid", "integer", False), ("customerid", "integer", False),
                                  ("total", "numeric(10,2)", False)],
           [(i, i % 30 + 1, f"{i}.50") for i in range(1, 61)])
    db.add("shop.v_customers", [("customerid", "integer", False), ("name", "text", False)],
           [(i, f"Customer {i}") for i in range(1, 31)])
    db.add("shop.big_orders", [("orderid", "integer", False), ("customerid", "integer", False),
                               ("total", "numeric(10,2)", False)],
           [(i, i % 30 + 1, f"{i}.50") for i in range(31, 61)])
    # ids and an audit column only: a link table, not a view, even though orders has all three
    db.add("shop.order_links", [("orderid", "integer", False), ("customerid", "integer", False),
                                ("orderdate", "date", False)],
           [(i, (i * 7) % 30 + 1, "2025-01-01") for i in range(1, 41)])
    return db


def shop_catalog(db):
    catalog = db.catalog()
    for t in catalog:
        if t["table"] == "shop.order_summary":
            t["kind"] = "view"
    return catalog


class CopiesTests(unittest.TestCase):
    """1. archive/history tables and views are neither parents nor children."""

    @classmethod
    def setUpClass(cls):
        cls.db = shop_db()
        cls.result = infer(shop_catalog(cls.db), cls.db.stats(), cls.db.overlap)

    def test_archive_tables(self):
        t = self.result["tables"]
        for name in ("shop.orders_archive", "shop.ordersarchive"):
            self.assertEqual(t[name]["kind"], "archive", name)
            self.assertEqual(t[name]["archive_of"], "shop.orders", name)
            self.assertIsNone(t[name]["view_of"])
            rej = [r for r in self.result["rejected"] if r["child_table"] == name]
            self.assertEqual([(r["reason"], r["child_column"], r["parent_table"]) for r in rej],
                             [("archive_of", None, "shop.orders")])
        # a history-named table with other columns is an ordinary table
        self.assertEqual(t["shop.customerhistory"]["kind"], "table")
        r = rel(self.result, "shop.customerhistory", "customerid")
        self.assertEqual((r["parent_table"], r["parent_column"]), ("shop.customers", "customerid"))

    def test_views(self):
        t = self.result["tables"]
        self.assertEqual((t["shop.order_summary"]["kind"], t["shop.order_summary"]["view_of"]), ("view", "shop.orders"))
        self.assertEqual((t["shop.v_customers"]["kind"], t["shop.v_customers"]["view_of"]), ("view", "shop.customers"))
        self.assertEqual((t["shop.big_orders"]["kind"], t["shop.big_orders"]["view_of"]), ("view", "shop.orders"))
        self.assertEqual(t["shop.order_links"]["kind"], "table")
        self.assertTrue(rel(self.result, "shop.order_links", "orderid"))
        self.assertTrue(rejections(self.result, "shop.v_customers", None, "view_of"))

    def test_copies_are_never_measured(self):
        copies = {"shop.orders_archive", "shop.ordersarchive", "shop.order_summary", "shop.v_customers", "shop.big_orders"}
        for ct, _, pt, _ in self.db.calls:
            self.assertNotIn(ct, copies)
            self.assertNotIn(pt, copies)
        for r in self.result["relationships"]:
            self.assertNotIn(r["child_table"], copies)
            self.assertNotIn(r["parent_table"], copies)
        r = rel(self.result, "shop.orders", "customerid")
        self.assertEqual((r["parent_table"], r["parent_column"]), ("shop.customers", "customerid"))

    def test_without_the_catalog_kind_a_view_with_its_own_columns_stays(self):
        db = shop_db()
        res = infer(db.catalog(), db.stats(), db.overlap)  # no "kind": order_summary is a subset view anyway
        self.assertEqual(res["tables"]["shop.order_summary"]["kind"], "view")


def clinic_db():
    db = FakeDB()
    db.add("clinic.towns", [("townid", "integer", False), ("townname", "text", False)],
           [(i, f"Town {i}") for i in range(1, 31)])
    # staff numbers start at 101 so that value overlap alone tells staff from the other tables
    db.add("clinic.staffmembers", [("staffmemberid", "integer", False), ("fullname", "text", False),
                                   ("supervisorid", "integer", False)],
           [(100 + i, f"Staff {i}", None if i <= 4 else 100 + i % 4 + 1) for i in range(1, 41)])
    db.add("clinic.wards", [("wardid", "integer", False), ("wardname", "text", False),
                            ("headnursestaffmemberid", "integer", False)],
           [(i, f"Ward {i}", 110 + i) for i in range(1, 13)])
    db.add("clinic.admissions", [("admissionid", "integer", False), ("wardid", "integer", False),
                                 ("attendingstaffmemberid", "integer", False), ("referraltownid", "integer", False),
                                 ("lastchangedby", "integer", False), ("roomqty", "integer", False)],
           [(i, i % 12 + 1, 100 + i % 40 + 1, i % 30 + 1, 100 + i % 40 + 1, i % 9 + 1) for i in range(1, 81)])
    db.add("clinic.bed_types", [("bed_type_id", "integer", False), ("label", "text", False)],
           [(i, f"Bed {i}") for i in range(1, 11)])
    db.add("clinic.beds", [("bedid", "integer", False), ("bedtypeid", "integer", False)],
           [(i, i % 10 + 1) for i in range(1, 51)])
    return db


class AuditTests(unittest.TestCase):
    """2. audit columns are not children unless include_audit is set."""

    def test_audit_column_rejected(self):
        db = clinic_db()
        res = run(db)
        self.assertIsNone(rel(res, "clinic.admissions", "lastchangedby"))
        self.assertTrue(rejections(res, "clinic.admissions", "lastchangedby", "audit_column"))
        self.assertFalse([c for c in db.calls if c[1] == "lastchangedby"])

    def test_audit_names(self):
        for name in ("created_by", "CreatedBy", "lastchangedby", "modified_by", "updatedBy", "deleted_by_user_id",
                     "LastModifiedBy", "editedby"):
            self.assertTrue(relinfer._audit_name(relinfer._raw_tokens(name)), name)
        for name in ("created_at", "supplier_id", "bypass", "standby", "nearby_id"):
            self.assertFalse(relinfer._audit_name(relinfer._raw_tokens(name)), name)

    def test_include_audit(self):
        db = clinic_db()
        res = run(db, options={"include_audit": True})
        r = rel(res, "clinic.admissions", "lastchangedby")
        self.assertEqual((r["parent_table"], r["parent_column"]), ("clinic.staffmembers", "staffmemberid"))
        self.assertFalse(rejections(res, "clinic.admissions", "lastchangedby", "audit_column"))
        # created_by is a trap name without the option and a child with it
        db = FakeDB()
        db.add("s.users", [("user_id", "integer", True)], [(i,) for i in range(1, 21)])
        db.add("s.notes", [("note_id", "integer", True), ("created_by", "integer", False)],
               [(i, i % 20 + 1) for i in range(1, 41)])
        self.assertTrue(rejections(run(db), "s.notes", "created_by", "audit_column"))
        self.assertIsNotNone(rel(run(db, options={"include_audit": True}), "s.notes", "created_by"))


class RunTogetherNameTests(unittest.TestCase):
    """3. run-together lower-case names are cut with the catalog's own words."""

    @classmethod
    def setUpClass(cls):
        cls.db = clinic_db()
        cls.result = run(cls.db)

    def test_role_prefixed_columns(self):
        cases = {
            ("clinic.admissions", "attendingstaffmemberid"): ("clinic.staffmembers", "staffmemberid", "attending"),
            ("clinic.admissions", "referraltownid"): ("clinic.towns", "townid", "referral"),
            ("clinic.wards", "headnursestaffmemberid"): ("clinic.staffmembers", "staffmemberid", "headnurse"),
        }
        for (ct, cc), (pt, pc, role) in cases.items():
            r = rel(self.result, ct, cc)
            self.assertIsNotNone(r, cc)
            self.assertEqual((r["parent_table"], r["parent_column"]), (pt, pc), cc)
            self.assertEqual(r["evidence"]["name_rule"], "table_token", cc)
            self.assertGreaterEqual(r["evidence"]["name_score"], 0.75)
            self.assertEqual(r["evidence"]["role"], role)
        r = rel(self.result, "clinic.admissions", "attendingstaffmemberid")
        self.assertEqual(r["evidence"]["name_parts"], ["attending", "staffmember", "id"])
        self.assertEqual(r["suggested_name"], "ATTENDING_STAFFMEMBER")

    def test_plain_run_together_key_and_mixed_conventions(self):
        r = rel(self.result, "clinic.admissions", "wardid")
        self.assertEqual((r["parent_table"], r["parent_column"], r["evidence"]["name_rule"]),
                         ("clinic.wards", "wardid", "table_key"))
        r = rel(self.result, "clinic.beds", "bedtypeid")  # bed_types.bed_type_id, written run together
        self.assertEqual((r["parent_table"], r["parent_column"], r["evidence"]["name_rule"]),
                         ("clinic.bed_types", "bed_type_id", "table_key"))
        self.assertEqual(r["evidence"]["name_parts"], ["bed", "type", "id"])

    def test_self_reference_run_together(self):
        r = rel(self.result, "clinic.staffmembers", "supervisorid")
        self.assertEqual((r["parent_table"], r["parent_column"], r["evidence"]["name_rule"]),
                         ("clinic.staffmembers", "staffmemberid", "self_parent"))

    def test_value_words_and_own_keys(self):
        self.assertIsNone(rel(self.result, "clinic.admissions", "roomqty"))
        self.assertTrue(rejections(self.result, "clinic.admissions", "roomqty", "trap_name"))
        for t, c in (("clinic.towns", "townid"), ("clinic.admissions", "admissionid"), ("clinic.beds", "bedid")):
            self.assertIsNone(rel(self.result, t, c))

    def test_cut_is_dictionary_bound_and_deterministic(self):
        v = relinfer._Vocab()
        v.add(["towns"], True)
        v.add(["staff", "members"], True)
        self.assertEqual(v.split("pickuptownid"), (("pickup", "town", "id"), "pickup"))
        self.assertEqual(v.split("staffmemberid"), (("staff", "member", "id"), None))
        self.assertEqual(v.split("grid"), (("grid",), None))            # 'gr' is not a word
        self.assertEqual(v.split("paid"), (("paid",), None))
        self.assertEqual(v.split("unknownthingid"), (("unknownthingid",), None))  # no word ends it: unchanged
        self.assertEqual(v.split("altown"), (("altown",), None))        # a role prefix needs 3+ letters
        self.assertEqual(v.split("reportsto"), (("reports", "to"), None))
        w = relinfer._Vocab()
        w.add(["staff", "members"], True)
        w.add(["towns"], True)
        self.assertEqual(w.words, v.words)
        db = clinic_db()
        catalog = db.catalog()
        random.Random(5).shuffle(catalog)
        for t in catalog:
            random.Random(9).shuffle(t["columns"])
        again = infer(catalog, db.stats(), db.overlap)
        self.assertEqual(again["relationships"], self.result["relationships"])
        self.assertEqual(again["rejected"], self.result["rejected"])
        self.assertEqual(again["tables"], self.result["tables"])

    def test_table_name_parts(self):
        self.assertEqual(self.result["tables"]["clinic.bed_types"]["name_parts"], ["bed", "type"])
        self.assertEqual(self.result["tables"]["clinic.staffmembers"]["name_parts"], ["staffmember"])


class ExtensionTableTests(unittest.TestCase):
    """4. a 1:1 extension table is not chosen over the table it extends."""

    def test_named_child_prefers_the_base(self):
        db = FakeDB()
        db.add("rx.drugs", [("drugid", "integer", False), ("drugname", "text", False)],
               [(i, f"Drug {i}") for i in range(1, 31)])
        db.add("rx.drugstock", [("drugid", "integer", False), ("onhand", "integer", False)],
               [(i, i * 3) for i in range(1, 31)])
        db.add("rx.refills", [("refillid", "integer", False), ("drugid", "integer", False)],
               [(i, i % 30 + 1) for i in range(1, 91)])
        res = run(db)
        r = rel(res, "rx.refills", "drugid")
        self.assertEqual((r["parent_table"], r["parent_column"]), ("rx.drugs", "drugid"))
        self.assertTrue(rejections(res, "rx.refills", "drugid", "extension_of"))
        r = rel(res, "rx.drugstock", "drugid")
        self.assertEqual((r["parent_table"], r["cardinality"]), ("rx.drugs", "1:1"))
        self.assertEqual(res["tables"]["rx.drugstock"]["extension_of"], "rx.drugs")
        self.assertIsNone(res["tables"]["rx.drugs"]["extension_of"])

    def test_value_only_child_is_not_ambiguous_between_base_and_extension(self):
        db = FakeDB()
        db.add("crm.accounts", [("account_code", "character varying(8)", False), ("account_name", "text", False)],
               [(f"A{i:03d}", f"Account {i}") for i in range(1, 41)])
        db.add("crm.account_profiles", [("account_code", "character varying(8)", False), ("tier", "text", False)],
               [(f"A{i:03d}", ["gold", "silver"][i % 2]) for i in range(1, 41)])
        db.add("crm.memberships", [("membership_no", "integer", False), ("payer", "character varying(8)", False)],
               [(i, f"A{i % 40 + 1:03d}") for i in range(1, 101)])
        res = run(db)
        r = rel(res, "crm.memberships", "payer")
        self.assertEqual((r["parent_table"], r["parent_column"]), ("crm.accounts", "account_code"))
        rej = rejections(res, "crm.memberships", "payer", "extension_of")
        self.assertEqual([x["parent_table"] for x in rej], ["crm.account_profiles"])
        self.assertFalse(rejections(res, "crm.memberships", "payer", "ambiguous"))


class FairBudgetTests(unittest.TestCase):
    """5. every child column's best candidate is checked before any column's second."""

    def db(self):
        db = FakeDB()
        for ds in ("a", "b", "c"):  # the same region table in three sources: many 1.0 candidates
            db.add(f"{ds}.region", [("region_id", "integer", False), ("region_name", "text", False)],
                   [(i, f"R{i}") for i in range(1, 21)])
        db.add("d.warehouse", [("warehouse_id", "integer", False), ("wh_label", "text", False)],
               [(i, f"W{i}") for i in range(1, 11)])
        db.add("d.store", [("store_id", "integer", False), ("region_id", "integer", False),
                           ("home_warehouse_id", "integer", False)],
               [(i, i % 20 + 1, i % 10 + 1) for i in range(1, 51)])
        return db

    def test_first_round_reaches_every_column(self):
        db = self.db()
        children = 5  # three region.region_id, store.region_id, store.home_warehouse_id
        res = run(db, options={"max_checks": children})
        self.assertEqual(res["checks"], children)
        self.assertEqual(len({(c[0], c[1]) for c in db.calls}), children)
        r = rel(res, "d.store", "home_warehouse_id")
        self.assertEqual((r["parent_table"], r["parent_column"]), ("d.warehouse", "warehouse_id"))
        self.assertTrue([x for x in res["rejected"] if x["reason"] == "budget"])
        # with room for everything, the same answer for the warehouse and every pair checked
        db = self.db()
        full = run(db)
        self.assertEqual(rel(full, "d.store", "home_warehouse_id")["parent_table"], "d.warehouse")
        self.assertFalse([x for x in full["rejected"] if x["reason"] == "budget"])

    def test_default_budget(self):
        self.assertEqual(relinfer.DEFAULT_OPTIONS["max_checks"], 600)


class OptionTests(unittest.TestCase):
    """6. options: checked strictly for the endpoint, applied by infer()."""

    def test_check_options(self):
        self.assertEqual(relinfer.check_options(None), [])
        self.assertEqual(relinfer.check_options({"max_checks": 50, "include_audit": True, "min_ratio": 0.9}), [])
        self.assertTrue(any("max_check" in e for e in relinfer.check_options({"max_check": 50})))
        self.assertTrue(relinfer.check_options({"include_audit": "maybe"}))
        self.assertTrue(relinfer.check_options({"max_checks": True}))
        self.assertTrue(relinfer.check_options({"max_checks": 2.5}))
        self.assertTrue(relinfer.check_options({"min_ratio": 1.5}))
        self.assertTrue(relinfer.check_options([1]))

    def test_suggest_request_options(self):
        import suggest  # stdin/neo4j are only touched by main()
        self.assertIsNone(suggest.request_options({}))
        self.assertEqual(suggest.request_options({"options": {"max_checks": 10}}), {"max_checks": 10})
        with self.assertRaises(suggest.BadRequest):
            suggest.request_options({"options": {"maxchecks": 10}})
        with self.assertRaises(suggest.BadRequest):
            suggest.request_options({"options": {"include_audit": "x"}})
        db = shop_db()
        catalog = db.catalog()
        out = infer(catalog, db.stats(), db.overlap)
        merged = suggest.merge_tables(out, catalog, db.stats(), {"shop.orders": [{"node": "Order", "graph": "g", "key": "orderid"}]})
        self.assertEqual(merged["shop.orders"]["virtual_nodes"][0]["node"], "Order")
        self.assertIn("orderid", merged["shop.orders"]["key_candidates"])
        self.assertEqual((merged["shop.orders_archive"]["kind"], merged["shop.orders_archive"]["archive_of"]),
                         ("archive", "shop.orders"))
        for key in ("kind", "archive_of", "view_of", "extension_of", "junction", "name_parts"):
            self.assertIn(key, merged["shop.customers"])

    def test_bad_option_value_falls_back_with_a_note(self):
        res = run(erp_db(), options={"max_checks": "lots"})
        self.assertTrue(any("max_checks" in n for n in res["notes"]))
        self.assertGreater(res["checks"], 0)


class LlmNamePartsTests(unittest.TestCase):
    """7. the LLM sees the dictionary cut of run-together names."""

    def test_prompt_has_name_parts(self):
        db = FakeDB()
        db.add("crm.teams", [("teamid", "integer", False), ("member", "text", False)],
               [(i % 12 + 1, f"M{i}") for i in range(1, 41)])  # teamid repeats: not a parent
        db.add("crm.accounts", [("account_id", "integer", False), ("account_name", "text", False)],
               [(i, f"Acc {i}") for i in range(1, 51)])
        db.add("crm.persons", [("person_id", "integer", False), ("person_name", "text", False)],
               [(i, f"P {i}") for i in range(1, 41)])
        db.add("crm.deals", [("deal_id", "integer", False), ("buyerteamid", "integer", False)],
               [(i, i % 12 + 1) for i in range(1, 61)])
        prompts = []
        res = run(db, llm=lambda p: prompts.append(p) or '{"choices": []}')
        self.assertEqual(len(prompts), 1)
        self.assertIn("crm.deals . buyerteamid", prompts[0])
        self.assertIn("name parts: buyer (role) + team + id", prompts[0])
        self.assertIsNone(rel(res, "crm.deals", "buyerteamid"))  # no LLM choice: still ambiguous



class IdentifierParentTests(unittest.TestCase):
    """A same-named column is evidence only when the parent reads like an identifier."""

    def test_copied_values_are_not_references_but_codes_are(self):
        db = FakeDB()
        db.add("s.customer", [("customer_id", "integer", False), ("address", "text", False),
                              ("country", "text", False)],
               [(i, f"{i} Main Street", f"Country {i}") for i in range(1, 31)])
        db.add("s.product", [("product_id", "integer", False), ("sku", "text", False)],
               [(i, f"SKU-{i:04d}") for i in range(1, 31)])
        db.add("s.shipment", [("shipment_id", "integer", False), ("address", "text", False),
                              ("country", "text", False), ("sku", "text", False)],
               [(i, f"{i % 30 + 1} Main Street", f"Country {i % 30 + 1}", f"SKU-{i % 30 + 1:04d}")
                for i in range(1, 61)])
        res = run(db)
        self.assertIsNone(rel(res, "s.shipment", "address"))
        self.assertIsNone(rel(res, "s.shipment", "country"))
        r = rel(res, "s.shipment", "sku")
        self.assertEqual((r["parent_table"], r["parent_column"], r["evidence"]["name_rule"]),
                         ("s.product", "sku", "same_key"))



# ---------------------------------------------------------------------------
# Round 2: mirrors, sparse and empty columns, role prefixes, self references,
# measures, code-like references, rounds. All names are invented for these tests.
# ---------------------------------------------------------------------------

def mirror_db(view_ds="web", nullable_view=True, project=True, view_first=False):
    """A base schema, plus a schema of views over two of its tables (same key values)."""
    db = FakeDB()
    db.add("core.segments", [("segmentid", "integer", False), ("segmentlabel", "text", False)],
           [(i, f"Segment {i}") for i in range(1, 9)])
    db.add("core.clients", [("clientid", "integer", False), ("clientname", "text", False),
                            ("phone", "text", False), ("segmentid", "integer", False)],
           [(i, f"Client {i:03d}", f"555-{i:04d}", i % 8 + 1) for i in range(1, 61)])
    db.add("core.bookings", [("bookingid", "integer", False), ("clientid", "integer", False),
                             ("note", "text", False)],
           [(i, i % 60 + 1, f"n{i}") for i in range(1, 201)])
    db.add("core.reviews", [("reviewid", "integer", False), ("clientid", "integer", False),
                            ("bookingid", "integer", False)],
           [(i, i % 60 + 1, i % 200 + 1) for i in range(1, 151)])
    cols = [("clientid", "integer", False), ("clientname", "text", False), ("phone", "text", False)]
    if not project:
        cols.append(("segmentid", "integer", False))
    view = f"{view_ds}.clients"
    db.add(view, cols, [r[:len(cols)] for r in
                        [(i, f"Client {i:03d}", f"555-{i:04d}", i % 8 + 1) for i in range(1, 61)]])
    db.add(f"{view_ds}.segments", [("segmentid", "integer", False), ("segmentlabel", "text", False)],
           [(i, f"Segment {i}") for i in range(1, 9)])
    catalog = db.catalog()
    for t in catalog:
        if t["table"].startswith(view_ds + "."):
            for c in t["columns"]:
                c["nullable"] = True if nullable_view else False
        else:
            for c in t["columns"]:
                c["nullable"] = not c["name"].endswith("id") or c["name"] != t["columns"][0]["name"]
    if view_first:
        catalog.sort(key=lambda t: t["table"], reverse=True)
    return db, catalog


class MirrorViewTests(unittest.TestCase):
    """A view in another schema over a base table, same key values: found by its values."""

    def check(self, res, view_ds):
        t = res["tables"]
        for name in (f"{view_ds}.clients", f"{view_ds}.segments"):
            base = name.replace(view_ds + ".", "core.")
            self.assertEqual((t[name]["kind"], t[name]["view_of"], t[name]["mirror"]), ("view", base, True), name)
            self.assertEqual(t[base]["kind"], "table")
            self.assertIsNone(t[base]["extension_of"], base)
            self.assertTrue(rejections(res, name, None, "view_of"))
        for r in res["relationships"]:
            self.assertNotIn(view_ds + ".", r["child_table"] + r["parent_table"])
        for col in ("clientid",):
            for child in ("core.bookings", "core.reviews"):
                r = rel(res, child, col)
                self.assertEqual((r["parent_table"], r["parent_column"]), ("core.clients", "clientid"), child)
        r = rel(res, "core.clients", "segmentid")
        self.assertEqual(r["parent_table"], "core.segments")
        self.assertIsNone(rel(res, "core.clients", "clientid"))  # no base -> view 1:1 link
        self.assertTrue(any("found by their values" in n for n in res["notes"]))

    def test_projection_view_nullable(self):
        db, catalog = mirror_db()
        self.check(infer(catalog, db.stats(), db.overlap), "web")

    def test_view_schema_sorts_first_and_says_not_null(self):
        # nothing in the metadata tells them apart: the base holds the view's columns and more
        db, catalog = mirror_db(view_ds="aview", nullable_view=False, view_first=True)
        self.check(infer(catalog, db.stats(), db.overlap), "aview")

    def test_full_copy_in_a_smaller_schema(self):
        # every column copied, NOT NULL copied too: the base is in the schema where most tables live
        db, catalog = mirror_db(view_ds="aview", nullable_view=False, project=False)
        self.check(infer(catalog, db.stats(), db.overlap), "aview")

    def test_catalog_kind_still_wins(self):
        db, catalog = mirror_db()
        for t in catalog:
            if t["table"].startswith("web."):
                t["kind"] = "view"
        res = infer(catalog, db.stats(), db.overlap)
        self.assertEqual(res["tables"]["web.clients"]["view_of"], "core.clients")
        self.assertFalse(res["tables"]["web.clients"]["mirror"])  # told, not found

    def test_related_tables_sharing_references_are_not_copies(self):
        # one payment per booking: equal key sets, shared reference columns, own columns each
        db = FakeDB()
        db.add("ops.clients", [("clientid", "integer", True), ("clientname", "text", False)],
               [(i, f"C{i}") for i in range(1, 41)])
        db.add("ops.agents", [("agentid", "integer", True), ("agentname", "text", False)],
               [(i, f"A{i}") for i in range(1, 9)])
        db.add("ops.bookings", [("bookingid", "integer", True), ("clientid", "integer", False),
                                ("agentid", "integer", False), ("bookedon", "date", False),
                                ("seats", "integer", False)],
               [(i, i % 40 + 1, i % 8 + 1, f"2025-03-{i % 28 + 1:02d}", i % 4 + 1) for i in range(1, 121)])
        db.add("ops.payments", [("paymentid", "integer", True), ("bookingid", "integer", False),
                                ("clientid", "integer", False), ("agentid", "integer", False),
                                ("amount", "numeric(8,2)", False)],
               [(i + 500, i, i % 40 + 1, i % 8 + 1, f"{i}.00") for i in range(1, 121)])
        res = run(db)
        for t in ("ops.bookings", "ops.payments"):
            self.assertEqual(res["tables"][t]["kind"], "table", t)
        r = rel(res, "ops.payments", "bookingid")
        self.assertEqual((r["parent_table"], r["cardinality"]), ("ops.bookings", "1:1"))

    def test_mutual_copies_never_reject_both(self):
        # two same-named tables with the same keys but nothing else in common (not a mirror by
        # columns): each is a 1:1 copy of the other by name; references keep one parent
        db = FakeDB()
        db.add("crm.members", [("memberid", "integer", False), ("tier", "text", False)],
               [(i, "gold" if i % 2 else "silver") for i in range(1, 51)])
        db.add("web.members", [("memberid", "integer", False), ("theme", "text", False)],
               [(i, "dark" if i % 3 else "light") for i in range(1, 51)])
        db.add("crm.tickets", [("ticketid", "integer", False), ("memberid", "integer", False)],
               [(i, i % 50 + 1) for i in range(1, 101)])
        db.add("crm.notes", [("noteid", "integer", False), ("memberid", "integer", False)],
               [(i, i % 50 + 1) for i in range(1, 81)])
        db.add("crm.labels", [("labelid", "integer", False), ("labeltext", "text", False)],
               [(i, f"L{i}") for i in range(1, 11)])
        res = run(db)
        for child in ("crm.tickets", "crm.notes"):
            r = rel(res, child, "memberid")
            self.assertIsNotNone(r, child)
            self.assertEqual(r["parent_table"], "crm.members")  # the schema where most tables live
        ext = [t for t, v in res["tables"].items() if v["extension_of"]]
        self.assertEqual(ext, ["web.members"])

    def test_mirror_checks_reuse_and_budget(self):
        db, catalog = mirror_db()
        res = infer(catalog, db.stats(), db.overlap)
        self.assertEqual(res["checks"], len(db.calls))
        self.assertEqual(len(db.calls), len(set(db.calls)))  # no pair measured twice


def sparse_db():
    db = FakeDB()
    db.add("ref.regions", [("regionid", "integer", False), ("regionname", "text", False)],
           [(i, f"Region {i}") for i in range(1, 13)])
    db.add("ref.languages", [("language_id", "integer", False), ("language_name", "text", False)],
           [(i, f"Lang {i}") for i in range(1, 7)])
    # filled only lately: the last 48 of 1,200 rows (4%) — none in the first 1,000 the stats read
    db.add("ops.visits", [("visitid", "integer", False), ("regionid", "integer", False),
                          ("original_language_id", "integer", False), ("memo", "text", False)],
           [(i, (i % 12 + 1) if i > 1152 else None, None, f"v{i}") for i in range(1, 1201)])
    # 4% within the sample
    db.add("ops.calls", [("callid", "integer", False), ("followupregionid", "integer", False)],
           [(i, (i % 12 + 1) if i % 25 == 0 else None) for i in range(1, 501)])
    # a table with no rows at all
    db.add("ops.transfers", [("transferid", "integer", False), ("regionid", "integer", False),
                             ("note", "text", False)], [])
    return db


class SparseAndEmptyTests(unittest.TestCase):
    """Columns with few or no values: measured on their non-null values; none -> unverified."""

    @classmethod
    def setUpClass(cls):
        cls.db = sparse_db()
        cls.result = run(cls.db)

    def test_values_after_the_sample(self):
        r = rel(self.result, "ops.visits", "regionid")
        self.assertEqual((r["parent_table"], r["parent_column"]), ("ref.regions", "regionid"))
        self.assertTrue(r["evidence"]["sparse"])
        self.assertEqual(r["evidence"]["non_null_share"], 0.0)
        self.assertFalse(r["evidence"]["unverified"])
        self.assertEqual(r["evidence"]["ratio"], 1.0)
        self.assertIn("sparse", r["evidence"]["detail"])

    def test_sparse_within_the_sample(self):
        r = rel(self.result, "ops.calls", "followupregionid")
        self.assertEqual(r["parent_table"], "ref.regions")
        self.assertTrue(r["evidence"]["sparse"])
        self.assertLess(r["evidence"]["non_null_share"], 0.1)
        dense = run(sparse_db(), options={"min_matched": 1})
        self.assertLessEqual(r["confidence"], rel(dense, "ops.calls", "followupregionid")["confidence"])

    def test_empty_column_is_unverified(self):
        self.assertIsNone(rel(self.result, "ops.visits", "original_language_id"))
        u = [x for x in self.result["unverified"] if x["child_column"] == "original_language_id"]
        self.assertEqual(len(u), 1)
        u = u[0]
        self.assertEqual((u["parent_table"], u["parent_column"]), ("ref.languages", "language_id"))
        self.assertTrue(u["evidence"]["unverified"])
        self.assertEqual(u["evidence"]["sampled"], 0)
        self.assertLess(u["confidence"], 0.7)
        # one check told it apart from a sparse column
        calls = [c for c in self.db.calls if c[1] == "original_language_id"]
        self.assertEqual(len(calls), 1)

    def test_table_without_rows_is_unverified_and_never_measured(self):
        u = [x for x in self.result["unverified"] if x["child_table"] == "ops.transfers"]
        self.assertEqual([(x["child_column"], x["parent_table"]) for x in u], [("regionid", "ref.regions")])
        self.assertFalse([c for c in self.db.calls if "ops.transfers" in (c[0], c[2])])
        for r in self.result["relationships"]:
            self.assertGreaterEqual(r["evidence"]["ratio"], 0.8)  # every measured link holds
            self.assertFalse(r["evidence"]["unverified"])

    def test_empty_column_without_a_name_gets_nothing(self):
        db = FakeDB()
        db.add("ref.regions", [("regionid", "integer", False)], [(i,) for i in range(1, 13)])
        db.add("ops.logs", [("logid", "integer", False), ("extra", "integer", False)],
               [(i, None) for i in range(1, 50)])
        res = run(db)
        self.assertEqual(res["unverified"], [])
        self.assertIsNone(rel(res, "ops.logs", "extra"))


class RolePrefixTests(unittest.TestCase):
    """<role><entity>id pointing at a small lookup table, low cardinality and all."""

    def db(self):
        db = FakeDB()
        db.add("geo.zones", [("zoneid", "integer", False), ("zonename", "text", False)],
               [(i, f"Zone {i}") for i in range(1, 6)])
        db.add("inv.mailer_types", [("mailer_type_id", "integer", False), ("label", "text", False)],
               [(i, f"P{i}") for i in range(1, 5)])
        db.add("inv.parcels", [("parcelid", "integer", False), ("tozoneid", "integer", False),
                               ("returnmailerid", "integer", False), ("pickupzoneid", "integer", False),
                               ("weight", "integer", False)],
               [(i, i % 3 + 1, i % 2 + 1, i % 4 + 2, i * 7) for i in range(1, 61)])
        return db

    def test_role_and_entity_on_a_small_lookup(self):
        res = run(self.db())
        r = rel(res, "inv.parcels", "pickupzoneid")  # the dictionary cuts pickup + zone + id
        self.assertEqual((r["parent_table"], r["evidence"]["name_rule"]), ("geo.zones", "table_token"))
        r = rel(res, "inv.parcels", "tozoneid")  # a 2-letter role the dictionary does not cut off
        self.assertEqual((r["parent_table"], r["parent_column"]), ("geo.zones", "zoneid"))
        self.assertEqual(r["evidence"]["name_rule"], "role_part")
        self.assertGreaterEqual(r["confidence"], 0.7)
        r = rel(res, "inv.parcels", "returnmailerid")  # the first word of mailer_types
        self.assertEqual((r["parent_table"], r["parent_column"]), ("inv.mailer_types", "mailer_type_id"))
        self.assertEqual(r["evidence"]["name_rule"], "role_part")
        self.assertIsNone(rel(res, "inv.parcels", "weight"))

    def test_needs_every_value(self):
        db = self.db()
        db.tables["inv.parcels"]["rows"][0]["tozoneid"] = 99  # one value not in zones
        res = run(db)
        self.assertIsNone(rel(res, "inv.parcels", "tozoneid"))
        self.assertTrue(rejections(res, "inv.parcels", "tozoneid", "low_overlap"))

    def test_sparse_role_prefixed_column(self):
        db = self.db()
        # filled only in the last rows: nothing in the first 1,000 the stats read
        db.add("inv.crates", [("crateid", "integer", False), ("tozoneid", "integer", False)],
               [(i, (i % 3 + 1) if i > 1100 else None) for i in range(1, 1201)])
        r = rel(run(db), "inv.crates", "tozoneid")
        self.assertEqual((r["parent_table"], r["evidence"]["name_rule"]), ("geo.zones", "role_part"))
        self.assertTrue(r["evidence"]["sparse"])

    def test_a_word_several_tables_share_names_none(self):
        db = self.db()
        db.add("inv.mailer_sizes", [("mailer_size_id", "integer", False), ("label", "text", False)],
               [(i, f"S{i}") for i in range(1, 5)])
        res = run(db)
        self.assertIsNone(rel(res, "inv.parcels", "returnmailerid"))


class SelfReferenceTests(unittest.TestCase):
    """<role><own entity>id inside the same table."""

    def test_fused_and_separated_role_prefix(self):
        db = FakeDB()
        db.add("hr.staffmembers", [("staffmemberid", "integer", False), ("fullname", "text", False),
                                   ("mentorstaffmemberid", "integer", False)],
               [(i, f"S{i}", None if i <= 5 else i % 5 + 1) for i in range(1, 41)])
        db.add("ops.orders", [("order_id", "integer", False), ("previous_order_id", "integer", False),
                              ("note", "text", False)],
               [(i, i - 1 if i > 1 else None, f"o{i}") for i in range(1, 61)])
        res = run(db)
        r = rel(res, "hr.staffmembers", "mentorstaffmemberid")
        self.assertEqual((r["parent_table"], r["parent_column"], r["evidence"]["name_rule"]),
                         ("hr.staffmembers", "staffmemberid", "self_role"))
        self.assertEqual(r["evidence"]["role"], "mentor")
        r = rel(res, "ops.orders", "previous_order_id")
        self.assertEqual((r["parent_table"], r["parent_column"], r["evidence"]["name_rule"]),
                         ("ops.orders", "order_id", "self_role"))

    def test_a_role_naming_another_table_is_not_self(self):
        db = FakeDB()
        db.add("hr.teams", [("teamid", "integer", False), ("teamname", "text", False)],
               [(i, f"T{i}") for i in range(1, 11)])
        db.add("hr.people", [("personid", "integer", False), ("leadteamid", "integer", False)],
               [(i, i % 10 + 1) for i in range(1, 31)])
        res = run(db)
        r = rel(res, "hr.people", "leadteamid")
        self.assertEqual(r["parent_table"], "hr.teams")


class MeasureAndKeyCandidateTests(unittest.TestCase):
    """A quantity unique in the sample is still not a key."""

    def test_key_candidates(self):
        db = FakeDB()
        db.add("wh.snapshots", [("taken_on", "date", False), ("article_code", "text", False),
                                ("on_hand_qty", "integer", False), ("unitprice", "integer", False)],
               [(f"2025-01-0{i % 2 + 1}", f"A-{i % 3}", 100 + i * 7, 10 + i) for i in range(1, 11)])
        db.add("wh.articles", [("label", "text", False), ("article_id", "integer", False),
                               ("safety_stock", "integer", False), ("lead_days", "integer", False)],
               [(f"Article {i}", i, i * 50, i + 3) for i in range(1, 9)])
        res = run(db)
        self.assertEqual(res["tables"]["wh.snapshots"]["key_candidates"], [])
        self.assertEqual(res["tables"]["wh.articles"]["key_candidates"], ["article_id", "label"])
        import suggest
        merged = suggest.merge_tables(res, db.catalog(), db.stats(), {})
        self.assertEqual(merged["wh.articles"]["key_candidates"], ["article_id", "label"])
        self.assertEqual(merged["wh.snapshots"]["key_candidates"], [])

    def test_measure_names(self):
        db = FakeDB()
        db.add("t.x", [(n, "integer", False) for n in ("orderqty", "standardcost", "account", "unit_price",
                                                       "price_list_id", "reorder_level", "amount")],
               [tuple(range(i, i + 7)) for i in range(1, 4)])
        _, by_table, _ = relinfer._prepare(db.catalog(), db.stats(), [])
        got = {c.name: relinfer._is_measure(c) for c in by_table["t.x"]}
        self.assertEqual(got, {"orderqty": True, "standardcost": True, "account": False, "unit_price": True,
                               "price_list_id": False, "reorder_level": True, "amount": True})


class CodeReferenceTests(unittest.TestCase):
    """<x>_code holding code-like values of a small lookup: checked, accepted on full containment."""

    def db(self):
        db = FakeDB()
        db.add("mdm.goods", [("goods_id", "text", False), ("title", "text", False)],
               [(c, f"Goods {c}") for c in ("G-AX", "G-BQ", "G-CZ", "G-DM")])
        db.add("ops.picks", [("pick_no", "text", False), ("article_code", "text", False),
                             ("state", "text", False)],
               [(f"PK-{i:03d}", ["G-AX", "G-BQ", "G-CZ"][i % 3], ["OPEN", "DONE"][i % 2]) for i in range(1, 13)])
        return db

    def test_code_reference(self):
        res = run(self.db())
        r = rel(res, "ops.picks", "article_code")
        self.assertEqual((r["parent_table"], r["parent_column"]), ("mdm.goods", "goods_id"))
        self.assertEqual(r["evidence"]["name_rule"], "code_values")
        self.assertLessEqual(r["confidence"], 0.6)
        self.assertIsNone(rel(res, "ops.picks", "state"))  # no key suffix: a status, not a code reference

    def test_code_reference_needs_every_value(self):
        db = self.db()
        db.tables["ops.picks"]["rows"][0]["article_code"] = "G-ZZ"
        self.assertIsNone(rel(run(db), "ops.picks", "article_code"))


class RoundTests(unittest.TestCase):
    """Checks go out a round at a time; a weaker name is not measured once a stronger one holds."""

    def test_batches_match_one_by_one(self):
        db = erp_db()
        rounds = []

        def many(pairs):
            rounds.append(list(pairs))
            return [db.overlap(*p) for p in pairs]

        batched = infer(db.catalog(), db.stats(), db.overlap, overlap_many=many)
        single = run(erp_db())
        self.assertEqual(batched["relationships"], single["relationships"])
        self.assertEqual(batched["rejected"], single["rejected"])
        self.assertEqual(batched["checks"], sum(len(r) for r in rounds))
        self.assertEqual(batched["rounds"], len(rounds))
        self.assertLess(len(rounds), batched["checks"])

    def test_batch_failure_is_per_pair(self):
        db = erp_db()
        res = infer(db.catalog(), db.stats(), db.overlap, overlap_many=lambda pairs: [RuntimeError("down")] * len(pairs))
        self.assertEqual(res["relationships"], [])
        self.assertTrue([r for r in res["rejected"] if r["reason"] == "overlap_error"])

    def test_row_guids_are_not_measured_against_each_other(self):
        db = FakeDB()
        for n in ("alpha", "beta", "gamma", "delta", "epsilon"):
            db.add(f"s.{n}s", [(f"{n}id", "integer", False), ("rowguid", "uuid", False)],
                   [(i, f"{n[:2]}{i:06d}-0000-0000-0000-000000000000".replace(n[:2], "ab" if n != "beta" else "cd")[:36])
                    for i in range(1, 21)])
        res = run(db)
        self.assertFalse([c for c in db.calls if c[1] == "rowguid"])



class SuggestRunnerTests(unittest.TestCase):
    """suggest.py end to end over a stand-in Bolt driver: stats and checks side by side, one
    session per worker, the same answer as relinfer alone."""

    def fake_neo4j(self, db, kinds=None):
        import re
        import threading
        import types
        seen = {"threads": set(), "sessions": 0, "statements": []}

        class Result(list):
            pass

        class Rec(dict):
            def data(self):
                return dict(self)

        class Session:
            def __init__(self):
                seen["sessions"] += 1

            def run(self, q, **params):
                seen["threads"].add(threading.current_thread().name)
                seen["statements"].append(q)
                if q == "SHOW DATASOURCES":
                    return Result(Rec(name=n) for n in sorted({t.split(".")[0] for t in db.tables}))
                m = re.match(r"SHOW TABLES FROM (\w+)$", q)
                if m:
                    return Result(Rec(table=t, columns=len(db.tables[t]["columns"]), virtual_node=None,
                                      **({"table_type": kinds[t]} if kinds and t in kinds else {}))
                                  for t in sorted(db.tables) if t.split(".")[0] == m.group(1))
                m = re.match(r"SHOW COLUMN STATS FROM ([\w.]+) SAMPLE (\d+)$", q)
                if m:
                    st = db.stats(int(m.group(2)))[m.group(1)]
                    return Result(Rec(column=c, type=ty, nullable=not key, key=key, **st[c])
                                  for c, ty, key in db.tables[m.group(1)]["columns"])
                if q == "SHOW GRAPHS":
                    return Result([Rec(graph="g")])
                if q.startswith("SHOW VIRTUAL"):
                    return Result()
                m = re.match(r"SHOW VALUE OVERLAP FROM ([\w.]+)\((\w+)\) IN ([\w.]+)\((\w+)\) SAMPLE \d+$", q)
                if m:
                    return Result([Rec(**db.overlap(*m.groups()))])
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
        return mod, seen

    def run_suggest(self, db, workers, kinds=None):
        import io
        import json
        import suggest
        from unittest import mock
        mod, seen = self.fake_neo4j(db, kinds)
        env = {"NEO4J_URI": "bolt://test", "NEO4J_USER": "u", "NEO4J_PASSWORD": "p", "OG_SUGGEST_WORKERS": str(workers)}
        out = io.StringIO()
        with mock.patch.dict(sys.modules, {"neo4j": mod}), mock.patch.dict(os.environ, env), \
                mock.patch("sys.stdin", io.StringIO(json.dumps({"datasources": ["erp"]}))), mock.patch("sys.stdout", out):
            self.assertEqual(suggest.main(), 0)
        return json.loads(out.getvalue()), seen

    def test_parallel_matches_relinfer(self):
        res4, seen4 = self.run_suggest(erp_db(), 4)
        res1, seen1 = self.run_suggest(erp_db(), 1)
        direct = run(erp_db())
        for res in (res4, res1):
            self.assertEqual(res["relationships"], direct["relationships"])
            self.assertEqual(res["rejected"], direct["rejected"])
            self.assertEqual(res["checks"], direct["checks"])
            self.assertEqual(res["queries"]["overlap"], direct["checks"])
            self.assertEqual(res["queries"]["stats"], len(erp_db().tables))
            for k in ("catalog_ms", "stats_ms", "checks_ms", "llm_ms", "judging_ms"):
                self.assertIn(k, res["timing"])
        self.assertEqual(res4["workers"], 4)
        self.assertGreater(len(seen4["threads"]), 1)          # measured side by side
        self.assertLessEqual(seen4["sessions"], 4 + 1)         # a session per worker, not per statement
        self.assertLessEqual(seen1["sessions"], 2)             # the caller's and one worker's
        self.assertEqual(res4["tables"]["erp.purchase_order"]["key_candidates"][0], "po_id")

    def test_engine_kind_is_used(self):
        db = FakeDB()
        db.add("erp.clients", [("clientid", "integer", True), ("clientname", "text", False)],
               [(i, f"Client {i}") for i in range(1, 31)])
        db.add("erp.clients_web", [("clientid", "integer", False), ("clientname", "text", False)],
               [(i, f"Client {i}") for i in range(1, 31)])
        db.add("erp.orders", [("orderid", "integer", True), ("clientid", "integer", False)],
               [(i, i % 30 + 1) for i in range(1, 61)])
        res, _ = self.run_suggest(db, 2, kinds={"erp.clients_web": "VIEW", "erp.clients": "BASE TABLE"})
        self.assertEqual((res["tables"]["erp.clients_web"]["kind"], res["tables"]["erp.clients_web"]["view_of"]),
                         ("view", "erp.clients"))
        self.assertFalse(res["tables"]["erp.clients_web"]["mirror"])  # told by the engine, not found
        self.assertEqual(rel(res, "erp.orders", "clientid")["parent_table"], "erp.clients")
        import suggest
        self.assertEqual(suggest.relation_kind({"relkind": "m"}), "materialized view")
        self.assertIsNone(suggest.relation_kind({"table": "x"}))


def unverified(result, child_table, child_column):
    for r in result["unverified"]:
        if (r["child_table"], r["child_column"]) == (child_table, child_column):
            return r
    return None


class ValueOnlySerialTests(unittest.TestCase):
    """A measure inside a key numbered 1, 2, 3 ...: contained by range, not a reference."""

    def db(self):
        db = FakeDB()
        db.add("ops.journeys", [("journeyid", "integer", False), ("note", "text", False)],
               [(i, f"run {i}") for i in range(1, 100001)])
        db.add("fleet.depots", [("depotid", "integer", False), ("depotname", "text", False),
                                ("capacity", "integer", False), ("area", "integer", False)],
               [(i, f"Yard {i}", 1200 + (i * 7919) % 3700, int(120 * 1.0225 ** ((i * 37) % 300)))
                for i in range(1, 301)])
        # a reference with no identifier name: repeated values, not a measure
        db.add("hr.staff", [("staffid", "integer", False), ("fullname", "text", False)],
               [(i, f"S{i}") for i in range(1, 41)])
        db.add("docs.documents", [("documentid", "integer", False), ("owner", "integer", False)],
               [(i, i % 40 + 1) for i in range(1, 401)])
        return db

    def test_measure_is_not_linked_to_a_serial_key(self):
        db = self.db()
        # every value is "in" the serial key: overlap alone would link them
        for col in ("capacity", "area"):
            self.assertEqual(db.overlap("fleet.depots", col, "ops.journeys", "journeyid")["ratio"], 1.0)
        db.calls.clear()
        res = run(db)
        for col in ("capacity", "area"):
            self.assertIsNone(rel(res, "fleet.depots", col), col)
            self.assertIsNone(unverified(res, "fleet.depots", col), col)
            rej = rejections(res, "fleet.depots", col, "value_only_serial")
            self.assertIn(("ops.journeys", "journeyid"), [(r["parent_table"], r["parent_column"]) for r in rej])
            self.assertFalse([c for c in db.calls if c[1] == col], col)  # never measured
        self.assertIn("measure by its name", rejections(res, "fleet.depots", "capacity", "value_only_serial")[0]["detail"])
        self.assertIn("like a measure", rejections(res, "fleet.depots", "area", "value_only_serial")[0]["detail"])
        self.assertIn("dense serial", rejections(res, "fleet.depots", "capacity", "value_only_serial")[0]["detail"])

    def test_what_reads_as_a_measure(self):
        db = self.db()
        db.add("t.x", [("rowid", "integer", False), ("total", "integer", False), ("lead_days", "integer", False),
                       ("owner", "integer", False), ("capacity_id", "integer", False)],
               [(i, 1000 + i * 37, i % 10 + 3, i % 12 + 1, 1000 + i * 37) for i in range(1, 61)])
        _, by_table, _ = relinfer._prepare(db.catalog(), db.stats(), [])
        cols = {c.name: c for t in ("t.x", "fleet.depots", "docs.documents") for c in by_table[t]}
        got = {n: bool(relinfer._measure_like(cols[n]))
               for n in ("total", "lead_days", "owner", "capacity_id", "capacity", "area")}
        self.assertEqual(got, {"total": True, "lead_days": False, "owner": False, "capacity_id": False,
                               "capacity": True, "area": True})
        self.assertTrue(relinfer._dense_serial(by_table["ops.journeys"][0]))
        self.assertFalse(relinfer._dense_serial(cols["total"]))

    def test_a_reference_without_an_identifier_name_still_counts(self):
        db = self.db()
        del db.tables["ops.journeys"]
        del db.tables["fleet.depots"]
        r = rel(run(db), "docs.documents", "owner")
        self.assertEqual((r["parent_table"], r["parent_column"], r["evidence"]["name_rule"]),
                         ("hr.staff", "staffid", "value_only"))


class LookupReviewTests(unittest.TestCase):
    """A low-cardinality identifier column, no name evidence, every value in one small lookup:
    for a reviewer (unverified), never a relationship."""

    def db(self):
        db = FakeDB()
        db.add("ref.transport_modes", [("modeid", "integer", False), ("label", "text", False)],
               [(10 * i, f"Mode {i}") for i in range(1, 5)])                       # 10, 20, 30, 40
        db.add("ref.contact_kinds", [("kindcode", "text", False), ("label", "text", False)],
               [(c, c.title()) for c in ("web", "phone", "mail", "fax")])
        db.add("ref.priorities", [("priorityid", "integer", False), ("label", "text", False)],
               [(i, f"P{i}") for i in range(1, 6)])                                # 1 .. 5
        db.add("ref.regions", [("regionid", "integer", False), ("label", "text", False)],
               [(i, f"R{i}") for i in range(1, 61)])                               # 1 .. 60
        db.add("ops.legs", [("legid", "integer", False), ("legtypeid", "integer", False),
                            ("channelcode", "text", False), ("urgencyid", "integer", False),
                            ("stagenumid", "integer", False)],
               [(i, [10, 20, 30][i % 3], ["web", "phone", "mail"][i % 3], i % 3 + 1, [41, 43][i % 2])
                for i in range(1, 91)])
        return db

    def test_values_that_tell_the_lookup_apart(self):
        res = run(self.db())
        u = unverified(res, "ops.legs", "legtypeid")   # 10/20/30: keyed with gaps, not 1, 2, 3
        self.assertEqual((u["parent_table"], u["parent_column"]), ("ref.transport_modes", "modeid"))
        self.assertEqual(u["evidence"]["review"], "low_cardinality")
        self.assertFalse(u["evidence"]["unverified"])  # measured
        self.assertEqual((u["evidence"]["ratio"], u["evidence"]["sampled"]), (1.0, 3))
        self.assertEqual(u["evidence"]["alternatives"], ["ref.regions.regionid"])  # 1 .. 60 may hold them too
        self.assertLess(u["confidence"], 0.7)
        u = unverified(res, "ops.legs", "channelcode")  # lower-case words, not code-like
        self.assertEqual((u["parent_table"], u["parent_column"]), ("ref.contact_kinds", "kindcode"))
        self.assertNotIn("alternatives", u["evidence"])
        for col in ("legtypeid", "channelcode", "urgencyid", "stagenumid"):
            self.assertIsNone(rel(res, "ops.legs", col), col)  # never a relationship
        self.assertFalse(rejections(res, "ops.legs", "legtypeid", "low_cardinality"))

    def test_small_numbers_in_several_serial_lookups_go_to_review_unmeasured(self):
        """1/2/3 fit priorities (1 .. 5) and regions (1 .. 60) alike: the values say nothing, so nothing is
        measured — but the column is listed for a reviewer (`ambiguous_lookup`, 1.4.0), not dropped."""
        db = self.db()
        res = run(db)
        u = unverified(res, "ops.legs", "urgencyid")
        self.assertEqual(u["evidence"]["review"], "ambiguous_lookup")
        self.assertLessEqual(u["confidence"], 0.2)
        found = {f"{u['parent_table']}.{u['parent_column']}", *u["evidence"]["alternatives"]}
        self.assertEqual(found, {"ref.priorities.priorityid", "ref.regions.regionid"})
        self.assertEqual((u["evidence"]["sampled"], u["evidence"]["ratio"]), (0, 0.0))
        self.assertIn("none was measured", u["evidence"]["detail"])
        self.assertIsNone(rel(res, "ops.legs", "urgencyid"))
        self.assertFalse(rejections(res, "ops.legs", "urgencyid", "low_cardinality"))
        self.assertFalse([c for c in db.calls if c[1] == "urgencyid"])  # not measured

    def _lookups(self, db, names):
        for name, n in names:
            key = name.split(".")[1].rstrip("s") + "id"
            db.add(name, [(key, "integer", False), ("label", "text", False)], [(i, f"{name} {i}") for i in range(1, n + 1)])

    def test_ambiguous_lookups_are_ordered_by_name_parts(self):
        """A role in front of a name no table has (`<role><thing>id`): the lookups keyed 1, 2, 3 ... are listed
        nearest name first — the one sharing a word with the column before one that shares none."""
        db = FakeDB()
        self._lookups(db, [("ref.paymodes", 4), ("ref.colorcodes", 12), ("ref.carriermodes", 9)])
        db.add("ops.trips", [("tripid", "integer", False), ("backupcarrierid", "integer", False)],
               [(i, i % 3 + 1) for i in range(1, 61)])
        res = run(db)
        u = unverified(res, "ops.trips", "backupcarrierid")
        self.assertEqual(u["evidence"]["review"], "ambiguous_lookup")
        self.assertEqual(u["parent_table"], "ref.carriermodes")          # shares "carrier"
        self.assertEqual(set(u["evidence"]["alternatives"]), {"ref.colorcodes.colorcodeid", "ref.paymodes.paymodeid"})
        self.assertIsNone(rel(res, "ops.trips", "backupcarrierid"))
        self.assertEqual(run(db)["unverified"], res["unverified"])         # deterministic

    def test_ambiguous_lookups_do_not_flood_the_list(self):
        db = FakeDB()
        self._lookups(db, [(f"ref.kind{c}s", 5 + i) for i, c in enumerate("abcdefgh")])   # 8 lookups 1 .. 5+
        cols = [(f"slot{n}id", "integer", False) for n in range(1, 26)]                  # 25 such columns
        db.add("ops.grid", [("gridid", "integer", False), *cols],
               [(i, *[(i + n) % 3 + 1 for n in range(25)]) for i in range(1, 61)])
        res = run(db)
        amb = [u for u in res["unverified"] if u["evidence"].get("review") == "ambiguous_lookup"]
        self.assertEqual(len(amb), relinfer.AMBIGUOUS_MAX)
        self.assertTrue(all(len(u["evidence"]["alternatives"]) == relinfer.AMBIGUOUS_ALT_MAX for u in amb))
        self.assertIn("2 more not listed", amb[0]["evidence"]["detail"])
        self.assertTrue(any("5 more low-cardinality column(s)" in n for n in res["notes"]))
        self.assertFalse(res["relationships"])

    def _gated(self, serial_lookups):
        db = FakeDB()
        # gates numbered 5, 7, 9 ... 43 (gaps): the stats show ten of them, so small numbers "may" be there
        db.add("ref.gates", [("gateid", "integer", False), ("label", "text", False)],
               [(5 + 2 * i, f"G{i}") for i in range(20)])
        for name, n in serial_lookups:
            key = name.split(".")[1].rstrip("s") + "id"
            db.add(name, [(key, "integer", False), ("label", "text", False)], [(i, f"{name} {i}") for i in range(1, n + 1)])
        db.add("ops.runs", [("runid", "integer", False), ("altlevelid", "integer", False)],
               [(i, i % 3 + 1) for i in range(1, 61)])
        return db

    def test_a_serial_lookup_left_when_the_others_do_not_hold_the_values(self):
        """1.6.0: the lookup keyed otherwise (gates 100, 110 ...) was measured first and holds none of 1/2/3; the one
        lookup keyed 1, 2, 3 ... that may hold them was never measured, and the column was rejected as
        `low_cardinality`. Now that lookup is measured and, holding every value, goes to the reviewer."""
        db = self._gated([("ref.tiers", 4)])
        res = run(db)
        u = unverified(res, "ops.runs", "altlevelid")
        self.assertEqual((u["parent_table"], u["parent_column"]), ("ref.tiers", "tierid"))
        self.assertEqual(u["evidence"]["review"], "low_cardinality")
        self.assertEqual((u["evidence"]["sampled"], u["evidence"]["ratio"]), (3, 1.0))
        self.assertNotIn("alternatives", u["evidence"])
        self.assertIsNone(rel(res, "ops.runs", "altlevelid"))
        self.assertFalse(rejections(res, "ops.runs", "altlevelid", "low_cardinality"))
        self.assertIn(("ops.runs", "altlevelid", "ref.gates", "gateid"), db.calls)

    def test_several_serial_lookups_left_are_listed_unmeasured(self):
        db = self._gated([("ref.tiers", 4), ("ref.bands", 6)])
        res = run(db)
        u = unverified(res, "ops.runs", "altlevelid")
        self.assertEqual(u["evidence"]["review"], "ambiguous_lookup")
        found = {f"{u['parent_table']}.{u['parent_column']}", *u["evidence"]["alternatives"]}
        self.assertEqual(found, {"ref.tiers.tierid", "ref.bands.bandid"})
        self.assertIn("ref.gates.gateid (measured)", u["evidence"]["detail"])
        self.assertFalse([c for c in db.calls if c[1] == "altlevelid" and c[2] != "ref.gates"])

    def test_a_serial_lookup_that_does_not_hold_them_still_rejects(self):
        db = self._gated([("ref.tiers", 2)])          # 1/2 only — 3 is not there
        res = run(db)
        self.assertFalse([u for u in res["unverified"] if u["child_column"] == "altlevelid"])

    def test_one_lookup_alone_may_hold_them(self):
        res = run(self.db())
        u = unverified(res, "ops.legs", "stagenumid")  # 41/43: only regions (1 .. 60) is that long
        self.assertEqual((u["parent_table"], u["parent_column"]), ("ref.regions", "regionid"))
        self.assertNotIn("alternatives", u["evidence"])
        self.assertIn("the only small lookup", u["evidence"]["detail"])

    def test_every_value_must_be_held(self):
        db = self.db()
        # 20 gates numbered 100, 110 ... 290: more than the stats show, so only a check can tell
        db.add("ref.gates", [("gateid", "integer", False), ("label", "text", False)],
               [(100 + 10 * i, f"G{i}") for i in range(20)])
        db.add("ops.passes", [("passid", "integer", False), ("stopnumid", "integer", False)],
               [(i, [100, 110, 125][i % 3]) for i in range(1, 31)])   # 125 is no gate
        res = run(db)
        self.assertIn(("ops.passes", "stopnumid", "ref.gates", "gateid"), db.calls)
        self.assertIsNone(unverified(res, "ops.passes", "stopnumid"))
        self.assertTrue(rejections(res, "ops.passes", "stopnumid", "low_cardinality"))
        for r in db.tables["ops.passes"]["rows"]:
            if r["stopnumid"] == 125:
                r["stopnumid"] = 120  # now every value is a gate
        u = unverified(run(db), "ops.passes", "stopnumid")
        self.assertEqual((u["parent_table"], u["parent_column"]), ("ref.gates", "gateid"))

    def test_after_everything_else_and_within_the_budget(self):
        db = self.db()
        res = run(db, options={"max_checks": 1})
        self.assertEqual(res["checks"], 1)
        self.assertLessEqual(len([u for u in res["unverified"] if u["evidence"].get("review")]), 1)


class TinyTableTests(unittest.TestCase):
    """A table with a single row: its key is read from the names; links from it by name only."""

    def db(self):
        db = FakeDB()
        db.add("geo.localities", [("localityid", "integer", False), ("localityname", "text", False)],
               [(i, f"Locality {i}") for i in range(1, 101)])
        db.add("geo.zones", [("zoneid", "integer", False), ("zonename", "text", False)],
               [(i, f"Zone {i}") for i in range(1, 6)])
        db.add("cfg.siteprofiles", [("siteprofileid", "integer", False), ("baselocalityid", "integer", False),
                                    ("tozoneid", "integer", False), ("displayname", "text", False)],
               [(1, 17, 3, "App")])
        db.add("ops.jobs", [("jobid", "integer", False), ("siteprofileid", "integer", False)],
               [(i, 1) for i in range(1, 31)])
        return db

    def test_key_from_the_names(self):
        res = run(self.db())
        self.assertEqual(res["tables"]["cfg.siteprofiles"]["key_candidates"][0], "siteprofileid")
        import suggest
        db = self.db()
        merged = suggest.merge_tables(res, db.catalog(), db.stats(), {})
        self.assertEqual(merged["cfg.siteprofiles"]["key_candidates"][0], "siteprofileid")

    def test_declared_key_always_first(self):
        db = self.db()
        db.tables["cfg.siteprofiles"]["columns"][3] = ("displayname", "text", True)
        db.add("log.events", [("logged_at", "timestamp without time zone", True), ("message", "text", False)],
               [(f"2024-03-{i:02d} 00:00:00", f"e{i}") for i in range(1, 6)])
        res = run(db)
        self.assertEqual(res["tables"]["cfg.siteprofiles"]["key_candidates"][0], "displayname")
        self.assertEqual(res["tables"]["log.events"]["key_candidates"], ["logged_at"])

    def test_without_a_name_like_the_table(self):
        db = FakeDB()
        db.add("cfg.settings", [("label", "text", False), ("currencyid", "integer", False),
                                ("countryid", "integer", False)], [("x", 3, 4)])
        self.assertEqual(run(db)["tables"]["cfg.settings"]["key_candidates"], ["currencyid", "countryid"])
        db = FakeDB()
        db.add("cfg.settings", [("label", "text", False), ("note", "text", False)], [("x", "y")])
        self.assertEqual(run(db)["tables"]["cfg.settings"]["key_candidates"], [])

    def test_links_out_by_name(self):
        res = run(self.db())
        r = rel(res, "cfg.siteprofiles", "baselocalityid")  # strong name: measured, normal rules
        self.assertEqual((r["parent_table"], r["parent_column"]), ("geo.localities", "localityid"))
        self.assertEqual((r["evidence"]["sampled"], r["evidence"]["ratio"]), (1, 1.0))
        self.assertLess(r["confidence"], 0.9)  # one value: less proof
        self.assertIsNone(rel(res, "cfg.siteprofiles", "tozoneid"))  # weak name, one value: review
        u = unverified(res, "cfg.siteprofiles", "tozoneid")
        self.assertEqual((u["parent_table"], u["evidence"]["name_rule"], u["evidence"]["review"]),
                         ("geo.zones", "role_part", "tiny_table"))
        self.assertFalse(u["evidence"]["unverified"])
        self.assertLess(u["confidence"], 0.7)
        self.assertFalse(rejections(res, "cfg.siteprofiles", "tozoneid", "too_few_matches"))

    def test_links_in_by_name(self):
        res = run(self.db())
        r = rel(res, "ops.jobs", "siteprofileid")
        self.assertEqual((r["parent_table"], r["parent_column"], r["evidence"]["name_rule"]),
                         ("cfg.siteprofiles", "siteprofileid", "table_key"))
        self.assertFalse(rejections(res, "ops.jobs", "siteprofileid", "parent_not_unique"))
        # one value is no evidence by itself: nothing without a name points at it
        for r in res["relationships"]:
            if r["parent_table"] == "cfg.siteprofiles":
                self.assertGreaterEqual(r["evidence"]["name_score"], 0.75)

    def test_a_copy_of_a_single_row_table_is_not_a_second_parent(self):
        db = self.db()
        db.add("web.siteprofiles", [("siteprofileid", "integer", False), ("baselocalityid", "integer", False),
                                    ("displayname", "text", False)], [(1, 17, "App")])
        res = run(db)
        t = res["tables"]["web.siteprofiles"]
        self.assertEqual((t["view_of"], t["mirror"]), ("cfg.siteprofiles", True))
        self.assertEqual(rel(res, "ops.jobs", "siteprofileid")["parent_table"], "cfg.siteprofiles")
        db.tables["web.siteprofiles"]["rows"][0]["displayname"] = "Other"  # another row: not a copy
        self.assertEqual(run(db)["tables"]["web.siteprofiles"]["kind"], "table")

def with_kinds(catalog, kinds):
    for t in catalog:
        if t["table"] in kinds:
            t["kind"] = kinds[t["table"]]
    return catalog


class BaseTableNotArchiveTests(unittest.TestCase):
    """A table whose name ends in 'logs' is not the archive of a view (or a table) made from it."""

    @staticmethod
    def db():
        db = FakeDB()
        cols = [("id", "integer", False), ("level", "integer", False), ("message", "text", False),
                ("source", "text", False)]
        db.add("app.event_logs", cols, [(i, i % 4 + 1, f"step {i} done", ["api", "batch"][i % 2])
                                        for i in range(1, 61)])
        db.add("app.event_logs_today", cols, [])        # a filtered view over it, no rows right now
        db.add("app.event_logs_hour", cols, [])
        db.add("app.event_logs_attrs", [("id", "integer", False), ("log_id", "integer", False),
                                        ("attr_value", "text", False)],
               [(i, (i * 3) % 20 + 5, f"v{i}") for i in range(1, 41)])
        return db

    def check(self, res):
        t = res["tables"]
        self.assertEqual(t["app.event_logs"]["kind"], "table")
        self.assertIsNone(t["app.event_logs"]["archive_of"])
        self.assertFalse(rejections(res, "app.event_logs", None, "archive_of"))
        r = rel(res, "app.event_logs_attrs", "log_id")
        self.assertEqual((r["parent_table"], r["parent_column"]), ("app.event_logs", "id"))

    def test_with_the_catalog_kind(self):
        db = self.db()
        res = infer(with_kinds(db.catalog(), {"app.event_logs_today": "view", "app.event_logs_hour": "view",
                                              "app.event_logs": "table", "app.event_logs_attrs": "table"}),
                    db.stats(), db.overlap)
        self.check(res)
        self.assertEqual((res["tables"]["app.event_logs_today"]["kind"],
                          res["tables"]["app.event_logs_today"]["view_of"]), ("view", "app.event_logs"))

    def test_without_kinds(self):
        db = self.db()
        self.check(run(db))

    def test_a_real_archive_still_is_one(self):
        db = self.db()
        db.add("app.payments", [("payment_id", "integer", False), ("amount_text", "text", False),
                                ("payer", "text", False)], [(i, f"{i}.00", f"P{i}") for i in range(1, 21)])
        db.add("app.payments_archive", [("payment_id", "integer", False), ("amount_text", "text", False),
                                        ("payer", "text", False)], [(i, f"{i}.00", f"P{i}") for i in range(21, 41)])
        res = run(db)
        self.assertEqual((res["tables"]["app.payments_archive"]["kind"],
                          res["tables"]["app.payments_archive"]["archive_of"]), ("archive", "app.payments"))
        self.check(res)


class NameIdentifierTests(unittest.TestCase):
    """2. a '...name' column holding identifiers: login.username -> accounts.userid."""

    @staticmethod
    def db():
        db = FakeDB()
        users = [f"u{i:02d}x" for i in range(1, 13)]
        db.add("club.accounts", [("userid", "character varying(20)", False), ("email", "text", False),
                                 ("firstname", "text", False)],
               [(u, f"{u}@example.org", ["ANN", "BOB"][i % 2]) for i, u in enumerate(users)])
        db.add("club.prefs", [("userid", "character varying(20)", False), ("theme", "text", False)],
               [(u, ["dark", "light"][i % 2]) for i, u in enumerate(users)])
        db.add("club.logins", [("username", "character varying(20)", False), ("secret", "text", False)],
               [(u, f"pw-{i * 7919 % 1000}-{i}") for i, u in enumerate(users)])
        db.add("club.products", [("product_code", "character varying(10)", False), ("product_name", "text", False)],
               [(f"P{i:03d}", f"Widget {i}") for i in range(1, 21)])
        db.add("club.lines", [("line_id", "integer", False), ("product_name", "text", False),
                              ("first_name", "text", False)],
               [(i, f"Widget {i % 20 + 1}", ["ANN", "BOB", "CY"][i % 3]) for i in range(1, 41)])
        # unique code-like names that are not the product codes: checked, and refused
        db.add("club.labels", [("label_id", "integer", False), ("product_name", "character varying(10)", False)],
               [(i, f"Q{i:03d}") for i in range(1, 21)])
        return db

    def test_username_points_at_the_root_key(self):
        res = run(self.db())
        r = rel(res, "club.logins", "username")
        self.assertEqual((r["parent_table"], r["parent_column"], r["evidence"]["name_rule"]),
                         ("club.accounts", "userid", "name_key"))
        self.assertEqual(r["cardinality"], "1:1")
        self.assertEqual(r["evidence"]["ratio"], 1.0)
        # prefs.userid is itself a reference to accounts.userid: it gives way, not a tie
        why = rejections(res, "club.logins", "username", "weaker_than")
        self.assertEqual([x["parent_table"] for x in why], ["club.prefs"])
        self.assertFalse(rejections(res, "club.logins", "username", "ambiguous"))

    def test_value_names_stay_out(self):
        res = run(self.db())
        for col in ("product_name", "first_name"):
            self.assertIsNone(rel(res, "club.lines", col), col)
        self.assertIsNone(rel(res, "club.accounts", "firstname"))
        self.assertIsNone(rel(res, "club.logins", "secret"))
        # names, not identifiers (not unique, not codes): a value as before
        self.assertTrue(rejections(res, "club.lines", "product_name", "trap_name"))
        # identifiers by their values, named after the product key, but not the product codes: refused
        self.assertIsNone(rel(res, "club.labels", "product_name"))
        why = rejections(res, "club.labels", "product_name", "low_overlap")
        self.assertEqual([(x["parent_table"], x["parent_column"]) for x in why], [("club.products", "product_code")])

    def test_without_a_name_link_it_is_a_value(self):
        db = self.db()
        db.tables["club.logins"]["columns"][0] = ("nickname", "character varying(20)", False)
        db.tables["club.logins"]["rows"] = [{"nickname": r["username"], "secret": r["secret"]}
                                           for r in db.tables["club.logins"]["rows"]]
        res = run(db)
        self.assertIsNone(rel(res, "club.logins", "nickname"))


def depot_db():
    """A TPC-C-like schema: every column carries its table's short prefix, and most tables are keyed
    by several columns (a site's zones, a zone's shelves, a site's stock of items)."""
    db = FakeDB()
    db.add("wh.site", [("s_id", "integer", False), ("s_name", "text", False), ("s_city", "text", False)],
           [(s, f"Site {s}", ["North", "South"][s % 2]) for s in range(1, 5)])
    db.add("wh.item", [("i_id", "integer", False), ("i_name", "text", False), ("i_price", "numeric(8,2)", False)],
           [(i, f"Item {i}", f"{i}.50") for i in range(1, 31)])
    db.add("wh.zone", [("z_s_id", "integer", False), ("z_id", "integer", False), ("z_name", "text", False)],
           [(s, z, f"Zone {s}-{z}") for s in range(1, 5) for z in range(1, 6)])
    db.add("wh.shelf", [("sh_s_id", "integer", False), ("sh_z_id", "integer", False), ("sh_id", "integer", False),
                        ("sh_label", "text", False)],
           [(s, z, h, f"S{s}Z{z}H{h}") for s in range(1, 5) for z in range(1, 6) for h in range(1, 4)])
    db.add("wh.stock", [("st_s_id", "integer", False), ("st_i_id", "integer", False), ("st_qty", "integer", False)],
           [(s, i, (s * i) % 17) for s in range(1, 5) for i in range(1, 31)])
    rows = []
    for k in range(150):
        s, z, h = k % 4 + 1, (k // 4) % 5 + 1, (k // 20) % 3 + 1
        rows.append((s, z, h, k, (k * 7) % 30 + 1, (k * 3) % 4 + 1, k % 9 + 1))
    db.add("wh.pick_task", [("pt_s_id", "integer", False), ("pt_z_id", "integer", False),
                            ("pt_sh_id", "integer", False), ("pt_number", "integer", False),
                            ("pt_i_id", "integer", False), ("pt_src_s_id", "integer", False),
                            ("pt_qty", "integer", False)], rows)
    return db


def comps(res, which="composites"):
    return sorted((c["child_table"], tuple(c["child_columns"]), c["parent_table"], tuple(c["parent_columns"]))
                  for c in res[which])


class CompositeTests(unittest.TestCase):
    """3. references made of 2-3 columns, in `composites` (never in `relationships`)."""

    EXPECTED = [
        ("wh.pick_task", ("pt_s_id", "pt_z_id", "pt_sh_id"), "wh.shelf", ("sh_s_id", "sh_z_id", "sh_id")),
        ("wh.pick_task", ("pt_src_s_id", "pt_i_id"), "wh.stock", ("st_s_id", "st_i_id")),
        ("wh.shelf", ("sh_s_id", "sh_z_id"), "wh.zone", ("z_s_id", "z_id")),
    ]

    def test_composites_from_names_and_counts(self):
        db = depot_db()
        res = run(db)
        self.assertEqual(comps(res), self.EXPECTED)
        self.assertEqual(res["composite_review"], [])
        c = next(c for c in res["composites"] if c["parent_table"] == "wh.shelf")
        ev = c["evidence"]
        self.assertEqual(set(ev), {"name_rule", "name_score", "per_column", "ratio", "parent_key", "tuple_checked",
                                   "unverified", "detail"})
        self.assertEqual([(p["child_column"], p["parent_column"], p["ratio"]) for p in ev["per_column"]],
                         [("pt_s_id", "sh_s_id", 1.0), ("pt_z_id", "sh_z_id", 1.0), ("pt_sh_id", "sh_id", 1.0)])
        self.assertEqual((ev["ratio"], ev["parent_key"], ev["tuple_checked"], ev["unverified"]),
                         (1.0, "inferred", False, False))
        self.assertEqual(c["cardinality"], "N:1")
        self.assertTrue(0.5 < c["confidence"] < 1.0)
        for p in ev["per_column"]:
            self.assertEqual(set(p), {"child_column", "parent_column", "ratio", "matched", "sampled", "name_rule"})

    def test_role_column_takes_the_place_of_one_already_used(self):
        # pt_s_id is the site of the pick's shelf; pt_src_s_id (a role in front of s_id) is the stock's site
        res = run(depot_db())
        c = next(c for c in res["composites"] if c["parent_table"] == "wh.stock")
        self.assertEqual(c["evidence"]["name_rule"], "composite:role")
        self.assertEqual([p["name_rule"] for p in c["evidence"]["per_column"]], ["role", "prefix"])

    def test_implied_reference_left_out(self):
        # pick_task.(pt_s_id, pt_z_id) -> zone follows from pick_task -> shelf and shelf -> zone
        res = run(depot_db())
        self.assertFalse([c for c in res["composites"] + res["composite_review"]
                          if c["child_table"] == "wh.pick_task" and c["parent_table"] == "wh.zone"])
        self.assertTrue(any("implied" in n for n in res["notes"]))

    def test_single_links_kept_and_parts_not_suggested_alone(self):
        res = run(depot_db())
        for ct, cc, pt in (("wh.stock", "st_i_id", "wh.item"), ("wh.pick_task", "pt_i_id", "wh.item"),
                           ("wh.zone", "z_s_id", "wh.site"), ("wh.stock", "st_s_id", "wh.site")):
            self.assertEqual(rel(res, ct, cc)["parent_table"], pt, cc)
        for r in res["relationships"] + res["unverified"]:
            self.assertNotEqual((r["child_table"], r["child_column"]), ("wh.pick_task", "pt_sh_id"))
            self.assertNotIn(r["child_column"], ("z_id", "sh_id"))  # a table's own key part points nowhere
        self.assertTrue(rejections(res, "wh.pick_task", "pt_sh_id", "composite_part"))

    def test_declared_keys(self):
        db = depot_db()
        cat = db.catalog()
        for t in cat:
            if t["table"] == "wh.zone":
                for c in t["columns"]:
                    c["key"] = c["name"] in ("z_s_id", "z_id")
        res = infer(cat, db.stats(), db.overlap)
        c = next(c for c in res["composites"] if c["parent_table"] == "wh.zone")
        self.assertEqual(c["evidence"]["parent_key"], "declared")
        undeclared = next(c for c in run(depot_db())["composites"] if c["parent_table"] == "wh.zone")
        self.assertGreater(c["confidence"], undeclared["confidence"])

    def test_optional_tuple_check(self):
        db = depot_db()
        seen = []

        def tuple_overlap(ct, ccs, pt, pcs):
            seen.append((ct, tuple(ccs), pt, tuple(pcs)))
            if pt == "wh.stock":
                return {"sampled": 50, "matched": 50, "ratio": 1.0, "parent_unique": False}
            return {"sampled": 50, "matched": 50, "ratio": 1.0, "parent_unique": True}

        res = infer(db.catalog(), db.stats(), db.overlap, overlap_tuple=tuple_overlap)
        self.assertEqual([x[2] for x in comps(res)], ["wh.shelf", "wh.zone"])  # stock's tuples are not unique
        for c in res["composites"]:
            self.assertTrue(c["evidence"]["tuple_checked"])
            self.assertEqual(c["evidence"]["tuple"]["ratio"], 1.0)
        self.assertEqual(len(seen), 3)
        direct = run(depot_db())
        self.assertEqual(res["checks"], direct["checks"] + 3)
        # also as an attribute of the overlap callable
        db2 = depot_db()

        def ov(*a):
            return db2.overlap(*a)
        ov.tuple = tuple_overlap
        self.assertEqual(comps(infer(db2.catalog(), db2.stats(), ov)), comps(res))

    def test_batched_and_deterministic(self):
        db = depot_db()
        a = run(db)
        db2 = depot_db()
        b = infer(db2.catalog(), db2.stats(), db2.overlap,
                  overlap_many=lambda pairs: [db2.overlap(*p) for p in pairs])
        self.assertEqual(a["composites"], b["composites"])
        self.assertEqual(a["composites"], run(depot_db())["composites"])

    def test_history_table_and_own_key_are_not_composite_parents(self):
        db = depot_db()
        # a history of the zones: its identity holds a time, so its id columns are not its key
        db.add("wh.zone_history", [("zh_s_id", "integer", False), ("zh_id", "integer", False),
                                   ("zh_from", "date", False)],
               [(s, z, "2025-01-01") for s in range(1, 5) for z in range(1, 6)])
        db.add("wh.zone_note", [("zn_note_id", "integer", False), ("zn_s_id", "integer", False),
                                ("zn_id", "integer", False)],
               [(k, k % 4 + 1, k % 5 + 1) for k in range(1, 41)])
        res = run(db)
        self.assertFalse([c for c in res["composites"] if c["parent_table"] == "wh.zone_history"])
        # a site keyed by its own column never points at the zones by (s_id, ...) — it is their parent
        db.add("wh.site_head", [("sx_s_id", "integer", False), ("sx_z_id", "integer", False),
                                ("sx_name", "text", False)],
               [(s, s, f"Head {s}") for s in range(1, 5)])
        res = run(db)
        self.assertFalse([c for c in res["composites"] if c["child_table"] == "wh.site_head"])

    def test_no_composite_without_a_plausible_key(self):
        db = depot_db()
        # zone with a repeated (site, zone) pair: a value seen more often than the other column can tell apart
        db.tables["wh.zone"]["rows"] += [{"z_s_id": 1, "z_id": 1, "z_name": "dup"}] * 6
        res = run(db)
        self.assertFalse([c for c in res["composites"] if c["parent_table"] == "wh.zone"])

    def test_output_keys(self):
        res = run(erp_db())
        self.assertEqual((res["composites"], res["composite_review"]), ([], []))


if __name__ == "__main__":
    unittest.main()
