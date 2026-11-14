"""SQL adapter — the measurements relinfer needs, in plain SQL, through a query function.

    source = SqlSource(query, dialect="postgres")    # query(datasource, sql) -> [{column: value}, ...]
    out = source.suggest(tables, sample=1000, overlap_sample=200, options=None, existing=(), llm=None)

For a stack that reaches its sources with SQL rather than through the Ontological fabric — such as
robo-data-catalog behind robo-data-fabric (`POST /api/query`). The fabric adapter (fabric.py) is the
preferred path: it measures inside the engine, one statement per measurement.

`tables` is the catalog as relinfer reads it, plus where each table lives:

    {"table": "erp.public.purchase_order",            # the id relinfer and the result use
     "datasource": "erp", "schema": "public", "name": "purchase_order",
     "kind": "table" | "view",                        # optional: a view known as such is left out
     "columns": [{"name": "po_id", "type": "integer", "nullable": false, "key": true}, ...]}

What is measured, the way the engine measures it (SHOW COLUMN STATS / SHOW VALUE OVERLAP):
  stats    the first `sample` rows (SELECT * ... LIMIT n), values as text: per column `sampled`,
           `nulls`, `distinct`, `unique` (non-null values all different), the five most common
           values (`top_values`, most common first, then by value) and the first ten distinct values
           of at most 40 characters (`samples`).
  overlap  up to `overlap_sample` distinct non-null child values, taken from the first `child_rows`
           non-null rows (default 5,000) ordered by the md5 of their text, looked up in the parent
           column — as numbers when the parent is an integer column, as text otherwise; the parent
           is unique when its first `parent_rows` (1,000) non-null values are all different.
A statement that fails leaves that table out of the judgement (with a note) or rejects that one
pair (`overlap_error`). Statements go out side by side over `workers` threads; `query` must be
safe to call from several threads. The result does not depend on the number of workers.

Dialects (`postgres` default, `mysql`, `mssql`, `oracle`, `sqlite`) differ only in identifier
quoting, string literals and the row limit.
"""

from __future__ import annotations

import datetime
import decimal
import hashlib
import json
import re
import threading
import time
import uuid
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence

try:  # imported as relinfer.sql
    from . import relinfer
    from .fabric import merge_tables
except ImportError:  # imported from this folder
    import relinfer  # noqa: E402
    from fabric import merge_tables  # noqa: E402

DIALECTS = ("postgres", "mysql", "mssql", "oracle", "sqlite")
SAMPLE_CHARS = 40   # a sample value is at most this long (longer ones are not shown)
SAMPLES = 10
TOP_VALUES = 5
_INT_TEXT = re.compile(r"^-?(0|[1-9][0-9]*)$")
_UUID_TEXT = re.compile(r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$")

Query = Callable[[str, str], List[Dict[str, Any]]]


def normalize_dialect(engine: Any) -> str:
    """A dialect name from what a datasource registry calls its engine; postgres when unknown."""
    e = str(engine or "").strip().lower()
    if e in ("mysql", "mariadb", "tidb", "singlestore", "aurora_mysql"):
        return "mysql"
    if e.startswith("oracle"):
        return "oracle"
    if e in ("mssql", "sqlserver", "sql_server", "azure_sql", "microsoft_sql_server"):
        return "mssql"
    if e in ("sqlite", "sqlite3"):
        return "sqlite"
    return "postgres"


def quote_ident(name: Any, dialect: str = "postgres") -> str:
    name = str(name)
    if dialect == "mysql":
        return "`" + name.replace("`", "``") + "`"
    if dialect == "mssql":
        return "[" + name.replace("]", "]]") + "]"
    return '"' + name.replace('"', '""') + '"'


def qualified(schema: Optional[str], table: str, dialect: str = "postgres") -> str:
    if schema:
        return f"{quote_ident(schema, dialect)}.{quote_ident(table, dialect)}"
    return quote_ident(table, dialect)


def select_limited(columns: str, from_sql: str, limit: int, dialect: str = "postgres", where: str = "") -> str:
    where_sql = f" WHERE {where}" if where else ""
    limit = int(limit)
    if dialect == "mssql":
        return f"SELECT TOP {limit} {columns} FROM {from_sql}{where_sql}"
    if dialect == "oracle":
        return f"SELECT {columns} FROM {from_sql}{where_sql} FETCH FIRST {limit} ROWS ONLY"
    return f"SELECT {columns} FROM {from_sql}{where_sql} LIMIT {limit}"


def string_literal(value: str, dialect: str = "postgres") -> str:
    text = value.replace("'", "''")
    if dialect == "mysql":
        text = text.replace("\\", "\\\\")
    return f"'{text}'"


def value_text(v: Any) -> Optional[str]:
    """A value as text, the way the engine shows and compares it; None for NULL."""
    if v is None:
        return None
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, float):
        return str(int(v)) if v.is_integer() else repr(v)
    if isinstance(v, decimal.Decimal):
        return str(int(v)) if v == v.to_integral_value() and v.as_tuple().exponent >= 0 else str(v)
    if isinstance(v, (datetime.datetime, datetime.date, datetime.time)):
        return v.isoformat()
    if isinstance(v, (dict, list)):
        return json.dumps(v, ensure_ascii=False, separators=(",", ":"))
    if isinstance(v, (bytes, bytearray, memoryview)):
        return "\\x" + bytes(v).hex()
    if isinstance(v, uuid.UUID):
        return str(v)
    return str(v)


def _get(row: Dict[str, Any], column: str) -> Any:
    if column in row:
        return row[column]
    low = column.lower()
    for k, v in row.items():
        if str(k).lower() == low:
            return v
    return None


def column_stats(rows: Sequence[Dict[str, Any]], column: str) -> Dict[str, Any]:
    """One column of SHOW COLUMN STATS over `rows`."""
    counts: Dict[str, int] = {}
    first_seen: List[str] = []
    nulls = 0
    for r in rows:
        v = value_text(_get(r, column))
        if v is None:
            nulls += 1
            continue
        if v not in counts:
            counts[v] = 0
            first_seen.append(v)
        counts[v] += 1
    non_null = len(rows) - nulls
    top = sorted(counts.items(), key=lambda kv: (-kv[1], kv[0]))[:TOP_VALUES]
    return {
        "sampled": len(rows), "nulls": nulls, "distinct": len(counts),
        "unique": non_null > 0 and len(counts) == non_null,
        "top_values": [[v, c] for v, c in top],
        "samples": [v for v in first_seen if len(v) <= SAMPLE_CHARS][:SAMPLES],
    }


def md5_order(values: Iterable[str]) -> List[str]:
    """Values in a fixed order that is not the source's (so not just its lowest keys): by md5."""
    return sorted(set(values), key=lambda v: (hashlib.md5(v.encode("utf-8")).hexdigest(), v))


class SqlSource:
    """Measures with SQL through `query(datasource, sql)`; counts the statements it sends."""

    def __init__(self, query: Query, dialect: str = "postgres", *, child_rows: int = 5000,
                 parent_rows: int = 1000, in_chunk: int = 100, workers: int = 4):
        if dialect not in DIALECTS:
            raise ValueError(f"unknown dialect {dialect!r} (one of {', '.join(DIALECTS)})")
        self.query = query
        self.dialect = dialect
        self.child_rows = int(child_rows)
        self.parent_rows = int(parent_rows)
        self.in_chunk = int(in_chunk)
        self.workers = max(1, int(workers))
        self.count = {"catalog": 0, "stats": 0, "overlap": 0}
        self._lock = threading.Lock()
        self._where: Dict[str, Dict[str, Any]] = {}
        self._types: Dict[str, Dict[str, str]] = {}
        self._child: Dict[tuple, List[str]] = {}
        self._parent: Dict[tuple, bool] = {}

    # -- statements -------------------------------------------------------
    def run(self, datasource: str, sql: str, kind: str) -> List[Dict[str, Any]]:
        with self._lock:
            self.count[kind] += 1
        return list(self.query(datasource, sql) or [])

    def _from(self, table: str) -> str:
        t = self._where[table]
        return qualified(t.get("schema"), t["name"], self.dialect)

    def _ds(self, table: str) -> str:
        return self._where[table].get("datasource") or ""

    # -- measurements -----------------------------------------------------
    def table_stats(self, t: Dict[str, Any], sample: int) -> Dict[str, Dict[str, Any]]:
        """SHOW COLUMN STATS FROM <t> SAMPLE <sample>."""
        rows = self.run(t.get("datasource") or "", select_limited("*", qualified(t.get("schema"), t["name"], self.dialect),
                                                                  sample, self.dialect), "stats")
        return {c["name"]: column_stats(rows, c["name"]) for c in t["columns"]}

    def child_values(self, table: str, column: str, n: int) -> List[str]:
        key = (table, column, n)
        with self._lock:
            got = self._child.get(key)
        if got is None:
            c = quote_ident(column, self.dialect)
            inner = select_limited(f"{c} AS {quote_ident('v', self.dialect)}", self._from(table), self.child_rows,
                                   self.dialect, f"{c} IS NOT NULL")
            rows = self.run(self._ds(table), f"SELECT DISTINCT {quote_ident('v', self.dialect)} FROM ({inner}) a", "overlap")
            got = md5_order(v for v in (value_text(_get(r, "v")) for r in rows) if v is not None)[:n]
            with self._lock:
                self._child[key] = got
        return got

    def parent_unique(self, table: str, column: str) -> bool:
        key = (table, column)
        with self._lock:
            got = self._parent.get(key)
        if got is None:
            p = quote_ident(column, self.dialect)
            rows = self.run(self._ds(table), select_limited(f"{p} AS {quote_ident('v', self.dialect)}", self._from(table),
                                                            self.parent_rows, self.dialect, f"{p} IS NOT NULL"), "overlap")
            values = [value_text(_get(r, "v")) for r in rows]
            got = bool(values) and len(set(values)) == len(values)
            with self._lock:
                self._parent[key] = got
        return got

    def overlap(self, ct: str, cc: str, pt: str, pc: str, n: int = 200) -> Dict[str, Any]:
        """SHOW VALUE OVERLAP FROM <ct>(<cc>) IN <pt>(<pc>) SAMPLE <n>."""
        values = self.child_values(ct, cc, n)
        unique = self.parent_unique(pt, pc)
        family = relinfer.type_family(self._types.get(pt, {}).get(pc))
        if family == "int":
            literals = {v: v for v in values if _INT_TEXT.match(v)}
        elif family == "uuid":
            literals = {v: string_literal(v.lower(), self.dialect) for v in values if _UUID_TEXT.match(v)}
        else:
            literals = {v: string_literal(v, self.dialect) for v in values}
        found = set()
        p = quote_ident(pc, self.dialect)
        items = list(literals.items())
        for i in range(0, len(items), self.in_chunk):
            chunk = items[i:i + self.in_chunk]
            sql = (f"SELECT DISTINCT {p} AS {quote_ident('v', self.dialect)} FROM {self._from(pt)} "
                   f"WHERE {p} IN ({', '.join(lit for _, lit in chunk)})")
            for r in self.run(self._ds(pt), sql, "overlap"):
                v = value_text(_get(r, "v"))
                if v is not None:
                    found.add(v.lower() if family == "uuid" else v)
        matched = sum(1 for v in values if (v.lower() if family == "uuid" else v) in found)
        return {"sampled": len(values), "matched": matched,
                "ratio": matched / len(values) if values else 0.0, "parent_unique": unique}

    # -- the whole pass ---------------------------------------------------
    def suggest(self, tables: Sequence[Dict[str, Any]], *, sample: int = 1000, overlap_sample: int = 200,
                options: Optional[Dict[str, Any]] = None, existing: Iterable = (),
                llm: Optional[Callable[[str], str]] = None) -> Dict[str, Any]:
        """Measure `tables` and judge them with relinfer. The result has fabric.suggest()'s shape:
        relinfer's result, `tables` (relinfer's reading, key candidates and where each table lives),
        `options`, `llm_used`, `workers`, `queries`, `timing` and `elapsed_ms`."""
        t0 = time.time()
        timing: Dict[str, int] = {"catalog_ms": 0}
        listed = [t for t in tables if t and t.get("table") and t.get("name") and t.get("columns")]
        for t in listed:
            self._where[t["table"]] = t
            self._types[t["table"]] = {c["name"]: c.get("type") for c in t["columns"]}
        pool = ThreadPoolExecutor(max_workers=self.workers, thread_name_prefix="relinfer-sql")

        def side_by_side(fn, items):
            def safe(x):
                try:
                    return fn(x)
                except Exception as exc:  # reported per item
                    return exc
            return list(pool.map(safe, items))

        try:
            t1 = time.time()
            got = side_by_side(lambda t: self.table_stats(t, sample), listed)
            judged, stats, failed = [], {}, []
            for t, res in zip(listed, got):
                if isinstance(res, Exception):
                    failed.append(f"{t['table']}: {type(res).__name__}: {str(res)[:160]}")
                    continue
                entry = {"table": t["table"], "columns": [
                    {"name": c["name"], "type": c.get("type") or "", "nullable": bool(c.get("nullable", True)),
                     "key": bool(c.get("key"))} for c in t["columns"]]}
                if t.get("kind"):
                    entry["kind"] = t["kind"]
                judged.append(entry)
                stats[t["table"]] = res
            timing["stats_ms"] = int((time.time() - t1) * 1000)

            checks_ms = [0.0]

            def overlap(ct, cc, pt, pc):
                t = time.time()
                try:
                    return self.overlap(ct, cc, pt, pc, overlap_sample)
                finally:
                    checks_ms[0] += time.time() - t

            def overlap_many(pairs):  # one round of relinfer's checks, side by side
                t = time.time()
                try:
                    return side_by_side(lambda p: self.overlap(*p, n=overlap_sample), pairs)
                finally:
                    checks_ms[0] += time.time() - t

            llm_ms = [0.0]
            timed_llm = None
            if llm is not None:
                def timed_llm(prompt: str) -> str:
                    t = time.time()
                    try:
                        return llm(prompt)
                    finally:
                        llm_ms[0] += time.time() - t

            t1 = time.time()
            existing = [tuple(e) for e in existing or ()]
            out = relinfer.infer(judged, stats, overlap, llm=timed_llm, existing=existing, options=options,
                                 overlap_many=overlap_many if self.workers > 1 else None)
            infer_s = time.time() - t1
        finally:
            pool.shutdown(wait=True)
        timing["checks_ms"] = int(checks_ms[0] * 1000)
        timing["llm_ms"] = int(llm_ms[0] * 1000)
        timing["judging_ms"] = max(0, int((infer_s - checks_ms[0] - llm_ms[0]) * 1000))
        if failed:
            out.setdefault("notes", []).append("tables that could not be measured were left out: " + "; ".join(failed))
        known = {t["table"] for t in judged}
        out["already"] = [list(e) for e in existing if e[0] in known or e[2] in known]
        merged = merge_tables(out, judged, stats, {})
        for name, entry in merged.items():
            where = self._where[name]
            entry.update({"datasource": where.get("datasource"), "schema": where.get("schema"), "name": where["name"]})
        out["tables"] = merged
        out["options"] = options or {}
        out["llm_used"] = llm is not None
        out["workers"] = self.workers
        out["dialect"] = self.dialect
        out["queries"] = dict(self.count)
        out["timing"] = timing
        out["elapsed_ms"] = int((time.time() - t0) * 1000)
        return out
