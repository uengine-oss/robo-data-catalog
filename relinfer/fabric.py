"""Fabric adapter — measure through the Ontological fabric over Bolt, judge with relinfer.

    out = suggest(bolt, {"datasources": ["erp", "wms"], "sample": 1000, "overlap_sample": 200,
                         "graph": "scm", "options": {"max_checks": 600}}, llm=None)

The engine only measures — `SHOW COLUMN STATS FROM <datasource>.<table> [SAMPLE n]` and
`SHOW VALUE OVERLAP FROM a.t(c) IN b.u(d) [SAMPLE n]` (Ontological, source profiling) — and
relinfer decides which pairs are relationships. Nothing is sent to a source as SQL: every
measurement is a fabric statement over Bolt. The catalog and the virtual graph come from
`SHOW DATASOURCES`, `SHOW TABLES FROM <ds>`, `SHOW GRAPHS`, `SHOW VIRTUAL NODES IN <g>` and
`SHOW VIRTUAL RELATIONSHIPS IN <g>`; relationships already declared in the request's graph are
not suggested again (`already`).

Result: relinfer.infer()'s result, plus per table the virtual nodes that read it and its key
candidates (`tables`), `already`, `datasources`, `options`, `llm_used`, `workers`, the number of
statements sent (`queries`: catalog, stats, overlap), where the time went (`timing`: catalog,
stats, graphs, checks, llm, judging ms) and `elapsed_ms`.

`options` takes relinfer.DEFAULT_OPTIONS' keys only: an unknown key or a value of the wrong kind
is a BadRequest before anything is measured.

Speed: measurements are independent and go out side by side — table stats per table, value
overlaps as relinfer's rounds (overlap_many), over `workers` Bolt sessions. Each worker keeps one
session for the whole run (not one per statement). The result does not depend on the number of
workers.

The command form (request JSON on stdin, result JSON on stdout) is `main()`, run as
`python3 suggest.py`: what Ontological Studio desktop's bridge runs. robo-data-catalog calls
`suggest()` from its `POST /robo/schema/infer-relationships`.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Callable, Dict, List, Optional

try:  # imported as relinfer.fabric (a service that imports the package)
    from . import relinfer
except ImportError:  # imported from this folder (python3 suggest.py)
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    import relinfer  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))

# what an engine may call a relation's kind, in the words relinfer reads
_KIND_WORDS = {
    "v": "view", "view": "view", "m": "materialized view", "materialized view": "materialized view",
    "matview": "materialized view", "r": "table", "p": "table", "f": "table", "table": "table",
    "base table": "table", "partitioned table": "table", "foreign table": "table",
}


class BadRequest(ValueError):
    """The request cannot be judged as asked (exit code 2, HTTP 400)."""


def request_options(req: dict):
    """The request's `options`, checked: None when absent, BadRequest on unknown keys or values."""
    options = req.get("options")
    errors = relinfer.check_options(options)
    if errors:
        raise BadRequest("invalid options: " + "; ".join(errors))
    return dict(options) if options else None


def relation_kind(row: dict):
    """'view' / 'materialized view' / 'table' when the engine's SHOW TABLES row says which
    (as `kind`, `table_type` or `relkind`); None when it does not. A view known as such is left
    out by relinfer at once; without it relinfer finds copies by their values."""
    for k in ("kind", "table_type", "relkind"):
        v = row.get(k)
        if v:
            return _KIND_WORDS.get(str(v).strip().lower(), str(v).strip().lower())
    return None


def merge_tables(out: dict, tables: list, stats: dict, nodes: dict) -> dict:
    """Per table: relinfer's reading (kind, archive_of, view_of, extension_of, junction, name_parts,
    mirror, key_candidates) plus the virtual nodes that read it. `key_candidates` are the columns a
    new virtual node could use as its key, best first (declared — always, whatever its type —, named
    like the table's key, other identifiers, then other unique columns — never a measure, flag, date
    or status column; a table of a single row offers the column named like its key, else its
    key-suffixed columns)."""
    judged = out.get("tables") or {}
    merged = {}
    for t in tables:
        name = t["table"]
        mine = judged.get(name) or {}
        keys = mine.get("key_candidates")
        if keys is None:  # an older relinfer: declared, or unique in the sample
            keys = [c["name"] for c in t["columns"] if c["key"] or stats[name][c["name"]]["unique"]]
        merged[name] = {**mine, "virtual_nodes": nodes.get(name, []), "key_candidates": keys}
    return merged


class Bolt:
    """One driver, one session per worker thread, kept for the whole run."""

    def __init__(self, uri: str, user: str, password: str, graph: str, workers: int):
        from neo4j import GraphDatabase  # only when measuring: request_options is usable without it

        self.driver = GraphDatabase.driver(uri, auth=(user, password))
        self.graph = graph
        self.local = threading.local()
        self.sessions = []
        self.lock = threading.Lock()
        self.count = {"stats": 0, "overlap": 0, "catalog": 0}
        self.workers = max(1, int(workers))
        self.pool = ThreadPoolExecutor(max_workers=self.workers, thread_name_prefix="suggest")

    def session(self):
        s = getattr(self.local, "session", None)
        if s is None:
            s = self.local.session = self.driver.session(database=self.graph)
            with self.lock:
                self.sessions.append(s)
        return s

    def run(self, q: str, kind: str = "catalog", **params):
        with self.lock:
            self.count[kind] += 1
        try:
            return [r.data() for r in self.session().run(q, **params)]
        except Exception:
            # a failed statement can leave the session unusable: the next one gets a fresh one
            s = getattr(self.local, "session", None)
            self.local.session = None
            if s is not None:
                try:
                    s.close()
                except Exception:
                    pass
            raise

    def map(self, fn, items):
        """fn over items side by side; results (or the exception raised) in input order."""
        def safe(x):
            try:
                return fn(x)
            except Exception as exc:  # reported per item
                return exc
        return list(self.pool.map(safe, items))

    def close(self):
        self.pool.shutdown(wait=True)
        for s in self.sessions:
            try:
                s.close()
            except Exception:
                pass
        self.driver.close()


def ident(x: str) -> str:
    """A name as a fabric statement takes it: bare when it is a plain identifier, else in backticks."""
    return x if x.replace("_", "a").isalnum() else f"`{x}`"


def suggest(bolt: Bolt, req: dict, *, options=None, llm: Optional[Callable[[str], str]] = None,
            workers: Optional[int] = None, hints: Optional[dict] = None) -> Dict[str, Any]:
    """Measure the request's datasources through `bolt` and judge them with relinfer.

    `options` are the checked options (request_options(req)); `llm`, when given, answers one prompt
    with JSON (it chooses among verified parents of a column whose name says nothing); `workers` is
    the number of sessions `bolt` measures with (overlap rounds go out side by side when > 1).

    `hints` is what a caller knows that the engine does not report (its `SHOW TABLES` has no kind and
    `SHOW COLUMNS`' key is a virtual node's key, not the source's): `{"tables": {"<ds>.<table>": {"kind":
    "view", "keys": [column, ...]}}, "existing": [[child, column, parent, column], ...]}` — e.g. from
    the DDL. A kind the engine reports wins over a hinted one; hinted keys are added to the engine's;
    hinted relationships are already known (not suggested again, listed in `already`)."""
    workers = int(workers if workers is not None else bolt.workers)
    names = [d for d in req.get("datasources") or [] if isinstance(d, str)]
    sample = int(req.get("sample") or 1000)
    osample = int(req.get("overlap_sample") or 200)
    t0 = time.time()
    timing = {}
    if not names:
        names = [d["name"] for d in bolt.run("SHOW DATASOURCES")]

    listed = []
    for ds in names:
        for t in bolt.run(f"SHOW TABLES FROM {ident(ds)}"):
            # SHOW TABLES gives schema.table; statements take ds.table
            listed.append((f'{ds}.{t["table"].split(".", 1)[1]}', relation_kind(t)))
    timing["catalog_ms"] = int((time.time() - t0) * 1000)

    hinted = {str(k).lower(): v for k, v in ((hints or {}).get("tables") or {}).items() if isinstance(v, dict)}

    t1 = time.time()
    got = bolt.map(lambda ft: bolt.run(f"SHOW COLUMN STATS FROM {ft[0]} SAMPLE {sample}", "stats"), listed)
    tables, stats, failed = [], {}, []
    for (full, kind), rows in zip(listed, got):
        if isinstance(rows, Exception):
            failed.append(f"{full}: {type(rows).__name__}: {str(rows)[:160]}")
            continue
        hint = hinted.get(full.lower()) or {}
        keys = {str(c).lower() for c in hint.get("keys") or ()}
        entry = {
            "table": full,
            "columns": [{"name": r["column"], "type": r["type"], "nullable": bool(r["nullable"]),
                         "key": bool(r["key"]) or str(r["column"]).lower() in keys} for r in rows],
        }
        kind = kind or hint.get("kind")
        if kind:  # an engine (or a hint) that says which tables are views: relinfer leaves them out
            entry["kind"] = kind
        tables.append(entry)
        stats[full] = {r["column"]: {
            "sampled": int(r["sampled"]), "nulls": int(r["nulls"]), "distinct": int(r["distinct"]),
            "unique": bool(r["unique"]), "top_values": r["top_values"] or [], "samples": r["samples"] or [],
        } for r in rows}
    timing["stats_ms"] = int((time.time() - t1) * 1000)

    # which virtual node reads each table, and the relationships already declared between them
    t1 = time.time()
    graphs = [g["graph"] for g in bolt.run("SHOW GRAPHS")]
    nodes, existing = {}, []
    for g in graphs:
        gnodes = {n["node"]: n for n in bolt.run(f"SHOW VIRTUAL NODES IN {ident(g)}")}
        for n in gnodes.values():
            nodes.setdefault(n["source"], []).append({"node": n["node"], "graph": g, "key": n["key"]})
        if req.get("graph") and g != req["graph"]:
            continue  # declared in another graph: still to be made in this one
        for r in bolt.run(f"SHOW VIRTUAL RELATIONSHIPS IN {ident(g)}"):
            (fn, fp), (tn, tp) = r["from"].split(".", 1), r["to"].split(".", 1)
            if fn in gnodes and tn in gnodes:
                existing.append((gnodes[fn]["source"], fp, gnodes[tn]["source"], tp))
    measured = {t["table"].lower(): t["table"] for t in tables}
    for e in (hints or {}).get("existing") or ():
        if len(e) == 4 and str(e[0]).lower() in measured and str(e[2]).lower() in measured:
            existing.append((measured[str(e[0]).lower()], e[1], measured[str(e[2]).lower()], e[3]))
    timing["graphs_ms"] = int((time.time() - t1) * 1000)

    def measure(pair):
        ct, cc, pt, pc = pair
        r = bolt.run(f"SHOW VALUE OVERLAP FROM {ct}({ident(cc)}) IN {pt}({ident(pc)}) SAMPLE {osample}", "overlap")[0]
        return {"sampled": int(r["sampled"]), "matched": int(r["matched"]), "ratio": float(r["ratio"]),
                "parent_unique": bool(r["parent_unique"])}

    checks_ms = [0.0]

    def overlap(ct, cc, pt, pc):
        t = time.time()
        try:
            return measure((ct, cc, pt, pc))
        finally:
            checks_ms[0] += time.time() - t

    def overlap_many(pairs):  # one round of relinfer's checks, side by side
        t = time.time()
        try:
            return bolt.map(measure, pairs)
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
    out = relinfer.infer(tables, stats, overlap, llm=timed_llm, existing=existing, options=options,
                         overlap_many=overlap_many if workers > 1 else None)
    infer_s = time.time() - t1
    timing["checks_ms"] = int(checks_ms[0] * 1000)
    timing["llm_ms"] = int(llm_ms[0] * 1000)
    timing["judging_ms"] = max(0, int((infer_s - checks_ms[0] - llm_ms[0]) * 1000))
    if failed:
        out.setdefault("notes", []).append("tables that could not be measured were left out: " + "; ".join(failed))
    # declared already (relinfer skipped them): shown as such, not suggested again
    out["already"] = [list(e) for e in existing if e[0].split(".")[0] in names or e[2].split(".")[0] in names]
    out["tables"] = merge_tables(out, tables, stats, nodes)
    out["datasources"] = names
    out["options"] = options or {}
    out["llm_used"] = llm is not None
    out["workers"] = workers
    out["queries"] = dict(bolt.count)
    out["timing"] = timing
    out["elapsed_ms"] = int((time.time() - t0) * 1000)
    return out


def command_llm(argv: List[str], timeout: float = 200) -> Callable[[str], str]:
    """An llm for relinfer that runs a command per prompt: {"system", "user"} JSON on its stdin, the
    answer on its stdout (no tools)."""
    def llm(prompt: str) -> str:
        done = subprocess.run(argv, input=json.dumps({"system": "Answer with JSON only.", "user": prompt}),
                              capture_output=True, text=True, timeout=timeout)
        if done.returncode != 0:
            raise RuntimeError((done.stderr or "agent failed").strip()[:200])
        return done.stdout
    return llm


def main() -> int:
    """stdin: {"datasources": [...], "sample": 1000, "overlap_sample": 200, "graph": "scm", "llm": true,
    "options": {...}} — stdout: the result. Bolt from NEO4J_URI / NEO4J_USER / NEO4J_PASSWORD, graph
    OG_SUGGEST_GRAPH (default ontology), OG_SUGGEST_WORKERS sessions (default 4). With "llm": true the
    prompt goes to `agent_turn.py` beside this folder (one turn of the host app's CLI agent, as
    Ontological Studio desktop ships it); without it, or when it fails, the judgement is the
    deterministic one. Exit code 2: the request's options are not valid."""
    req = json.load(sys.stdin)
    try:
        options = request_options(req)
    except BadRequest as exc:
        print(str(exc), file=sys.stderr)
        return 2
    workers = int(os.environ.get("OG_SUGGEST_WORKERS") or 4)
    bolt = Bolt(os.environ["NEO4J_URI"], os.environ["NEO4J_USER"], os.environ["NEO4J_PASSWORD"],
                os.environ.get("OG_SUGGEST_GRAPH") or "ontology", workers)
    llm = None
    if req.get("llm"):
        llm = command_llm([sys.executable, os.path.join(os.path.dirname(HERE), "agent_turn.py")])
    try:
        out = suggest(bolt, req, options=options, llm=llm, workers=workers)
    finally:
        bolt.close()
    json.dump(out, sys.stdout, ensure_ascii=False, default=str)
    return 0


if __name__ == "__main__":
    sys.exit(main())
