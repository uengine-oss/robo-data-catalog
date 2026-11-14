"""Make a relationship-suggestion fixture from a PostgreSQL database (development data only).

    python3 relinfer/dev/extract.py --psql <psql command> --db pagila \
        --schema public=pagila --name pagila [--keys ds.table.col,...] [--documented file.json]

Writes relinfer/dev/fixtures/<name>/{catalog,gold}.json and {stats,values}.json.gz: what the engine's
`SHOW COLUMN STATS` and `SHOW VALUE OVERLAP` (Ontological engine, source profiling) would report for every
table of the given schemas, measured the same way, plus the declared foreign keys as the answer
key. `relinfer/dev/score.py` then re-runs relationship suggestions from these files alone —
no database, no engine.

How each measurement is reproduced
  catalog   tables, views, materialized views and partitioned tables of the schemas (not their
            partitions — postgres_fdw's IMPORT FOREIGN SCHEMA skips those). `type` is
            format_type(), `key` is false unless --keys names the column (a virtual node's key is
            the only key the engine reports). `kind` is extra: the engine does not report it.
  stats     the first --sample rows (`SELECT * … LIMIT n`), values as text the way the engine
            renders JSON values; nulls, distinct, unique, five most common, ten short samples.
  values    per column that could be a child (int/text/uuid family, not long text): the up to
            --overlap-sample distinct values the engine would test (first 5,000 non-null rows,
            ordered by md5), whether its first 1,000 non-null values are unique, and which of
            all tested values (over every column) the column holds — enough to answer any
            overlap question without the database. Values are compared as text.
  gold      single-column foreign keys declared between tables of the schemas (a key declared
            on each partition counts once, for the partitioned table; composite ones are listed
            apart and not scored), plus --documented pairs (json list of
            [child_table, child_column, parent_table, parent_column]).
"""

from __future__ import annotations

import argparse
import collections
import gzip
import json
import os
import shlex
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, ".."))
import relinfer  # noqa: E402

CHILD_FAMILIES = ("int", "text", "uuid", None)


class Pg:
    def __init__(self, psql: str, db: str):
        self.cmd = shlex.split(psql) + ["-X", "-A", "-t", "-q", "-v", "ON_ERROR_STOP=1", "-d", db]

    def json(self, sql: str):
        out = subprocess.run(self.cmd + ["-c", sql], capture_output=True, text=True)
        if out.returncode != 0:
            raise RuntimeError(out.stderr.strip()[:500])
        text = out.stdout.strip()
        return json.loads(text) if text else None

    def run(self, sql: str) -> None:
        out = subprocess.run(self.cmd + ["-c", sql], capture_output=True, text=True)
        if out.returncode != 0:
            raise RuntimeError(out.stderr.strip()[:500])


def qi(x: str) -> str:
    return '"' + x.replace('"', '""') + '"'


def ql(x: str) -> str:
    return "'" + x.replace("'", "''") + "'"


def text_of(v):
    """A JSON value as the engine shows it (profile.rs `text`)."""
    if v is None:
        return None
    if isinstance(v, str):
        return v
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, float):
        return repr(v)
    return json.dumps(v, separators=(",", ":"), ensure_ascii=False)


def column_stats(rows, name):
    counts = collections.OrderedDict()
    nulls = longest = 0
    for r in rows:
        v = text_of(r.get(name))
        if v is None:
            nulls += 1
            continue
        longest = max(longest, len(v))
        counts[v] = counts.get(v, 0) + 1
    non_null = len(rows) - nulls
    top = sorted(counts.items(), key=lambda kv: (-kv[1], kv[0]))[:5]
    samples = [v for v in counts if len(v) <= 40][:10]
    return {
        "sampled": len(rows), "nulls": nulls, "distinct": len(counts),
        "unique": non_null > 0 and len(counts) == non_null, "max_length": longest,
        "top_values": [[v, c] for v, c in top], "samples": samples,
    }


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--psql", required=True, help="psql command (connection options included)")
    ap.add_argument("--db", required=True)
    ap.add_argument("--schema", action="append", required=True, help="schema=datasource, repeatable")
    ap.add_argument("--name", required=True)
    ap.add_argument("--sample", type=int, default=1000)
    ap.add_argument("--overlap-sample", type=int, default=200)
    ap.add_argument("--keys", default="", help="comma list of ds.table.column reported as key")
    ap.add_argument("--documented", default="", help="json file: extra answer-key pairs")
    ap.add_argument("--source", default="", help="where the data came from (kept in gold.json)")
    ap.add_argument("--out", default=os.path.join(HERE, "fixtures"))
    a = ap.parse_args()

    pg = Pg(a.psql, a.db)
    schemas = dict(s.split("=", 1) for s in a.schema)
    keys = {k.strip() for k in a.keys.split(",") if k.strip()}
    nsp_list = ",".join(ql(s) for s in schemas)

    rels = pg.json(f"""
        SELECT coalesce(json_agg(json_build_object('schema', n.nspname, 'table', c.relname, 'kind', c.relkind::text)
                                 ORDER BY n.nspname, c.relname), '[]')
          FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
         WHERE n.nspname IN ({nsp_list}) AND c.relkind IN ('r', 'p', 'v', 'm', 'f') AND NOT c.relispartition""")
    kinds = {"r": "table", "p": "table", "f": "table", "v": "view", "m": "materialized view"}

    catalog, stats, columns_of, rel_of = [], {}, {}, {}
    for r in rels:
        sch, tbl = r["schema"], r["table"]
        full = f"{schemas[sch]}.{tbl}"
        rel = f"{qi(sch)}.{qi(tbl)}"
        rel_of[full] = rel
        cols = pg.json(f"""
            SELECT coalesce(json_agg(json_build_object('name', a.attname, 'type', format_type(a.atttypid, a.atttypmod),
                                                       'nullable', NOT a.attnotnull) ORDER BY a.attnum), '[]')
              FROM pg_attribute a WHERE a.attrelid = {ql(rel)}::regclass AND a.attnum > 0 AND NOT a.attisdropped""")
        rows = pg.json(f"SELECT coalesce(json_agg(to_jsonb(s)), '[]') FROM (SELECT * FROM {rel} LIMIT {int(a.sample)}) s")
        entry = {"table": full, "kind": kinds[r["kind"]], "columns": []}
        stats[full] = {}
        for c in cols:
            entry["columns"].append({"name": c["name"], "type": c["type"], "nullable": c["nullable"],
                                     "key": f"{full}.{c['name']}" in keys})
            stats[full][c["name"]] = column_stats(rows, c["name"])
        catalog.append(entry)
        columns_of[full] = cols

    # values a child would be tested with, and whether a parent's first 1,000 values are unique
    values = {}
    union = set()
    for full, cols in columns_of.items():
        rel = rel_of[full]
        values[full] = {}
        for c in cols:
            fam = relinfer.type_family(c["type"])
            st = stats[full][c["name"]]
            if fam not in CHILD_FAMILIES or (fam == "text" and relinfer._is_long_text(st["samples"])):
                continue
            col = qi(c["name"])
            got = pg.json(f"""
                SELECT json_build_object(
                  'child', (SELECT coalesce(json_agg(v ORDER BY md5(v)), '[]') FROM (
                              SELECT v FROM (SELECT DISTINCT {col}::text AS v
                                               FROM (SELECT {col} FROM {rel} WHERE {col} IS NOT NULL LIMIT 5000) a) d
                               ORDER BY md5(v) LIMIT {int(a.overlap_sample)}) x),
                  'parent_unique', (SELECT count(*) > 0 AND count(*) = count(DISTINCT {col})
                                      FROM (SELECT {col} FROM {rel} WHERE {col} IS NOT NULL LIMIT 1000) s))""")
            values[full][c["name"]] = {"child": got["child"], "parent_unique": got["parent_unique"], "hits": []}
            union.update(got["child"])

    pg.run("DROP SCHEMA IF EXISTS relinfer_dev_tmp CASCADE; CREATE SCHEMA relinfer_dev_tmp; "
           "CREATE TABLE relinfer_dev_tmp.u (v text)")
    try:
        items = sorted(union)
        for i in range(0, len(items), 2000):
            chunk = items[i:i + 2000]
            pg.run("INSERT INTO relinfer_dev_tmp.u VALUES " + ",".join(f"({ql(v)})" for v in chunk))
        for full, cols in values.items():
            for name, v in cols.items():
                col = qi(name)
                v["hits"] = pg.json(f"""
                    SELECT coalesce(json_agg(DISTINCT x.v ORDER BY x.v), '[]')
                      FROM (SELECT {col}::text AS v FROM {rel_of[full]} WHERE {col} IS NOT NULL) x
                      JOIN relinfer_dev_tmp.u USING (v)""")
    finally:
        pg.run("DROP SCHEMA IF EXISTS relinfer_dev_tmp CASCADE")

    fks = pg.json(f"""
        SELECT coalesce(json_agg(json_build_object(
                 'cs', cn.nspname, 'ct', cc.relname, 'ps', pn.nspname, 'pt', pc.relname, 'name', k.conname,
                 'ccols', (SELECT json_agg(a.attname ORDER BY u.i) FROM unnest(k.conkey) WITH ORDINALITY u(n, i)
                             JOIN pg_attribute a ON a.attrelid = k.conrelid AND a.attnum = u.n),
                 'pcols', (SELECT json_agg(a.attname ORDER BY u.i) FROM unnest(k.confkey) WITH ORDINALITY u(n, i)
                             JOIN pg_attribute a ON a.attrelid = k.confrelid AND a.attnum = u.n))
               ORDER BY cn.nspname, cc.relname, k.conname), '[]')
          FROM pg_constraint k
          JOIN pg_class cc ON cc.oid = coalesce(pg_partition_root(k.conrelid), k.conrelid)
          JOIN pg_namespace cn ON cn.oid = cc.relnamespace
          JOIN pg_class pc ON pc.oid = coalesce(pg_partition_root(k.confrelid), k.confrelid)
          JOIN pg_namespace pn ON pn.oid = pc.relnamespace
         WHERE k.contype = 'f'
           AND cn.nspname IN ({nsp_list}) AND pn.nspname IN ({nsp_list})""")
    # a foreign key declared on each partition counts once, on the partitioned table the engine sees
    gold, composite = set(), []
    for f in fks:
        ct, pt = f"{schemas[f['cs']]}.{f['ct']}", f"{schemas[f['ps']]}.{f['pt']}"
        if len(f["ccols"]) == 1:
            gold.add((ct, f["ccols"][0], pt, f["pcols"][0], "declared"))
        else:
            if [ct, f["ccols"], pt, f["pcols"]] not in composite:
                composite.append([ct, f["ccols"], pt, f["pcols"]])
    if a.documented:
        for d in json.load(open(a.documented, encoding="utf-8")):
            if not any(g[:4] == tuple(d) for g in gold):
                gold.add((d[0], d[1], d[2], d[3], "documented"))

    out = os.path.join(a.out, a.name)
    os.makedirs(out, exist_ok=True)

    def dump(fname, data):
        text = json.dumps(data, ensure_ascii=False, sort_keys=True, separators=(",", ":")) + "\n"
        if fname.endswith(".gz"):  # the measurements are large: gzip with no timestamp, so a re-run gives the same bytes
            with open(os.path.join(out, fname), "wb") as fh:
                fh.write(gzip.compress(text.encode("utf-8"), mtime=0))
        else:
            with open(os.path.join(out, fname), "w", encoding="utf-8") as fh:
                fh.write(text)

    dump("catalog.json", catalog)
    dump("stats.json.gz", stats)
    dump("values.json.gz", {"overlap_sample": a.overlap_sample, "tables": values})
    dump("gold.json", {"source": a.source, "datasources": sorted(set(schemas.values())),
                       "relationships": [list(g) for g in sorted(gold)], "composite": composite})
    print(f"{a.name}: {len(catalog)} tables, {sum(len(v) for v in values.values())} measured columns, "
          f"{len(gold)} answer-key relationships ({len(composite)} composite not scored)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
