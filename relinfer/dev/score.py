"""Score relationship suggestions (relinfer/relinfer.py) against declared foreign keys.

    python3 relinfer/dev/score.py                       # every fixture in relinfer/dev/fixtures
    python3 relinfer/dev/score.py pagila adventureworks -v
    python3 relinfer/dev/score.py --relinfer /path/to/other/relinfer.py   # compare two versions
    python3 relinfer/dev/score.py -o max_checks=200 -o include_audit=true
    python3 relinfer/dev/score.py --with-kinds          # also tell relinfer which tables are views
    python3 relinfer/dev/score.py --mirror same          # + views mirroring the referenced tables in another
    python3 relinfer/dev/score.py --mirror hard          #   datasource (same / projected, other order, NOT NULL kept)
    python3 relinfer/dev/score.py --latency 0.15         # also time the checks as if each took 150 ms
    python3 relinfer/dev/score.py --fixtures DIR         # fixtures from another folder (same layout)

Fixtures come from relinfer/dev/extract.py: the catalog, column stats and overlap values the
engine would report, and the declared foreign keys as the answer key. Nothing here touches a
database. `precision` (맞은 비율) = suggested pairs that are declared / suggested pairs;
`recall` (찾은 비율) = declared pairs suggested / declared pairs. A pair is
(child table, child column, parent table, parent column); `parent table` scores only the table.
`unverified` (links relinfer could not measure: the column or its table holds no value; or measured
but left for a reviewer — `evidence.review`, shown as `review:<reason>` with -v) are listed apart and
not scored; the `unver` column counts them and, in brackets, those in the answer key.
`comp` counts composite references (`composites`, 2-3 columns) and, in brackets, those equal to a composite
foreign key of the answer key (`gold.json` `composite`: the same child table, parent table and column pairs);
they are scored apart and never change the numbers above.

`--mirror` is synthetic and needs no database: every table that the answer key names as a parent
gets a copy in a datasource of its own (`<datasource>_mirror`), the way a schema of views over the
base tables looks to the engine — the same key values, the same (or, `hard`, two thirds of the)
columns with the same values. `same` copies the stats as a simple view would report them (every
column nullable); `hard` keeps the base's NOT NULL flags (as some engines report view columns) and
samples the rows in another order. The answer key is unchanged: a link to or from a copy is wrong.
"""

from __future__ import annotations

import argparse
import gzip
import importlib.util
import json
import os
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
FIXTURES = os.path.join(HERE, "fixtures")
DEFAULT_RELINFER = os.path.join(HERE, "..", "relinfer.py")


def load_relinfer(path: str):
    spec = importlib.util.spec_from_file_location("relinfer_under_test", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def load(name: str, fixtures: str = FIXTURES):
    d = os.path.join(fixtures, name)

    def read(f):
        path = os.path.join(d, f)
        if os.path.exists(path + ".gz"):
            with gzip.open(path + ".gz", "rt", encoding="utf-8") as fh:
                return json.load(fh)
        with open(path, encoding="utf-8") as fh:
            return json.load(fh)
    return read("catalog.json"), read("stats.json"), read("values.json"), read("gold.json")


def overlap_from(values: dict, osample: int):
    tables = values["tables"]

    def overlap(ct, cc, pt, pc):
        child = tables[ct][cc]["child"][:osample]
        parent = tables[pt][pc]
        hits = set(parent["hits"])
        matched = sum(1 for v in child if v in hits)
        return {"sampled": len(child), "matched": matched,
                "ratio": matched / len(child) if child else 0.0, "parent_unique": parent["parent_unique"]}
    return overlap


def parse_option(text: str):
    k, _, v = text.partition("=")
    v = v.strip()
    if v.lower() in ("true", "false"):
        return k.strip(), v.lower() == "true"
    try:
        return k.strip(), int(v)
    except ValueError:
        return k.strip(), float(v)


def add_mirrors(catalog, stats, values, gold, mode: str, limit: int):
    """Copies of the referenced tables in another datasource, as views over them would appear."""
    parents = sorted({g[2] for g in gold["relationships"]})[:limit]
    by_name = {t["table"]: t for t in catalog}
    catalog, stats = list(catalog), dict(stats)
    values = {"overlap_sample": values.get("overlap_sample", 200), "tables": dict(values["tables"])}
    for base in parents:
        t = by_name.get(base)
        if not t:
            continue
        ds, short = base.rsplit(".", 1)
        mirror = f"{ds}_mirror.{short}"
        keys = {g[3] for g in gold["relationships"] if g[2] == base}
        cols = []
        for i, c in enumerate(t["columns"]):
            if mode == "hard" and c["name"] not in keys and i % 3 == 2:
                continue  # a projection: a third of the columns left out (never the referenced key)
            c = dict(c, key=False)
            if mode == "same":
                c["nullable"] = True
            cols.append(c)
        catalog.append({"table": mirror, "columns": cols})
        stats[mirror] = {}
        for c in cols:
            st = dict(stats[base][c["name"]])
            if mode == "hard":
                st["samples"] = list(reversed(st.get("samples") or []))
            stats[mirror][c["name"]] = st
        values["tables"][mirror] = {c["name"]: values["tables"][base][c["name"]]
                                    for c in cols if c["name"] in values["tables"].get(base, {})}
    return catalog, stats, values


def score(rel, name: str, options: dict, with_kinds: bool, osample: int, mirror: str = "",
          mirror_limit: int = 12, latency: float = 0.0, fixtures: str = FIXTURES):
    catalog, stats, values, gold = load(name, fixtures)
    if mirror:
        catalog, stats, values = add_mirrors(catalog, stats, values, gold, mirror, mirror_limit)
    tables = []
    for t in catalog:
        t = dict(t)
        if not with_kinds:
            t.pop("kind", None)
        tables.append(t)
    calls = {"n": 0}
    base = overlap_from(values, osample or values.get("overlap_sample", 200))

    def overlap(*a):
        calls["n"] += 1
        if latency:
            time.sleep(latency)
        return base(*a)

    t0 = time.perf_counter()
    out = rel.infer(tables, stats, overlap, options=options or None)
    elapsed = time.perf_counter() - t0
    got = {(r["child_table"], r["child_column"], r["parent_table"], r["parent_column"]): r for r in out["relationships"]}
    want = {tuple(g[:4]) for g in gold["relationships"]}
    unver = {(r["child_table"], r["child_column"], r["parent_table"], r["parent_column"])
             for r in out.get("unverified") or ()}
    hit = set(got) & want
    want_tables = {(g[0], g[1], g[2]) for g in want}
    hit_tables = {k for k in got if (k[0], k[1], k[2]) in want_tables}
    comp_key = lambda ct, ccs, pt, pcs: (ct, pt, frozenset(zip(ccs, pcs)))  # noqa: E731
    want_c = {comp_key(*g[:4]) for g in gold.get("composite") or ()}
    got_c = {comp_key(c["child_table"], c["child_columns"], c["parent_table"], c["parent_columns"]): c
             for c in out.get("composites") or ()}
    return {
        "name": name, "suggested": len(got), "declared": len(want), "correct": len(hit),
        "correct_table": len(hit_tables), "checks": out["checks"], "calls": calls["n"],
        "rounds": out.get("rounds"), "seconds": round(elapsed, 3),
        "unverified": len(unver), "unverified_correct": len(unver & want),
        "missed": sorted(want - set(got)), "wrong": sorted(set(got) - want), "result": out, "got": got,
        "composites": len(got_c), "composites_correct": len(set(got_c) & want_c), "composites_declared": len(want_c),
        "composites_missed": sorted(want_c - set(got_c), key=str), "composites_wrong": [got_c[k] for k in sorted(
            set(got_c) - want_c, key=str)],
    }


def explain_missed(res, key):
    ct, cc, pt, pc = key
    out = res["result"]
    other = [r for r in out["relationships"] if (r["child_table"], r["child_column"]) == (ct, cc)]
    if other:
        r = other[0]
        return f"chose {r['parent_table']}.{r['parent_column']} ({r['evidence']['name_rule']})"
    rej = [r for r in out["rejected"] if (r["child_table"], r["child_column"]) == (ct, cc)
           and r["parent_table"] in (pt, None)]
    rej += [r for r in out["rejected"] if r["child_table"] == ct and r["child_column"] is None]
    if rej:
        return "; ".join(f"{r['reason']}: {r['detail']}"[:160] for r in rej[:3])
    return "never a candidate"


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("names", nargs="*")
    ap.add_argument("--relinfer", default=DEFAULT_RELINFER)
    ap.add_argument("-o", "--option", action="append", default=[])
    ap.add_argument("--with-kinds", action="store_true")
    ap.add_argument("--overlap-sample", type=int, default=0)
    ap.add_argument("--mirror", choices=("same", "hard"), default="")
    ap.add_argument("--mirror-limit", type=int, default=12)
    ap.add_argument("--latency", type=float, default=0.0, help="seconds each overlap check takes (timing)")
    ap.add_argument("-v", "--verbose", action="store_true")
    ap.add_argument("--json", action="store_true")
    ap.add_argument("--fixtures", default=FIXTURES, help="folder of fixtures (default: relinfer/dev/fixtures)")
    a = ap.parse_args()

    rel = load_relinfer(a.relinfer)
    options = dict(parse_option(o) for o in a.option)
    names = a.names or sorted(n for n in os.listdir(a.fixtures) if os.path.isdir(os.path.join(a.fixtures, n)))
    rows, tot = [], {"suggested": 0, "declared": 0, "correct": 0, "correct_table": 0,
                     "unverified": 0, "unverified_correct": 0, "checks": 0,
                     "composites": 0, "composites_correct": 0, "composites_declared": 0}
    for n in names:
        r = score(rel, n, options, a.with_kinds, a.overlap_sample, a.mirror, a.mirror_limit, a.latency, a.fixtures)
        rows.append(r)
        for k in tot:
            tot[k] += r[k]

    pct = lambda x, y: (100.0 * x / y) if y else 0.0  # noqa: E731
    if a.json:
        print(json.dumps([{k: v for k, v in r.items() if k not in ("result", "got", "missed", "wrong",
                                                                    "composites_missed", "composites_wrong")} |
                          {"precision": round(pct(r["correct"], r["suggested"]), 1),
                           "recall": round(pct(r["correct"], r["declared"]), 1)} for r in rows], indent=1))
        return 0
    print(f"{'fixture':16} {'declared':>8} {'suggested':>9} {'correct':>7} {'precision':>9} {'recall':>7} "
          f"{'tbl-prec':>8} {'checks':>6} {'unver':>7} {'comp':>7}" + (f" {'seconds':>8}" if a.latency else ""))
    for r in rows:
        print(f"{r['name']:16} {r['declared']:8} {r['suggested']:9} {r['correct']:7} "
              f"{pct(r['correct'], r['suggested']):8.1f}% {pct(r['correct'], r['declared']):6.1f}% "
              f"{pct(r['correct_table'], r['suggested']):7.1f}% {r['checks']:6} "
              f"{r['unverified']:3}[{r['unverified_correct']}] {r['composites']:3}[{r['composites_correct']}]"
              + (f" {r['seconds']:8.2f}" if a.latency else ""))
    print(f"{'all':16} {tot['declared']:8} {tot['suggested']:9} {tot['correct']:7} "
          f"{pct(tot['correct'], tot['suggested']):8.1f}% {pct(tot['correct'], tot['declared']):6.1f}% "
          f"{pct(tot['correct_table'], tot['suggested']):7.1f}% {tot['checks']:6} "
          f"{tot['unverified']:3}[{tot['unverified_correct']}] {tot['composites']:3}[{tot['composites_correct']}]")
    if a.verbose:
        for r in rows:
            print(f"\n== {r['name']}")
            for k in r["missed"]:
                print(f"  missed {k[0]}.{k[1]} -> {k[2]}.{k[3]}: {explain_missed(r, k)}")
            for k in r["wrong"]:
                ev = r["got"][k]["evidence"]
                print(f"  wrong  {k[0]}.{k[1]} -> {k[2]}.{k[3]} ({ev['name_rule']} {ev['name_score']}, "
                      f"ratio {ev['ratio']}, conf {r['got'][k]['confidence']})")
            for ct, pt, pairs in r["composites_missed"]:
                print(f"  missed composite {ct}.({', '.join(c for c, _ in sorted(pairs))}) -> {pt}")
            for c in r["composites_wrong"]:
                print(f"  wrong  composite {c['child_table']}.({', '.join(c['child_columns'])}) -> {c['parent_table']}."
                      f"({', '.join(c['parent_columns'])}) ({c['evidence']['name_rule']}, conf {c['confidence']})")
            for u in r["result"].get("unverified") or ():
                ev = u["evidence"]
                what = f"review:{ev['review']}" if ev.get("review") else "unverified"
                alt = f"; also {', '.join(ev['alternatives'])}" if ev.get("alternatives") else ""
                print(f"  {what} {u['child_table']}.{u['child_column']} -> {u['parent_table']}.{u['parent_column']} "
                      f"(conf {u['confidence']}: {ev.get('detail', '')}{alt})")
    return 0


if __name__ == "__main__":
    sys.exit(main())
