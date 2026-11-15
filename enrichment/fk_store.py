"""Inferred foreign keys in the Catalog graph — what relinfer found, kept apart from declared ones (D13).

Edges between the Analyzer's ``TABLE`` nodes of a datasource:

  ``FK``            declared (the Analyzer's DDL, or a user in the Catalog): any FK that is not the below
  ``FK {_owner: 'catalog', inferred: true, description: 'inferred', status: 'inferred'|'accepted'}``
                    measured by relinfer and accepted by it (``inferred``) or accepted by a person from the
                    review list (``accepted``)
  ``FK_CANDIDATE {_owner: 'catalog', status: 'review'|'dismissed', review: <reason>}``
                    left for a reviewer (relinfer ``unverified`` / ``composite_review``); a person accepts
                    (→ an ``accepted`` FK) or dismisses it (kept as ``dismissed`` so it is not proposed again)

A composite key is one edge per column pair sharing ``fk_group`` (``fk_position`` orders them, ``fk_columns`` is
the width). Every edge carries ``from_column``/``to_column`` like the DDL's FKs.

Statements stay in the Cypher both engines run (DESIGN.md §2.3): no ``EXISTS {}``, no list-of-list membership —
decisions are made here in Python from one read, then edges are created or deleted by ``elementId``.
"""
from __future__ import annotations

import json
from collections import defaultdict
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

from graph.scope import ANALYZER_OWNER, CATALOG_OWNER

INFERRED = "inferred"
CANDIDATE = "FK_CANDIDATE"

TABLES_QUERY = """
MATCH (t:TABLE)
WHERE t._owner = $owner AND t.datasource IN $datasources
RETURN elementId(t) AS id, t.datasource AS datasource, t.schema AS schema, t.name AS name
"""

EDGES_QUERY = """
MATCH (s:TABLE)-[r]->(t:TABLE)
WHERE s._owner = $owner AND t._owner = $owner AND s.datasource IN $datasources
  AND type(r) IN ['FK', 'FK_CANDIDATE']
RETURN elementId(r) AS rid, type(r) AS type, r{.*} AS props,
       elementId(s) AS sid, s.datasource AS from_datasource, s.schema AS from_schema, s.name AS from_table,
       elementId(t) AS tid, t.datasource AS to_datasource, t.schema AS to_schema, t.name AS to_table
"""

DELETE_QUERY = """
MATCH (s:TABLE)-[r]->(t:TABLE)
WHERE elementId(r) IN $ids
DELETE r
"""

CREATE_FK_QUERY = """
UNWIND $items AS item
MATCH (s:TABLE) WHERE elementId(s) = item.sid
MATCH (t:TABLE) WHERE elementId(t) = item.tid
CREATE (s)-[r:FK]->(t)
SET r = item.props
RETURN count(r) AS created
"""

CREATE_CANDIDATE_QUERY = """
UNWIND $items AS item
MATCH (s:TABLE) WHERE elementId(s) = item.sid
MATCH (t:TABLE) WHERE elementId(t) = item.tid
CREATE (s)-[r:FK_CANDIDATE]->(t)
SET r = item.props
RETURN count(r) AS created
"""

UPDATE_QUERY = """
UNWIND $items AS item
MATCH (s:TABLE)-[r]->(t:TABLE) WHERE elementId(r) = item.rid
SET r += item.props
RETURN count(r) AS updated
"""


def _low(value: Any) -> str:
    return str(value or "").strip().lower()


class TableIndex:
    """relinfer table ids (``ds.table`` from the fabric, ``ds.schema.table`` from SQL) → Analyzer TABLE nodes."""

    def __init__(self, rows: Iterable[Dict[str, Any]]):
        self.by_full: Dict[Tuple[str, str, str], Dict[str, Any]] = {}
        by_name: Dict[Tuple[str, str], List[Dict[str, Any]]] = defaultdict(list)
        for r in rows:
            if not r.get("name"):
                continue
            self.by_full[(_low(r.get("datasource")), _low(r.get("schema")), _low(r["name"]))] = r
            by_name[(_low(r.get("datasource")), _low(r["name"]))].append(r)
        # a name in one datasource that more than one schema has is not resolved by name alone
        self.by_name = {k: v[0] for k, v in by_name.items() if len(v) == 1}

    def resolve(self, table_id: str, tables: Optional[Dict[str, Any]] = None) -> Optional[Dict[str, Any]]:
        entry = (tables or {}).get(table_id) or {}
        if entry.get("name"):
            hit = self.by_full.get((_low(entry.get("datasource")), _low(entry.get("schema")), _low(entry["name"])))
            if hit:
                return hit
            return self.by_name.get((_low(entry.get("datasource")), _low(entry["name"])))
        parts = table_id.split(".")
        if len(parts) == 3:
            hit = self.by_full.get(tuple(_low(p) for p in parts))  # type: ignore[arg-type]
            if hit:
                return hit
        if len(parts) >= 2:
            return self.by_name.get((_low(parts[0]), _low(parts[-1])))
        return None


def _columns(entry: Dict[str, Any]) -> Tuple[List[str], List[str]]:
    if entry.get("child_columns"):
        return list(entry["child_columns"]), list(entry["parent_columns"])
    return [entry["child_column"]], [entry["parent_column"]]


def _group(sid: str, tid: str, cols: Sequence[str], pcols: Sequence[str]) -> str:
    return f"{sid}({','.join(c.lower() for c in cols)})->{tid}({','.join(c.lower() for c in pcols)})"


def _evidence_props(entry: Dict[str, Any]) -> Dict[str, Any]:
    ev = entry.get("evidence") or {}
    props = {
        "confidence": entry.get("confidence"),
        "cardinality": entry.get("cardinality"),
        "name_rule": ev.get("name_rule"),
        "overlap_ratio": ev.get("ratio"),
        "matched": ev.get("matched"),
        "sampled": ev.get("sampled"),
        "suggested_name": entry.get("suggested_name"),
    }
    if ev.get("review") or ev.get("unverified"):
        props["review"] = ev.get("review") or "unverified"
    alternatives = ev.get("alternatives")
    if alternatives:
        props["alternatives"] = json.dumps(alternatives, ensure_ascii=False, default=str)[:4000]
    return {k: v for k, v in props.items() if v is not None}


def plan_items(out: Dict[str, Any], index: TableIndex) -> Tuple[List[dict], List[dict], List[str]]:
    """relinfer's result as edge items: (accepted, review, notes). Each item: sid, tid, columns, props."""
    tables = out.get("tables") or {}
    junctions = {j.get("table") for j in out.get("junctions") or []}
    notes: List[str] = []

    def items(entries, kind):
        made = []
        for entry in entries or []:
            child = index.resolve(entry["child_table"], tables)
            parent = index.resolve(entry["parent_table"], tables)
            if not child or not parent:
                notes.append(f"{entry['child_table']} -> {entry['parent_table']}: no Analyzer TABLE node to hold it")
                continue
            cols, pcols = _columns(entry)
            made.append({"sid": child["id"], "tid": parent["id"], "child": child, "parent": parent,
                         "cols": cols, "pcols": pcols, "kind": kind,
                         "props": {**_evidence_props(entry), "junction": entry["child_table"] in junctions}})
        return made

    accepted = items(out.get("relationships"), "inferred") + items(out.get("composites"), "inferred")
    review = items(out.get("unverified"), "review") + items(out.get("composite_review"), "review")
    return accepted, review, notes


def _pair_key(sid: str, tid: str, col: str, pcol: str) -> Tuple[str, str, str, str]:
    return (sid, tid, _low(col), _low(pcol))


def _edge_props(item: dict, i: int, *, inferred_by: str, status: str) -> Dict[str, Any]:
    cols, pcols = item["cols"], item["pcols"]
    props = {**item["props"], "_owner": CATALOG_OWNER, "from_column": cols[i], "to_column": pcols[i],
             "inferred_by": inferred_by, "status": status, "fk_columns": len(cols),
             "fk_position": i, "fk_group": _group(item["sid"], item["tid"], cols, pcols)}
    if item["kind"] == "inferred":
        props.update({"inferred": True, "description": INFERRED})
    else:
        props.setdefault("review", "unverified")
    return props


async def persist(client, out: Dict[str, Any], datasources: Sequence[str], *, inferred_by: str) -> Dict[str, Any]:
    """Write relinfer's accepted relationships as inferred FK edges and its review entries as candidates.

    Declared FKs are never touched or duplicated. Inferred edges this run no longer accepts are removed, except
    the ones a person accepted. Old review candidates are replaced, dismissed ones are kept (not proposed again).
    """
    common = {"owner": ANALYZER_OWNER, "datasources": list(datasources)}
    tables_rows, edges = await client.execute_queries([
        {"query": TABLES_QUERY, "parameters": common},
        {"query": EDGES_QUERY, "parameters": common},
    ])
    index = TableIndex(tables_rows)
    accepted, review, notes = plan_items(out, index)

    declared, mine, candidates, dismissed = set(), {}, [], set()
    for e in edges:
        p = e.get("props") or {}
        key = _pair_key(e["sid"], e["tid"], p.get("from_column"), p.get("to_column"))
        if e["type"] == "FK" and not (p.get("_owner") == CATALOG_OWNER and p.get("description") == INFERRED):
            declared.add(key)
        elif e["type"] == "FK":
            mine[key] = e
        elif p.get("status") == "dismissed":
            dismissed.add(key)
        else:
            candidates.append(e)

    create, update, keep, skipped_declared = [], [], set(), 0
    for item in accepted:
        keys = [_pair_key(item["sid"], item["tid"], c, pc) for c, pc in zip(item["cols"], item["pcols"])]
        if any(k in declared for k in keys):
            skipped_declared += 1
            continue
        for i, k in enumerate(keys):
            keep.add(k)
            old = mine.get(k)
            status = (old.get("props") or {}).get("status") if old else None
            props = _edge_props(item, i, inferred_by=inferred_by,
                                status="accepted" if status == "accepted" else "inferred")
            if old:
                update.append({"rid": old["rid"], "props": props})
            else:
                create.append({"sid": item["sid"], "tid": item["tid"], "props": props})
    stale = [e["rid"] for k, e in mine.items()
             if k not in keep and (e.get("props") or {}).get("status") != "accepted"]

    new_candidates = []
    for item in review:
        keys = [_pair_key(item["sid"], item["tid"], c, pc) for c, pc in zip(item["cols"], item["pcols"])]
        if any(k in declared or k in keep or k in dismissed for k in keys):
            continue
        for i in range(len(keys)):
            new_candidates.append({"sid": item["sid"], "tid": item["tid"],
                                   "props": _edge_props(item, i, inferred_by=inferred_by, status="review")})

    queries = []
    remove = stale + [e["rid"] for e in candidates]
    if remove:
        queries.append({"query": DELETE_QUERY, "parameters": {"ids": remove}})
    if update:
        queries.append({"query": UPDATE_QUERY, "parameters": {"items": update}})
    if create:
        queries.append({"query": CREATE_FK_QUERY, "parameters": {"items": create}})
    if new_candidates:
        queries.append({"query": CREATE_CANDIDATE_QUERY, "parameters": {"items": new_candidates}})
    if queries:
        await client.execute_queries(queries)
    return {"persisted": len(create) + len(update), "removed": len(stale), "accepted": len(accepted),
            "review": len(review), "candidates": len(new_candidates), "already_declared": skipped_declared,
            "unmatched": notes}


def _rel(group: List[dict], kind: str) -> Dict[str, Any]:
    group = sorted(group, key=lambda e: (e.get("props") or {}).get("fk_position") or 0)
    first = group[0]
    p = first.get("props") or {}
    alternatives = p.get("alternatives")
    if isinstance(alternatives, str):
        try:
            alternatives = json.loads(alternatives)
        except ValueError:
            alternatives = None
    alt = None
    if isinstance(alternatives, list):
        alt = []
        for a in alternatives:
            if isinstance(a, dict):
                t = str(a.get("parent_table") or a.get("table") or "")
                c = a.get("parent_columns") or ([a["parent_column"]] if a.get("parent_column") else [])
                alt.append({"to_table": t.split(".")[-1], "to_columns": list(c)})
            elif isinstance(a, (list, tuple)) and a:
                alt.append({"to_table": str(a[0]).split(".")[-1], "to_columns": [str(x) for x in a[1:2]]})
            elif isinstance(a, str):
                table, _, col = a.rpartition(".")
                alt.append({"to_table": table.split(".")[-1] or a, "to_columns": [col] if table else []})
    return {
        "from_datasource": first.get("from_datasource"), "from_schema": first.get("from_schema"),
        "from_table": first.get("from_table"),
        "from_columns": [(e.get("props") or {}).get("from_column") for e in group],
        "to_datasource": first.get("to_datasource"), "to_schema": first.get("to_schema"),
        "to_table": first.get("to_table"),
        "to_columns": [(e.get("props") or {}).get("to_column") for e in group],
        "kind": kind,
        "confidence": p.get("confidence"), "cardinality": p.get("cardinality"), "name_rule": p.get("name_rule"),
        "ratio": p.get("overlap_ratio"), "matched": p.get("matched"), "sampled": p.get("sampled"),
        "composite": len(group) > 1,
        "review": p.get("review") if kind == "review" else None,
        "alternatives": alt or None,
    }


def summarize(edges: Iterable[Dict[str, Any]]) -> Dict[str, List[Dict[str, Any]]]:
    """Graph edges as the UI's three lists: declared, inferred (incl. accepted), review (not dismissed)."""
    groups: Dict[Tuple[str, str], List[dict]] = defaultdict(list)
    kinds: Dict[Tuple[str, str], str] = {}
    for e in edges:
        p = e.get("props") or {}
        if e["type"] == "FK" and p.get("_owner") == CATALOG_OWNER and p.get("description") == INFERRED:
            kind = "accepted" if p.get("status") == "accepted" else "inferred"
            gk = (kind, p.get("fk_group") or e["rid"])
        elif e["type"] == "FK":
            kind = "declared"
            gk = (kind, e["rid"])
        elif p.get("status") == "dismissed":
            continue
        else:
            kind = "review"
            gk = (kind, p.get("fk_group") or e["rid"])
        groups[gk].append(e)
        kinds[gk] = kind
    out: Dict[str, List[Dict[str, Any]]] = {"declared": [], "inferred": [], "review": []}
    for gk, group in groups.items():
        kind = kinds[gk]
        out["inferred" if kind in ("inferred", "accepted") else kind].append(_rel(group, kind))
    for key in out:
        out[key].sort(key=lambda r: (str(r["from_table"]).lower(), [str(c).lower() for c in r["from_columns"]],
                                     str(r["to_table"]).lower()))
    return out


async def read(client, datasources: Sequence[str]) -> Dict[str, List[Dict[str, Any]]]:
    rows = await client.execute_queries([{"query": EDGES_QUERY, "parameters": {
        "owner": ANALYZER_OWNER, "datasources": list(datasources)}}])
    return summarize(rows[0] if rows else [])


def _matches(e: dict, req: Dict[str, Any]) -> bool:
    if _low(e.get("from_table")) != _low(req["from_table"]) or _low(e.get("to_table")) != _low(req["to_table"]):
        return False
    for side in ("from_schema", "to_schema"):
        if req.get(side) and _low(e.get(side)) != _low(req[side]):
            return False
    return True


async def _candidate_group(client, req: Dict[str, Any]) -> List[dict]:
    rows = await client.execute_queries([{"query": EDGES_QUERY, "parameters": {
        "owner": ANALYZER_OWNER, "datasources": [req["datasource"]]}}])
    want = [(_low(c), _low(p)) for c, p in zip(req["from_columns"], req["to_columns"])]
    groups: Dict[str, List[dict]] = defaultdict(list)
    for e in rows[0] if rows else []:
        p = e.get("props") or {}
        if e["type"] != CANDIDATE or p.get("status") == "dismissed" or not _matches(e, req):
            continue
        groups[p.get("fk_group") or e["rid"]].append(e)
    for group in groups.values():
        group.sort(key=lambda e: (e.get("props") or {}).get("fk_position") or 0)
        have = [(_low((e.get("props") or {}).get("from_column")), _low((e.get("props") or {}).get("to_column")))
                for e in group]
        if have == want:
            return group
    return []


async def accept(client, req: Dict[str, Any], *, accepted_by: str = "") -> int:
    """A review candidate becomes an accepted inferred FK (one edge per column pair). 0: no such candidate."""
    group = await _candidate_group(client, req)
    if not group:
        return 0
    items = []
    for e in group:
        props = {k: v for k, v in (e.get("props") or {}).items() if k not in ("review",)}
        props.update({"status": "accepted", "inferred": True, "description": INFERRED, "_owner": CATALOG_OWNER,
                      "accepted_from_review": (e.get("props") or {}).get("review") or "unverified"})
        if accepted_by:
            props["accepted_by"] = accepted_by[:200]
        items.append({"sid": e["sid"], "tid": e["tid"], "props": props})
    await client.execute_queries([
        {"query": CREATE_FK_QUERY, "parameters": {"items": items}},
        {"query": DELETE_QUERY, "parameters": {"ids": [e["rid"] for e in group]}},
    ])
    return len(items)


async def dismiss(client, req: Dict[str, Any]) -> int:
    """A review candidate is set aside (kept as ``dismissed`` so later runs do not propose it again)."""
    group = await _candidate_group(client, req)
    if not group:
        return 0
    await client.execute_queries([{"query": UPDATE_QUERY, "parameters": {
        "items": [{"rid": e["rid"], "props": {"status": "dismissed"}} for e in group]}}])
    return len(group)
