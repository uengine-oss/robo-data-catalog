"""relinfer: infer foreign-key relationships from catalog metadata and value samples.

Standard library only, one file, deterministic (no randomness, sorted output).

    result = infer(tables, stats, overlap, llm=None, existing=(), options=None, overlap_many=None,
                   overlap_tuple=None)

The caller supplies the catalog (``tables``), per-column statistics computed from
the first N rows of every table (``stats``), and an ``overlap`` callable that
measures how many distinct non-null child values exist in a parent column. This
module decides which (child column -> parent key) pairs are worth checking, in
what order, and which results to believe. ``overlap_many`` (or ``overlap.many``),
when given, receives each round of checks as one list so the caller can measure
them side by side; results do not depend on whether it is used. ``overlap_tuple``
(or ``overlap.tuple`` / ``overlap.overlap_tuple``), optional, measures several
columns as tuples for composite references (step 10); without it they are checked
column by column with ``overlap``.

How the decision is made
------------------------
0. Copies are left out before anything is measured. A table whose name ends in
   ``archive``/``history``/``hist``/``bak``/``backup``/``log``/``audit`` (with or
   without a separator) and whose columns are at least 80% those of another
   table (preferably the one its name stems from) is ``archive_of`` that table.
   A view is ``view_of``: the catalog says so (``kind: "view"``), or the name
   follows the view convention (``v_x``/``vw_x``, or ``vx``/``vwx`` where ``x`` is
   made of table names), or its columns (three or more, some holding values rather
   than ids or audit data) are a strict subset of another table's and it has no key
   of its own. Neither is a parent nor a child. A name that looks like a history
   table but whose columns differ (``territory_history`` with dates and ids) stays.
   A table is never the archive (or subset view) of a relation made from it: one the
   catalog calls a view, one named after it (its name and more words, so
   ``logger_logs`` is not an archive of ``logger_logs_5_min``) or, when no table is
   named after its stem, one with no rows over none but its columns (a filtered view
   whose kind is not reported).
0b. Mirrors, wherever they live (another schema, another datasource) and whatever
   the catalog says: two relations whose unique keys hold the same values both
   ways (measured, >= 0.98), most of whose columns are the same columns (by name,
   by identical stats when sampled in the same row order, or — for a view of a
   join — found on a third table), and whose rows are shown to be the same: a
   shared content column (a name or code, not a reference) holding the same
   values (measured), a shared row identifier (a row guid), the same sampled
   values in the same row order, or — between relations of the same table name —
   every column of one being the other's. Row metadata (row identifiers, audit
   columns, dates, names on most tables) counts for nothing. One of each group is
   the base table: the one the catalog calls a table, else with a declared key,
   else whose key is NOT NULL (views report every column nullable), else that more
   columns point at by name, else whose columns include the other's, else in the
   datasource with more tables, else with more columns. The others are ``view_of``
   it (``mirror: true``) and, like views, neither parent nor child — so a mirror
   never makes its base an "extension". This costs a few checks per suspect pair
   and is skipped (with a note) when it would take more than half the budget.
1. Parent keys are columns declared ``key`` or observed unique in the sample
   (with >= 2 distinct values). A declared key that the sample shows is NOT
   unique (part of a composite key, dirty data) is not a parent. Booleans,
   floats/real/double/numeric with a scale, dates/times, json and long free
   text (most samples longer than 40 characters) are never parent keys. A table
   with no rows at all keys on its name alone (declared, named like the table's
   key, or its only key-suffixed column): a parent only for unverified links. A
   table with a single row (every column "unique" with one value) keys on its
   names the same way: a parent only for children whose name points at it.
2. Child columns must share a type family with the parent: integers together,
   text together, uuid with uuid or text. Booleans, dates/times, floats and json
   are never children, and neither are names that describe a value rather than
   point at a row (``status``, ``type``, ``*_yn``, ``is_*``, ``*_count``,
   ``qty``, ``amount``, ``price``, ``created_*``, ``*_name`` and so on, see
   ``TRAP_*``; run-together names such as ``orderqty`` too) — except a ``...name``
   column that is an identifier (``name_key``): text, unique in its table (or its
   declared key, or holding code-like values), whose name names what a text key of
   another table names (``signon.username`` -> ``account.userid``: user + name, user +
   id; or the key of a table called ``users``). It is checked only against those keys
   and accepted only when every sampled value is in one (``first_name`` names no key;
   ``product_name`` holding ``Widget`` is not in a key of codes). Audit columns
   (``created_by``, ``lastchangedby``, ``modifiedby`` ...) are rejected as
   ``audit_column`` unless ``include_audit`` is set. A row identifier every table
   carries (a row guid: an id-like name on 4+ tables, unique in each, no table
   named after it) is its own table's, never a child. A self reference needs a
   different column and either a hint in the name (``parent_*``, ``manager_*``,
   ``reportsto``) with nothing else in it but the table's own name
   (``self_parent``), or the table's own name with a role in front, cut like any
   other name (``mentorstaffmemberid`` in ``staffmembers``, ``previous_order_id``
   in ``orders``: ``self_role``).
3. Name evidence is deterministic. Names are split on snake/camel case,
   lower-cased and singularised; table names lose their datasource/schema
   prefix and ``tb_``/``tbl_`` style prefixes. Run-together lower-case names
   (``pickuptownid``) are cut with a dictionary made of the catalog's table
   names and key column names (singular forms included) and the key suffixes,
   longest piece first from the end; what is left in front is a role prefix
   (``pickup`` + ``town`` + ``id``). A name that no dictionary word ends is left
   as it was. A table whose every column (3+) starts with the same short prefix that
   abbreviates its name (TPC-C style: ``ol_`` in ``order_line``, ``d_`` in
   ``district``, ``i_`` in ``item``) has ``<prefix>_<suffix>`` named like its key
   (``i_id``): a parent for the name rules below (``stock.s_i_id`` -> ``item.i_id``,
   ``key_token``), never a value-only child. Rules, best first:

   ==================  =====  ===============================================
   rule                score  example (child -> parent)
   ==================  =====  ===============================================
   table_key           1.0    supplier_id -> supplier.supplier_id / supplier.id
   table_suffix        1.0    customer_no -> customer.customer_id
   same_key            0.9    part_no -> material.part_no (name not generic)
   self_parent         0.9    employee.manager_id -> employee.employee_id
   table_token         0.75   bill_customer_id -> customer.customer_id
   key_token           0.75   alt_part_no -> material.part_no
   abbrev:<rule>       0.75   vendor_code -> supplier.supplier_code (via map)
   self_role           0.75   orders.previous_order_id -> orders.order_id
   role_part           0.75*  tozoneid -> zones.zoneid, returnmailerid ->
                              mailer_types.mailer_type_id (full containment)
   name_key            0.75*  signon.username -> account.userid (step 2; full
                              containment)
   similar_stem        0.6    custmr_id -> customer.id (difflib >= 0.85)
   value_only          0.0    no usable name evidence
   code_values         0.0*   sku_code -> item.item_id ('I-PCB' codes; full
                              containment, low cardinality allowed)
   ==================  =====  ===============================================

   ``id`` -> ``id`` never matches on name: a generic name (``id``, ``no``,
   ``code``, ``key``, ``seq``, ``name``, ``num``, ``cd``) gives no evidence.
   ``same_key`` needs a parent that looks like an identifier (declared key, a key
   suffix, the table's key, or code-like text values such as ``SKU-0042``/``USD``);
   value-only checks and ``key_token``, like
   ``table_suffix``/``table_token``, needs the parent table's key — declared, named
   like the table's key, or else the table's only unique key-suffixed column
   (integers first). ``table_token`` needs a child that ends in a key suffix or
   with the table's name. ``role_part`` is for a key-suffixed child without
   stronger evidence whose name ends in a parent's entity after a role of 2+
   letters: the parent's whole (run-together) table or key name, or the first or
   last word of a name of several words that no other table shares; the parent
   key has the same type family, and every sampled value must be in it — then the
   low-cardinality limits below do not apply (a small lookup table).
   An integer column without an identifier name (no key suffix, not its table's
   key, no ``_ref``/``_fk``) that reads as a measure — a measure word in its name
   (``capacity``, ``total``, ``*seconds``) with spread-out values, or large,
   spread-out values on nearly every row — is never checked value-only: a key
   numbered 1, 2, 3 ... "contains" any number in its range (``value_only_serial``).
4. Columns whose name gives strong evidence (>= 0.75) for at least one parent
   are only checked against those parents. Columns without strong evidence are
   "value-only": they must not be generic or their own table's key (a key whose
   name points nowhere is skipped silently, which keeps id <-> id out), must have
   more than ``low_card_max`` and at least ``value_only_min_distinct`` distinct
   values, and only the ``top_parents`` best-ranked parents (type match,
   value shape, sample overlap) are checked. A key-suffixed text column of
   code-like values below those limits is still checked against parents keyed by
   codes of the same shape (``code_values``), and only full containment counts.
5. ``overlap`` is called for at most ``max_checks`` pairs, round by round:
   each round takes every child column's next tier of candidates (a tier is the
   candidates of equal name strength; value-only candidates one at a time),
   every column's first before any column's second, strongest name evidence
   first. A strong child stops at the first tier where a candidate holds — a
   weaker name could not win over it, so it is not measured (reported as
   ``weaker_than``, or ``extension_of`` when it is an extension table's key);
   a value-only child has all its candidates measured. A pair is accepted when
   ``ratio >= min_ratio``, ``matched >= min_matched`` (or every sampled value
   matched when fewer than ``min_matched`` were sampled) and the parent is unique.
   Values are always the column's non-null values: a sparse column is measured
   on what it holds, even when the stats sample (the first rows) held none. A
   column whose check finds no value at all, or whose table has no rows, is
   ``unverified`` (below).
6. Each child column keeps one parent. A parent column that is itself a unique
   copy of another table's key (its name points at that table and its values are
   in it: a 1:1 extension table) loses to that table's key as ``extension_of``;
   two keys that are each a copy of the other are told apart by the base-table
   preference of 0b, so never both. Strong children keep the best name score,
   then rule, then ratio (two ``role_part`` / ``name_key`` parents equally good:
   ``ambiguous`` — unless every other one is itself a suggested reference to one of
   them, ``profile.userid`` -> ``account.userid``: then that one, the root, is kept).
   Value-only children ask the optional ``llm`` to choose among the verified
   candidates (with the dictionary cut of the names); without a (valid) answer, a
   clear winner by ratio is kept and near ties (within 0.05) are rejected as
   ``ambiguous``. When A.x -> B.y and B.y -> A.x are both accepted, the weaker
   direction is rejected as ``reverse_of`` (just as strong both ways: the
   direction toward the base table of 0b is kept).
7. Junctions: a table with accepted links to >= 2 different parents, at most two
   other non-key, non-audit columns, and not itself referenced as a parent.
8. Unverified: a column with strong name evidence and no value at all (or in a
   table with no rows) gets the best parent its name fits, of the same type
   family (a table's own key only where it is named as the parent's key), in
   ``unverified`` — low confidence, for a reviewer, never in ``relationships``.
9. For a reviewer: measured, but too weak to suggest on its own, also in
   ``unverified`` (``evidence.unverified`` false, ``evidence.review`` the reason):
   ``low_cardinality`` — a low-cardinality column named like an identifier
   (``*_id``, ``*code``) with no name evidence, every value of which is in a small
   lookup table's key (at most 250 rows, same type family). Only when the values
   tell the lookup apart: it is the only small lookup that may hold them, or it is
   keyed otherwise than 1, 2, 3 ... (codes, numbers with gaps). Other lookups that
   may hold the values are listed in ``evidence.alternatives``. These are measured
   last, with what is left of ``max_checks``. ``ambiguous_lookup`` — the same kind of
   column (often a role in front of a name no table has, ``<role><thing>id``) whose
   values several small lookups keyed 1, 2, 3 ... may hold: the values say nothing,
   so nothing is measured; the lookup whose name parts are nearest the column's is
   the parent and the others are ``evidence.alternatives`` (nearest first, at most
   ``AMBIGUOUS_ALT_MAX``), confidence ``AMBIGUOUS_CONF``; at most ``AMBIGUOUS_MAX``
   such columns per run. ``tiny_table`` — a column of a table of three
   rows or fewer whose weak name (``role_part``, ``code_values``) holds its one
   value: a single value proves little.
10. Composite references (2-3 columns), last, with what is left of ``max_checks``,
   in ``composites`` — never in ``relationships``. Parent keys: 2-3 columns the
   catalog marks ``key``; else, for a table no identifier-named column of its own
   keys (unique in the sample) and not named like a history/log table, the smallest
   set of its NOT NULL identifier columns that may be unique together — the stats
   cannot test a tuple (``samples`` are each column's first distinct values, not
   rows), so: as many value combinations as sampled rows, and no value repeated more
   often than the other columns can tell its rows apart (``top_values``) — and that
   either holds the column named like the table's key (``o_id`` in ``orders`` with the
   ``o_`` prefix, ``order_no`` in ``orders``) or is every identifier column of the
   table, each named after another table's key (``stock(s_w_id, s_i_id)``). Child
   columns align by name, one per key column: 3 ``full`` — the parent column's name,
   or a name for the parent table's key (``ol_o_id``/``order_id`` -> ``orders.o_id``,
   ``h_c_w_id`` -> ``customer.c_w_id``); 2 ``prefix`` — the same name once each
   table's column prefix is off (``ol_w_id`` -> ``o_w_id``); 1 ``role`` — that name
   with a role in front (``ol_supply_w_id`` -> ``s_w_id``). Never a column that keys
   the child table on its own (the "parent" would be its detail). Longer references
   first: one whose best-named columns are all part of a longer accepted reference of
   the same table is implied by it and left out (``order_line.(ol_w_id, ol_d_id)`` ->
   ``district`` beside ``order_line.(ol_w_id, ol_d_id, ol_o_id)`` -> ``orders``); and
   a column already part of a longer one gives way to another that fits the same key
   column (``ol_supply_w_id`` rather than ``ol_w_id`` for ``stock``). The same child
   columns keep the parent whose names fit best. Each pair of aligned columns is
   measured with ``overlap`` like a single link (ratio >= ``min_ratio``, enough
   matches; the parent column is not unique on its own, as expected) and, when the
   caller gives ``overlap_tuple``, the tuples too (their ratio, and the parent's
   tuples unique). Equally good parents (``ambiguous``), only role names
   (``weak_name``) or a parent of three rows or fewer (``tiny_table``) go to
   ``composite_review``. Two relations referencing each other by the same columns: the
   base table of 0b is the parent. A single-column link that is only a part of an
   accepted composite — to the same parent table, or with weak name evidence (values, a
   role) — is not suggested on its own (``composite_part``); a strongly named link to a
   single-column key stays (``order_line.ol_i_id`` -> ``item.i_id``).

Confidence
----------
::

    support    = 0.8 + 0.2 * min(1, sampled / 20)       # few values, less proof
    confidence = (0.5 + 0.5 * name_score) * ratio * support  (+0.1 if the LLM chose)
    confidence is capped at 1.0 when name_score >= 0.75 and at 0.6 otherwise
    a sparse column (< 10% of the sampled rows hold a value): confidence x 0.9
    unverified: 0.3 * (0.5 + 0.5 * name_score)
    for a reviewer (evidence.review): 0.25, or 0.2 when other parents fit too
    composite: (0.5 + 0.5 * name_score) * min ratio * support(most values of a column)
               * (1.0 when the parent key is declared or the tuples were checked, else 0.9)
               name_score 1.0 when no column fits only by a role, else 0.75

Output
------
``relationships`` (every one measured), ``unverified`` (the same shape, not
measured), ``composites`` and ``composite_review`` (below), ``junctions``,
``rejected``, ``checks``, ``rounds``, ``notes`` and
``tables``: one entry per catalog table, ``{"kind": "table"|"archive"|"view",
"archive_of", "view_of", "extension_of", "junction", "name_parts", "mirror",
"key_candidates"}`` (the ``*_of`` values are a table name or ``None``; a view whose
source is unknown has ``view_of: None``; ``mirror`` is true for a view found by its
values; ``key_candidates`` are the columns a virtual node over the table could use
as its key, best first — never a measure such as a quantity or price, a flag, a
date or a status, however unique; ties keep the catalog's column order). Each
relationship's ``evidence`` has ``unverified`` and ``sparse`` (booleans),
``non_null_share`` (when stats were given) and, for sparse or unverified links,
``detail``; an ``unverified`` entry left for a reviewer also has ``review`` (the
reason code) and, when other parents fit too, ``alternatives``. A declared key is
always among ``key_candidates`` (first), whatever its type; a table with a single
row offers the column named like its key, else its key-suffixed columns.

``composites`` (accepted) and ``composite_review`` (for a reviewer), one entry per
reference, columns aligned pairwise (child column i -> parent column i, in the
parent key's column order)::

    {"child_table", "child_columns": [...], "parent_table", "parent_columns": [...],
     "cardinality": "N:1" | "1:1" (the child columns are the child table's own key),
     "confidence", "suggested_name",
     "evidence": {"name_rule": "composite:full" | "composite:prefix" | "composite:role"
                               (the weakest column), "name_score",
                  "per_column": [{"child_column", "parent_column", "ratio", "matched",
                                  "sampled", "name_rule": "full" | "prefix" | "role"}],
                  "ratio" (the smallest), "parent_key": "declared" | "inferred",
                  "tuple_checked", "tuple"? ({"sampled", "matched", "ratio",
                  "parent_unique"} when overlap_tuple measured it), "unverified": false,
                  "detail", and in composite_review "review" ("ambiguous", "weak_name",
                  "tiny_table") and "alternatives"?}}

Rejection reason codes
----------------------
``trap_name``, ``audit_column``, ``generic_name``, ``low_cardinality``,
``value_only_low_distinct``, ``value_only_serial``, ``parent_not_unique``, ``no_values``,
``low_overlap``, ``too_few_matches``, ``overlap_error``, ``budget``,
``weaker_than``, ``extension_of``, ``ambiguous``, ``llm_declined``,
``reverse_of``, ``composite_part`` (a part of an accepted composite reference, step
10), and per table ``archive_of``, ``view_of``.
Column-level rejections (the column was never paired with any parent) carry
``parent_table`` and ``parent_column`` set to ``None``. Table-level rejections
(``archive_of``, ``view_of``) carry ``child_column: None`` and the source table,
when known, as ``parent_table``.
"""

from __future__ import annotations

import difflib
import json
import re
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Tuple

__version__ = "1.6.0"
__all__ = ["infer", "DEFAULT_OPTIONS", "check_options", "type_family", "name_tokens", "suggest_name"]

DEFAULT_OPTIONS: Dict[str, Any] = {
    "min_ratio": 0.8,
    "min_matched": 3,
    "max_checks": 600,
    "low_card_max": 5,
    "value_only_min_distinct": 8,
    "top_parents": 3,
    "include_audit": False,
}

STRONG_NAME = 0.75
VALUE_ONLY_CAP = 0.6
LLM_BONUS = 0.1
AMBIGUITY_MARGIN = 0.05
SIMILAR_STEM_MIN = 0.85
LONG_TEXT_CHARS = 40
LLM_CHUNK = 20
COPY_COLUMNS_MIN = 0.8   # an archive table holds at least this share of its source's columns
DICT_WORD_MIN = 3        # dictionary words and role prefixes are at least this long
FULL_RATIO = 0.999       # "every sampled value is in the parent" (weak names, code-like values)
MIRROR_KEY_MIN = 0.98    # a mirror: the key values of each are in the other, both ways
MIRROR_CONTENT_MIN = 0.9 # ... and a shared value column holds the same values
MIRROR_SHARE_MIN = 0.75  # ... and most columns of the narrower one are the other's (or a joined table's)
MIRROR_MIN_DISTINCT = 5  # a key or value column that tells copies apart has at least this many values
UBIQUITOUS_MIN = 0.25    # a row identifier is on this share of tables (and 4+)
STAMP_MIN = 0.6          # a column name on this share of tables (and 4+) is row metadata, not content
SPARSE_SHARE = 0.1       # fewer sampled rows than this hold a value: a sparse column
SPARSE_FACTOR = 0.9      # confidence of a link checked on a sparse column
UNVERIFIED_FACTOR = 0.3  # confidence of a link that could not be checked (no values at all)
TINY_ROWS = 3            # a table this small proves little by containment: its weak links go to review
LOOKUP_MAX_ROWS = 250    # a small lookup table: a low-cardinality column without a name may point at one
REVIEW_CONF = 0.25       # confidence of a measured link left for a reviewer (0.2 when others fit too)
REVIEW_ALT_CONF = 0.2
AMBIGUOUS_CONF = 0.15    # several small lookups keyed 1, 2, 3 ... may hold the values: not measured, a reviewer picks
AMBIGUOUS_ALT_MAX = 5    # ... at most this many other lookups listed per column (the rest counted in the detail)
AMBIGUOUS_MAX = 20       # ... and at most this many such columns per run (the rest counted in `notes`)
SERIAL_SLACK = 1.25      # a dense serial key: its first values span at most this much more than their count
MEASURE_MIN = 1000       # integers that read like a measure reach at least this ...
MEASURE_SPREAD = 10      # ... and span at least this factor between the smallest and the largest
COMPOSITE_MIN = 2        # a composite reference is made of 2 ...
COMPOSITE_MAX = 3        # ... to 3 columns
COMPOSITE_SCAN_MAX = 12  # a table with more identifier columns than this is not searched for an undeclared composite key
COMPOSITE_INFERRED = 0.9 # confidence of a composite reference whose parent key is inferred and whose tuples were not checked

KEY_SUFFIXES = frozenset({"id", "no", "code", "cd", "key", "seq", "num"})
_KEY_SUFFIXES_LONGEST = tuple(sorted(KEY_SUFFIXES, key=lambda s: (-len(s), s)))
ARCHIVE_SUFFIXES = ("archive", "archives", "history", "histories", "hist", "bak", "backup", "log", "logs", "audit")
VIEW_PREFIXES = ("view", "vw", "v")
# Audit columns: who created/changed the row. Matched on the name with separators removed.
_AUDIT_RE = re.compile(r"^(last)?(created|updated|modified|edited|deleted|changed|inserted)by(user)?(id|no|code|key)?$")
GENERIC_NAMES = frozenset({"id", "no", "code", "key", "seq", "name", "num", "cd"})
CHILD_FAMILIES = frozenset({"int", "text", "uuid"})

# Names that hold a value about the row, not a pointer to another row.
TRAP_EXACT = frozenset({
    "status", "state", "type", "kind", "flag", "flg", "yn", "qty", "quantity",
    "amount", "amt", "price", "cost", "total", "name", "title", "description",
    "desc", "remark", "memo", "note", "comment",
})
TRAP_FIRST = frozenset({"use", "is", "has", "can", "created", "updated", "modified", "deleted"})
TRAP_LAST = frozenset({
    "yn", "flag", "flg", "cnt", "count", "qty", "quantity", "amount", "amt",
    "price", "name", "nm", "desc", "date", "dt", "time", "ts", "at", "ymd",
})
AUDIT_FIRST = frozenset({"created", "updated", "modified", "deleted"})
SELF_HINT_FIRST = frozenset({"manager", "mgr", "superior", "supervisor", "upper", "report"})
# Run-together names: a single token ending in one of these (at least 3 letters) holds a value.
_TRAP_TAIL_WORDS = tuple(sorted({"cnt", "count", "qty", "quantity", "amount", "amt", "price", "name",
                                 "desc", "date", "time", "flag", "flg", "ymd"}, key=lambda s: (-len(s), s)))
_TRAP_HEAD_WORDS = ("created", "updated", "modified", "deleted")
# Words that start a self reference, cut off the front of a run-together name (reportsto, managerid).
_SELF_HINT_HEADS = ("supervisor", "superior", "manager", "reports", "report", "parent", "upper", "mgr")

TABLE_PREFIXES = frozenset({"tb", "tbl", "t"})
TABLE_SUFFIXES = frozenset({"tb", "tbl", "mst"})

ABBREVIATIONS: Dict[str, Tuple[str, ...]] = {
    "cust": ("customer",), "prod": ("product",), "prd": ("product",),
    "sup": ("supplier",), "supp": ("supplier",), "suppl": ("supplier",),
    "vendor": ("supplier",), "vend": ("supplier",), "vnd": ("supplier",),
    "emp": ("employee",), "empl": ("employee",), "dept": ("department",),
    "wh": ("warehouse",), "whs": ("warehouse",),
    "po": ("purchase", "order"), "so": ("sales", "order"), "wo": ("work", "order"),
    "ship": ("shipment",), "item": ("item",), "org": ("organization",),
    "cat": ("category",), "inv": ("invoice",), "ord": ("order",),
    "addr": ("address",), "loc": ("location",), "acct": ("account",),
    "mat": ("material",), "matl": ("material",), "usr": ("user",), "mgr": ("manager",),
}

_RULE_RANK = {
    "table_key": 10.0, "table_suffix": 9.0, "same_key": 8.0, "self_parent": 7.0,
    "table_token_tail": 6.0, "table_token": 5.0, "key_token": 4.0, "self_role": 3.0,
    "similar_stem": 2.0, "role_part": 1.0, "name_key": 1.0, "value_only": 0.0, "code_values": 0.0,
}

# Words that end the name of a measure (how much, how many, how long), not of an identifier:
# such a column is never offered as a table's key even when its sampled values are unique.
MEASURE_WORDS = frozenset({
    "qty", "quantity", "amount", "amt", "price", "cost", "total", "subtotal", "sum", "count", "cnt",
    "balance", "weight", "height", "width", "depth", "length", "size", "volume", "rate", "ratio",
    "percent", "pct", "percentage", "score", "level", "stock", "onhand", "day", "hour", "minute",
    "second", "duration", "age", "tax", "fee", "discount", "salary", "wage", "value", "freight",
    "budget", "limit", "capacity", "margin", "revenue", "profit", "lat", "latitude", "lon", "lng",
    "longitude", "temperature", "speed", "distance", "avg", "average", "min", "max", "mean", "point",
    "population", "elevation", "altitude", "mileage", "income", "expense", "turnover", "headcount",
})
_MEASURE_TAILS = tuple(sorted((w for w in MEASURE_WORDS if len(w) >= 3), key=lambda s: (-len(s), s)))
_NAME_WORDS = frozenset({"name", "nm", "title", "label"})

# --------------------------------------------------------------------------
# Types
# --------------------------------------------------------------------------

_INT_TYPES = frozenset({
    "smallint", "integer", "bigint", "tinyint", "mediumint", "int", "int2", "int4",
    "int8", "serial", "serial2", "serial4", "serial8", "smallserial", "bigserial",
})
_DECIMAL_TYPES = frozenset({"numeric", "decimal", "number", "dec"})
_FLOAT_TYPES = frozenset({
    "real", "float", "float4", "float8", "double", "double precision", "money",
    "smallmoney", "binary_float", "binary_double",
})
_TEXT_TYPES = frozenset({
    "char", "character", "varchar", "character varying", "nvarchar", "nchar",
    "varchar2", "nvarchar2", "text", "string", "citext", "bpchar", "name", "tinytext",
    "national character", "national character varying", "nchar varying",
})
_LONG_TEXT_TYPES = frozenset({"clob", "nclob", "ntext", "mediumtext", "longtext", "long", "long varchar"})
_BOOL_TYPES = frozenset({"bool", "boolean", "bit"})
_UUID_TYPES = frozenset({"uuid", "uniqueidentifier"})
_TEMPORAL_PREFIXES = ("timestamp", "datetime", "date", "time", "interval", "year", "smalldatetime")

_UUID_RE = re.compile(r"^[0-9a-fA-F]{8}-?[0-9a-fA-F]{4}-?[0-9a-fA-F]{4}-?[0-9a-fA-F]{4}-?[0-9a-fA-F]{12}$")
_INT_RE = re.compile(r"^[+-]?\d+$")
_FRACTION_RE = re.compile(r"^[+-]?\d*\.\d*[1-9]\d*$")
_DIGIT_RE = re.compile(r"\d")
_ALPHA_RE = re.compile(r"[A-Za-z]")
_FLOAT_RE = re.compile(r"^[+-]?\d*\.\d+([eE][+-]?\d+)?$")
_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}([ T]\d{2}:\d{2}(:\d{2}(\.\d+)?)?.*)?$")


def type_family(sql_type: Any) -> Optional[str]:
    """Map a SQL type name to a family: int, text, uuid, bool, float, temporal,
    json, longtext, other; ``None`` when the type is missing."""
    t = str(sql_type or "").strip().lower()
    if not t or t in ("unknown", "null", "none", "?"):
        return None
    if t.endswith("[]") or t.startswith(("array", "_")):
        return "other"
    args_m = re.search(r"\(([^)]*)\)", t)
    args = [a.strip() for a in args_m.group(1).split(",")] if args_m else []
    base = re.sub(r"\([^)]*\)", " ", t)
    base = " ".join(w for w in base.split() if w not in ("unsigned", "signed", "zerofill"))
    if base in _BOOL_TYPES:
        if base == "bit" and args and args[0] not in ("", "1"):
            return "other"
        return "bool"
    if base == "tinyint" and args == ["1"]:
        return "bool"
    if "json" in base:
        return "json"
    if base in _UUID_TYPES:
        return "uuid"
    if base in _INT_TYPES:
        return "int"
    if base in _DECIMAL_TYPES:
        if len(args) >= 2 and _as_int(args[1]) > 0:
            return "float"
        return "int"
    if base in _FLOAT_TYPES or base.startswith("double"):
        return "float"
    if base in _LONG_TEXT_TYPES:
        return "longtext"
    if base in _TEXT_TYPES or base.startswith(("character", "national char", "varchar", "nvarchar", "char ")):
        return "text"
    if base.startswith(_TEMPORAL_PREFIXES) or "timestamp" in base:
        return "temporal"
    return "other"


def _family_from_values(values: Sequence[str]) -> Optional[str]:
    vals = [v for v in values if v not in ("", None)]
    if not vals:
        return None
    if all(_INT_RE.match(v) for v in vals):
        return "int"
    if all(_UUID_RE.match(v) for v in vals):
        return "uuid"
    if all(v.lower() in ("true", "false", "t", "f") for v in vals):
        return "bool"
    if all(_DATE_RE.match(v) for v in vals):
        return "temporal"
    if all(_FLOAT_RE.match(v) or _INT_RE.match(v) for v in vals):
        return "float"
    return "text"


def _compatible(child_family: str, parent_family: str) -> bool:
    if child_family == parent_family:
        return True
    return {child_family, parent_family} == {"uuid", "text"}


# --------------------------------------------------------------------------
# Names
# --------------------------------------------------------------------------

_CAMEL1 = re.compile(r"([a-z0-9])([A-Z])")
_CAMEL2 = re.compile(r"([A-Z]+)([A-Z][a-z])")
_SHORT_PLURALS = {"ids": "id", "nos": "no", "cds": "cd"}
# English plurals that do not end in a plain -s (a table of people is keyed by person_id).
_IRREGULAR_PLURALS = {
    "people": "person", "persons": "person", "children": "child", "men": "man", "women": "woman",
    "mice": "mouse", "geese": "goose", "feet": "foot", "teeth": "tooth", "oxen": "ox",
    "indices": "index", "matrices": "matrix", "vertices": "vertex", "analyses": "analysis",
    "criteria": "criterion", "phenomena": "phenomenon", "media": "medium", "leaves": "leaf",
    "lives": "life", "wives": "wife", "knives": "knife", "shelves": "shelf", "halves": "half",
}


def _raw_tokens(name: Any) -> List[str]:
    s = _CAMEL1.sub(r"\1_\2", _CAMEL2.sub(r"\1_\2", str(name or "")))
    out: List[str] = []
    for part in re.split(r"[^A-Za-z0-9]+", s):
        out.extend(re.findall(r"[a-z]+|[0-9]+", part.lower()))
    return out


def _singular(w: str) -> str:
    if w in _IRREGULAR_PLURALS:
        return _IRREGULAR_PLURALS[w]
    if len(w) <= 3:
        return _SHORT_PLURALS.get(w, w)
    if w.endswith("ies") and len(w) > 4:
        return w[:-3] + "y"
    if w.endswith(("sses", "xes", "ches", "shes", "zzes")):
        return w[:-2]
    if w.endswith(("ss", "us", "is")):
        return w
    if w.endswith("s"):
        return w[:-1]
    return w


def _canon(w: str) -> str:
    """Comparison form: singular, then a trailing 'e' or 'y' folded so that
    warehouse/warehouses, status/statuses, category/categories compare equal."""
    s = _singular(w)
    if len(s) > 4 and s.endswith("e"):
        s = s[:-1]
    if len(s) > 2 and s.endswith("y"):
        s = s[:-1] + "i"
    return s


def name_tokens(name: Any) -> List[str]:
    """Snake/camel-case split, lower-cased, simple plurals singularised."""
    return [_singular(t) for t in _raw_tokens(name)]


def _short_table(table: Any) -> str:
    return str(table or "").split(".")[-1]


def _table_tokens(table: Any, vocab: Optional["_Vocab"] = None) -> List[str]:
    toks = name_tokens(_short_table(table))
    if len(toks) > 1 and toks[0] in TABLE_PREFIXES:
        toks = toks[1:]
    if len(toks) > 1 and toks[-1] in TABLE_SUFFIXES:
        toks = toks[:-1]
    if vocab is not None:
        toks = [_singular(x) for x in _cut(toks, vocab)[0]]
    return toks


def _expand(tokens: Sequence[str]) -> List[str]:
    out: List[str] = []
    for t in tokens:
        out.extend(ABBREVIATIONS.get(t, (t,)))
    return out


def _ct(tokens: Iterable[str]) -> Tuple[str, ...]:
    return tuple(_canon(t) for t in tokens)


_GENERIC_CANON = frozenset(_canon(w) for w in GENERIC_NAMES)


def _is_generic(canon: Tuple[str, ...]) -> bool:
    return len(canon) <= 1 and (not canon or canon[0] in _GENERIC_CANON)


def suggest_name(child_column: Any, parent_table: Any = "") -> str:
    """``supplier_id`` -> ``SUPPLIER``, ``ship_to_wh_id`` -> ``SHIP_TO_WH``;
    when nothing is left, the parent table's singular name."""
    toks = _raw_tokens(child_column)
    if toks and toks[-1] in KEY_SUFFIXES:
        toks = toks[:-1]
    if not toks:
        toks = _table_tokens(parent_table)
    return "_".join(toks).upper()


def _trap(sing: Sequence[str], words: Optional[Dict[str, Tuple[str, ...]]] = None) -> Optional[str]:
    if not sing:
        return None
    if "_".join(sing) in TRAP_EXACT:
        return f"'{'_'.join(sing)}' holds a value, not a reference"
    if sing[0] in TRAP_FIRST and len(sing) > 1:
        return f"'{sing[0]}_*' holds a value, not a reference"
    if sing[-1] in TRAP_LAST and len(sing) > 1:
        return f"'*_{sing[-1]}' holds a value, not a reference"
    if len(sing) == 1 and sing[0].isalpha() and not (words and sing[0] in words):
        w = sing[0]  # run-together name the dictionary could not cut: orderqty, unitprice, createddate
        for t in _TRAP_TAIL_WORDS:
            if w.endswith(t) and len(w) >= len(t) + 3:
                return f"'*{t}' holds a value, not a reference"
        for h in _TRAP_HEAD_WORDS:
            if w.startswith(h) and len(w) >= len(h) + 2:
                return f"'{h}*' holds a value, not a reference"
    return None


def _audit_name(raw: Sequence[str]) -> bool:
    """created_by, lastchangedby, ModifiedBy, updated_by_user_id: who touched the row."""
    return bool(_AUDIT_RE.match("".join(raw)))


# --------------------------------------------------------------------------
# Run-together names: a dictionary made from this catalog
# --------------------------------------------------------------------------

class _Vocab:
    """Words of one catalog — table names and key column names (key suffix removed), with
    their singular forms — each mapped to the finest token split known for it, so that
    ``tooltypeid`` cuts the way ``tool_types`` is named. Cuts are deterministic: the result
    does not depend on the order words were added."""

    def __init__(self) -> None:
        self.words: Dict[str, Tuple[str, ...]] = {}
        self.table_words: set = set()
        self._cache: Dict[str, Tuple[Tuple[str, ...], Optional[str]]] = {}

    def add(self, tokens: Sequence[str], from_table: bool) -> None:
        toks = [t for t in tokens if t and t.isalpha()]
        if not toks:
            return
        forms: Dict[str, Tuple[str, ...]] = {"".join(toks): tuple(toks)}
        last = _singular(toks[-1])
        if last != toks[-1]:
            forms["".join(toks[:-1]) + last] = tuple(toks[:-1]) + (last,)
        for t in toks:
            forms.setdefault(t, (t,))
            forms.setdefault(_singular(t), (_singular(t),))
        for w, split in forms.items():
            if len(w) < DICT_WORD_MIN or w in KEY_SUFFIXES:
                continue
            old = self.words.get(w)
            if old is None or (len(split), split) > (len(old), old):
                self.words[w] = split
            if from_table:
                self.table_words.add(w)
        self._cache.clear()

    def split(self, tok: str) -> Tuple[Tuple[str, ...], Optional[str]]:
        """One lower-case token -> (pieces, role prefix or None). ``pickuptownid`` ->
        ((pickup, town, id), pickup); a token no dictionary word ends stays whole."""
        got = self._cache.get(tok)
        if got is None:
            got = self._cache[tok] = self._split(tok)
        return got

    def _split(self, tok: str) -> Tuple[Tuple[str, ...], Optional[str]]:
        if len(tok) < 4 or not tok.isalpha():
            return (tok,), None
        if tok in self.words:
            return self.words[tok], None
        for k in _KEY_SUFFIXES_LONGEST + ("",):
            if k and not (tok.endswith(k) and len(tok) > len(k)):
                continue
            cut = self._tail(tok[:len(tok) - len(k)])
            if cut is None:
                continue
            role, pieces = cut
            return ((role,) if role else ()) + pieces + ((k,) if k else ()), role or None
        for h in _SELF_HINT_HEADS:  # reportsto, managerid, parentid: the hint word leads
            if tok.startswith(h) and len(tok) >= len(h) + 2:
                rest, _ = self._split(tok[len(h):])
                return (h,) + rest, None
        return (tok,), None

    def _tail(self, stem: str) -> Optional[Tuple[str, Tuple[str, ...]]]:
        pieces: Tuple[str, ...] = ()
        rest = stem
        while rest:
            for n in range(len(rest), DICT_WORD_MIN - 1, -1):
                w = rest[len(rest) - n:]
                if w in self.words:
                    pieces = self.words[w] + pieces
                    rest = rest[:len(rest) - n]
                    break
            else:
                break
        if not pieces or (rest and len(rest) < DICT_WORD_MIN):
            return None
        return rest, pieces

    def made_of_tables(self, s: str) -> bool:
        """``s`` starts with a table name of 4+ letters (the rest of a view name)."""
        return any(s[:n] in self.table_words for n in range(len(s), 3, -1))


def _table_raw(table: Any) -> List[str]:
    toks = _raw_tokens(_short_table(table))
    if len(toks) > 1 and toks[0] in TABLE_PREFIXES:
        toks = toks[1:]
    if len(toks) > 1 and toks[-1] in TABLE_SUFFIXES:
        toks = toks[:-1]
    return toks


def _build_vocab(tables: Sequence[Dict[str, Any]], stats: Dict[str, Any]) -> _Vocab:
    """Table names first; then the stems of key columns (declared, or unique and ending in a
    key suffix), cut by the table words alone: a stem the table words cut fully adds its
    finer split, one they do not cut at all is a word of its own (``personid`` -> person),
    and one they cut with a role in front (``headnursestaffmemberid``) is a reference, not a
    key name, and adds nothing."""
    vocab = _Vocab()
    stems: List[List[str]] = []
    for t in tables:
        tid = str((t or {}).get("table") or "")
        if not tid:
            continue
        vocab.add(_table_raw(tid), True)
        tstats = stats.get(tid) if isinstance(stats.get(tid), dict) else {}
        tstats_ci = {str(k).lower(): v for k, v in tstats.items()}
        for c in t.get("columns") or []:
            name = str((c or {}).get("name") or "")
            st = tstats.get(name, tstats_ci.get(name.lower())) if name else None
            st = st if isinstance(st, dict) else {}
            unique = bool(st.get("unique")) and _as_int(st.get("distinct"), 0) >= 2
            if not name or not (c.get("key") or unique) or type_family(c.get("type")) not in (None,) + tuple(CHILD_FAMILIES):
                continue
            raw = _raw_tokens(name)
            if len(raw) > 1 and raw[-1] in KEY_SUFFIXES:
                stems.append(raw[:-1])
            elif len(raw) == 1:
                for k in _KEY_SUFFIXES_LONGEST:
                    if raw[0].endswith(k) and len(raw[0]) - len(k) >= DICT_WORD_MIN:
                        stems.append([raw[0][:len(raw[0]) - len(k)]])
                        break
    cuts = []
    for stem in stems:
        pieces: List[str] = []
        role = None
        for tok in stem:
            p, r = vocab.split(tok)
            pieces.extend(p)
            role = role or r
        if not role:
            cuts.append(pieces)
    for pieces in cuts:
        vocab.add(pieces, False)
    return vocab


def _cut(raw: Sequence[str], vocab: Optional[_Vocab]) -> Tuple[List[str], Optional[str]]:
    if vocab is None:
        return list(raw), None
    out: List[str] = []
    role = None
    for tok in raw:
        pieces, r = vocab.split(tok)
        out.extend(pieces)
        role = role or r
    return out, role


# --------------------------------------------------------------------------
# Value helpers
# --------------------------------------------------------------------------

def _as_int(v: Any, default: int = 0) -> int:
    try:
        return int(v)
    except (TypeError, ValueError):
        try:
            return int(float(v))
        except (TypeError, ValueError):
            return default


def _as_text(v: Any) -> Optional[str]:
    if v is None:
        return None
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, float) and v.is_integer():
        return str(int(v))
    return str(v).rstrip()


def _shape(v: str) -> str:
    return _ALPHA_RE.sub("A", _DIGIT_RE.sub("9", v))


_CODE_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_\-./:#]{0,23}$")


def _code_values(col: "_Col") -> bool:
    """Text values that read like codes (``SKU-0042``, ``USD``, ``I-PCB``): no spaces, short,
    each with a letter and either a digit or all capitals. Names, addresses, phone numbers and
    e-mail addresses are not codes, so a column of them is not an identifier by its values."""
    if col.family != "text" or len(col.known) < 3:
        return False
    for v in col.known:
        if not _CODE_RE.match(v) or not _ALPHA_RE.search(v):
            return False
        if not (_DIGIT_RE.search(v) or (v.upper() == v and len(v) >= 2)):
            return False
    return True


def _is_long_text(samples: Sequence[str]) -> bool:
    vals = [s for s in samples if s]
    if not vals:
        return False
    return sum(1 for s in vals if len(s) > LONG_TEXT_CHARS) * 2 > len(vals)


# --------------------------------------------------------------------------
# Column model
# --------------------------------------------------------------------------

class _Col:
    __slots__ = (
        "table", "name", "type", "family", "key", "stats", "distinct", "unique",
        "samples", "known", "sing", "canon", "exp", "table_canon", "table_exp",
        "long_text", "parent_ok", "pos", "lname", "ltable", "shapes", "known_shapes", "keylike",
        "keyname", "idlike", "parts", "role", "audit", "nullable", "rows", "nulls", "provisional",
        "tiny", "prefix", "local", "ownname",
    )

    @property
    def share(self) -> Optional[float]:
        """Share of the sampled rows that hold a value (None without stats)."""
        if not self.rows:
            return None
        return max(0.0, (self.rows - (self.nulls or 0)) / self.rows)

    @property
    def unknown_values(self) -> bool:
        """The stats sample holds no value of this column: the table has no rows, or every
        sampled row is null (a sparse column whose values come later, or an empty one)."""
        return self.rows is not None and (self.rows == 0 or self.distinct == 0)

    def __repr__(self) -> str:  # pragma: no cover - debugging aid
        return f"<col {self.table}.{self.name} {self.family}>"


def _prepare(tables: Sequence[Dict[str, Any]], stats: Dict[str, Any], notes: List[str], vocab: Optional[_Vocab] = None):
    cols: List[_Col] = []
    by_table: Dict[str, List[_Col]] = {}
    labels: Dict[str, str] = {}
    inferred: List[str] = []
    for t in tables:
        tid = str((t or {}).get("table") or "")
        if not tid:
            notes.append("a table entry without a 'table' name was ignored")
            continue
        if tid in by_table:
            notes.append(f"duplicate table entry ignored: {tid}")
            continue
        if t.get("label"):
            labels[tid] = str(t["label"])
        tstats = stats.get(tid) or {}
        tstats_ci = {str(k).lower(): v for k, v in tstats.items()} if isinstance(tstats, dict) else {}
        ttoks = _table_tokens(tid, vocab)
        tcanon, texp = _ct(ttoks), _ct(_expand(ttoks))
        rows: List[_Col] = []
        seen_cols = set()
        for pos, c in enumerate(t.get("columns") or []):
            name = str((c or {}).get("name") or "")
            if not name or name.lower() in seen_cols:
                continue
            seen_cols.add(name.lower())
            col = _Col()
            col.table, col.name, col.pos = tid, name, pos
            col.ltable, col.lname = tid.lower(), name.lower()
            col.type = str(c.get("type") or "")
            col.key = bool(c.get("key"))
            col.nullable = None if c.get("nullable") is None else bool(c.get("nullable"))
            col.provisional = col.tiny = False
            st = tstats.get(name) if isinstance(tstats, dict) else None
            if st is None:
                st = tstats_ci.get(name.lower())
            col.stats = st if isinstance(st, dict) else None
            col.rows = _as_int(col.stats.get("sampled"), 0) if col.stats is not None else None
            col.nulls = _as_int(col.stats.get("nulls"), 0) if col.stats is not None else None
            samples = [s for s in (_as_text(v) for v in (col.stats or {}).get("samples") or []) if s is not None]
            top = []
            for item in (col.stats or {}).get("top_values") or []:
                if isinstance(item, (list, tuple)) and item:
                    tv = _as_text(item[0])
                    if tv is not None:
                        top.append(tv)
            col.samples = samples
            col.known = frozenset(samples) | frozenset(top)
            col.known_shapes = tuple(_shape(v) for v in sorted(col.known))
            col.shapes = frozenset(col.known_shapes)
            if col.stats is not None and _as_int(col.stats.get("sampled"), 0) > 0:
                col.distinct = _as_int(col.stats.get("distinct"), 0)
                col.unique = bool(col.stats.get("unique"))
            else:
                col.distinct, col.unique = None, None
            fam = type_family(col.type)
            if fam is None:
                fam = _family_from_values(sorted(col.known))
                if fam is not None:
                    inferred.append(f"{tid}.{name}")
            elif fam == "int" and re.match(r"^\s*(numeric|decimal|number|dec)\s*(\(\s*\d+\s*\))?\s*$", col.type.lower()):
                if any(_FRACTION_RE.match(v) for v in col.known):
                    fam = "float"  # unscaled numeric holding fractions
            col.family = fam
            col.long_text = fam in ("text", "longtext") and _is_long_text(samples)
            raw = _raw_tokens(name)
            col.audit = _audit_name(raw)
            parts, col.role = _cut(raw, vocab)
            col.parts = tuple(parts)
            col.sing = [_singular(x) for x in parts]
            col.canon = _ct(col.sing)
            col.exp = _ct(_expand(col.sing))
            col.table_canon, col.table_exp = tcanon, texp
            col.keylike = col.keyname = _looks_like_own_key(col)
            if fam in CHILD_FAMILIES and not col.long_text:
                if col.key:
                    col.parent_ok = col.unique is not False
                else:
                    col.parent_ok = bool(col.unique) and (col.distinct or 0) >= 2
            else:
                col.parent_ok = False
            rows.append(col)
        # Every column carries the table's short prefix (``ol_`` in order_line, ``d_`` in district):
        # names are compared without it, and ``<prefix>_id`` is named like the table's key.
        prefix = _column_prefix(tid, rows)
        for c in rows:
            c.prefix = prefix
            cut = bool(prefix) and len(c.canon) > 1 and c.canon[0] == _canon(prefix)
            c.local = c.canon[1:] if cut else c.canon
            c.ownname = cut and len(c.local) == 1 and c.local[0] in _KEY_CANON
        # No column is named like this table's key: the only unique column that ends in a key
        # suffix is its key (member.partyid). Integer keys first, then text, then uuid.
        if not any(c.keylike for c in rows):
            for fams in (("int",), ("text",), ("uuid",)):
                only = [c for c in rows if c.family in fams and _key_suffix(c) and not c.long_text
                        and (c.key or (c.unique and (c.distinct or 0) >= 2))]
                if only:
                    if len(only) == 1:
                        only[0].keylike = True
                    break
        # A table with no rows at all: nothing says which column is unique, so its key is read
        # from the names alone (declared, named like the table's key, or its only key-suffixed
        # column). It can be the parent only of a column that has no values either, and such a
        # link is reported as unverified.
        if rows and all(c.rows == 0 for c in rows):
            if not any(c.keylike for c in rows):
                only = [c for c in rows if c.family in CHILD_FAMILIES and _key_suffix(c) and not c.long_text]
                if len(only) == 1:
                    only[0].keylike = True
            for c in rows:
                c.provisional = (c.family in CHILD_FAMILIES and not c.long_text and (c.key or c.keylike)
                                 and not c.parent_ok)
        # A table with a single row: every column is "unique" with one value, so the sample cannot
        # tell the key. Its key is read from the names as for an empty table (declared, named like
        # the table's key, or its only key-suffixed column). It is a parent only for children whose
        # name points at it (one value proves nothing by itself).
        elif rows and _single_row(rows):
            if not any(c.keylike for c in rows):
                only = [c for c in rows if c.family in CHILD_FAMILIES and _id_suffixed(c) and not c.long_text]
                if len(only) == 1:
                    only[0].keylike = True
            for c in rows:
                c.tiny = (c.family in CHILD_FAMILIES and not c.long_text and (c.key or c.keylike)
                          and not c.parent_ok and (c.distinct or 0) == 1 and not c.nulls)
        for c in rows:
            c.idlike = c.key or c.keylike or _key_suffix(c) or _code_values(c)
        by_table[tid] = rows
        cols.extend(rows)
    if inferred:
        notes.append("type missing, family inferred from samples: " + ", ".join(sorted(inferred)))
    return cols, by_table, labels


# --------------------------------------------------------------------------
# Name evidence
# --------------------------------------------------------------------------

def _find(seq: Tuple[str, ...], sub: Tuple[str, ...]) -> List[int]:
    n, m = len(seq), len(sub)
    if not m or m > n:
        return []
    return [i for i in range(n - m + 1) if seq[i:i + m] == sub]


def _column_prefix(table: str, rows: Sequence["_Col"]) -> Optional[str]:
    """The short prefix every column of a table carries, TPC-C style (``ol_number``, ``ol_w_id`` in
    ``order_line``; ``d_id`` in ``district``): the first word of every column name (3+ columns, each
    with more after it), of 1-3 letters, that is the table name's initials or its first letters."""
    raws = [_raw_tokens(c.name) for c in rows]
    if len(raws) < 3 or any(len(r) < 2 for r in raws):
        return None
    first = {r[0] for r in raws}
    if len(first) != 1:
        return None
    p = next(iter(first))
    words = [w for w in _table_raw(table) if w.isalpha()]
    if not (p.isalpha() and len(p) <= 3) or not words:
        return None
    return p if p == "".join(w[0] for w in words) or words[0].startswith(p) else None


def _looks_like_own_key(col: "_Col") -> bool:
    """Declared key, or named like its own table's key: ``id``, ``code``,
    ``customer_id`` in ``customer``, ``po_no`` in ``purchase_order``."""
    if col.key:
        return True
    if not col.sing or col.sing[-1] not in KEY_SUFFIXES:
        return False
    return len(col.canon) == 1 or col.canon[:-1] == col.table_canon or col.exp[:-1] == col.table_exp


def _rules(ct: Tuple[str, ...], pt: Tuple[str, ...], kt: Tuple[str, ...], key_suffix: bool, keylike: bool,
           idlike: bool = True):
    """Best (score, rule, rank) firing for these token tuples, or None. The rules that
    name only the table (table_suffix, table_token) need a parent that looks like the
    table's key, so that every unique column of that table is not a candidate, and so does
    key_token (``billing_postal_code`` is not a reference to ``customer.postal_code``);
    same_key needs a parent that looks like an identifier (``address`` -> ``address`` is a
    copy, not a reference); table_token
    needs a child that ends in a key suffix or in the table's name (``rental_duration`` is a
    duration, ``buyer_customer_id`` a reference)."""
    if not ct or not pt:
        return None
    if ct == pt + kt or (ct == kt and len(kt) > len(pt) and kt[:len(pt)] == pt):
        return 1.0, "table_key", _RULE_RANK["table_key"]
    if keylike and key_suffix and len(ct) == len(pt) + 1 and ct[:-1] == pt:
        return 1.0, "table_suffix", _RULE_RANK["table_suffix"]
    if ct == kt and not _is_generic(kt) and idlike:
        return 0.9, "same_key", _RULE_RANK["same_key"]
    hits = _find(ct, pt) if keylike else []
    if hits:
        suffix_only = len(pt) == 1 and pt[0] in _GENERIC_CANON and hits == [len(ct) - 1]
        at_end = any(i + len(pt) == len(ct) for i in hits) or ct[-1] in _REF_TAILS
        if not suffix_only and (key_suffix or at_end):
            tail = at_end or any(key_suffix and i + len(pt) == len(ct) - 1 for i in hits)
            rule = "table_token_tail" if tail else "table_token"
            return STRONG_NAME, "table_token", _RULE_RANK[rule]
    if (keylike and not _is_generic(kt) and len(ct) > len(kt) and ct[-len(kt):] == kt
            and (len(kt) >= 2 or len(kt[0]) >= 3)):
        return STRONG_NAME, "key_token", _RULE_RANK["key_token"]
    return None


def _self_hint(sing: Sequence[str]) -> bool:
    return bool(sing) and ("parent" in sing or sing[0] in SELF_HINT_FIRST)


_SELF_CANON = frozenset(_canon(w) for w in SELF_HINT_FIRST | {"parent", "reports"})
_KEY_CANON = frozenset(_canon(w) for w in KEY_SUFFIXES)
_REF_TAILS = frozenset({"ref", "fk"})


def _names_other_than_self(child: "_Col") -> bool:
    """``manager_staff_id`` in ``store`` names ``staff``: not a self reference. Hint words, key
    suffixes and short joiners (``reports_to``) do not count; the table's own name does."""
    rest = tuple(t for t in child.canon if t not in _SELF_CANON and t not in _KEY_CANON and len(t) > 2)
    return bool(rest) and rest not in (child.table_canon, child.table_exp)


def _key_suffix(col: _Col) -> bool:
    return bool(col.sing) and col.sing[-1] in KEY_SUFFIXES


def _self_role(child: "_Col") -> bool:
    """``<role><own table>id`` inside that table — ``mentorstaffmemberid`` in ``staffmembers``,
    ``previous_order_id`` in ``orders``: the name, cut like any other, is the table's own name
    with a role in front (3+ letters) and a key suffix behind."""
    if not _key_suffix(child) or child.keylike or child.key:
        return False
    for seq, table in ((child.canon, child.table_canon), (child.exp, child.table_exp)):
        stem, own = "".join(seq[:-1]), "".join(table)
        if own and stem.endswith(own) and len(stem) - len(own) >= DICT_WORD_MIN:
            return True
    return False


def _strong_evidence(child: _Col, parent: _Col):
    if child.table == parent.table:
        if child.name == parent.name or not parent.keylike:
            return None
        if _self_hint(child.sing) and not _names_other_than_self(child):
            return 0.9, "self_parent", _RULE_RANK["self_parent"]
        if _self_role(child):
            return STRONG_NAME, "self_role", _RULE_RANK["self_role"]
        return None
    ks = _key_suffix(child)
    keylike = parent.keylike or parent.ownname
    r = _rules(child.canon, parent.table_canon, parent.canon, ks, keylike, parent.idlike)
    if r:
        return r
    if (child.exp, parent.table_exp, parent.exp) != (child.canon, parent.table_canon, parent.canon):
        r = _rules(child.exp, parent.table_exp, parent.exp, ks, keylike, parent.idlike)
        if r:
            return STRONG_NAME, "abbrev:" + r[1], r[2] - 0.5
    return None


class _StemCache:
    def __init__(self) -> None:
        self._cache: Dict[Tuple[str, str], float] = {}

    def score(self, child: _Col, parent: _Col) -> Tuple[float, str, float]:
        stem = list(child.exp)
        if stem and _key_suffix(child):
            stem = stem[:-1]
        a, b = "".join(stem), "".join(parent.table_exp)
        if len(a) >= 4 and b:
            key = (a, b)
            if key not in self._cache:
                sm = difflib.SequenceMatcher(None, a, b)
                ok = (sm.real_quick_ratio() >= SIMILAR_STEM_MIN and sm.quick_ratio() >= SIMILAR_STEM_MIN)
                self._cache[key] = sm.ratio() if ok else 0.0
            if self._cache[key] >= SIMILAR_STEM_MIN:
                return 0.6, "similar_stem", _RULE_RANK["similar_stem"]
        return 0.0, "value_only", _RULE_RANK["value_only"]


# --------------------------------------------------------------------------
# Candidates
# --------------------------------------------------------------------------

class _Cand:
    __slots__ = ("child", "parent", "score", "rule", "rank", "vrank",
                 "sampled", "matched", "ratio", "parent_unique", "llm", "kind", "unverified",
                 "review", "alternatives", "review_detail")

    def __init__(self, child: _Col, parent: _Col, score: float, rule: str, rank: float, kind: str = ""):
        self.child, self.parent = child, parent
        self.score, self.rule, self.rank = score, rule, rank
        # strong: name evidence >= 0.75; part: a role and part of the parent's name, accepted
        # only on full containment; value: value overlap alone; code: code-like values of a
        # small reference column, accepted only on full containment
        self.kind = kind or ("strong" if score >= STRONG_NAME else "value")
        self.vrank: Tuple = ()
        self.sampled = self.matched = 0
        self.ratio = 0.0
        self.parent_unique = True
        self.llm = False
        self.unverified = False
        # measured, but the evidence is too weak to suggest on its own: a reason code, the other
        # parents that fit too, and what a reviewer should know
        self.review: Optional[str] = None
        self.alternatives: List[str] = []
        self.review_detail = ""

    @property
    def pair(self) -> Tuple[str, str, str, str]:
        return (self.child.table, self.child.name, self.parent.table, self.parent.name)

    @property
    def strong(self) -> bool:
        return self.score >= STRONG_NAME

    def order(self) -> Tuple:
        return (-self.score, -self.rank, self.child.table, self.child.name, self.parent.table, self.parent.name)

    def best_key(self) -> Tuple:
        return (-self.score, -self.rank, -self.ratio, -int(self.parent.key), -self.matched,
                self.parent.table, self.parent.name)

    def strength(self) -> Tuple:
        return (self.score, self.rank, 1 if self.parent.key and not self.child.key else 0, self.ratio,
                self.parent.table, self.parent.name)

    def label(self) -> str:
        return f"{self.parent.table}.{self.parent.name} ({self.rule} {self.score:.2f}, ratio {self.ratio:.2f})"


def _value_rank(child: _Col, parent: _Col, score: float) -> Tuple:
    type_exact = 1 if child.type and child.type.strip().lower() == parent.type.strip().lower() else 0
    shapes_p = parent.shapes
    shape = (sum(1 for sh in child.known_shapes if sh in shapes_p) / len(child.known_shapes)
             if child.known_shapes and shapes_p else 0.0)
    known = (len(child.known & parent.known) / len(child.known)) if child.known else 0.0
    return (-score, -type_exact, -round(shape, 4), -round(known, 4), -(parent.distinct or 0),
            parent.table, parent.name)


def _option_value(k: str, v: Any) -> Any:
    """``v`` as option ``k`` takes it; ValueError when it cannot be."""
    default = DEFAULT_OPTIONS[k]
    if isinstance(default, bool):
        if isinstance(v, bool):
            return v
        if isinstance(v, (int, float)) and v in (0, 1):
            return bool(v)
        if isinstance(v, str) and v.strip().lower() in ("true", "false", "1", "0", "yes", "no"):
            return v.strip().lower() in ("true", "1", "yes")
        raise ValueError(f"option {k} takes true or false, not {v!r}")
    if isinstance(v, bool):
        raise ValueError(f"option {k} takes a number, not {v!r}")
    try:
        out = float(v) if isinstance(default, float) else int(str(v).strip()) if isinstance(v, str) else int(v)
    except (TypeError, ValueError):
        raise ValueError(f"option {k} takes a number, not {v!r}") from None
    if isinstance(default, int) and isinstance(v, float) and not v.is_integer():
        raise ValueError(f"option {k} takes a whole number, not {v!r}")
    if out < 0 or (k == "min_ratio" and out > 1):
        raise ValueError(f"option {k} is out of range: {v!r}")
    return out


def check_options(options: Any) -> List[str]:
    """Problems with an ``options`` object, for callers that must refuse rather than ignore
    (the suggestion endpoint answers 400): unknown keys and values of the wrong kind."""
    if options is None:
        return []
    if not isinstance(options, dict):
        return ["options must be an object"]
    errors = []
    for k in sorted(options, key=str):
        if k not in DEFAULT_OPTIONS:
            errors.append(f"unknown option: {k} (known: {', '.join(sorted(DEFAULT_OPTIONS))})")
        elif options[k] is not None:
            try:
                _option_value(k, options[k])
            except ValueError as exc:
                errors.append(str(exc))
    return errors


def _options(options: Optional[Dict[str, Any]], notes: List[str]) -> Dict[str, Any]:
    opts = dict(DEFAULT_OPTIONS)
    for k, v in (options or {}).items():
        if k not in DEFAULT_OPTIONS:
            notes.append(f"unknown option ignored: {k}")
            continue
        if v is None:
            continue
        try:
            opts[k] = _option_value(k, v)
        except ValueError as exc:
            notes.append(f"{exc}; default {DEFAULT_OPTIONS[k]!r} used")
    return opts


def _explain_nonunique(rejected: List[Dict[str, Any]], child: _Col,
                       nonunique_keys: Dict[Tuple[str, ...], List[_Col]],
                       nonunique_by_table: Dict[Tuple[str, ...], List[_Col]]) -> None:
    seen = set()
    hits: List[Tuple[_Col, str]] = []
    if not _is_generic(child.canon):
        for other in nonunique_keys.get(child.canon, ()):
            hits.append((other, "same_key"))
    ks = _key_suffix(child)
    for expanded, seq in ((False, child.canon), (True, child.exp)):
        for i in range(1, len(seq) + 1):
            for other in nonunique_by_table.get(seq[:i], ()):
                if expanded:
                    r = _rules(seq, other.table_exp, other.exp, ks, other.keylike)
                else:
                    r = _rules(seq, other.table_canon, other.canon, ks, other.keylike)
                if r and r[1] in ("table_key", "table_suffix"):
                    hits.append((other, r[1]))
    for other, rule in sorted(hits, key=lambda h: (h[0].table, h[0].name)):
        if other.table == child.table or id(other) in seen or not _compatible(child.family, other.family):
            continue
        seen.add(id(other))
        what = "a declared key that is not unique in the sample" if other.key else "not unique in the sample"
        _reject(rejected, child, other, "parent_not_unique",
                f"name matches ({rule}) but {other.table}.{other.name} is {what}")


def _reject(out: List[Dict[str, Any]], child: _Col, parent: Optional[_Col], reason: str, detail: str) -> None:
    out.append({
        "child_table": child.table,
        "child_column": child.name,
        "parent_table": parent.table if parent is not None else None,
        "parent_column": parent.name if parent is not None else None,
        "reason": reason,
        "detail": detail,
    })


# --------------------------------------------------------------------------
# LLM
# --------------------------------------------------------------------------

def _fmt_values(vals: Iterable[str], n: int = 6) -> str:
    vals = sorted(vals)[:n]
    return ", ".join(v if len(v) <= 24 else v[:21] + "..." for v in vals) or "-"


def _llm_prompt(items: List[Tuple[_Col, List[_Cand]]], labels: Dict[str, str]) -> str:
    lines = [
        "You are reviewing foreign keys in a relational database.",
        "For each child column, choose the parent key it references, or null when none of the",
        "listed candidates is plausible. Only choose from the candidates listed under that child.",
        "'ratio' is the share of sampled child values that exist in the candidate parent.",
        'Reply with JSON only: {"choices": [{"child_table": "...", "child_column": "...", '
        '"parent_table": "..." or null, "parent_column": "..." or null}]}',
        "",
    ]
    for i, (child, cands) in enumerate(items, 1):
        lab = f" [{labels[child.table]}]" if child.table in labels else ""
        lines.append(f"Child {i}: {child.table}{lab} . {child.name} ({child.type or child.family}){_fmt_parts(child)}; "
                     f"values: {_fmt_values(child.known)}")
        for c in cands:
            plab = f" [{labels[c.parent.table]}]" if c.parent.table in labels else ""
            lines.append(f"  - {c.parent.table}{plab} . {c.parent.name} ({c.parent.type or c.parent.family})"
                         f"{_fmt_parts(c.parent)}; values: {_fmt_values(c.parent.known)}; "
                         f"ratio {c.ratio:.2f} ({c.matched}/{c.sampled})")
    return "\n".join(lines)


def _fmt_parts(col: "_Col") -> str:
    """The dictionary cut of a run-together name, when it cut anything: ``; name parts:
    pickup (role) + town + id``."""
    if len(col.parts) == len(_raw_tokens(col.name)):
        return ""
    words = [f"{p} (role)" if col.role and i == 0 and p == col.role else p for i, p in enumerate(col.parts)]
    return "; name parts: " + " + ".join(words)


def _parse_json(reply: Any) -> Any:
    if isinstance(reply, (dict, list)):
        return reply
    text = str(reply or "").strip()
    fence = re.match(r"^```(?:json)?\s*(.*?)\s*```$", text, re.S)
    if fence:
        text = fence.group(1)
    try:
        return json.loads(text)
    except ValueError:
        start, end = text.find("{"), text.rfind("}")
        if 0 <= start < end:
            try:
                return json.loads(text[start:end + 1])
            except ValueError:
                return None
    return None


def _ask_llm(llm: Callable[[str], str], items: List[Tuple[_Col, List[_Cand]]],
             labels: Dict[str, str], notes: List[str]) -> Dict[Tuple[str, str], Optional[_Cand]]:
    """Return {(child_table, child_column): chosen candidate or None (declined)}."""
    decisions: Dict[Tuple[str, str], Optional[_Cand]] = {}
    invalid = 0
    for start in range(0, len(items), LLM_CHUNK):
        chunk = items[start:start + LLM_CHUNK]
        offered = {(c.table, c.name): {(x.parent.table, x.parent.name): x for x in cands} for c, cands in chunk}
        offered_ci = {(t.lower(), n.lower()): (t, n) for t, n in offered}
        try:
            reply = llm(_llm_prompt(chunk, labels))
        except Exception as exc:  # the LLM is optional: never let it break inference
            notes.append(f"llm call failed, deterministic choice used: {type(exc).__name__}: {str(exc)[:120]}")
            continue
        data = _parse_json(reply)
        entries = data.get("choices") if isinstance(data, dict) else data
        if not isinstance(entries, list):
            notes.append("llm reply was not the expected JSON; ignored")
            continue
        for e in entries:
            if not isinstance(e, dict):
                invalid += 1
                continue
            ck = (str(e.get("child_table") or ""), str(e.get("child_column") or ""))
            ck = ck if ck in offered else offered_ci.get((ck[0].lower(), ck[1].lower()), ck)
            if ck not in offered or ck in decisions:
                invalid += 1
                continue
            pt, pc = e.get("parent_table"), e.get("parent_column")
            if not pt and not pc:
                decisions[ck] = None
                continue
            cmap = offered[ck]
            pk = (str(pt or ""), str(pc or ""))
            if pk not in cmap:
                ci = {(a.lower(), b.lower()): (a, b) for a, b in cmap}
                pk = ci.get((pk[0].lower(), pk[1].lower()), pk)
            if pk not in cmap:
                invalid += 1
                continue
            decisions[ck] = cmap[pk]
    if invalid:
        notes.append(f"llm: {invalid} choice(s) not among the offered candidates were ignored")
    return decisions


# --------------------------------------------------------------------------
# Main entry point
# --------------------------------------------------------------------------

def _confidence(score: float, ratio: float, sampled: int, llm_pick: bool, factor: float = 1.0) -> float:
    support = 0.8 + 0.2 * min(1.0, sampled / 20.0)
    conf = (0.5 + 0.5 * score) * ratio * support * factor + (LLM_BONUS if llm_pick else 0.0)
    cap = 1.0 if score >= STRONG_NAME else VALUE_ONLY_CAP
    return round(max(0.0, min(cap, conf)), 3)


# --------------------------------------------------------------------------
# Copies: archive/history tables and views
# --------------------------------------------------------------------------

_VIEW_KINDS = frozenset({"view", "materialized view", "materialized_view", "matview"})
_TABLE_KINDS = frozenset({"table", "base table", "partitioned table", "foreign table"})


def _table_key(parts: Sequence[str]) -> str:
    """A table name's words run together, the last one singular: ``sales_orders``,
    ``SalesOrders`` and ``salesorder`` all give ``salesorder``."""
    parts = [p for p in parts if p]
    return "".join(parts[:-1]) + _singular(parts[-1]) if parts else ""


def _archive_stem(table: str) -> Optional[Tuple[str, bool]]:
    """(stem, separated) when the name ends in an archive word: ``orders_archive`` ->
    ("order", True), ``transactionhistoryarchive`` -> ("transactionhistory", False)."""
    raw = _table_raw(table)
    if len(raw) >= 2 and raw[-1] in ARCHIVE_SUFFIXES:
        return _table_key(raw[:-1]), True
    if len(raw) == 1:
        w = raw[0]
        for suf in sorted(ARCHIVE_SUFFIXES, key=lambda x: (-len(x), x)):
            if w.endswith(suf) and len(w) - len(suf) >= DICT_WORD_MIN:
                return _table_key([w[:len(w) - len(suf)]]), False
    return None


def _table_roles(meta: Dict[str, Dict[str, Any]], by_table: Dict[str, List[_Col]],
                 vocab: _Vocab) -> Dict[str, Dict[str, Any]]:
    """{table: {"kind": "archive"|"view", "of": source table or None, "detail": ...}} for the
    tables that copy another table and so are neither parents nor children."""
    names = sorted(by_table)
    colsets = {t: frozenset(c.lname for c in by_table[t]) for t in names}
    tkey = {t: _table_key(_table_raw(t)) for t in names}
    by_key: Dict[str, List[str]] = {}
    for t in names:
        by_key.setdefault(tkey[t], []).append(t)

    def ds(t: str) -> str:
        return t.rsplit(".", 1)[0] if "." in t else ""

    def share(a: str, b: str) -> float:
        x, y = colsets[a], colsets[b]
        return len(x & y) / max(len(x), len(y)) if x and y else 0.0

    def kind_of(t: str) -> str:
        return str((meta.get(t) or {}).get("kind") or "").strip().lower()

    def said_view(t: str) -> bool:
        return kind_of(t) in _VIEW_KINDS or (meta.get(t) or {}).get("view") is True

    traw = {t: _table_raw(t) for t in names}

    def named_after(b: str, t: str) -> bool:
        """``b`` is named ``t`` and more words (``logger_logs_5_min`` after ``logger_logs``): made from t."""
        return len(traw[b]) > len(traw[t]) and traw[b][:len(traw[t])] == traw[t]

    def hollow(t: str) -> bool:
        return bool(by_table[t]) and all(c.rows == 0 for c in by_table[t])

    roles: Dict[str, Dict[str, Any]] = {}
    stems = {t: _archive_stem(t) for t in names}
    for t in names:
        if stems[t] is None:
            continue
        stem, separated = stems[t]
        named = [b for b in by_key.get(stem, ()) if b != t]
        if named:
            pool = named
        elif separated:  # orders_hist next to a differently named table with the same columns
            # ... but never a relation made from this one: one named after it (its name and more words),
            # or one with no rows over none but its columns (a filtered view whose kind is not reported)
            pool = [b for b in names if b != t and ds(b) == ds(t) and stems[b] is None and not named_after(b, t)
                    and not (hollow(b) and not hollow(t) and colsets[b] <= colsets[t])]
        else:
            continue
        # an archive holds rows of a table, never of a view: a table is not the archive of a view of it
        pool = [b for b in pool if not said_view(b)]
        ranked = sorted(pool, key=lambda b: (-share(t, b), ds(b) != ds(t), b))
        if ranked and share(t, ranked[0]) >= COPY_COLUMNS_MIN:
            b = ranked[0]
            roles[t] = {"kind": "archive", "of": b,
                        "detail": f"an archive/history copy of {b}: named after it and "
                                  f"{round(100 * share(t, b))}% of the columns are the same"}

    told = []
    for t in names:
        if t in roles:
            continue
        if said_view(t):
            roles[t] = {"kind": "view", "of": None, "detail": "the catalog says this is a view"}
            told.append(t)
            continue
        if kind_of(t) in _TABLE_KINDS:
            continue
        raw = _raw_tokens(_short_table(t))
        rest = None
        if len(raw) >= 2 and raw[0] in VIEW_PREFIXES:
            rest = _table_key(raw[1:])
        elif len(raw) == 1:
            for p in VIEW_PREFIXES:
                r = raw[0][len(p):]
                if raw[0].startswith(p) and len(r) >= 4 and r != raw[0] and vocab.made_of_tables(r):
                    rest = _table_key([r])
                    break
        if rest is not None:
            src = next((b for b in by_key.get(rest, ()) if b != t and b not in roles), None)
            roles[t] = {"kind": "view", "of": src, "detail": "named like a view (v_/vw_ prefix before table names)"}
    # A strict subset of another table's columns, with no key of its own and some value
    # columns (a link table of ids and audit columns is not a view): a view of it.
    for t in names:
        if t in roles or kind_of(t) in _TABLE_KINDS or len(colsets[t]) < 3:
            continue
        if any(c.key or c.keyname for c in by_table[t]):
            continue
        if not any(c.family in ("text", "int", "float", "longtext") and not _key_suffix(c) and not c.audit
                   for c in by_table[t]):
            continue
        # ... but not of a relation made from it (a view, one named after it): that one reads from it
        sups = [b for b in names if b != t and b not in roles and colsets[t] < colsets[b]
                and not said_view(b) and not named_after(b, t)]
        if sups:
            b = min(sups, key=lambda x: (len(colsets[x]), x))
            roles[t] = {"kind": "view", "of": b,
                        "detail": f"its columns are a subset of {b}'s and it has no key of its own"}
    # where a view the catalog named reads from: the table (not a copy) sharing most of its columns
    for t in told:
        best = sorted((b for b in names if b not in roles and colsets[t] & colsets[b]),
                      key=lambda b: (-len(colsets[t] & colsets[b]), len(colsets[b]), b))
        if best and 2 * len(colsets[t] & colsets[best[0]]) >= len(colsets[t]):
            roles[t]["of"] = best[0]
    return roles


def _suggested(col: _Col, parent_table: str) -> str:
    """``supplier_id`` -> ``SUPPLIER``; a run-together name by its dictionary cut
    (``pickuptownid`` -> ``PICKUP_TOWN``)."""
    if len(col.parts) == len(_raw_tokens(col.name)):
        return suggest_name(col.name, parent_table)
    toks = list(col.parts)
    if toks and toks[-1] in KEY_SUFFIXES:
        toks = toks[:-1]
    return "_".join(toks).upper() if toks else suggest_name(col.name, parent_table)


def _name_parts(table: str, vocab: _Vocab) -> List[str]:
    """A table name in words for a class name (``tool_types`` -> [tool, type]); a
    run-together name is cut only by the other tables' words, and only when it cuts fully."""
    out: List[str] = []
    words = vocab.words
    for tok in _table_raw(table):
        own = {tok, _singular(tok)}
        pieces: Tuple[str, ...] = ()
        rest = _singular(tok) if tok.isalpha() else ""
        while rest:
            n = next((n for n in range(len(rest), DICT_WORD_MIN - 1, -1)
                      if rest[len(rest) - n:] in words and rest[len(rest) - n:] not in own), 0)
            if not n:
                break
            pieces = words[rest[len(rest) - n:]] + pieces
            rest = rest[:len(rest) - n]
        out.extend(pieces if pieces and not rest else (tok,))
    if out:
        out[-1] = _singular(out[-1])
    return out


# --------------------------------------------------------------------------
# Key candidates: the columns a virtual node over a table could use as its key
# --------------------------------------------------------------------------

def _is_measure(col: _Col, words: Optional[Dict[str, Tuple[str, ...]]] = None) -> bool:
    """How much / how many / how long: ``on_hand_qty``, ``unitprice``, ``lead_days``,
    ``safety_stock``. A key suffix makes a name an identifier again (``price_list_id``)."""
    if col.key or _key_suffix(col):
        return False
    sing = [s for s in col.sing if s]
    if not sing:
        return False
    if _singular(sing[-1]) in MEASURE_WORDS:
        return True
    w = sing[0]
    if len(sing) == 1 and w.isalpha() and not (words and w in words):
        return any(w.endswith(t) and len(w) >= len(t) + 3 for t in _MEASURE_TAILS)
    return False


def _id_suffixed(col: _Col) -> bool:
    """Ends in a key suffix, with separators (``currency_id``) or run together (``currencyid``)."""
    return _key_suffix(col) or _stem_and_suffix(col) is not None


def _single_row(rows: Sequence[_Col]) -> bool:
    """The stats sample of this table holds exactly one row."""
    return bool(rows) and all(c.rows == 1 for c in rows)


def _int_values(vals: Iterable[str]) -> List[int]:
    """The values as sorted distinct integers; empty when any of them is not an integer."""
    out = set()
    for v in vals:
        if not _INT_RE.match(v):
            return []
        out.add(int(v))
    return sorted(out)


def _dense_serial(col: _Col) -> bool:
    """An integer key numbered by a sequence (1, 2, 3 ...): its first sampled values are one
    contiguous run. Any number in its range is "in" such a key, so a column whose values are
    merely contained in it has shown little."""
    if col.family != "int" or not (col.key or col.keylike or col.unique):
        return False
    run = _int_values(col.samples)
    if len(run) < 2:
        return False
    return run[-1] - run[0] + 1 <= max(len(run) + 1, round(len(run) * SERIAL_SLACK))


def _spread_out(col: _Col) -> bool:
    """Whole numbers spread wide (an order of magnitude between the smallest and the largest, or
    into the thousands) with few of them next to each other: amounts, not a run of row numbers."""
    if col.family != "int":
        return False
    vals = _int_values(col.known)
    if len(vals) < 3:
        return False
    adjacent = sum(1 for a, b in zip(vals, vals[1:]) if b - a == 1)
    if adjacent * 3 > len(vals) - 1:
        return False
    return vals[-1] >= MEASURE_MIN or vals[-1] >= MEASURE_SPREAD * max(1, vals[0])


def _measure_values(col: _Col) -> bool:
    """Whole numbers that read like a measure rather than row numbers, with no name to go by:
    large and spread over an order of magnitude or more, hardly any two next to each other, and
    a different value on nearly every row (a floor area, a mileage) — a reference repeats its
    parent's keys."""
    vals = _int_values(col.known) if col.family == "int" else []
    if len(vals) < 5 or vals[-1] < MEASURE_MIN or vals[-1] < MEASURE_SPREAD * max(1, vals[0]):
        return False
    adjacent = sum(1 for a, b in zip(vals, vals[1:]) if b - a == 1)
    if adjacent * 5 > len(vals) - 1:
        return False
    held = (col.rows or 0) - (col.nulls or 0)
    return held > 0 and (col.distinct or 0) >= 0.8 * held


def _measure_like(col: _Col, words: Optional[Dict[str, Tuple[str, ...]]] = None) -> Optional[str]:
    """Why an integer column without an identifier name reads as a measure (None when it does
    not): a measure word in its name and spread-out values, or values that say so on their own."""
    if col.family != "int" or _identifier_name(col):
        return None
    if _is_measure(col, words) and _spread_out(col):
        return "a measure by its name and its spread-out values"
    if _measure_values(col):
        return "large, spread-out values on nearly every row, like a measure"
    return None


def _identifier_name(col: _Col) -> bool:
    """Named like an identifier: a key (declared or named like its table's), a key suffix
    (``*_id``, ``*code``), or a reference tail (``*_ref``, ``*_fk``)."""
    return bool(col.key or col.keylike or _key_suffix(col) or _stem_and_suffix(col) is not None
                or (col.sing and col.sing[-1] in _REF_TAILS))


def _value_column(col: _Col, words: Optional[Dict[str, Tuple[str, ...]]] = None) -> bool:
    """A measure, a flag, a date or a status by its name — never a key, however unique.
    Names and titles are not in this list (a unique name can key a lookup table)."""
    if _is_measure(col, words):
        return True
    if _key_suffix(col):
        return False
    trap = _trap(col.sing, words)
    return bool(trap) and not (col.sing and col.sing[-1] in _NAME_WORDS)


def _key_candidates(rows: Sequence[_Col], words: Optional[Dict[str, Tuple[str, ...]]] = None) -> List[str]:
    """Best first: the declared key, a column named like the table's key, other unique
    key-suffixed or code-valued columns, then any other unique column that is not a measure,
    a flag, a date or a status. Floats, dates, booleans and long text never key a table —
    unless the catalog declares them its key: a declared key is always a candidate. A table
    without rows, or with a single row (where every column is "unique"), keys on its names:
    the column named like the table's key, else its key-suffixed columns."""
    empty = bool(rows) and all(c.rows == 0 for c in rows)
    single = _single_row(rows)
    out = []
    for c in rows:
        if c.key:
            out.append(c)
            continue
        if c.family not in CHILD_FAMILIES or c.long_text:
            continue
        if single:
            if not ((c.keylike or _id_suffixed(c)) and c.distinct == 1):
                continue
        elif not ((c.unique and (c.distinct or 0) >= 2) or (empty and c.keylike)):
            continue
        if not c.key and _value_column(c, words):
            continue
        out.append(c)
    out.sort(key=lambda c: (not c.key, not c.keylike, not _key_suffix(c), not _code_values(c), c.pos))
    return [c.name for c in out]


# --------------------------------------------------------------------------
# Weaker name evidence: a role in front of part of the parent's name
# --------------------------------------------------------------------------

def _stem_and_suffix(col: _Col) -> Optional[Tuple[str, str]]:
    """``return_mailer_id`` -> ("returnmailer", "id"); a run-together name that no dictionary
    word cut (``returnmailerid``) loses its key suffix too when 6+ letters are left (a role of
    two letters and an entity of four)."""
    toks = list(col.sing)
    if len(toks) >= 2 and toks[-1] in KEY_SUFFIXES:
        stem = "".join(toks[:-1])
        return (stem, toks[-1]) if stem.isalpha() else None
    if len(toks) == 1 and toks[0].isalpha():
        for k in _KEY_SUFFIXES_LONGEST:
            if toks[0].endswith(k) and len(toks[0]) - len(k) >= 6:
                return toks[0][:len(toks[0]) - len(k)], k
    return None


class _PartIndex:
    """Parents by their entity name, run together and singular — the whole table name, the key
    name without its suffix, and for a name of several words its first and last word — so that
    ``<role><entity>id`` finds the parent whose entity it names after a role of 2+ letters
    (``tocurrencycode`` -> ``currency``, ``returnmailerid`` -> ``mailer_types``). Words come
    from the name's own separators or the catalog's dictionary, never from guessing at letters;
    a first or last word that several tables share names none of them."""

    def __init__(self, parents: Sequence[_Col], vocab: Optional[_Vocab]) -> None:
        self.by_piece: Dict[str, Dict[Tuple[str, str], Tuple[_Col, bool]]] = {}
        owners: Dict[str, set] = {}
        for p in parents:
            if not (p.key or p.keylike):
                continue
            pieces = set()
            words = list(_table_tokens(p.table, vocab))
            if words and all(w.isalpha() for w in words):
                pieces.add(("".join(words), True))
                if len(words) >= 2:
                    pieces.add((words[0], False))
                    pieces.add((words[-1], False))
            ss = _stem_and_suffix(p)
            if ss and not _is_generic((ss[0],)):
                pieces.add((ss[0], True))
            for piece, whole in pieces:
                if len(piece) < 4:
                    continue
                self.by_piece.setdefault(piece, {})[(p.table, p.name)] = (p, whole)
                if not whole:
                    owners.setdefault(piece, set()).add(p.table)
        self.shared = frozenset(k for k, v in owners.items() if len(v) > 1)

    def find(self, child: _Col) -> List[Tuple[int, _Col]]:
        ss = _stem_and_suffix(child)
        if ss is None:
            return []
        stem = ss[0]
        out: Dict[Tuple[str, str], Tuple[int, _Col]] = {}
        for n in range(len(stem) - 2, 3, -1):  # longest entity first, a role of 2+ letters in front
            w = stem[len(stem) - n:]
            for k, (p, whole) in self.by_piece.get(w, {}).items():
                if whole or w not in self.shared:
                    out.setdefault(k, (n, p))
        return [out[k] for k in sorted(out)]


def _name_stem(col: _Col) -> Optional[str]:
    """``user_name`` / ``username`` -> ``user``: what a ``...name`` column names, run together and in
    comparison form (3+ letters), or None when it is not a ``...name`` column."""
    sing = [s for s in col.sing if s]
    if len(sing) >= 2 and sing[-1] == "name":
        words = sing[:-1]
    elif len(sing) == 1 and sing[0].isalpha() and sing[0].endswith("name") and len(sing[0]) >= 7:
        words = [sing[0][:-4]]
    else:
        return None
    stem = "".join(_canon(w) for w in words)
    return stem if stem.isalpha() and len(stem) >= DICT_WORD_MIN else None


def _key_stem(col: _Col) -> Tuple[str, ...]:
    """What a key column names, run together and in comparison form: ``user_id``/``userid`` -> user
    (also by abbreviation, ``usr_id``), and the table's name when it is the table's key."""
    out = []
    if _key_suffix(col) and len(col.canon) >= 2:
        out += ["".join(col.canon[:-1]), "".join(col.exp[:-1])]
    else:
        ss = _stem_and_suffix(col)
        if ss:
            out.append(_canon(ss[0]))
    if col.key or col.keylike or col.ownname:
        out += ["".join(col.table_canon), "".join(col.table_exp)]
    return tuple(x for x in dict.fromkeys(out) if x)


def _name_key_parents(child: _Col, compatible: Sequence[_Col]) -> List[_Col]:
    """A ``...name`` column that is an identifier (``signon.username`` -> ``account.userid``): the
    column is text, unique in its table (or its declared key, or holding code-like values such as
    ``j2ee``/``ACID``), and what it names (``user``) is what a text key of another table names
    (``userid``, ``user_code``, or the key of a table called ``users``). Real value columns stay out:
    ``first_name`` names no key, and a name such as ``Widget`` is not in a key of codes, so the check
    (every value must be in the key) fails. Only these parents are checked."""
    stem = _name_stem(child)
    if stem is None or child.family != "text" or child.long_text or (child.distinct or 0) < 2:
        return []
    if not (child.key or child.unique or _code_values(child)):
        return []
    out = []
    for p in compatible:
        if p.table == child.table or p.family != "text" or not (p.key or p.keylike or p.ownname or _id_suffixed(p)):
            continue
        if stem in _key_stem(p):
            out.append(p)
    return out


def _code_child(col: _Col) -> bool:
    """A small reference column of code-like text values (``I-CAB``, ``WH-A``) named like a
    reference (``*_code``, ``*_cd``, ``*_id``): low cardinality is what lookups look like."""
    return (col.family == "text" and (col.distinct or 0) >= 2 and _code_values(col)
            and (_key_suffix(col) or _stem_and_suffix(col) is not None))


def _may_hold(child: _Col, parent: _Col) -> bool:
    """What the stats say about whether every value of the child can be in the parent: exactly,
    when the sample showed all of the parent's values; by range for a dense serial key; by the
    shape of the values otherwise."""
    if not child.known:
        return False
    if parent.known and len(parent.known) >= (parent.distinct or 0):
        return child.known <= parent.known
    if _dense_serial(parent):
        run, vals = _int_values(parent.samples), _int_values(child.known)
        top = run[0] + round((parent.distinct or 0) * SERIAL_SLACK)
        return bool(vals) and vals[0] >= run[0] and vals[-1] <= top
    return any(sh in parent.shapes for sh in child.known_shapes)


def _review_parents(child: _Col, compatible: Sequence[_Col], existing_pairs: Iterable[Tuple[str, str, str, str]],
                    opts: Dict[str, Any]) -> Optional[Tuple[List[_Col], List[_Col]]]:
    """A low-cardinality column named like an identifier (``*_id``, ``*code``) with no name
    evidence for any parent: the small lookup tables (at most ``LOOKUP_MAX_ROWS`` rows, keyed
    by a column of the same type) whose key may hold every one of its values, best first, and
    those worth measuring — ``None`` when there is nothing to tell apart. A key numbered 1, 2,
    3 ... holds any small number, so when every such table is a dense serial and there are
    several, the values say nothing and none is measured; when one lookup alone may hold them,
    or some are keyed otherwise (codes, numbers with gaps), those are measured. Every value must
    be found, and the link goes to ``unverified`` for a reviewer, never to ``relationships``."""
    if not _id_suffixed(child) or not child.known or (child.distinct or 0) < 1:
        return None
    if child.family not in CHILD_FAMILIES or child.long_text:
        return None
    pairs = set(existing_pairs)
    possible = []
    for p in compatible:
        if p.table == child.table or p.family != child.family or not (p.key or p.keylike):
            continue
        if p.rows is None or p.rows > LOOKUP_MAX_ROWS:
            continue
        if ((child.ltable, child.lname, p.ltable, p.lname) in pairs
                or (p.ltable, p.lname, child.ltable, child.lname) in pairs):
            continue
        if _may_hold(child, p):
            possible.append(p)
    if not possible:
        return None
    def rank(p: _Col) -> Tuple:
        # every parent value seen and the child's among them; keyed otherwise than 1, 2, 3 ...;
        # the smallest lookup; the same declared type
        known_all = bool(p.known) and len(p.known) >= (p.distinct or 0)
        same_type = bool(child.type) and child.type.strip().lower() == p.type.strip().lower()
        return (not known_all, _dense_serial(p), p.distinct or 0, not same_type, p.table, p.name)

    possible.sort(key=rank)
    if len(possible) == 1:
        return possible, possible[:1]
    keyed_otherwise = [p for p in possible if not _dense_serial(p)]
    if not keyed_otherwise:
        # several lookups keyed 1, 2, 3 ...: the values tell them apart no more than a guess would, so
        # none is measured — the caller lists them for a reviewer (`ambiguous_lookup`), nearest name first
        return possible, []
    return possible, keyed_otherwise[:max(0, opts["top_parents"])]


def _name_nearness(child: _Col, parent: _Col) -> Tuple[float, float]:
    """How near the column's name (its key suffix off) is to the lookup's table name: the best
    character similarity of a word of one to a word of the other, then of the whole names run
    together — only to order lookups that the values cannot tell apart. Deterministic."""
    words = list(child.exp)
    if words and _key_suffix(child):
        words = words[:-1]
    words = [w for w in words if w.isalpha()] or [w for w in child.exp if w.isalpha()]
    other = [w for w in parent.table_exp if w.isalpha()]
    if not words or not other:
        return (0.0, 0.0)
    whole = difflib.SequenceMatcher(None, "".join(words), "".join(other)).ratio()
    best = 0.0
    for a in words:
        for b in other:
            if len(a) >= 3 and len(b) >= 3:
                best = max(best, difflib.SequenceMatcher(None, a, b).ratio())
    return (round(max(best, whole), 4), round(whole, 4))


# --------------------------------------------------------------------------
# Measuring: each pair once, within the budget, a round at a time
# --------------------------------------------------------------------------

class _Meter:
    """Runs overlap checks: each pair at most once, never more than ``max_checks`` in all, and a
    whole round at a time through ``overlap_many`` when the caller can measure side by side
    (one call per round instead of one round trip per pair)."""

    def __init__(self, overlap: Callable, many: Optional[Callable], max_checks: int) -> None:
        self.overlap, self.many, self.max_checks = overlap, many, max_checks
        self.checks = 0
        self.rounds = 0
        self.memo: Dict[Tuple[str, str, str, str], Any] = {}

    def left(self) -> int:
        return self.max_checks - self.checks

    def run(self, pairs: Sequence[Tuple[str, str, str, str]]) -> None:
        todo = [p for p in dict.fromkeys(pairs) if p not in self.memo]
        if not todo:
            return
        self.checks += len(todo)
        self.rounds += 1
        results: List[Any]
        if self.many is not None:
            try:
                results = list(self.many(list(todo)))
            except Exception as exc:  # the batch failed as a whole: every pair failed
                results = [exc] * len(todo)
            if len(results) != len(todo):
                results = [RuntimeError(f"overlap_many gave {len(results)} results for {len(todo)} pairs")] * len(todo)
        else:
            results = []
            for p in todo:
                try:
                    results.append(self.overlap(*p))
                except Exception as exc:  # reported per pair as overlap_error
                    results.append(exc)
        for p, r in zip(todo, results):
            self.memo[p] = r


def _reading(res: Any) -> Tuple[int, int, float, Optional[bool]]:
    """(sampled, matched, ratio, parent_unique) of one overlap result; raises what it holds."""
    if isinstance(res, BaseException):
        raise res
    sampled = _as_int(res.get("sampled"), 0)
    matched = _as_int(res.get("matched"), 0)
    ratio = res.get("ratio")
    ratio = float(ratio) if ratio is not None else (matched / sampled if sampled else 0.0)
    pu = res.get("parent_unique")
    return sampled, matched, max(0.0, min(1.0, ratio)), (None if pu is None else bool(pu))


# --------------------------------------------------------------------------
# Mirrors: a view (or copy) of another table, found by its values
# --------------------------------------------------------------------------

class _Prefer:
    """Which of two relations that hold the same rows is the base table: the one the catalog
    calls a table; else the one with a declared key; else the one whose key is NOT NULL
    (views report every column nullable); else the one more columns elsewhere point at by
    name; else the one whose columns include the other's; else the one in the datasource
    with more tables; else the one with more columns; else the first by name."""

    def __init__(self, meta: Dict[str, Dict[str, Any]], by_table: Dict[str, List[_Col]],
                 cols: Sequence[_Col], left_out: Iterable[str]) -> None:
        self.meta, self.by_table = meta, by_table
        out = set(left_out)
        self.cols = [c for c in cols if c.table not in out]  # archive copies and views point at nothing
        self.ds_count: Dict[str, int] = {}
        for t in by_table:
            if t not in out:
                self.ds_count[_ds(t)] = self.ds_count.get(_ds(t), 0) + 1
        self._incoming: Dict[Tuple[str, str], int] = {}

    def incoming(self, key: _Col, skip: Iterable[str]) -> int:
        k = (key.table, key.name)
        if k not in self._incoming:
            skip = set(skip)
            self._incoming[k] = sum(
                1 for c in self.cols
                if c.table not in skip and c.family in CHILD_FAMILIES and not c.long_text and not c.audit
                and _compatible(c.family, key.family) and _strong_evidence(c, key) is not None)
        return self._incoming[k]

    def kind(self, t: str) -> str:
        return str((self.meta.get(t) or {}).get("kind") or "").strip().lower()

    def score(self, t: str, key: _Col, group: Sequence[str]) -> Tuple:
        rows = self.by_table[t]
        names = frozenset(c.lname for c in rows)
        holds = sum(1 for u in group if u != t and frozenset(c.lname for c in self.by_table[u]) < names)
        return (int(self.kind(t) in _TABLE_KINDS), int(any(c.key for c in rows)), int(key.nullable is False),
                self.incoming(key, group), holds, self.ds_count.get(_ds(t), 0), len(rows))

    def base(self, keys: Dict[str, _Col]) -> str:
        group = sorted(keys)
        return sorted(group, key=lambda t: tuple(-x for x in self.score(t, keys[t], group)) + (t,))[0]


def _row_identifiers(live: Sequence[_Col], by_table: Dict[str, List[_Col]], roles: Dict[str, Any],
                     vocab: _Vocab) -> frozenset:
    """Column names that every table carries as its own row identifier: on 4+ tables (and a
    quarter of them), unique in nearly every one, and no table named after them (``rowguid``,
    ``row_uuid``). Each copy points at its own row, never at another table's — so measuring one
    against the others (n x n checks) would only spend the budget. ``customer_id`` on many
    tables is not one of these: a ``customer`` table is named after it."""
    tables = sorted(t for t in by_table if t not in roles)
    seen: Dict[str, List[_Col]] = {}
    for c in live:
        seen.setdefault(c.lname, []).append(c)
    table_keys = {_table_key(_table_raw(t)) for t in tables}
    out = set()
    for name, cs in seen.items():
        n = len({c.table for c in cs})
        if n < 4 or n < UBIQUITOUS_MIN * len(tables):
            continue
        if not all(c.family == "uuid" or (c.family in CHILD_FAMILIES and _key_suffix(c)) for c in cs):
            continue  # identifiers only (a guid, a *_id): names, addresses and phones are content
        if sum(1 for c in cs if c.unique and (c.distinct or 0) >= 2) < 0.8 * n:
            continue
        ss = _stem_and_suffix(cs[0])
        stems = {"".join(cs[0].sing), "".join(cs[0].parts)} | ({ss[0]} if ss else set())
        stems |= {"".join(cs[0].parts[:-1])} if _key_suffix(cs[0]) else set()
        if stems & table_keys or any(_singular(x) in table_keys for x in stems):
            continue
        out.add(name)
    return frozenset(out)


def _ds(t: str) -> str:
    return t.rsplit(".", 1)[0] if "." in t else ""


def _same_profile(x: _Col, y: _Col, same_order: bool) -> bool:
    """A renamed column: the same values in the same rows. Readable from the stats only when
    both relations were sampled in the same row order — the same first values, in sequence."""
    return (same_order and x.family == y.family and (x.distinct or 0) >= MIRROR_MIN_DISTINCT
            and x.distinct == y.distinct and x.nulls == y.nulls and len(x.samples) >= 3 and x.samples == y.samples)


def _content(x: _Col, ubiquitous: frozenset, least: int = MIRROR_MIN_DISTINCT) -> bool:
    """A column whose values tell which row it is (a name, a code, a description) rather than
    which other row it points at: two tables sharing only references (customer_id, staff_id)
    are related, not copies."""
    return (x.family in CHILD_FAMILIES and not x.long_text and not x.audit and x.lname not in ubiquitous
            and not x.key and not _key_suffix(x) and _stem_and_suffix(x) is None
            and (x.distinct or 0) >= least)


def _column_match(a: _Col, b: _Col, by_table: Dict[str, List[_Col]], same_order: bool,
                  meta: frozenset, tables_of: Dict[str, set], same_name: bool = False,
                  row_ids: frozenset = frozenset()):
    """How much of one relation is the other, for the better direction: (share, matched count,
    content pairs to measure, proven by the stats alone), or None.

    A column of the narrower side is the other's when the name (or its singular form) is the
    same, or — renamed — when both were sampled in the same row order and its first values are
    the same in sequence. A column the other lacks but some third table has may come from a
    join (a view of a join). Row metadata (``meta``: row identifiers, audit columns, dates and
    times, names on most tables) is not counted. It takes most of the narrower side found and
    some proof that the rows are the same: a content column (``_content``) or the table's row
    identifier holding the same values (measured), or a column with the same sampled values in
    the same row order (stats). Without a content column every counted column of the narrower
    side must be the other's by name (a link or fact table copied). Two relations of the same
    table name may prove it with fewer values (a small lookup table, a single reference). A
    same-named column with other values in the same row order contradicts."""
    least = 2 if same_name else MIRROR_MIN_DISTINCT
    best = None
    for kx, ky in ((a, b), (b, a)):
        xs, ys = by_table[kx.table], by_table[ky.table]
        by_name = {y.lname: y for y in ys}
        by_canon: Dict[Tuple[str, ...], _Col] = {}
        for y in ys:
            if not _is_generic(y.canon):
                by_canon.setdefault(y.canon, y)
        matched, content, used = [(kx, ky)], [], {id(ky)}
        stats_proof = False
        considered = covered = direct = 1
        contra = 0
        for x in xs:
            if x is kx:
                continue
            y = by_name.get(x.lname) or (by_canon.get(x.canon) if not _is_generic(x.canon) else None)
            if y is not None and (id(y) in used or not (x.family == y.family or None in (x.family, y.family))):
                y = None
            if x.lname in meta:
                if (y is not None and x.lname in row_ids and x.family in CHILD_FAMILIES
                        and (x.distinct or 0) >= least):
                    content.append((x, y))  # the same row guids: the same rows
                continue
            considered += 1
            if y is not None and same_order and x.samples and y.samples and x.samples != y.samples:
                contra += 1
                continue
            if y is None:
                y = next((v for v in ys if id(v) not in used and v.lname not in meta
                          and _same_profile(x, v, same_order)), None)
            if y is not None:
                matched.append((x, y))
                used.add(id(y))
                covered += 1
                direct += 1
                if _content(x, meta, least) and _content(y, meta, least):
                    content.append((x, y))
                elif (same_order and x.samples and x.samples == y.samples and x.known == y.known
                      and (x.distinct or 0) >= least and x.family not in ("temporal", "bool")):
                    stats_proof = True  # not measurable (or a reference), but the same values row by row
            elif tables_of.get(x.lname, set()) - {kx.table, ky.table}:
                covered += 1  # a column of some third table: the view may join it in
        share = covered / considered
        strict = direct == considered and not contra
        if not content and not stats_proof and strict and len(matched) >= (2 if same_name else 3):
            # nothing but references (a link or fact table): every column of one is the other's
            # by name, with no join to explain any of them — then a reference column is the check
            content = [(x, y) for x, y in matched[1:] if x.family in CHILD_FAMILIES and y.family in CHILD_FAMILIES
                       and not x.long_text and (x.distinct or 0) >= 2]
        # the same table name, and every counted column of one is the other's by name: the key
        # values (measured both ways next) are proof enough — a copied lookup table, a projection
        named_copy = same_name and strict and len(matched) >= 2
        proof = bool(content) or (stats_proof and (strict or len(matched) >= 3)) or named_copy
        if proof and share >= MIRROR_SHARE_MIN and contra * 3 <= len(matched) - 1:
            got = (share, len(matched), content, stats_proof)
            if best is None or got[:2] > best[:2]:
                best = got
    return best


def _find_mirrors(meta: Dict[str, Dict[str, Any]], by_table: Dict[str, List[_Col]], roles: Dict[str, Dict[str, Any]],
                  cols: Sequence[_Col], meter: _Meter, notes: List[str], row_ids: frozenset) -> Dict[str, Dict[str, Any]]:
    """Relations that hold another relation's rows: the same key values both ways (measured),
    at least half their columns the same columns, and a shared value column holding the same
    values (measured, or the same sampled values in the same row order). Wherever the copy
    lives — another schema, another datasource — and whatever the catalog says or does not say,
    one of each group is the base table (``_Prefer``) and the others are views of it."""
    names = sorted(t for t in by_table if t not in roles)
    if len(names) < 2:
        return {}
    pref = _Prefer(meta, by_table, cols, roles)
    tables_of: Dict[str, set] = {}
    for t in names:
        for c in by_table[t]:
            tables_of.setdefault(c.lname, set()).add(t)
    # row metadata says nothing about copies: row identifiers, audit columns, dates and times,
    # and names found on most tables
    keyed = {c.lname for t in names for c in by_table[t] if c.key or c.keylike}
    ubiquitous = frozenset(
        {k for k, v in tables_of.items() if len(v) >= 4 and len(v) >= STAMP_MIN * len(names) and k not in keyed}
        | set(row_ids) | {c.lname for t in names for c in by_table[t] if c.audit or c.family == "temporal"})
    # a copy's key has the same family, rows, nulls and distinct values in the sample
    buckets: Dict[Tuple, List[_Col]] = {}
    for t in names:
        for c in by_table[t]:
            if (c.family in CHILD_FAMILIES and not c.long_text and not c.audit and c.unique
                    and (c.distinct or 0) >= 2 and c.lname not in ubiquitous):
                buckets.setdefault((c.family, c.rows, c.nulls, c.distinct), []).append(c)
    suspects = []
    seen = set()
    for bk in sorted(buckets, key=str):
        bucket = sorted(buckets[bk], key=lambda c: (c.table, c.name))
        for i, a in enumerate(bucket):
            for b in bucket[i + 1:]:
                pair = (a.table, b.table)
                if a.table == b.table or pair in seen:
                    continue
                if pref.kind(a.table) in _TABLE_KINDS and pref.kind(b.table) in _TABLE_KINDS:
                    continue
                if not (a.key or a.keylike or b.key or b.keylike):
                    continue
                same_name = _table_key(_table_raw(a.table)) == _table_key(_table_raw(b.table))
                # the same first key values say little on their own (surrogate keys all start at
                # 1, 2, 3): row order counts only between relations of the same table name
                same_order = same_name and bool(a.samples) and a.samples == b.samples
                named = (a.lname == b.lname or (a.canon == b.canon and not _is_generic(a.canon))
                         or (a.keylike and b.keylike and a.table_canon == b.table_canon))
                if not (named or same_order):
                    continue
                if (a.distinct or 0) < MIRROR_MIN_DISTINCT and not same_name:
                    continue  # a handful of rows proves little: a copy of a tiny table must keep its name
                m = _column_match(a, b, by_table, same_order, ubiquitous, tables_of, same_name, row_ids)
                if m is None:
                    continue
                seen.add(pair)
                suspects.append((a, b, m, same_order))

    # a shared value column first (one check, fails fast for 1:1 tables of their own), then the keys
    worst = sum((1 if m[2] else 0) + 2 for _, _, m, _ in suspects)
    if suspects and worst * 2 > meter.left():
        notes.append(f"views that mirror a table were not looked for: {worst} check(s) would take more than "
                     f"half of max_checks {meter.max_checks}")
        suspects = []
    content: Dict[int, Optional[Tuple[str, str, str, str]]] = {}
    for i, (a, b, m, same_order) in enumerate(suspects):
        if m[2]:
            x, y = sorted(m[2], key=lambda xy: (-(xy[0].distinct or 0), xy[0].table, xy[0].name))[0]
            content[i] = (x.table, x.name, y.table, y.name)
        else:
            content[i] = None  # proven by the stats or the names: only the keys are measured
    want = [content[i] for i in sorted(content) if content[i] is not None]
    if len(want) > meter.left():
        notes.append("max_checks reached while looking for views that mirror a table")
        return {}
    meter.run(want)
    passed = []
    for i in sorted(content):
        p = content[i]
        if p is not None:
            try:
                sampled, _, ratio, _ = _reading(meter.memo[p])
            except Exception:
                continue
            if sampled <= 0 or ratio < MIRROR_CONTENT_MIN:
                continue
        passed.append(i)
    keys = []
    for i in passed:
        a, b = suspects[i][0], suspects[i][1]
        keys += [(a.table, a.name, b.table, b.name), (b.table, b.name, a.table, a.name)]
    if len(keys) > meter.left():
        notes.append("max_checks reached while looking for views that mirror a table")
        return {}
    meter.run(keys)

    parent_of: Dict[str, str] = {}

    def root(t: str) -> str:
        while parent_of.get(t, t) != t:
            t = parent_of[t]
        return t

    key_of: Dict[str, _Col] = {}
    found: Dict[Tuple[str, str], Tuple] = {}
    for i in passed:
        a, b, m, _ = suspects[i]
        ok = True
        for p in ((a.table, a.name, b.table, b.name), (b.table, b.name, a.table, a.name)):
            try:
                sampled, _, ratio, pu = _reading(meter.memo[p])
            except Exception:
                ok = False
                break
            if sampled < min(3, a.distinct or 0) or sampled < 2 or ratio < MIRROR_KEY_MIN or pu is False:
                ok = False
                break
        if not ok:
            continue
        key_of.setdefault(a.table, a)
        key_of.setdefault(b.table, b)
        found[(a.table, b.table)] = (a, b, m)
        ra, rb = root(a.table), root(b.table)
        if ra != rb:
            parent_of[max(ra, rb)] = min(ra, rb)
    # tables without rows have no values to compare, and a single row tells little by its values:
    # the same table name and the columns of one among the other's (for a single row, with the
    # same value in every shared column) make them copies (so that a link to either is not a tie)
    hollow = [t for t in names if by_table[t] and all(c.rows == 0 for c in by_table[t])]
    lone = [t for t in names if _single_row(by_table[t])]
    for group, one_row in ((hollow, False), (lone, True)):
        for i, a_t in enumerate(group):
            for b_t in group[i + 1:]:
                if _table_key(_table_raw(a_t)) != _table_key(_table_raw(b_t)):
                    continue
                ca, cb = ({c.lname for c in by_table[t]} for t in (a_t, b_t))
                if not (ca <= cb or cb <= ca):
                    continue
                if one_row:
                    va, vb = ({c.lname: c.samples for c in by_table[t]} for t in (a_t, b_t))
                    if any(va[n] != vb[n] for n in ca & cb):
                        continue
                ka = next((c for c in by_table[a_t] if c.keylike), by_table[a_t][0])
                kb = next((c for c in by_table[b_t] if c.lname == ka.lname), by_table[b_t][0])
                key_of.setdefault(a_t, ka)
                key_of.setdefault(b_t, kb)
                found[(a_t, b_t)] = (ka, kb, (1.0, len(ca & cb), [], False))
                ra, rb = root(a_t), root(b_t)
                if ra != rb:
                    parent_of[max(ra, rb)] = min(ra, rb)
    groups: Dict[str, List[str]] = {}
    for t in key_of:
        groups.setdefault(root(t), []).append(t)
    out: Dict[str, Dict[str, Any]] = {}
    for members in groups.values():
        base = pref.base({t: key_of[t] for t in members})
        for t in sorted(members):
            if t == base:
                continue
            a, b, m = found.get((t, base)) or found.get((base, t)) or next(
                v for k, v in sorted(found.items()) if t in k)
            k = a if a.table == t else b
            narrow = min(len(by_table[a.table]), len(by_table[b.table]))
            how = ("no rows in either and the same table name" if t in hollow else
                   "a single row, the same in both, and the same table name" if t in lone else
                   f"the same {k.name} values both ways")
            out[t] = {"kind": "view", "of": base, "mirror": True,
                      "detail": f"mirrors {base}: {how} and {m[1]} of {narrow} columns the same "
                                "— a view or copy, not a table of its own"}
    return out


# --------------------------------------------------------------------------
# Composite keys: references made of 2-3 columns
# --------------------------------------------------------------------------

_COMPOSITE_LABEL = {3: "full", 2: "prefix", 1: "role"}


def _top_count(col: _Col) -> Optional[int]:
    """How often the most common sampled value of the column occurs (None without top_values)."""
    counts = [_as_int(item[1], 0) for item in (col.stats or {}).get("top_values") or []
              if isinstance(item, (list, tuple)) and len(item) >= 2]
    return max(counts) if counts else None


def _product(xs: Iterable[int]) -> int:
    out = 1
    for x in xs:
        out *= x
    return out


def _may_be_unique(cols: Sequence[_Col]) -> bool:
    """Whether the stats leave room for these columns to be unique together (the samples are each
    column's first distinct values, not rows, so a tuple cannot be tested): no nulls, as many value
    combinations as sampled rows, and no value repeated more often than the other columns can tell
    its rows apart (a value seen 7 times beside columns of 3 distinct values cannot be unique)."""
    rows = max((c.rows or 0) for c in cols)
    if rows <= 0 or any(c.nulls or not c.distinct for c in cols):
        return False
    if _product(c.distinct for c in cols) < rows:
        return False
    for c in cols:
        top = _top_count(c)
        if top is not None and top > _product(o.distinct for o in cols if o is not c):
            return False
    return True


def _composite_keys(by_table: Dict[str, List[_Col]], live_tables: Sequence[str], row_ids: frozenset,
                    parents: Sequence[_Col]) -> Dict[str, List[Tuple[Tuple[_Col, ...], bool]]]:
    """Composite keys of 2-3 columns, per table: (columns in the table's order, declared). Declared:
    the catalog marks 2-3 columns ``key``. Otherwise a table with no column of its own that keys it
    (an identifier-named column unique in the sample) is keyed by the smallest set of its NOT NULL
    identifier columns that may be unique together (``_may_be_unique``) and either holds the column
    named like the table's key (``o_id`` in ``orders`` with ``o_`` on every column, ``order_no`` in
    ``orders``) or is every identifier column of the table, each named after another table's key (a
    table identified by its references: ``stock(s_w_id, s_i_id)``)."""
    out: Dict[str, List[Tuple[Tuple[_Col, ...], bool]]] = {}
    for t in sorted(live_tables):
        rows = by_table.get(t) or []
        if not rows or all(c.rows == 0 for c in rows):
            continue
        declared = [c for c in rows if c.key]
        if declared:
            if (COMPOSITE_MIN <= len(declared) <= COMPOSITE_MAX
                    and all(c.family in CHILD_FAMILIES and not c.long_text for c in declared)):
                out[t] = [(tuple(declared), True)]
            continue
        if any(c.family in CHILD_FAMILIES and not c.long_text and c.unique and (c.distinct or 0) >= 2
               and c.lname not in row_ids and _identifier_name(c) for c in rows):
            continue
        if _archive_stem(t) is not None:
            continue  # a history/log table: its rows are events, keyed by a time as well (not an identifier)
        ids = [c for c in rows if c.family in CHILD_FAMILIES and not c.long_text and not c.audit
               and c.lname not in row_ids and _identifier_name(c)]
        usable = [c for c in ids if not c.nulls and c.distinct]
        if len(usable) < COMPOSITE_MIN or len(usable) > COMPOSITE_SCAN_MAX:
            continue
        own = {id(c) for c in usable if c.keylike or c.ownname}
        refs: Dict[int, bool] = {}

        def named_ref(c: _Col) -> bool:
            if id(c) not in refs:
                refs[id(c)] = any(p.table != c.table and _compatible(c.family, p.family)
                                  and _strong_evidence(c, p) is not None for p in parents)
            return refs[id(c)]

        found: List[Tuple[_Col, ...]] = []
        for n in range(COMPOSITE_MIN, COMPOSITE_MAX + 1):
            for combo in _combinations(usable, n):
                ids_ = {id(c) for c in combo}
                if any({id(c) for c in k} <= ids_ for k in found):
                    continue  # not the smallest: a part of it may key the table already
                if not _may_be_unique(combo):
                    continue
                if any(id(c) in own for c in combo) or (len(combo) == len(ids) and all(named_ref(c) for c in combo)):
                    found.append(combo)
        if found:
            out[t] = [(k, False) for k in found]
    return out


def _combinations(items: Sequence[Any], n: int) -> List[Tuple[Any, ...]]:
    """itertools.combinations, in the items' order (kept here so the module has one import list)."""
    if n == 0:
        return [()]
    out = []
    for i, x in enumerate(items):
        for rest in _combinations(items[i + 1:], n - 1):
            out.append((x,) + rest)
    return out


def _composite_names(p: _Col) -> set:
    """The names a reference to parent column ``p`` may carry in full: its own (when not generic) and,
    for the column named like its table's key, ``<table>_<suffix>`` and ``<prefix>_<suffix>``."""
    names = set()
    if not _is_generic(p.canon):
        names.add(p.canon)
    if p.key or p.keylike or p.ownname:
        suf = p.local[-1:] if p.local and p.local[-1] in _KEY_CANON else ()
        if suf:
            names |= {p.table_canon + suf, p.table_exp + suf}
            if p.prefix:
                names.add((_canon(p.prefix),) + suf)
    return names


def _composite_quality(c: _Col, p: _Col) -> int:
    """How a child column's name fits a column of a parent's composite key: 3 — it is the parent
    column's name, or names the parent table's key (``ol_o_id``/``order_id`` -> ``orders.o_id``); 2 —
    the same name once each table's column prefix is off (``ol_w_id`` -> ``o_w_id``); 1 — that name with
    a role in front (``ol_supply_w_id`` -> ``s_w_id``); 0 — no fit."""
    names = _composite_names(p)
    if c.local in names or c.canon in names:
        return 3
    lp = p.local
    if lp != p.canon and not _is_generic(lp) and c.local == lp:
        return 2
    for n in sorted(names | ({lp} if not _is_generic(lp) else set())):
        if len(c.local) > len(n) and c.local[-len(n):] == n and (len(n) >= 2 or len(n[0]) >= 3):
            return 1
    return 0


class _Comp:
    """One composite reference: child columns aligned with a parent's composite key."""
    __slots__ = ("child", "parent", "key", "declared", "cols", "quality", "results", "tuple_res",
                 "review", "alternatives", "detail", "best_cols")

    def __init__(self, child: str, parent: str, key: Tuple[_Col, ...], declared: bool,
                 cols: Tuple[_Col, ...], quality: Tuple[int, ...]) -> None:
        self.child, self.parent, self.key, self.declared = child, parent, key, declared
        self.cols, self.quality = cols, quality
        self.results: List[Tuple[int, int, float]] = []
        self.tuple_res: Optional[Dict[str, Any]] = None
        self.review: Optional[str] = None
        self.alternatives: List[str] = []
        self.detail = ""
        self.best_cols: frozenset = frozenset()

    @property
    def names(self) -> frozenset:
        return frozenset(c.name for c in self.cols)

    def pairs(self) -> List[Tuple[str, str, str, str]]:
        return [(c.table, c.name, p.table, p.name) for c, p in zip(self.cols, self.key)]

    def rank(self) -> Tuple:
        return (-min(self.quality), -sum(self.quality), not self.declared, self.parent,
                tuple(p.name for p in self.key))

    def label(self) -> str:
        return f"{self.parent}.({', '.join(p.name for p in self.key)})"


def _composites(live_tables: Sequence[str], by_table: Dict[str, List[_Col]], row_ids: frozenset,
                parents: Sequence[_Col], meter: _Meter, tuple_fn: Optional[Callable], opts: Dict[str, Any],
                notes: List[str], prefer: "_Prefer") -> Tuple[List[_Comp], List[_Comp], Dict[str, List[Tuple[_Col, ...]]]]:
    """Composite references (see the module docstring, step 10): (accepted, for a reviewer, keys)."""
    keys = _composite_keys(by_table, live_tables, row_ids, parents)
    if not keys:
        return [], [], keys
    min_ratio, min_matched = opts["min_ratio"], opts["min_matched"]
    # child columns by every ending of their names (the name once the table's column prefix is off, and
    # the full name), so that each parent key column finds the columns that may fit it without a scan
    by_end: Dict[Tuple[str, ...], List[_Col]] = {}
    for ct in sorted(live_tables):
        crow = by_table.get(ct) or []
        if not crow or all(c.rows == 0 for c in crow):
            continue
        single_key = sum(1 for x in crow if x.key) == 1
        for c in crow:
            # never a column that keys the child table on its own: the parent would hold several rows
            # for each child row — a detail (a history) of the child, not its parent
            if (c.family not in CHILD_FAMILIES or c.long_text or c.audit or c.lname in row_ids
                    or (c.unique and (c.distinct or 0) >= 2) or (c.key and single_key)):
                continue
            ends = {c.local[i:] for i in range(len(c.local))} | {c.canon}
            for e in ends:
                by_end.setdefault(e, []).append(c)
    cands: Dict[int, List[Tuple[_Comp, List[List[Tuple[int, _Col]]]]]] = {}
    for pt in sorted(keys):
        for key, declared in keys[pt]:
            per_table: List[Dict[str, List[Tuple[int, _Col]]]] = []
            for p in key:
                near = {id(c): c for n in _composite_names(p) | ({p.local} if not _is_generic(p.local) else set())
                        for c in by_end.get(n, ())}
                fit: Dict[str, List[Tuple[int, _Col]]] = {}
                for c in sorted(near.values(), key=lambda x: (x.table, x.pos)):
                    if c.table == pt or not _compatible(c.family, p.family):
                        continue
                    q = _composite_quality(c, p)
                    if q > 0:
                        fit.setdefault(c.table, []).append((q, c))
                per_table.append(fit)
            tables_ = set(per_table[0]) if per_table else set()
            for fit in per_table[1:]:
                tables_ &= set(fit)
            for ct in sorted(tables_):
                fits = [sorted(fit[ct], key=lambda qc: (-qc[0], qc[1].pos))[:4] for fit in per_table]
                best = _assign(fits, frozenset())
                if best is None:
                    continue
                comp = _Comp(ct, pt, key, declared, best[0], best[1])
                comp.best_cols = frozenset(c.name for c in best[0])
                cands.setdefault(len(key), []).append((comp, fits))
    accepted: List[_Comp] = []
    review: List[_Comp] = []
    taken: Dict[str, List[frozenset]] = {}   # child table -> column sets of accepted composites (longer first)
    implied = failed = 0
    for size in sorted(cands, reverse=True):
        level: List[_Comp] = []
        for comp, fits in cands[size]:
            longer = [s for s in taken.get(comp.child, ()) if len(s) > size]
            if any(comp.best_cols <= s for s in longer):
                implied += 1  # its best fit is part of a longer reference of the same table: implied by it
                continue
            used = frozenset().union(*longer) if longer else frozenset()
            got = _assign(fits, used)
            if got is None:
                continue
            comp.cols, comp.quality = got
            level.append(comp)
        # the same child columns fit several parents: the best name wins; equally good ones go to a reviewer
        by_cols: Dict[Tuple[str, frozenset], List[_Comp]] = {}
        for comp in level:
            by_cols.setdefault((comp.child, comp.names), []).append(comp)
        level = []
        for k in sorted(by_cols, key=lambda x: (x[0], sorted(x[1]))):
            group = sorted(by_cols[k], key=lambda c: c.rank())
            top = group[0]
            tied = [c for c in group if c.rank()[:3] == top.rank()[:3]]
            if len(tied) > 1:
                top.review = "ambiguous"
                top.alternatives = [c.label() for c in tied[1:]]
            level.append(top)
        pairs = [p for comp in level for p in comp.pairs()]
        todo = [p for p in dict.fromkeys(pairs) if p not in meter.memo]
        if len(todo) > meter.left():
            notes.append(f"max_checks reached: {len(level)} composite reference(s) of {size} columns were not checked")
            break
        meter.run(todo)
        passed: List[_Comp] = []
        for comp in level:
            ok = True
            comp.results = []
            for p in comp.pairs():
                try:
                    sampled, matched, ratio, _ = _reading(meter.memo[p])
                except Exception:
                    ok = False
                    break
                comp.results.append((sampled, matched, ratio))
                need = min_matched if sampled >= min_matched else sampled
                if sampled <= 0 or ratio < min_ratio or matched < need:
                    ok = False
            if ok and max(r[0] for r in comp.results) < 2:
                ok = False  # one value per column: a single row proves nothing
            if ok:
                passed.append(comp)
            else:
                failed += 1
        if tuple_fn is not None and passed:
            want = [comp for comp in passed if ("tuple",) + tuple(comp.pairs()) not in meter.memo]
            if len(want) > meter.left():
                notes.append(f"max_checks reached: the tuples of {len(want)} composite reference(s) were not "
                             "checked together (checked column by column)")
            else:
                meter.checks += len(want)
                meter.rounds += 1 if want else 0
                for comp in want:
                    try:
                        res = tuple_fn(comp.child, [c.name for c in comp.cols], comp.parent, [p.name for p in comp.key])
                    except Exception as exc:  # optional: a failure leaves the per-column checks standing
                        res = exc
                    meter.memo[("tuple",) + tuple(comp.pairs())] = res
            for comp in list(passed):
                res = meter.memo.get(("tuple",) + tuple(comp.pairs()))
                if res is None or isinstance(res, BaseException):
                    continue
                try:
                    sampled, matched, ratio, pu = _reading(res)
                except Exception:
                    continue
                comp.tuple_res = {"sampled": sampled, "matched": matched, "ratio": round(ratio, 4),
                                  "parent_unique": pu}
                if pu is False or (sampled > 0 and ratio < min_ratio):
                    passed.remove(comp)
                    failed += 1
        for comp in passed:
            if comp.review is None and max(comp.quality) < 2:
                comp.review = "weak_name"
            elif comp.review is None and max((c.rows or 0) for c in by_table[comp.parent]) <= TINY_ROWS:
                comp.review = "tiny_table"
            if comp.review:
                review.append(comp)
            else:
                accepted.append(comp)
                taken.setdefault(comp.child, []).append(comp.names)
    # the same columns both ways (two relations keyed alike, each the other's copy): the base table is the parent
    index = {(c.child, c.names, c.parent, frozenset(p.name for p in c.key)): c for c in accepted}
    drop = set()
    for c in sorted(accepted, key=lambda x: (x.child, x.parent)):
        rev = index.get((c.parent, frozenset(p.name for p in c.key), c.child, c.names))
        if rev is None or id(c) in drop or id(rev) in drop:
            continue
        base = prefer.base({c.child: c.cols[0], c.parent: c.key[0]})
        drop.add(id(c) if c.child == base else id(rev))
    accepted = [c for c in accepted if id(c) not in drop]
    if implied or failed:
        notes.append(f"composite references: {failed} failed their value checks, {implied} left out as implied by a "
                     "longer reference of the same columns")
    return accepted, review, {t: [k for k, _ in v] for t, v in keys.items()}


def _assign(fits: List[List[Tuple[int, _Col]]], used: frozenset) -> Optional[Tuple[Tuple[_Col, ...], Tuple[int, ...]]]:
    """The child columns for each parent key column, all different: the most not yet part of a longer
    reference of the table (``used``), then the best names, then the earliest columns."""
    best = None
    best_key = None

    def walk(i: int, picked: List[Tuple[int, _Col]]) -> None:
        nonlocal best, best_key
        if i == len(fits):
            k = (-sum(1 for _, c in picked if c.name not in used), -sum(q for q, _ in picked),
                 tuple(c.pos for _, c in picked))
            if best_key is None or k < best_key:
                best_key, best = k, list(picked)
            return
        for q, c in fits[i]:
            if all(c is not o for _, o in picked):
                walk(i + 1, picked + [(q, c)])

    walk(0, [])
    if best is None:
        return None
    return tuple(c for _, c in best), tuple(q for q, _ in best)


def _composite_entries(comps: Sequence[_Comp], keys: Dict[str, List[Tuple[_Col, ...]]],
                       vocab: _Vocab) -> List[Dict[str, Any]]:
    out = []
    for comp in sorted(comps, key=lambda c: (c.child, [x.name for x in c.cols], c.parent)):
        per = []
        for (c, p), (sampled, matched, ratio), q in zip(zip(comp.cols, comp.key), comp.results, comp.quality):
            per.append({"child_column": c.name, "parent_column": p.name, "ratio": round(ratio, 4),
                        "matched": matched, "sampled": sampled, "name_rule": _COMPOSITE_LABEL[q]})
        ratio = min(r[2] for r in comp.results)
        name_score = 1.0 if min(comp.quality) >= 2 else STRONG_NAME
        checked = comp.declared or comp.tuple_res is not None
        if comp.review == "ambiguous":
            conf = REVIEW_ALT_CONF
        elif comp.review:
            conf = REVIEW_CONF
        else:
            support = 0.8 + 0.2 * min(1.0, max(r[0] for r in comp.results) / 20.0)
            conf = round(min(1.0, (0.5 + 0.5 * name_score) * ratio * support
                             * (1.0 if checked else COMPOSITE_INFERRED)), 3)
        own_keys = {frozenset(c.name for c in k) for k in keys.get(comp.child, ())}
        evidence: Dict[str, Any] = {
            "name_rule": "composite:" + _COMPOSITE_LABEL[min(comp.quality)],
            "name_score": name_score,
            "per_column": per,
            "ratio": round(ratio, 4),
            "parent_key": "declared" if comp.declared else "inferred",
            "tuple_checked": comp.tuple_res is not None,
            "unverified": False,
        }
        if comp.tuple_res is not None:
            evidence["tuple"] = comp.tuple_res
        detail = (f"every column's values are in the parent's column; the parent's key "
                  + ("is declared" if comp.declared else
                     "is inferred from its names and counts (the sample cannot test a tuple)")
                  + ("" if comp.tuple_res is None else "; the tuples were checked together"))
        if comp.review == "ambiguous":
            detail = f"the same columns fit {comp.label()} and {', '.join(comp.alternatives)} equally; for a reviewer"
        elif comp.review == "weak_name":
            detail = "every column fits only with a role in front of the parent column's name; for a reviewer"
        elif comp.review == "tiny_table":
            detail = f"{comp.parent} has {TINY_ROWS} rows or fewer: containment proves little; for a reviewer"
        evidence["detail"] = detail
        if comp.review:
            evidence["review"] = comp.review
            if comp.alternatives:
                evidence["alternatives"] = list(comp.alternatives)
        out.append({
            "child_table": comp.child,
            "child_columns": [c.name for c in comp.cols],
            "parent_table": comp.parent,
            "parent_columns": [p.name for p in comp.key],
            "cardinality": "1:1" if comp.names in own_keys else "N:1",
            "confidence": conf,
            "suggested_name": "_".join(_name_parts(comp.parent, vocab)).upper() or _short_table(comp.parent).upper(),
            "evidence": evidence,
        })
    return out


# --------------------------------------------------------------------------
# Main entry point (continued)
# --------------------------------------------------------------------------

def infer(tables, stats, overlap, *, llm=None, existing=(), options=None, overlap_many=None,
          overlap_tuple=None) -> dict:
    """Infer child -> parent relationships. See the module docstring.

    ``overlap_many`` (or an ``overlap.many`` attribute) takes a list of (child table, child
    column, parent table, parent column) and returns one overlap result (or exception) per
    pair, in order: every check of a round goes out in one call, so a caller can measure them
    side by side. Without it ``overlap`` is called once per pair.

    ``overlap_tuple`` (or an ``overlap.tuple`` / ``overlap.overlap_tuple`` attribute), optional, takes
    (child table, [child columns], parent table, [parent columns]) and returns one overlap result for
    the tuples (``parent_unique`` for the parent's tuples): composite references are then checked as a
    whole too. Without it they are checked column by column (step 10)."""
    notes: List[str] = []
    opts = _options(options, notes)
    tables = [t for t in (tables or []) if isinstance(t, dict) or t is None]
    stats = dict(stats or {})
    vocab = _build_vocab([t for t in tables if t], stats)
    cols, by_table, labels = _prepare(tables, stats, notes, vocab)
    meta: Dict[str, Dict[str, Any]] = {}
    for t in tables:
        if t:
            meta.setdefault(str(t.get("table") or ""), t)  # the first entry wins, as in _prepare
    rejected: List[Dict[str, Any]] = []
    meter = _Meter(overlap, overlap_many if overlap_many is not None else getattr(overlap, "many", None),
                   opts["max_checks"])

    roles = _table_roles(meta, by_table, vocab)
    row_ids = _row_identifiers([c for c in cols if c.table not in roles], by_table, roles, vocab)
    mirrors = _find_mirrors(meta, by_table, roles, cols, meter, notes, row_ids)
    roles.update(mirrors)
    for t in sorted(roles):
        r = roles[t]
        rejected.append({"child_table": t, "child_column": None, "parent_table": r["of"], "parent_column": None,
                         "reason": "archive_of" if r["kind"] == "archive" else "view_of", "detail": r["detail"]})
    if roles:
        n_arch = sum(1 for r in roles.values() if r["kind"] == "archive")
        found_by_values = f" ({len(mirrors)} found by their values)" if mirrors else ""
        notes.append(f"left out, neither parent nor child: {n_arch} archive/history table(s), "
                     f"{len(roles) - n_arch} view(s){found_by_values} — " + ", ".join(sorted(roles)))
    live = [c for c in cols if c.table not in roles]
    prefer = _Prefer(meta, by_table, cols, roles)

    existing_pairs = set()
    existing_children: Dict[Tuple[str, str], List[Tuple[str, str]]] = {}
    for item in existing or ():
        try:
            ct_, cc_, pt_, pc_ = (str(x or "") for x in item)
        except (TypeError, ValueError):
            notes.append(f"malformed existing relationship ignored: {item!r}")
            continue
        existing_pairs.add((ct_.lower(), cc_.lower(), pt_.lower(), pc_.lower()))
        existing_children.setdefault((ct_.lower(), cc_.lower()), []).append((pt_, pc_))

    parents = [c for c in live if c.parent_ok]
    # keys of tables without rows: parents only for children without values (unverified links)
    provisional = [c for c in live if c.provisional]
    # keys of tables with a single row: parents only for children whose name points at them
    tiny_keys = [c for c in live if c.tiny]

    def index(cs):
        it: Dict[Tuple[str, ...], List[_Col]] = {}
        ik: Dict[Tuple[str, ...], List[_Col]] = {}
        for p in cs:
            for tt in {p.table_canon, p.table_exp}:
                it.setdefault(tt, []).append(p)
            for kk in {p.canon, p.exp}:
                ik.setdefault(kk, []).append(p)
        return it, ik

    idx_table, idx_key = index(parents)
    pidx_table, pidx_key = index(provisional)
    tidx_table, tidx_key = index(tiny_keys)
    # Columns that look like keys by name but are not unique: used only to explain
    # why a strongly named child found no parent (declared keys that the sample shows
    # are not unique, and columns of the very table the child's name points at).
    nonunique_keys: Dict[Tuple[str, ...], List[_Col]] = {}
    nonunique_by_table: Dict[Tuple[str, ...], List[_Col]] = {}
    for c in live:
        if (not c.parent_ok and not c.provisional and not c.tiny and c.family in CHILD_FAMILIES
                and not c.long_text and not (c.rows == 1 and c.distinct == 1)):
            for tt in {c.table_canon, c.table_exp}:
                nonunique_by_table.setdefault(tt, []).append(c)
            if c.key:
                nonunique_keys.setdefault(c.canon, []).append(c)
    parents_by_table: Dict[str, List[_Col]] = {}
    for p in parents + provisional:
        parents_by_table.setdefault(p.table, []).append(p)
    parts = _PartIndex(parents, vocab)

    stems = _StemCache()
    # per child column: the candidates in the order they are measured, grouped in tiers. A
    # strong child stops at the first tier where a candidate holds (a weaker name cannot win
    # over it); a value-only child measures every candidate (the best ratio decides).
    plans: Dict[Tuple[str, str], List[List[_Cand]]] = {}
    named: Dict[Tuple[str, str], List[_Cand]] = {}   # name candidates, for children found empty
    no_rows: Dict[Tuple[str, str], List[_Cand]] = {}  # children in tables without rows: name only
    # low-cardinality identifier columns without name evidence: small lookup parents to measure
    # after everything else, for a reviewer (never in relationships)
    reviews: Dict[Tuple[str, str], Tuple] = {}
    skipped_existing = 0

    def tiers_of(cands: List[_Cand]) -> List[List[_Cand]]:
        out: List[List[_Cand]] = []
        for c in cands:
            if out and (out[-1][0].score, out[-1][0].rank) == (c.score, c.rank):
                out[-1].append(c)
            else:
                out.append([c])
        return out

    for child in sorted(live, key=lambda c: (c.table, c.name)):
        if child.family not in CHILD_FAMILIES or child.long_text:
            continue
        if (child.ltable, child.lname) in existing_children:
            skipped_existing += 1
            continue
        if child.lname in row_ids and child.unique:
            continue  # this table's own row identifier (a row guid on every table): not a reference
        compatible = [p for p in parents if _compatible(child.family, p.family) and p is not child]
        unknown = child.unknown_values
        if not compatible and not (unknown and provisional) and not tiny_keys:
            continue
        key = (child.table, child.name)

        # Strong name evidence through the indexes (no full cross product).
        pool: Dict[int, _Col] = {}
        lookups = ([(idx_table, idx_key), (tidx_table, tidx_key)]
                   + ([(pidx_table, pidx_key)] if unknown else []))
        for seq in {child.canon, child.exp}:
            n = len(seq)
            for it, ik in lookups:
                for i in range(n):
                    for j in range(i + 1, n + 1):
                        for p in it.get(seq[i:j], ()):
                            pool[id(p)] = p
                    for p in ik.get(seq[i:], ()):
                        pool[id(p)] = p
        if _self_hint(child.sing) or _self_role(child):
            for p in parents_by_table.get(child.table, ()):
                if p.parent_ok or unknown:
                    pool[id(p)] = p
        found: List[_Cand] = []
        for p in sorted(pool.values(), key=lambda x: (x.table, x.name)):
            if p is child or not _compatible(child.family, p.family):
                continue
            if (child.ltable, child.lname, p.ltable, p.lname) in existing_pairs:
                continue
            if (p.ltable, p.lname, child.ltable, child.lname) in existing_pairs:
                continue
            ev = _strong_evidence(child, p)
            if ev:
                found.append(_Cand(child, p, *ev))

        # Column-level rejections are reported only for columns whose sampled values
        # would have looked like a reference (they overlap some candidate parent's
        # values); otherwise every name/description column would be listed.
        looks_like_ref = any(p.table != child.table and child.known & p.known for p in compatible)

        if child.audit and not opts["include_audit"]:
            detail = (f"'{child.name}' records who changed the row (audit column); "
                      "set include_audit to check it")
            if found:
                for cand in found:
                    _reject(rejected, child, cand.parent, "audit_column", detail)
            elif looks_like_ref:
                _reject(rejected, child, None, "audit_column", detail)
            continue
        trap = None if child.audit else _trap(child.sing, vocab.words)
        if trap:
            # a ...name column that is an identifier (signon.username -> account.userid): checked
            # against the text keys whose name names the same thing, accepted on full containment
            ids = [] if child.rows == 0 else [
                p for p in _name_key_parents(child, compatible)
                if (child.ltable, child.lname, p.ltable, p.lname) not in existing_pairs
                and (p.ltable, p.lname, child.ltable, child.lname) not in existing_pairs]
            if found:
                for cand in found:
                    if all(cand.parent is not p for p in ids):
                        _reject(rejected, child, cand.parent, "trap_name", trap)
            elif looks_like_ref and not ids:
                _reject(rejected, child, None, "trap_name", trap)
            if ids:
                plans[key] = [[_Cand(child, p, STRONG_NAME, "name_key", _RULE_RANK["name_key"], "part")
                               for p in sorted(ids, key=lambda x: (x.table, x.name))]]
            continue

        # A strong name pointing at a column that is not unique: say so.
        _explain_nonunique(rejected, child, nonunique_keys, nonunique_by_table)

        if found:
            found.sort(key=lambda c: c.order())
            named[key] = found
            if child.rows == 0:
                no_rows[key] = found  # nothing to measure: the name is all there is
                continue
            # a parent in a table without rows can hold none of this column's values: measured
            # only when the stats saw no value either (the check tells empty from sparse)
            measurable = [c for c in found if not c.parent.provisional or unknown]
            if measurable:
                plans[key] = tiers_of(measurable)
            continue
        # Value-only evidence. A table's own key whose name points nowhere is not a
        # child at all (this is what keeps id <-> id and surrogate key <-> surrogate key
        # out); it is skipped without a rejection row so that every table's key does
        # not show up as noise.
        if child.key or (child.keylike and child.unique) or child.ownname or child.rows == 0:
            continue
        # A role in front of part of a parent's name (returnmailerid -> mailer_types): name
        # evidence when every sampled value is in that parent, whatever the cardinality.
        part: List[_Cand] = []
        for n, p in sorted(parts.find(child), key=lambda np_: (-np_[0], np_[1].table, np_[1].name)):
            if p.family != child.family or p.table == child.table:
                continue
            if ((child.ltable, child.lname, p.ltable, p.lname) in existing_pairs
                    or (p.ltable, p.lname, child.ltable, child.lname) in existing_pairs):
                continue
            part.append(_Cand(child, p, STRONG_NAME, "role_part", _RULE_RANK["role_part"] + n / 100.0, "part"))
        part = part[:max(0, opts["top_parents"])]
        if unknown:
            # no value in the stats sample: only a name can say where to look (the check reads
            # the column's non-null values wherever they are)
            if part:
                plans[key] = tiers_of(part)
            continue
        reason = detail = None
        if _is_generic(child.canon):
            reason, detail = "generic_name", f"'{child.name}' is a generic name; value overlap alone is not evidence"
        elif child.distinct is not None and child.distinct <= opts["low_card_max"]:
            reason = "low_cardinality"
            detail = (f"{child.distinct} distinct value(s) <= low_card_max {opts['low_card_max']} "
                      "without strong name evidence")
        elif child.distinct is not None and child.distinct < opts["value_only_min_distinct"]:
            reason = "value_only_low_distinct"
            detail = (f"{child.distinct} distinct value(s) < value_only_min_distinct "
                      f"{opts['value_only_min_distinct']} without strong name evidence")
        value_tiers: List[List[_Cand]] = []
        if reason in ("low_cardinality", "value_only_low_distinct") and not part and _code_child(child):
            # a small reference column of codes: checked against parents keyed by codes of the
            # same shape, and accepted only when every value is there
            codes = []
            for p in compatible:
                if (p.table == child.table or not (p.key or p.keylike) or p.family != "text"
                        or not _code_values(p) or not any(sh in p.shapes for sh in child.known_shapes)):
                    continue
                if ((child.ltable, child.lname, p.ltable, p.lname) in existing_pairs
                        or (p.ltable, p.lname, child.ltable, child.lname) in existing_pairs):
                    continue
                cand = _Cand(child, p, 0.0, "code_values", _RULE_RANK["code_values"], "code")
                cand.vrank = _value_rank(child, p, 0.0)
                codes.append(cand)
            codes.sort(key=lambda c: c.vrank)
            value_tiers = [[c] for c in codes[:max(0, opts["top_parents"])]]
            if value_tiers:
                reason = None
        elif not reason:
            options_for_child: List[_Cand] = []
            for p in compatible:
                if p.table == child.table or not (p.key or p.keylike):
                    continue  # a value-only parent must be its table's key, not a copied value
                if ((child.ltable, child.lname, p.ltable, p.lname) in existing_pairs
                        or (p.ltable, p.lname, child.ltable, child.lname) in existing_pairs):
                    continue
                if (child.family != "int" and len(child.known) >= 3 and p.known
                        and not any(sh in p.shapes for sh in child.known_shapes)):
                    continue  # text values of a different shape ('S001' vs 'Supplier 1'): not worth a check
                cand = _Cand(child, p, *stems.score(child, p))
                cand.vrank = _value_rank(child, p, cand.score)
                options_for_child.append(cand)
            options_for_child.sort(key=lambda c: c.vrank)
            top = options_for_child[:max(0, opts["top_parents"])]
            why = _measure_like(child, vocab.words) if any(c.rule == "value_only" for c in top) else None
            if why:
                # a measure (a capacity, a total) inside an integer key numbered 1, 2, 3 ...: any
                # number in its range is "contained", so overlap alone is no evidence. Not measured;
                # and none of its value-only parents is kept, so no other one wins by elimination.
                for cand in top:
                    if cand.rule != "value_only":
                        continue
                    where = (f"{cand.parent.table}.{cand.parent.name} is a dense serial key (1, 2, 3 ...)"
                             if _dense_serial(cand.parent) else
                             f"{cand.parent.table}.{cand.parent.name} is an integer key whose range may "
                             "take in such numbers")
                    _reject(rejected, child, cand.parent, "value_only_serial",
                            f"'{child.name}' has no identifier name and reads as {why}; {where}: "
                            "value containment alone is not evidence")
                top = [c for c in top if c.rule != "value_only"]
            value_tiers = [[c] for c in top]
        if reason and not part:
            review = (_review_parents(child, compatible, existing_pairs, opts)
                      if reason in ("low_cardinality", "value_only_low_distinct") else None)
            if review:
                reviews[key] = (child, review, reason, detail, looks_like_ref)
            elif looks_like_ref:
                _reject(rejected, child, None, reason, detail)
            continue
        if part or value_tiers:
            plans[key] = tiers_of(part) + value_tiers

    if skipped_existing:
        notes.append(f"{skipped_existing} child column(s) already have a declared relationship and were skipped")

    # ---------------------------------------------------------------- checks
    # Round by round: every child column's next tier (strongest name evidence first, then the
    # value-only ones), measured together; the budget is shared fairly the same way.
    unchecked_weak = 0
    partly_checked: set = set()
    accepted: List[_Cand] = []
    settled: Dict[Tuple[str, str], _Cand] = {}
    empty: set = set()
    few: Dict[Tuple[str, str], List[_Cand]] = {}  # weak names in a tiny table, every value held: review
    step = {k: 0 for k in plans}
    min_ratio, min_matched = opts["min_ratio"], opts["min_matched"]

    def priority(c: _Cand) -> Tuple:
        strong = c.kind in ("strong", "part")
        return (0 if strong else 1, -c.score, -c.rank, c.child.table, c.child.name,
                c.vrank if not strong else (), c.parent.table, c.parent.name)

    while True:
        # every column's first candidate of its tier before any column's second
        ranked: List[Tuple[int, Tuple, _Cand]] = []
        for k in sorted(plans):
            if k in settled or k in empty or step[k] >= len(plans[k]):
                continue
            ranked.extend((i, priority(c), c) for i, c in enumerate(plans[k][step[k]]))
            step[k] += 1
        if not ranked:
            break
        ranked.sort(key=lambda r: r[:2])
        layer = [r[2] for r in ranked]
        room = meter.left()
        todo: List[Tuple[str, str, str, str]] = []
        over: set = set()
        for cand in layer:
            if cand.pair in meter.memo or cand.pair in todo:
                continue
            if len(todo) >= room:
                over.add(id(cand))
                continue
            todo.append(cand.pair)
        meter.run(todo)
        for cand in layer:
            child, parent = cand.child, cand.parent
            k = (child.table, child.name)
            if k in empty:
                continue
            if id(cand) in over:
                if cand.kind in ("strong", "part"):
                    _reject(rejected, child, parent, "budget",
                            f"max_checks {opts['max_checks']} reached before this pair was checked")
                else:
                    unchecked_weak += 1
                    partly_checked.add(k)
                continue
            outcome = _judge(cand, meter.memo[cand.pair], opts, rejected, min_ratio, min_matched)
            if outcome == "empty":
                empty.add(k)
            elif outcome == "few":
                few.setdefault(k, []).append(cand)
            elif outcome == "accepted":
                accepted.append(cand)
                if cand.kind in ("strong", "part"):
                    settled.setdefault(k, cand)
    if unchecked_weak:
        notes.append(f"max_checks reached: {unchecked_weak} value-only pair(s) were not checked")

    # ------------------------------------------------- weak evidence, for a reviewer
    # Measured last, with what is left of the budget, and never put in `relationships`.
    review_out: List[_Cand] = []
    if reviews:
        want = []
        for k in sorted(reviews):
            child, (_, measure) = reviews[k][0], reviews[k][1]
            want += [(child.table, child.name, p.table, p.name) for p in measure]
        want = [p for p in dict.fromkeys(want) if p not in meter.memo]
        room = meter.left()
        if len(want) > room:
            notes.append(f"max_checks reached: {len(want) - room} check(s) of low-cardinality columns "
                         "against small lookup tables were not made")
        meter.run(want[:room])
    ambiguous: List[Tuple[float, str, str, _Cand]] = []
    for k in sorted(reviews):
        child, (possible, measure), reason, detail, looks_like_ref = reviews[k]
        if not measure:
            # several lookups keyed 1, 2, 3 ... may hold every value: not measured, listed for a reviewer
            near = sorted(possible, key=lambda p: (tuple(-x for x in _name_nearness(child, p)), p.distinct or 0,
                                                   p.table, p.name))
            best = _Cand(child, near[0], 0.0, "value_only", _RULE_RANK["value_only"], "review")
            best.parent_unique = True
            best.review = "ambiguous_lookup"
            best.alternatives = [f"{p.table}.{p.name}" for p in near[1:1 + AMBIGUOUS_ALT_MAX]]
            more = len(near) - 1 - len(best.alternatives)
            vals = sorted(_int_values(child.known)) if child.family == "int" else []
            shown = (f" ({vals[0]}..{vals[-1]})" if len(vals) >= 2 else "") if vals else ""
            best.review_detail = (f"{child.distinct} distinct value(s){shown} and no name evidence: {len(near)} small "
                                  "lookup tables keyed 1, 2, 3 ... may hold them all, so the values tell them apart "
                                  "no better than a guess and none was measured; nearest by name first"
                                  + (f" ({more} more not listed)" if more > 0 else "") + "; for a reviewer")
            ambiguous.append((tuple(-x for x in _name_nearness(child, near[0])), child.table, child.name, best))
            continue
        fits = []
        for p in measure:
            res = meter.memo.get((child.table, child.name, p.table, p.name))
            try:
                sampled, matched, ratio, pu = _reading(res) if res is not None else (0, 0, 0.0, None)
            except Exception:
                continue
            if sampled >= 1 and ratio >= FULL_RATIO and pu is not False:
                cand = _Cand(child, p, 0.0, "value_only", _RULE_RANK["value_only"], "review")
                cand.sampled, cand.matched, cand.ratio = sampled, matched, ratio
                cand.parent_unique = True if pu is None else pu
                fits.append(cand)
        if not fits:
            # The lookups keyed otherwise than 1, 2, 3 ... were measured first and none holds every value; the
            # lookups keyed 1, 2, 3 ... that may hold them were not measured. Rejecting the column here dropped a
            # reference whose lookup does hold every value (1.6.0): one such lookup left is measured now and, if it
            # holds them all, goes to the reviewer; several are listed unmeasured (`ambiguous_lookup`).
            serial = [p for p in possible if p not in measure and _dense_serial(p)]
            if len(serial) == 1:
                pair = (child.table, child.name, serial[0].table, serial[0].name)
                if pair not in meter.memo and meter.left() > 0:
                    meter.run([pair])
                res = meter.memo.get(pair)
                try:
                    sampled, matched, ratio, pu = _reading(res) if res is not None else (0, 0, 0.0, None)
                except Exception:
                    sampled, matched, ratio, pu = 0, 0, 0.0, None
                if sampled >= 1 and ratio >= FULL_RATIO and pu is not False:
                    cand = _Cand(child, serial[0], 0.0, "value_only", _RULE_RANK["value_only"], "review")
                    cand.sampled, cand.matched, cand.ratio = sampled, matched, ratio
                    cand.parent_unique = True if pu is None else pu
                    fits.append(cand)
                    measure = list(measure) + serial
            elif len(serial) > 1:
                near = sorted(serial, key=lambda p: (tuple(-x for x in _name_nearness(child, p)), p.distinct or 0,
                                                     p.table, p.name))
                best = _Cand(child, near[0], 0.0, "value_only", _RULE_RANK["value_only"], "review")
                best.parent_unique = True
                best.review = "ambiguous_lookup"
                best.alternatives = [f"{p.table}.{p.name}" for p in near[1:1 + AMBIGUOUS_ALT_MAX]]
                more = len(near) - 1 - len(best.alternatives)
                checked = ", ".join(f"{p.table}.{p.name}" for p in measure)
                best.review_detail = (f"{child.distinct} distinct value(s) and no name evidence: not every value is in "
                                      f"{checked} (measured); {len(near)} small lookup tables keyed 1, 2, 3 ... may hold "
                                      "them all, so the values tell them apart no better than a guess and none of "
                                      "those was measured; nearest by name first"
                                      + (f" ({more} more not listed)" if more > 0 else "") + "; for a reviewer")
                ambiguous.append((tuple(-x for x in _name_nearness(child, near[0])), child.table, child.name, best))
                continue
        if not fits:
            if looks_like_ref:
                _reject(rejected, child, None, reason, detail)
            continue
        best = fits[0]
        others = [c.parent for c in fits[1:]] + [p for p in possible if p not in measure]
        best.review = "low_cardinality"
        best.alternatives = [f"{p.table}.{p.name}" for p in others]
        lookup = "the only small lookup table that holds them" if not others else "a small lookup table"
        best.review_detail = (f"{child.distinct} distinct value(s) and no name evidence: every value is in "
                              f"{best.parent.table}.{best.parent.name}, {lookup}; values alone, for a reviewer")
        review_out.append(best)
    ambiguous.sort(key=lambda a: a[:3])
    review_out.extend(a[3] for a in ambiguous[:AMBIGUOUS_MAX])
    if len(ambiguous) > AMBIGUOUS_MAX:
        notes.append(f"{len(ambiguous) - AMBIGUOUS_MAX} more low-cardinality column(s) fit several small lookup "
                     f"tables keyed 1, 2, 3 ...; not listed (at most {AMBIGUOUS_MAX} ambiguous_lookup entries)")
    held_children = {(c.child.table, c.child.name) for c in accepted}
    for k in sorted(few):
        if k in held_children:
            continue
        cands = sorted(few[k], key=lambda c: (-c.score, -c.rank, c.vrank, c.parent.table, c.parent.name))
        best = cands[0]
        best.review = "tiny_table"
        best.alternatives = [f"{c.parent.table}.{c.parent.name}" for c in cands[1:]]
        best.review_detail = (f"its table has {best.child.rows} row(s): a weak name ({best.rule}) and "
                              f"{best.sampled} value held in {best.parent.table}.{best.parent.name} prove "
                              "little; for a reviewer")
        review_out.append(best)

    # ------------------------------------------------------- extension tables
    # E.c -> T.k accepted, E.c unique in E and named after T: E.c is a 1:1 copy of T.k
    # (an extension table such as T_details keyed by T's key). Where a child could point
    # at both, T.k is the parent. (T.k -> E.c itself is settled by reverse_of below.)
    copies: Dict[int, _Cand] = {}
    for cand in sorted(accepted, key=lambda c: (c.child.table, c.child.name) + c.best_key()):
        c, p = cand.child, cand.parent
        if c.table == p.table or not p.keylike or not (c.key or (c.unique and (c.distinct or 0) >= 2)):
            continue
        if cand.rule.replace("abbrev:", "") in ("table_key", "table_suffix", "table_token"):
            copies.setdefault(id(c), cand)
    # Each the copy of the other (the same key values both ways): only one of them is the base
    # table, so only the other is an extension — never both, which would reject every reference.
    for cid in sorted(copies, key=lambda i: copies[i].pair):
        cand = copies.get(cid)
        back = copies.get(id(cand.parent)) if cand is not None else None
        if cand is None or back is None or back.parent is not cand.child:
            continue
        base = prefer.base({cand.child.table: cand.child, cand.parent.table: cand.parent})
        not_a_copy = cand if base == cand.child.table else back
        del copies[id(not_a_copy.child)]
    # weaker names never measured because a stronger one held (an extension table's key, when
    # that is what the weaker one is)
    for k in sorted(settled):
        held = settled[k]
        for tier in plans[k][step[k]:]:
            for cand in tier:
                via = copies.get(id(cand.parent))
                if via is not None and via.parent is held.parent:
                    _reject(rejected, cand.child, cand.parent, "extension_of",
                            f"{cand.parent.table}.{cand.parent.name} is a 1:1 copy of "
                            f"{via.parent.table}.{via.parent.name} (an extension table); that key is the parent")
                else:
                    _reject(rejected, cand.child, cand.parent, "weaker_than",
                            f"{held.parent.table}.{held.parent.name} holds with stronger name evidence "
                            f"({held.rule}); not measured")
    by_child: Dict[Tuple[str, str], List[_Cand]] = {}
    for cand in accepted:
        by_child.setdefault((cand.child.table, cand.child.name), []).append(cand)
    for key in list(by_child):
        cands = by_child[key]
        here = {id(c.parent): c for c in cands}
        keep = []
        for cand in cands:
            via = copies.get(id(cand.parent))
            base = here.get(id(via.parent)) if via is not None and via.parent is not cand.child else None
            if base is not None and (base.score, base.rank) >= (cand.score, cand.rank):
                _reject(rejected, cand.child, cand.parent, "extension_of",
                        f"{cand.parent.table}.{cand.parent.name} is a 1:1 copy of "
                        f"{via.parent.table}.{via.parent.name} (an extension table); that key is the parent")
            else:
                keep.append(cand)
        if keep and keep[0].kind not in ("strong", "part") and key in partly_checked:
            # value-only: a winner is only a winner against every candidate
            for cand in keep:
                _reject(rejected, cand.child, cand.parent, "budget",
                        f"max_checks {opts['max_checks']} reached before the other candidates of this "
                        "column were checked; value overlap alone cannot pick one")
            keep = []
        if keep:
            by_child[key] = keep
        else:
            del by_child[key]

    # ------------------------------------------------------------- selection
    decisions: Dict[Tuple[str, str], Optional[_Cand]] = {}
    if llm is not None:
        items = [(cands[0].child, sorted(cands, key=lambda c: (-c.ratio, c.parent.table, c.parent.name)))
                 for key, cands in sorted(by_child.items()) if cands[0].kind not in ("strong", "part")]
        if items:
            decisions = _ask_llm(llm, items, labels, notes)

    chosen: List[_Cand] = []
    # weak names (role_part, name_key) that fit several parents equally: settled once the other links
    # are known — a parent key that is itself a reference to another of them gives way to that one
    deferred: List[Tuple[_Col, List[_Cand], List[_Cand]]] = []
    for key in sorted(by_child):
        cands = by_child[key]
        child = cands[0].child
        if cands[0].kind in ("strong", "part"):
            cands.sort(key=lambda c: c.best_key())
            best = cands[0]
            tied = [c for c in cands if c.kind == "part" and (c.score, c.rank) == (best.score, best.rank)]
            if best.kind == "part" and len(tied) > 1:
                deferred.append((child, cands, tied))
                continue
            for other in cands[1:]:
                _reject(rejected, child, other.parent, "weaker_than",
                        f"{best.label()} preferred over {other.label()}")
            chosen.append(best)
            continue
        if key in decisions:
            pick = decisions[key]
            if pick is None:
                for other in cands:
                    _reject(rejected, child, other.parent, "llm_declined", "the LLM chose none of the candidates")
                continue
            pick.llm = True
            for other in cands:
                if other is not pick:
                    _reject(rejected, child, other.parent, "weaker_than", f"the LLM chose {pick.label()}")
            chosen.append(pick)
            continue
        cands.sort(key=lambda c: (-c.ratio, -c.score, -c.matched, c.parent.table, c.parent.name))
        best = cands[0]
        if len(cands) > 1 and best.ratio - cands[1].ratio < AMBIGUITY_MARGIN:
            tied = [c for c in cands if best.ratio - c.ratio < AMBIGUITY_MARGIN]
            names = ", ".join(f"{c.parent.table}.{c.parent.name}" for c in tied)
            for other in cands:
                if other in tied:
                    _reject(rejected, child, other.parent, "ambiguous",
                            f"value-only evidence fits several parents equally: {names}")
                else:
                    _reject(rejected, child, other.parent, "weaker_than", f"{best.label()} fits better")
            continue
        for other in cands[1:]:
            _reject(rejected, child, other.parent, "weaker_than", f"{best.label()} fits better")
        chosen.append(best)

    # A.x -> B.y and B.y -> A.x both accepted: keep the better direction.
    index_ = {c.pair: c for c in chosen}
    dropped = set()
    for c in sorted(chosen, key=lambda x: (x.child.table, x.child.name)):
        rev = index_.get((c.parent.table, c.parent.name, c.child.table, c.child.name))
        if rev is None or id(c) in dropped or id(rev) in dropped:
            continue
        if c.strength()[:4] == rev.strength()[:4]:
            # just as strong both ways (a 1:1 pair named after each other): the base table is
            # the parent, the other its extension or copy
            base = prefer.base({c.child.table: c.child, rev.child.table: rev.child})
            loser = c if c.child.table == base else rev
        else:
            loser = rev if c.strength() >= rev.strength() else c
        winner = c if loser is rev else rev
        dropped.add(id(loser))
        _reject(rejected, loser.child, loser.parent, "reverse_of",
                f"the opposite direction {winner.child.table}.{winner.child.name} -> "
                f"{winner.parent.table}.{winner.parent.name} has stronger evidence")
    chosen = [c for c in chosen if id(c) not in dropped]

    # A weak name fitting several parents equally (signon.username: account.userid and profile.userid):
    # when every other one is itself a reference to one of them (profile.userid -> account.userid), that
    # one — the root — is the parent; otherwise the column is ambiguous.
    links = {(c.child.table, c.child.name, c.parent.table, c.parent.name) for c in chosen}
    for child, cands, tied in deferred:
        roots = [c for c in tied if not any((c.parent.table, c.parent.name, o.parent.table, o.parent.name) in links
                                            for o in tied if o is not c)]
        root = roots[0] if len(roots) == 1 else None
        if root is not None and all((o.parent.table, o.parent.name, root.parent.table, root.parent.name) in links
                                    for o in tied if o is not root) \
                and (root.parent.table, root.parent.name, child.table, child.name) not in links:
            for other in cands:
                if other is root:
                    continue
                why = (f"{other.parent.table}.{other.parent.name} is itself a reference to "
                       f"{root.parent.table}.{root.parent.name}; that key is the parent" if other in tied
                       else f"{root.label()} preferred over {other.label()}")
                _reject(rejected, child, other.parent, "weaker_than", why)
            chosen.append(root)
            continue
        names = ", ".join(f"{c.parent.table}.{c.parent.name}" for c in tied)
        for other in cands:
            _reject(rejected, child, other.parent, "ambiguous" if other in tied else "weaker_than",
                    f"part of the name fits several parents equally: {names}")

    # --------------------------------------------- columns without any value
    # Strong name evidence, the same type, and nothing to measure (the column, or its whole
    # table, holds no value): suggested as unverified, at low confidence, for a reviewer —
    # in a list of their own, since every entry of `relationships` was measured.
    unverified: List[_Cand] = []
    for key in sorted(set(empty) | set(no_rows)):
        child = named[key][0].child
        own_key = child.key or child.keylike or child.provisional
        # the same type; and a table's own key only where its name is the parent's key (1:1)
        cands = [c for c in named.get(key, ()) if c.child.family == c.parent.family
                 and (not own_key or c.rule.replace("abbrev:", "") in ("table_key", "table_suffix", "same_key"))
                 and not (isinstance(meter.memo.get(c.pair), dict)
                          and meter.memo[c.pair].get("parent_unique") is False)]  # measured: not a key
        if not cands:
            _reject(rejected, child, None, "no_values",
                    "no non-null value to test, and no name match that stands without one "
                    "(the same type; a table's own key only when named as the parent's key)")
            continue
        cands.sort(key=lambda c: (-c.score, -c.rank, -int(c.parent.key), int(c.parent.provisional),
                                  c.parent.table, c.parent.name))
        best = cands[0]
        tied = [c for c in cands if (c.score, c.rank, c.parent.key, c.parent.provisional)
                == (best.score, best.rank, best.parent.key, best.parent.provisional)]
        what = "its table has no rows" if child.rows == 0 else "no non-null value in the column"
        if len(tied) > 1:
            names = ", ".join(f"{c.parent.table}.{c.parent.name}" for c in tied)
            for other in cands:
                _reject(rejected, child, other.parent, "ambiguous" if other in tied else "weaker_than",
                        f"{what}, and the name fits several parents equally: {names}")
            continue
        best.unverified = True
        for other in cands[1:]:
            _reject(rejected, child, other.parent, "weaker_than",
                    f"{what}; the name fits {best.parent.table}.{best.parent.name} better")
        unverified.append(best)

    # ------------------------------------------------------ composite references
    # 2-3 columns pointing at a composite key, measured last with what is left of the budget. A single
    # column that is only a part of an accepted one is not suggested on its own as well.
    tuple_fn = overlap_tuple if overlap_tuple is not None else (
        getattr(overlap, "tuple", None) or getattr(overlap, "overlap_tuple", None))
    live_tables = sorted(t for t in by_table if t not in roles)
    comps, comp_review, comp_keys = _composites(live_tables, by_table, row_ids, parents, meter,
                                                tuple_fn if callable(tuple_fn) else None, opts, notes, prefer)
    parts_of: Dict[Tuple[str, str], List[_Comp]] = {}
    for comp in comps:
        for c in comp.cols:
            parts_of.setdefault((c.table, c.name), []).append(comp)

    def composite_part(c: _Cand) -> Optional[_Comp]:
        """The accepted composite this single link is only a part of: one to the same parent table, or
        any one when the link's own name evidence is weak (values, a role)."""
        for comp in parts_of.get((c.child.table, c.child.name), ()):
            if c.parent.table == comp.parent or c.kind not in ("strong",) or c.review:
                return comp
        return None

    def drop_parts(cands: List[_Cand]) -> List[_Cand]:
        kept: List[_Cand] = []
        for c in cands:
            comp = composite_part(c)
            if comp is None:
                kept.append(c)
                continue
            _reject(rejected, c.child, c.parent, "composite_part",
                    f"{c.child.name} is a part of {c.child.table}.({', '.join(x.name for x in comp.cols)}) -> "
                    f"{comp.label()}; not suggested on its own")
        return kept

    chosen = drop_parts(chosen)
    review_out = drop_parts(review_out)

    # ---------------------------------------------------------------- output
    groups: Dict[Tuple[str, str], List[_Cand]] = {}
    for c in chosen + unverified + review_out:
        groups.setdefault((c.child.table, c.parent.table), []).append(c)
    primary_ids = set()
    for members in groups.values():
        members.sort(key=lambda x: (0 if _names_parent_key(x) else 1, x.unverified, x.review is not None,
                                    x.child.name))
        primary_ids.add(id(members[0]))

    relationships, unverified_out = [], []
    for c in sorted(chosen + unverified + review_out, key=lambda x: (x.child.table, x.child.name)):
        one_to_one = bool(c.child.unique) and (c.child.distinct or 0) >= 2 and not c.unverified
        if c.child.unique is None and c.child.key and not c.unverified:
            one_to_one = True
        share = c.child.share
        sparse = share is not None and share < SPARSE_SHARE and not c.unverified
        if c.unverified:
            conf = round(UNVERIFIED_FACTOR * (0.5 + 0.5 * c.score), 3)
        elif c.review == "ambiguous_lookup":
            conf = AMBIGUOUS_CONF
        elif c.review:
            conf = REVIEW_ALT_CONF if c.alternatives else REVIEW_CONF
        else:
            conf = _confidence(c.score, c.ratio, c.sampled, c.llm, SPARSE_FACTOR if sparse else 1.0)
        evidence = {
            "name_rule": c.rule,
            "name_score": round(c.score, 3),
            "sampled": c.sampled,
            "matched": c.matched,
            "ratio": round(c.ratio, 4),
            "parent_unique": c.parent_unique if not c.unverified else bool(c.parent.unique),
            "llm": c.llm,
            "name_parts": list(c.child.parts),
            "role": c.child.role,
            "unverified": c.unverified,
            "sparse": sparse,
        }
        if share is not None:
            evidence["non_null_share"] = round(share, 4)
        if c.unverified:
            evidence["detail"] = ("the table has no rows" if c.child.rows == 0 else
                                  "the column holds no value") + "; suggested by name and type only, not checked"
        elif c.review:
            evidence["review"] = c.review
            evidence["detail"] = c.review_detail
            if c.alternatives:
                evidence["alternatives"] = list(c.alternatives)
        elif sparse:
            evidence["detail"] = (f"a sparse column: {round(100 * share, 1)}% of the sampled rows hold a value; "
                                  "checked on its non-null values")
        (unverified_out if c.unverified or c.review else relationships).append({
            "child_table": c.child.table,
            "child_column": c.child.name,
            "parent_table": c.parent.table,
            "parent_column": c.parent.name,
            "cardinality": "1:1" if one_to_one else "N:1",
            "confidence": conf,
            "suggested_name": _suggested(c.child, c.parent.table),
            "primary": id(c) in primary_ids,
            "evidence": evidence,
        })

    junctions = _junctions(chosen, by_table, existing_children, existing_pairs, vocab)
    in_junction = {j["table"] for j in junctions}
    extends: Dict[str, str] = {}
    for c in sorted(chosen, key=lambda x: (x.child.table, x.child.name)):
        if copies.get(id(c.child)) is c and c.child.keylike:
            extends.setdefault(c.child.table, c.parent.table)
    table_info = {}
    for t in sorted(by_table):
        r = roles.get(t) or {}
        table_info[t] = {
            "kind": r.get("kind", "table"),
            "archive_of": r.get("of") if r.get("kind") == "archive" else None,
            "view_of": r.get("of") if r.get("kind") == "view" else None,
            "extension_of": extends.get(t),
            "junction": t in in_junction,
            "name_parts": _name_parts(t, vocab),
            "mirror": bool(r.get("mirror")),
            "key_candidates": _key_candidates(by_table[t], vocab.words),
        }
    rejected.sort(key=lambda r: (r["child_table"], r["child_column"] or "", r["parent_table"] or "",
                                 r["parent_column"] or "", r["reason"], r["detail"]))
    return {
        "relationships": relationships,
        "unverified": unverified_out,
        "composites": _composite_entries(comps, comp_keys, vocab),
        "composite_review": _composite_entries(comp_review, comp_keys, vocab),
        "junctions": junctions,
        "rejected": rejected,
        "checks": meter.checks,
        "rounds": meter.rounds,
        "notes": notes,
        "tables": table_info,
    }


def _judge(cand: _Cand, res: Any, opts: Dict[str, Any], rejected: List[Dict[str, Any]],
           min_ratio: float, min_matched: int) -> str:
    """One measured pair: "accepted", "empty" (the child column holds no value), "few" (a weak
    name in a tiny table holding its one value: for a reviewer, nothing recorded), or a rejection
    (recorded) — "rejected"."""
    child, parent = cand.child, cand.parent
    try:
        sampled, matched, ratio, pu = _reading(res)
    except Exception as exc:
        _reject(rejected, child, parent, "overlap_error", f"{type(exc).__name__}: {str(exc)[:200]}")
        return "rejected"
    cand.sampled, cand.matched, cand.ratio = sampled, matched, ratio
    cand.parent_unique = pu if pu is not None else bool(parent.unique if parent.unique is not None else parent.key)
    if pu is False:
        _reject(rejected, child, parent, "parent_not_unique", "overlap check found duplicate parent values")
        return "rejected"
    if sampled <= 0:
        if cand.kind == "strong" and child.unknown_values:
            return "empty"
        _reject(rejected, child, parent, "no_values", "no non-null child values to test")
        return "rejected"
    if cand.kind == "value" and child.distinct is None:
        if sampled <= opts["low_card_max"]:
            _reject(rejected, child, parent, "low_cardinality",
                    f"{sampled} distinct value(s) tested <= low_card_max {opts['low_card_max']}")
            return "rejected"
        if sampled < opts["value_only_min_distinct"]:
            _reject(rejected, child, parent, "value_only_low_distinct",
                    f"{sampled} distinct value(s) tested < value_only_min_distinct "
                    f"{opts['value_only_min_distinct']}")
            return "rejected"
    if cand.kind in ("part", "code"):
        if sampled < 2 and ratio >= FULL_RATIO and child.rows is not None and child.rows <= TINY_ROWS:
            return "few"  # a table of a row or three: a weak name and one value held — for a reviewer
        if sampled < 2:
            _reject(rejected, child, parent, "too_few_matches",
                    f"{sampled} distinct value(s) tested; a weak name or a code-like value needs 2 or more")
            return "rejected"
        if ratio < FULL_RATIO:
            _reject(rejected, child, parent, "low_overlap",
                    f"matched {matched}/{sampled} = {ratio:.2f}; a weak name or a code-like value needs every value")
            return "rejected"
    if ratio < min_ratio:
        _reject(rejected, child, parent, "low_overlap",
                f"matched {matched}/{sampled} = {ratio:.2f} < min_ratio {min_ratio:.2f}")
        return "rejected"
    need = min_matched if sampled >= min_matched else sampled
    if matched < need:
        _reject(rejected, child, parent, "too_few_matches", f"matched {matched} < required {need}")
        return "rejected"
    return "accepted"


def _names_parent_key(c: _Cand) -> bool:
    """The child column is named exactly like the parent key or ``<parent>_<key>``."""
    return c.child.canon == c.parent.canon or c.child.canon == c.parent.table_canon + c.parent.canon


def _is_audit(col: _Col) -> bool:
    return col.audit or (bool(col.sing) and col.sing[0] in AUDIT_FIRST)
def _junctions(chosen: List[_Cand], by_table: Dict[str, List[_Col]],
               existing_children: Dict[Tuple[str, str], List[Tuple[str, str]]],
               existing_pairs: Iterable[Tuple[str, str, str, str]],
               vocab: Optional[_Vocab] = None) -> List[Dict[str, Any]]:
    """Tables whose rows mostly connect >= 2 different parents, with at most two other
    non-key columns. Declared relationships of the table count as links too (a table may
    mix declared and inferred FKs), but at least one link must be newly inferred. Audit
    columns (created_*, updated_*, ...) are not counted, and a table that is itself the
    parent of a relationship is an entity, not a junction."""
    out = []
    by_child_table: Dict[str, List[Tuple[str, str, str]]] = {}
    for c in chosen:
        by_child_table.setdefault(c.child.table, []).append((c.child.name, c.parent.table, c.parent.name))
    referenced = {c.parent.ltable for c in chosen} | {p[2] for p in existing_pairs}
    for table in sorted(by_child_table):
        if table.lower() in referenced:
            continue
        links = list(by_child_table[table])
        for col in by_table.get(table, ()):
            for pt, pc in existing_children.get((col.ltable, col.lname), ()):
                links.append((col.name, pt, pc))
        if len({lk[1].lower() for lk in links}) < 2:
            continue
        used = {lk[0].lower() for lk in links}
        payload = [c for c in by_table.get(table, ()) if c.lname not in used and not c.key and not _is_audit(c)]
        if len(payload) > 2:
            continue
        out.append({
            "table": table,
            "links": [list(lk) for lk in sorted(set(links))],
            "suggested_name": "_".join(_name_parts(table, vocab) if vocab else _table_tokens(table)).upper()
                              or _short_table(table).upper(),
        })
    return out
