"""relinfer: relationship (foreign key) inference — one pure core and the adapters that measure for it.

    relinfer.py   the core: standard library only, deterministic; decides which (child column -> parent
                  key) pairs to check, in what order, and which results to believe
    fabric.py     adapter: measures through the Ontological fabric statements over Bolt
                  (SHOW COLUMN STATS / SHOW VALUE OVERLAP) — the preferred path
    suggest.py    the fabric adapter as a command (request JSON on stdin, result JSON on stdout)
    sql.py        adapter: the same measurements in plain SQL, through a query function
                  (robo-data-catalog: robo-data-fabric's /api/query)

robo-data-catalog is the one home of this package (POST /robo/schema/infer-relationships). Ontological
Studio desktop carries a copy of it (resources/relinfer) taken at a pinned catalog commit.
"""

from . import relinfer as _core
from .relinfer import DEFAULT_OPTIONS, __version__, check_options, infer, name_tokens, suggest_name, type_family

__all__ = ["infer", "DEFAULT_OPTIONS", "check_options", "type_family", "name_tokens", "suggest_name", "__version__"]


def __getattr__(name):
    """The core's other names (its tests reach helpers as relinfer.<name>, whichever way it was imported)."""
    try:
        return getattr(_core, name)
    except AttributeError:
        raise AttributeError(f"module 'relinfer' has no attribute {name!r}") from None
