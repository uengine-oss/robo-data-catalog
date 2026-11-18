"""배포 구성의 능력 — 기동 때 한 번 확인하고 고정한다 (reports/dual-variation/DESIGN.md §4.4).

공유 코드는 구성 이름으로 분기하지 않고 여기의 능력으로 분기한다(``source.kind`` 등).

확인(읽기만, 아무것도 만들지 않는다):
- 그래프(Bolt, ``NEO4J_*``)의 서버 에이전트 문자열 — ``ontolog`` 가 있으면 Ontological, ``age-bolt`` 가 있으면
  Apache AGE(우리 Bolt 게이트웨이), 아니면 Neo4j.
- Ontological 이면 패브릭 문장(``SHOW DATASOURCES``)과 원천 SQL(``QUERY FABRIC SELECT 1``)이 되는지.
- AGE 이면 패브릭 서비스 og-fabric(``DATA_FABRIC_URL``)의 ``GET /api/capabilities`` — ``kind: service`` 여야 한다.
- Neo4j 이면 robo-data-fabric(``DATA_FABRIC_URL``)의 ``GET /api/query/status``.

``DEPLOY_VARIANT`` 와 실제가 다르면 **기동을 멈춘다** — 잘못 고른 구성은 오류가 아니라 0행으로 나타나기 때문이다.
확인에 실패해도 지원 기능이 적은 쪽으로 조용히 넘어가지 않는다.
"""
from __future__ import annotations

import asyncio
import logging
from dataclasses import asdict, dataclass, field
from typing import Any, Optional

from shared.config.settings import CATALOG_SETTINGS

logger = logging.getLogger(__name__)

ONTOLOGICAL = "ontological"
NEO4J_MINDSDB = "neo4j-mindsdb"
AGE_FABRIC = "age-fabric"


class DeploymentMismatch(RuntimeError):
    """설정한 구성과 붙은 엔진이 다르다, 또는 확인할 수 없다 — 기동을 멈춘다."""


@dataclass(frozen=True)
class GraphCaps:
    engine: str                      # "ontological" | "neo4j" | "age"
    agent: str = ""
    virtual_nodes: bool = False
    time_travel: bool = False


@dataclass(frozen=True)
class SourceCaps:
    kind: str                        # "fabric" (Bolt 패브릭 문장) | "mindsdb" (robo-data-fabric SQL over HTTP)
                                     # | "service" (og-fabric SQL over HTTP, 방언 PostgreSQL)
    available: bool = False
    dialect: str = "postgres"        # fabric: 언제나 PostgreSQL(FDW 뒤). mindsdb: 데이터소스마다(원천 방언)
    per_datasource_dialect: bool = False
    relation_kind: bool = False      # 원천이 표/뷰를 구별해 알려 주는가(G5)
    max_rows: int = 1000


@dataclass(frozen=True)
class Capabilities:
    variant: str
    graph: GraphCaps
    source: SourceCaps
    stats: dict = field(default_factory=dict)
    probed: bool = True
    notes: tuple = ()

    def as_dict(self) -> dict[str, Any]:
        out = asdict(self)
        out["notes"] = list(self.notes)
        return out


def _ontological_caps(available: bool, agent: str = "", probed: bool = True, notes=()) -> Capabilities:
    return Capabilities(
        variant=ONTOLOGICAL,
        graph=GraphCaps(engine="ontological", agent=agent, virtual_nodes=True, time_travel=True),
        # SHOW TABLES 는 원천 뷰를 표로 보여 준다(kind 칸이 없다) — 엔진 쪽 일(G5).
        source=SourceCaps(kind="fabric", available=available, dialect="postgres", relation_kind=False),
        stats={"kind": "fabric"}, probed=probed, notes=tuple(notes),
    )


def _neo4j_caps(available: bool, agent: str = "", probed: bool = True, notes=()) -> Capabilities:
    return Capabilities(
        variant=NEO4J_MINDSDB,
        graph=GraphCaps(engine="neo4j", agent=agent, virtual_nodes=False, time_travel=False),
        source=SourceCaps(kind="mindsdb", available=available, dialect="postgres",
                          per_datasource_dialect=True, relation_kind=True),
        stats={"kind": "sql"}, probed=probed, notes=tuple(notes),
    )


def _age_fabric_caps(available: bool, agent: str = "", probed: bool = True, notes=()) -> Capabilities:
    return Capabilities(
        variant=AGE_FABRIC,
        # 그래프 엔진이 FDW 행을 노드로 보여 주지 않는다(가상 노드 클래스가 없다는 뜻이 아니다, FABRIC-SPLIT 3.1).
        graph=GraphCaps(engine="age", agent=agent, virtual_nodes=False, time_travel=False),
        # og-fabric: FDW 뒤 PostgreSQL 한 방언, 원천의 테이블 종류는 GET /api/datasources/{ds}/tables 의 kind.
        source=SourceCaps(kind="service", available=available, dialect="postgres",
                          per_datasource_dialect=False, relation_kind=True),
        stats={"kind": "sql"}, probed=probed, notes=tuple(notes),
    )


def is_age_agent(agent: str) -> bool:
    """우리 Bolt 게이트웨이의 AGE 백엔드 꼬리표(``Neo4j/4.4.0 (age-bolt/<판>)``)."""
    return "age-bolt" in (agent or "").lower()


def unprobed(variant: str) -> Capabilities:
    """확인을 끈 기동(``DEPLOY_PROBE=false``): 설정한 구성의 능력을 그대로 믿는다."""
    if variant == ONTOLOGICAL:
        return _ontological_caps(True, probed=False)
    if variant == NEO4J_MINDSDB:
        return _neo4j_caps(True, probed=False)
    if variant == AGE_FABRIC:
        return _age_fabric_caps(True, probed=False)
    raise DeploymentMismatch("DEPLOY_VARIANT=auto needs the start-up probe (DEPLOY_PROBE=true)")


_CURRENT: Optional[Capabilities] = None


def current() -> Capabilities:
    """기동 때 정한 능력. 아직 확인 전이면(단위 시험 등) 설정한 구성을 그대로 쓴다."""
    global _CURRENT
    if _CURRENT is None:
        variant = CATALOG_SETTINGS.deployment.variant
        _CURRENT = unprobed(ONTOLOGICAL if variant == "auto" else variant)
    return _CURRENT


def set_current(caps: Optional[Capabilities]) -> None:
    global _CURRENT
    _CURRENT = caps


async def _graph_agent() -> str:
    from neo4j import AsyncGraphDatabase

    cfg = CATALOG_SETTINGS.graph_database
    driver = AsyncGraphDatabase.driver(cfg.uri, auth=(cfg.user, cfg.password))
    try:
        info = await driver.get_server_info()
        return str(getattr(info, "agent", "") or "")
    finally:
        await driver.close()


async def _fabric_statements_work() -> tuple[bool, list[str]]:
    from integrations.fabric_statements import fabric_connection, run_statement

    notes = []
    conn = fabric_connection()
    try:
        await run_statement(conn, "SHOW DATASOURCES")
    except Exception as exc:  # noqa: BLE001 — reported, then the start-up stops
        return False, [f"SHOW DATASOURCES failed: {type(exc).__name__}"]
    try:
        await run_statement(conn, "QUERY FABRIC SELECT 1 AS one")
    except Exception as exc:  # noqa: BLE001
        notes.append(f"QUERY FABRIC is not available ({type(exc).__name__}): samples need engine patch 0010")
    return True, notes


async def _mindsdb_fabric_connected() -> bool:
    import aiohttp

    url = CATALOG_SETTINGS.metadata_enrichment.data_fabric_url
    if not url:
        return False
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(url.rstrip("/") + "/api/query/status",
                                   timeout=aiohttp.ClientTimeout(total=10)) as response:
                if response.status != 200:
                    return False
                body = await response.json()
                return bool(body.get("connected") or body.get("mindsdb_connected"))
    except Exception:  # noqa: BLE001 — a boolean probe
        return False


async def _service_fabric_capabilities() -> tuple[Optional[dict], str]:
    """og-fabric 의 ``GET /api/capabilities`` (``DATA_FABRIC_TOKEN`` 을 Bearer 로). (답, 못 읽은 이유).

    401·403 은 토큰이 틀린 것이고 404 는 og-fabric 이 아닌 것(robo-data-fabric 에는 이 경로가 없다)이라
    DeploymentMismatch 로 기동을 멈춘다. 닿지 않는 것은 (None, 이유)로 돌려준다."""
    import aiohttp

    meta = CATALOG_SETTINGS.metadata_enrichment
    url = meta.data_fabric_url
    if not url:
        raise DeploymentMismatch("DEPLOY_VARIANT=age-fabric reads sources through og-fabric: set DATA_FABRIC_URL")
    headers = {"Authorization": f"Bearer {meta.data_fabric_token}"} if meta.data_fabric_token else {}
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(url.rstrip("/") + "/api/capabilities", headers=headers,
                                   timeout=aiohttp.ClientTimeout(total=10)) as response:
                if response.status in (401, 403):
                    raise DeploymentMismatch(
                        f"og-fabric at DATA_FABRIC_URL refused the token ({response.status}): set DATA_FABRIC_TOKEN "
                        "to the fabric service's OG_FABRIC_SERVICE_TOKEN")
                if response.status == 404:
                    raise DeploymentMismatch(
                        "DATA_FABRIC_URL has no /api/capabilities: it is not og-fabric (robo-data-fabric is for "
                        "variants ontological and neo4j-mindsdb)")
                if response.status != 200:
                    return None, f"og-fabric /api/capabilities answered HTTP {response.status}"
                body = await response.json()
                return (body if isinstance(body, dict) else None), "og-fabric /api/capabilities is not an object"
    except DeploymentMismatch:
        raise
    except Exception as exc:  # noqa: BLE001 — not reachable: reported as unavailable
        return None, f"og-fabric (DATA_FABRIC_URL) is not reachable ({type(exc).__name__})"


async def _age_fabric_probe(agent: str) -> Capabilities:
    if CATALOG_SETTINGS.relationship_inference.fabric_uri:
        raise DeploymentMismatch(
            "the graph is Apache AGE (age-bolt) but ONTOLOGICAL_FABRIC_URI is set: variant age-fabric measures with "
            "SQL through og-fabric (DATA_FABRIC_URL) — unset ONTOLOGICAL_FABRIC_URI")
    body, why = await _service_fabric_capabilities()
    if body is None:
        return _age_fabric_caps(False, agent, notes=[why + ": discovery, samples and relationship inference answer "
                                                      "503 until it is"])
    if body.get("kind") != "service" or body.get("backend") != "og_fabric":
        raise DeploymentMismatch(
            f"DATA_FABRIC_URL answers source kind {body.get('kind')!r} backend {body.get('backend')!r}, not og-fabric's "
            "'service' / 'og_fabric'")
    if body.get("dialect") != "postgres":
        raise DeploymentMismatch(f"og-fabric reports dialect {body.get('dialect')!r}; variant age-fabric needs postgres")
    version = body.get("version") or {}
    notes = [f"og-fabric service {version.get('service', '?')}, extension {version.get('extension', '?')}"]
    available = bool(body.get("available"))
    if not available:
        notes.append("og-fabric reports available: false")
    return _age_fabric_caps(available, agent, notes=notes)


async def probe() -> Capabilities:
    """붙은 엔진을 보고 능력 표를 만든다. 설정과 다르면 DeploymentMismatch."""
    wanted = CATALOG_SETTINGS.deployment.variant
    fabric_uri = CATALOG_SETTINGS.relationship_inference.fabric_uri
    try:
        agent = await asyncio.wait_for(_graph_agent(), timeout=20)
    except Exception as exc:
        raise DeploymentMismatch(
            f"graph store at NEO4J_URI is not reachable ({type(exc).__name__}): cannot tell the deployment variant"
        ) from exc
    if "ontolog" in agent.lower():
        ok, notes = await _fabric_statements_work()
        if not ok:
            raise DeploymentMismatch("the graph is Ontological but its fabric statements fail: " + "; ".join(notes))
        caps = _ontological_caps(True, agent, notes=notes)
    elif is_age_agent(agent):
        caps = await _age_fabric_probe(agent)
    else:
        if fabric_uri:
            raise DeploymentMismatch(
                "the graph is Neo4j but ONTOLOGICAL_FABRIC_URI is set: variant neo4j-mindsdb measures with SQL "
                "through DATA_FABRIC_URL — unset ONTOLOGICAL_FABRIC_URI")
        connected = await _mindsdb_fabric_connected()
        notes = [] if connected else ["robo-data-fabric (DATA_FABRIC_URL) is not connected: discovery, samples "
                                      "and relationship inference answer 503 until it is"]
        caps = _neo4j_caps(connected, agent, notes=notes)
    if wanted != "auto" and wanted != caps.variant:
        raise DeploymentMismatch(
            f"DEPLOY_VARIANT={wanted} but the graph store is {caps.graph.engine} ({agent or 'no agent'}): "
            f"set DEPLOY_VARIANT={caps.variant} or point NEO4J_URI at the intended engine")
    return caps


async def startup() -> Capabilities:
    """FastAPI 기동 훅 — 확인하고 고정한다(실패하면 예외로 기동을 멈춘다)."""
    settings = CATALOG_SETTINGS.deployment
    caps = await probe() if settings.probe else unprobed(settings.variant)
    set_current(caps)
    logger.info("[DEPLOY] variant=%s graph=%s source=%s available=%s probed=%s notes=%s",
                caps.variant, caps.graph.engine, caps.source.kind, caps.source.available, caps.probed,
                "; ".join(caps.notes) or "-")
    return caps
