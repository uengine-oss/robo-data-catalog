"""ROBO Data Catalog 환경변수 설정"""

import os
from dataclasses import dataclass, field
from functools import lru_cache
from pathlib import Path
from dotenv import load_dotenv, find_dotenv

# .env 파일 로드 (프로젝트 내부 → 상위 디렉토리 순으로 탐색)
project_root = Path(__file__).resolve().parents[2]
_env_path = project_root / ".env"
if not _env_path.exists():
    _env_path = find_dotenv(usecwd=True)
load_dotenv(dotenv_path=_env_path)


def _strict_bool(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    normalized = raw.strip().lower()
    if normalized not in {"true", "false"}:
        raise ValueError(f"{name} must be true or false")
    return normalized == "true"


def _bounded_int(name: str, default: int, minimum: int, maximum: int) -> int:
    value = int(os.getenv(name, str(default)))
    if not minimum <= value <= maximum:
        raise ValueError(f"{name} must be between {minimum} and {maximum}")
    return value


def _secret(name: str) -> str:
    """``NAME``, or the contents of the file ``NAME_FILE`` names (a docker / k8s secret). Never logged."""
    path = os.getenv(f"{name}_FILE")
    if path:
        return Path(path).read_text(encoding="utf-8").strip()
    return os.getenv(name, "")


def _bounded_float(name: str, default: float, minimum: float, maximum: float) -> float:
    value = float(os.getenv(name, str(default)))
    if not minimum <= value <= maximum:
        raise ValueError(f"{name} must be between {minimum} and {maximum}")
    return value


def _resolve_catalog_base_directory() -> str:
    if os.getenv("DOCKER_COMPOSE_CONTEXT"):
        return os.getenv("DOCKER_COMPOSE_CONTEXT")
    return str(project_root)


def _load_catalog_cors_origins() -> tuple[str, ...]:
    raw = os.getenv(
        "CATALOG_CORS_ORIGINS",
        "http://localhost:3000,http://127.0.0.1:3000,http://localhost:3003,http://127.0.0.1:3003",
    )
    return tuple(origin.strip() for origin in raw.split(",") if origin.strip())


@dataclass(frozen=True)
class CatalogGraphDatabaseSettings:
    uri: str = field(default_factory=lambda: os.getenv("NEO4J_URI", "bolt://127.0.0.1:7687"))
    user: str = field(default_factory=lambda: os.getenv("NEO4J_USER", "neo4j"))
    password: str = field(default_factory=lambda: os.getenv("NEO4J_PASSWORD", "neo4j"))
    database: str = field(default_factory=lambda: os.getenv("NEO4J_DATABASE", "neo4j"))

    def __post_init__(self) -> None:
        if self.database.lower() == "system":
            raise ValueError("NEO4J_DATABASE cannot be system")


@dataclass(frozen=True)
class CatalogLlmSettings:
    api_key: str = field(default_factory=lambda: os.getenv("LLM_API_KEY") or os.getenv("OPENAI_API_KEY", ""))
    api_base: str = field(default_factory=lambda: os.getenv("LLM_API_BASE", "").rstrip("/"))
    model: str = field(default_factory=lambda: os.getenv("LLM_MODEL", "gpt-4.1"))
    max_completion_tokens: int = field(
        default_factory=lambda: _bounded_int("LLM_MAX_COMPLETION_TOKENS", 4096, 1, 1_000_000)
    )
    embedding_model: str = field(default_factory=lambda: os.getenv("EMBEDDING_MODEL", "text-embedding-3-small"))


@dataclass(frozen=True)
class CatalogStorageSettings:
    base_dir: str = field(default_factory=_resolve_catalog_base_directory)

    @property
    def data_dir(self) -> str:
        return os.path.join(self.base_dir, "data")


@dataclass(frozen=True)
class MetadataEnrichmentSettings:
    data_fabric_url: str = field(default_factory=lambda: os.getenv("DATA_FABRIC_URL", ""))
    # og-fabric (구성 age-fabric)이 받는 서비스 토큰 — ``Authorization: Bearer``. 비우면 보내지 않는다
    # (robo-data-fabric 은 인증이 없다). ``DATA_FABRIC_TOKEN_FILE`` 로 파일에서 읽을 수 있다.
    data_fabric_token: str = field(default_factory=lambda: _secret("DATA_FABRIC_TOKEN"), repr=False)
    # enrich-metadata 의 FK 단계(relinfer). 끄면 설명만 보완한다.
    fk_inference_enabled: bool = field(default_factory=lambda: _strict_bool("FK_INFERENCE_ENABLED", True))
    fk_concurrency: int = field(default_factory=lambda: _bounded_int("FK_CONCURRENCY", 5, 1, 100))
    timeout_connect: int = field(default_factory=lambda: _bounded_int("METADATA_TIMEOUT_CONNECT", 5, 1, 300))
    timeout_request: int = field(default_factory=lambda: _bounded_int("METADATA_TIMEOUT_REQUEST", 30, 1, 3600))


@dataclass(frozen=True)
class RelationshipInferenceSettings:
    """relinfer(관계·FK 추론) 측정 설정.

    측정 경로는 둘이고 배포 구성의 능력(``capabilities``)이 고른다: 구성 1 은 Ontological 패브릭
    (Bolt 위 SHOW COLUMN STATS / SHOW VALUE OVERLAP), 구성 2 는 robo-data-fabric(DATA_FABRIC_URL)의 SQL.
    ``ONTOLOGICAL_FABRIC_URI`` 를 비우면 구성 1 은 Catalog 의 그래프 연결(NEO4J_*) — 같은 Ontological — 로 잰다.
    """
    fabric_uri: str = field(default_factory=lambda: os.getenv("ONTOLOGICAL_FABRIC_URI", ""))
    fabric_user: str = field(default_factory=lambda: os.getenv("ONTOLOGICAL_FABRIC_USER", "neo4j"))
    fabric_password: str = field(default_factory=lambda: os.getenv("ONTOLOGICAL_FABRIC_PASSWORD", ""))
    fabric_graph: str = field(default_factory=lambda: os.getenv("ONTOLOGICAL_FABRIC_GRAPH", "ontology"))
    workers: int = field(default_factory=lambda: _bounded_int("RELINFER_WORKERS", 4, 1, 32))
    sample_rows: int = field(default_factory=lambda: _bounded_int("RELINFER_SAMPLE_ROWS", 1000, 1, 10_000))
    overlap_sample: int = field(default_factory=lambda: _bounded_int("RELINFER_OVERLAP_SAMPLE", 200, 1, 1000))
    sql_dialect: str = field(default_factory=lambda: os.getenv("RELINFER_SQL_DIALECT", "postgres").strip().lower())
    # robo-data-fabric 의 /api/query 는 한 번에 1,000행까지 돌려준다: SQL 경로의 자식 값 표본 행 수
    sql_child_rows: int = field(default_factory=lambda: _bounded_int("RELINFER_SQL_CHILD_ROWS", 1000, 1, 1000))
    llm_timeout: int = field(default_factory=lambda: _bounded_int("RELINFER_LLM_TIMEOUT", 120, 1, 3600))

    @property
    def fabric_configured(self) -> bool:
        return bool(self.fabric_uri)


VARIANTS = ("ontological", "neo4j-mindsdb", "age-fabric", "auto")


@dataclass(frozen=True)
class DeploymentSettings:
    """어느 배포 구성인지 — ``DEPLOY_VARIANT`` (모든 저장소가 같은 이름을 읽는다).

    - ``ontological`` (기본, 2026-11-15 사용자 결정): Ontological DB 하나가 그래프와 데이터 패브릭을 맡는다.
      원천은 같은 Bolt 위의 패브릭 문장(``SHOW TABLES/COLUMNS``, ``QUERY FABRIC``, ``SHOW COLUMN STATS``)으로만 읽는다.
    - ``neo4j-mindsdb``: Neo4j(그래프) + MindsDB 시절의 robo-data-fabric(``DATA_FABRIC_URL``, SQL 을 HTTP 로).
    - ``age-fabric``: Apache AGE(Bolt 게이트웨이, 꼬리표 ``age-bolt``) + 패브릭 서비스 og-fabric(``DATA_FABRIC_URL``,
      ``DATA_FABRIC_TOKEN``). 원천은 og-fabric 의 HTTP(SQL 방언 PostgreSQL)로만 읽는다. 그래프에는 패브릭 문장이 없다.
    - ``auto``: 기동 때 붙은 엔진을 보고 정한다.

    기동 때 실제 능력을 확인해(``shared/config/capabilities.py``) 설정과 다르면 기동을 멈춘다.
    ``DEPLOY_PROBE=false`` 는 그 확인을 끈다(단위 시험 · 그래프 없이 띄우는 개발용) — 그때 ``auto`` 는 쓸 수 없다.
    """
    variant: str = field(default_factory=lambda: os.getenv("DEPLOY_VARIANT", "ontological").strip().lower())
    probe: bool = field(default_factory=lambda: _strict_bool("DEPLOY_PROBE", True))

    def __post_init__(self) -> None:
        if self.variant not in VARIANTS:
            raise ValueError(f"DEPLOY_VARIANT must be one of {', '.join(VARIANTS)}")


@dataclass(frozen=True)
class CatalogDiscoverySettings:
    snapshot_ttl_seconds: int = field(
        default_factory=lambda: _bounded_int(
            "CATALOG_DISCOVERY_SNAPSHOT_TTL_SECONDS", 900, 30, 86_400,
        )
    )
    snapshot_capacity: int = field(
        default_factory=lambda: _bounded_int(
            "CATALOG_DISCOVERY_SNAPSHOT_CAPACITY", 256, 1, 10_000,
        )
    )


@dataclass(frozen=True)
class CatalogSettings:
    graph_database: CatalogGraphDatabaseSettings = field(default_factory=CatalogGraphDatabaseSettings)
    llm: CatalogLlmSettings = field(default_factory=CatalogLlmSettings)
    storage: CatalogStorageSettings = field(default_factory=CatalogStorageSettings)
    metadata_enrichment: MetadataEnrichmentSettings = field(default_factory=MetadataEnrichmentSettings)
    relationship_inference: RelationshipInferenceSettings = field(default_factory=RelationshipInferenceSettings)
    discovery: CatalogDiscoverySettings = field(default_factory=CatalogDiscoverySettings)
    deployment: DeploymentSettings = field(default_factory=DeploymentSettings)

    version: str = "2.0.0"
    api_prefix: str = "/robo"
    host: str = field(default_factory=lambda: os.getenv("HOST", "0.0.0.0"))
    port: int = field(default_factory=lambda: _bounded_int("PORT", 15503, 1, 65535))
    cors_origins: tuple[str, ...] = field(default_factory=_load_catalog_cors_origins)
    allow_neo4j_header_override: bool = field(
        default_factory=lambda: _strict_bool("CATALOG_ALLOW_NEO4J_HEADER_OVERRIDE", False)
    )


@lru_cache(maxsize=1)
def load_catalog_settings() -> CatalogSettings:
    return CatalogSettings()


CATALOG_SETTINGS = load_catalog_settings()
