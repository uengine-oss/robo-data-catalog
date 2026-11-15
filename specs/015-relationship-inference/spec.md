# Feature Specification: 관계(외래 키) 추론 — relinfer 의 집

**Status**: Complete
**Created**: 2026-11-15
**Consumers**: Robo Architect(analyzer pack 의 catalog), Ontological Studio 데스크톱(`resources/relinfer` 복사본)

## 문제

관계 찾기는 Robo Architect 에도 따로 공급되므로 레거시 모더나이저 모듈(이 서비스)에 있어야 한다. 그런데
가장 나은 판단 모듈(relinfer 1.3, 이어서 1.4)은 Studio 데스크톱 안에만 있었고, 이 서비스의 FK 추론은 원천 DB 에
`public.infer_fk_candidates` 함수를 설치해야만 돌았다(PostgreSQL 전용, 이름 유사도 위주, 부모 유일성 무시).

## 계약

- `relinfer/` 가 판단 코어(`relinfer.py`, 표준 라이브러리만)와 어댑터 둘의 유일한 집이다.
  - `fabric.py`: Ontological 패브릭 문장(`SHOW COLUMN STATS` · `SHOW VALUE OVERLAP`)을 Bolt 로 — 기본 경로.
  - `sql.py`: 같은 측정을 일반 SQL 로, robo-data-fabric `/api/query` 를 통해 — 엔진이 없는 스택 용.
- `POST /robo/schema/infer-relationships`
  - 입력: `source`(`fabric`|`sql`, 비우면 `ONTOLOGICAL_FABRIC_URI` 가 있으면 fabric), `datasources`,
    `schema`(sql), `graph`(fabric), `sample`, `overlap_sample`, `dialect`(sql), `options`(relinfer
    `DEFAULT_OPTIONS` 키만), `llm`, `persist`(sql).
  - 출력: Studio 데스크톱 `suggest.py` 와 같은 모양 — `relationships`, `unverified`, `rejected`, `junctions`,
    `tables`, `already`, `checks`, `rounds`, `notes`, `options`, `llm_used`, `workers`, `queries`, `timing`,
    `elapsed_ms` 에 `source`(와 sql 의 `dialect`, `persisted`).
  - 모르는 옵션 키·잘못된 값·이름이 아닌 데이터소스는 400 이고 아무것도 재지 않는다. 고른 측정 경로가 설정되지
    않았거나 닿지 않으면 503.
- `persist`(두 경로 모두, 2026-11-15): 채택한 관계(`relationships` · `composites`)를 Catalog 소유 `FK`
  (`inferred: true`, `description: 'inferred'`, `status: inferred|accepted`, `confidence`, `name_rule`, `cardinality`,
  `overlap_ratio`, `matched`, `sampled`, `inferred_by`, 복합 키는 열 쌍마다 한 간선 + `fk_group`/`fk_position`)로,
  검토 후보(`unverified` · `composite_review`)를 `FK_CANDIDATE`(`status: review|dismissed`, `review`)로 쓴다
  (`enrichment/fk_store.py`). Analyzer(DDL)·사용자가 만든 FK 는 덮어쓰지 않고 relinfer 에 이미 있는 관계로 넘겨
  `already` 로 돌려준다. 이번에 채택되지 않은 예전 추론 FK 는 지우되 사람이 채택한 것은 남기고, 버린 후보는 다시
  내놓지 않는다. 문장은 두 엔진 공통 부분만 쓴다(`EXISTS {}` · 목록의 목록 비교 없음).
- 응답의 `fk`: `{declared, inferred, review}` — 화면이 쓰는 한 모양(`from_table`, `from_columns`, `to_table`,
  `to_columns`, `kind`, `confidence`, `composite`, `review`, `alternatives` …). `relinfer` 는 판 번호.
- `GET /robo/schema/inferred-relationships?datasource=` — 그래프에 지금 있는 `fk` 세 목록.
  `POST …/inferred-relationships/accept` · `…/dismiss` — 검토 후보를 채택(추론 FK, `status: accepted`)하거나 버린다
  (없는 후보는 404).
- 측정 경로는 배포 구성의 능력이 고른다(`DEPLOY_VARIANT`, `GET /robo/system/capabilities`): 구성 1(Ontological)은
  fabric — 그래프 연결(또는 `ONTOLOGICAL_FABRIC_URI`)의 패브릭 문장, Analyzer DDL 이 아는 뷰 · 선언 키 · 선언 FK 를
  힌트로 함께 준다(엔진의 `SHOW TABLES` 에 kind 가 없고 `SHOW COLUMNS` 의 key 는 가상 노드 열쇠라서 — G5, 엔진 일은 따로).
  구성 2(Neo4j + MindsDB)는 sql — robo-data-fabric `/api/query`, 원천 `information_schema.tables` 로 뷰를 가른다.
  Analyzer 가 아직 그 데이터소스의 표를 남기지 않았으면 원천이 내놓는 표 목록으로 잰다.
- `POST /robo/schema/enrich-metadata` 의 FK 단계는 같은 판단(sql 경로, persist)으로 바뀐다. `FK_INFERENCE_ENABLED=false`
  면 건너뛴다. 원천 DB 함수(`scripts/install_fk_function.sql`)와 `enrichment/foreign_keys.py` 는 지웠다.

## 성공 기준

- relinfer 단위 시험(1.3.0 의 89개, 1.4.0 의 91개, 1.5.0 의 107개 + SQL 9개)이 데스크톱과 같은 결과로 통과한다(`cd relinfer && python3 -m unittest`).
- `python3 relinfer/dev/score.py` 가 데스크톱과 같은 수: 다섯 픽스처 합 143/139/122, 맞은 87.8% · 찾은 85.3%
  (`--mirror hard` 도 같음).
- SQL 어댑터는 같은 행에 대해 relinfer 를 바로 돌린 것과 같은 판단을 낸다(SQLite, `relinfer/test_sql.py`).
- 엔드포인트 시험(`tests/unit/test_relationship_inference_api.py`): fabric·sql 두 경로가 relinfer 의 판단과 같고,
  선언된 FK 는 다시 제안되지 않으며, 저장 항목·400·503 이 계약대로다.

## 실측 (2026-11-15, 검증 재료 jpetstore · hr, rav-legacy-pg)

| 구성 | 경로 | jpetstore (P / R) | hr (P / R) |
|---|---|---|---|
| 1 Ontological | fabric, DDL 힌트 없음(API) | 0.917 / 0.917 | 0.562 / 0.900 (뷰 7건 — 엔진이 kind 를 말하지 않음) |
| 1 Ontological | 화면 분석 뒤 fabric + DDL 힌트, 저장 | 1.000 / 0.889 (선언 3 제외), 선언+추론 1.000 / 0.917 | 분석 결과 참고 |
| 2 Neo4j+MindsDB | sql, information_schema kind | 0.917 / 0.917 | 1.000 / 0.900 |

## 남은 확인

- 실제 robo-data-fabric(MindsDB) 위 SQL 경로와 실제 Ontological 엔진 위 fabric 경로를 이 서비스에서 끝까지 돌려 보지 않았다
  (시험은 대역). SQL 방언은 postgres 외에 문장 모양만 시험했다.
