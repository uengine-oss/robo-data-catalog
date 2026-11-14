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
- `persist`(sql): 채택한 관계를 Catalog 소유 `FK`(`description: 'inferred'`, `confidence`, `name_rule`,
  `cardinality`, `overlap_ratio`, `matched`, `sampled`, `inferred_by`)로 쓴다. Analyzer(DDL)·사용자가 만든 FK 는
  덮어쓰지 않고 relinfer 에 이미 있는 관계로 넘겨 `already` 로 돌려준다. 이번에 채택되지 않은 예전 추론 FK 는 지운다.
- `POST /robo/schema/enrich-metadata` 의 FK 단계는 같은 판단(sql 경로, persist)으로 바뀐다. `FK_INFERENCE_ENABLED=false`
  면 건너뛴다. 원천 DB 함수(`scripts/install_fk_function.sql`)와 `enrichment/foreign_keys.py` 는 지웠다.

## 성공 기준

- relinfer 단위 시험(1.3.0 의 89개, 1.4.0 의 91개)이 데스크톱과 같은 결과로 통과한다(`cd relinfer && python3 -m unittest test_relinfer`).
- `python3 relinfer/dev/score.py` 가 데스크톱과 같은 수: 다섯 픽스처 합 143/139/122, 맞은 87.8% · 찾은 85.3%
  (`--mirror hard` 도 같음).
- SQL 어댑터는 같은 행에 대해 relinfer 를 바로 돌린 것과 같은 판단을 낸다(SQLite, `relinfer/test_sql.py`).
- 엔드포인트 시험(`tests/unit/test_relationship_inference_api.py`): fabric·sql 두 경로가 relinfer 의 판단과 같고,
  선언된 FK 는 다시 제안되지 않으며, 저장 항목·400·503 이 계약대로다.

## 남은 확인

- 실제 robo-data-fabric(MindsDB) 위 SQL 경로와 실제 Ontological 엔진 위 fabric 경로를 이 서비스에서 끝까지 돌려 보지 않았다
  (시험은 대역). SQL 방언은 postgres 외에 문장 모양만 시험했다.
