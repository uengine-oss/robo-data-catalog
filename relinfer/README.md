# relinfer — 관계(외래 키) 추론

키가 선언되지 않은 원천에서 값이 실제로 이어지는 열을 찾아, 근거와 신뢰도를 붙여 관계로 제안한다.
판단은 하나(`relinfer.py`)이고, 측정은 어댑터가 한다. 이 폴더가 그 코드의 유일한 집이다.
robo-data-catalog 는 `POST /robo/schema/infer-relationships` 로 내놓고(Robo Architect 가 쓰는 길),
Ontological Studio 데스크톱은 이 폴더를 고정한 커밋에서 그대로 가져다 쓴다(`resources/relinfer`).

| 파일 | 하는 일 |
|---|---|
| `relinfer.py` | 순수 판단 코어(표준 라이브러리만, 결정적). 어떤 쌍을 어떤 순서로 재고, 무엇을 믿을지. 규칙·신뢰도·출력 형식은 파일 머리말 |
| `fabric.py` | 어댑터: Ontological 패브릭 문장(`SHOW COLUMN STATS` · `SHOW VALUE OVERLAP`)을 Bolt 로 보내 잰다. 기본 경로 |
| `suggest.py` | `fabric.py` 의 명령 입구 — stdin 요청 JSON → stdout 결과 JSON (Studio 데스크톱 브리지가 실행) |
| `sql.py` | 어댑터: 같은 측정을 일반 SQL 로, 질의 함수 하나(`query(datasource, sql)`)를 통해. 엔진이 없는 곳(robo-data-fabric) 용 |
| `test_relinfer.py` | 코어와 fabric 어댑터 단위 시험 107개 |
| `test_sql.py` | SQL 어댑터 시험(SQLite) — 같은 행이면 relinfer 를 바로 돌린 결과와 같다 |
| `dev/score.py` | 개발용 픽스처로 선언된 FK 대비 맞은 비율·찾은 비율을 잰다(DB 없이). `--fixtures DIR` 로 다른 폴더의 픽스처도 |
| `dev/extract.py` | PostgreSQL 에서 픽스처를 만든다 |
| `dev/fixtures/` | sample · chinook_lower · northwind · pagila · adventureworks (공개 예제 DB 의 측정값과 정답 FK) |

## 시험

```bash
cd relinfer && python3 -m unittest            # 코어·fabric 110 + SQL 어댑터 9
python3 relinfer/dev/score.py                 # all 143/139/122 — 맞은 87.8% · 찾은 85.3% · comp 2[1]
python3 relinfer/dev/score.py --mirror hard   # 사본 표가 섞여도 같은 수
python3 relinfer/dev/score.py --with-kinds    # 뷰를 알려 주면 143/138/122 — 맞은 88.4%
```

`dev/score.py` 는 기준 수치를 지켜야 한다: 다섯 픽스처 합 `declared 143 · suggested 139 · correct 122`,
`precision 87.8% · recall 85.3%`(1.4.0 의 확인 못 한 후보 `unver 9[4]`), `--mirror hard` 에서도 같다. 바꾼 뒤 수가
내려가면 그 변경은 되돌린다. `comp n[k]` 은 1.5.0 의 복합 키 참조(`composites`) 수와 그중 정답의 복합 FK 와 같은 수로,
위 수에는 들어가지 않는다(adventureworks 의 정답 복합 FK 1개를 찾고, 정답에 없는 1개를 더 낸다).

Studio 데스크톱의 복사본(`resources/relinfer`)에는 `__init__.py` · `relinfer.py` · `fabric.py` · `suggest.py` ·
`test_relinfer.py` · 이 README 만 있다(측정은 패브릭으로만 하므로 `sql.py` · `test_sql.py` · `dev/` 는 없다).
그쪽에서는 `python3 -m unittest` 가 110개, 점수는 데스크톱의 `test/relinfer-score.py` 가 같은 수를 낸다.

1.6.0: 값 종류가 적은 식별자 이름 열을 작은 참조 표에 재 볼 때, 1, 2, 3 … 이 아닌 키의 참조 표를 먼저 재고 그중 어느 것도
값을 다 담지 못하면 예전에는 `low_cardinality` 로 버렸다 — 값을 다 담을 수 있는 1, 2, 3 … 키의 참조 표는 재지도 않은 채.
이제 그런 표가 하나 남으면 그것을 재어 값을 다 담으면 검토 목록(`unverified`, `review: low_cardinality`)으로, 여럿이면
재지 않고 `ambiguous_lookup` 으로 싣는다(이름 가까운 순, 잰 표는 `detail` 에). 개발용 점수는 그대로다.

## 바꾸는 법

1. 이 저장소에서 고치고(코어를 바꾸면 `__version__` 을 올린다) 위 시험을 돌린다.
2. 커밋한다. Studio 데스크톱 쪽에서 `bash scripts/sync-relinfer.sh <커밋>` 으로 가져가면 그 커밋이 고정되고,
   데스크톱의 시험(`node --test test/relinfer-vendored.test.js`)이 복사본과 고정 커밋이 다르면 실패한다.
   데스크톱에서 직접 고치지 않는다.

## 어댑터 계약

`relinfer.infer(tables, stats, overlap, llm=None, existing=(), options=None, overlap_many=None, overlap_tuple=None)`

- `tables`: `[{"table": id, "columns": [{"name", "type", "nullable", "key"}], "kind"?}]`
- `stats[id][column]`: 앞 N행의 `sampled · nulls · distinct · unique · top_values · samples`
- `overlap(ct, cc, pt, pc)`: 자식 열의 비어 있지 않은 고유 값 최대 n개 중 부모 열에 있는 수
  (`sampled · matched · ratio · parent_unique`). `overlap_many(pairs)` 는 한 회차를 한꺼번에(나란히) 잰다.
- `overlap_tuple(ct, [cc…], pt, [pc…])` 는 없어도 된다: 있으면 복합 키 참조를 튜플로도 잰다. 없으면 열마다 `overlap` 으로 잰다.

`fabric.suggest(bolt, req, hints=...)` 의 `hints` 는 엔진이 말하지 않는 것을 호출자가 알 때 준다(G5): 표마다
`kind`(뷰)와 선언 키 열, 그리고 이미 선언된 관계(`existing`). robo-data-catalog 는 Analyzer 가 DDL 에서 읽은 것을
넘긴다. 엔진이 kind 를 말하면 그쪽이 이긴다.

두 어댑터 모두 같은 측정 정의(엔진의 source profiling)를 따르고, 결과는 같은 모양이다:
`relationships · unverified · composites · composite_review · rejected · junctions · tables · already · checks ·
rounds · notes · options · llm_used · workers · queries · timing · elapsed_ms`. `composites` 는 2~3열 참조라
`relationships`(한 열짜리)와 따로 둔다. 모양은 `relinfer.py` 머리말.
