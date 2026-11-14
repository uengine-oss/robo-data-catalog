"""관계 제안 명령 — fabric 어댑터(fabric.py)를 명령으로 돌린다.

    python3 suggest.py < request.json > result.json

입력: stdin JSON {"datasources": ["erp", "wms"], "sample": 1000, "overlap_sample": 200, "graph": "scm", "llm": true,
                  "options": {"max_checks": 600, "include_audit": false, ...}}
출력: stdout JSON — relinfer.infer() 의 결과에 더해, 테이블마다 그 테이블을 읽는 가상 노드와 키 후보,
      그리고 어디에 시간이 들었는지(timing)와 원천에 보낸 문장 수(queries).

`options` 는 relinfer.DEFAULT_OPTIONS 의 키만 받는다. 모르는 키나 잘못된 값이면 판단을 시작하지 않고
종료 코드 2 로 끝난다. 엔진은 재기만 하고(SHOW COLUMN STATS · SHOW VALUE OVERLAP), 어느 쌍이 관계인지는
relinfer 가 정한다. 원천에 SQL 을 보내지 않는다 — 모든 측정은 Bolt 위의 패브릭 문장이다. 측정·판단은
fabric.py 에 있고, 이 파일은 그 명령 입구다(Ontological Studio 데스크톱의 브리지가 이 파일을 실행한다).
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from fabric import BadRequest, Bolt, command_llm, merge_tables, relation_kind, request_options, suggest, main  # noqa: E402,F401

if __name__ == "__main__":
    sys.exit(main())
