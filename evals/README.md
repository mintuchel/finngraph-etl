# evals — 뉴스 파이프라인 LLM 워크플로우 평가

- 관련성 필터, 뉴스 클러스터링, 트리플 추출 파이프라인을 골드 데이터셋으로 채점하는 평가.
- 파이프라인 코드를 복사하지 않고 `pipelines.*` 를 그대로 import 하는 구조.
  - 파이프라인을 고치면 같은 커밋에서 바로 재평가 가능.

| 단계 | 평가하는 것 | 호출하는 운영 코드 | LLM | 상세 |
|---|---|---|---|---|
| `relevance` | 검색 종목의 페이지에 저장할 기사인가 (제목만, `is_company`·`has_deal`·`has_benefit`·`has_risk`) | `relevance_filter.filter_relevant_news` | jev | [README](relevance/README.md) |
| `clustering` | 같은 사건의 기사가 같은 클러스터로 묶이는가 | `document.build_term_weights` → `online.assign_online` | 없음 | [README](clustering/README.md) |
| `triples` | 문서에서 어떤 (종목, 술어, 종목) 관계가 나와야 하는가 — 엔티티 필터(표기가 그 회사인가)·삼중항·tense | `extract_document(title, body)` 전체 (`entity_extractor` → `entity_filter` → `TripleExtractor` → `TripleEvaluator` → `TripletBuilder` → `triple_row`) | jev ×1 + LLM ×2 | [README](triples/README.md) |

- 단계별 골드 형식·라벨 규칙·샘플링·케이스·지표 정의는 각 단계 README 에 기재.
- 이 문서는 공통 사항만 정리.

## 1. 디렉토리 구조

```
evals/
├── README.md                 # 이 문서 — 공통 사항
├── common/                   # 세 단계가 같이 쓰는 것
│   ├── metrics.py            #   P/R/F1, micro P/R/F1, pairwise P/R/F1, ARI — 순수 함수
│   └── report.py             #   runs/<UTC시각>_<git sha>.json 기록, 콘솔 P/R/F1 포맷
├── <stage>/                  # relevance · clustering · triples
│   ├── README.md             #   골드 형식·라벨 규칙·샘플링·케이스·지표
│   ├── gold/                 #   정답. Mock — 기사 전문을 파일에 담아 DB·사전·id 의존 없음
│   │   ├── <case>/<name>.json #    relevance: 기사 111건, case = deal·benefit·risk·drop
│   │   ├── <case>/<scenario>.json #  clustering: 시나리오 27개 (사건 1~N개 + 기사 전문 181건)
│   │   ├── <case>/<name>.json #    triples: 문서 139건, case 자리가 분류(테마) — 제목·본문 + 사전 매치(표기가 그 회사인지) + 삼중항
│   │   └── idf.json          #     clustering: 운영 IDF 스냅샷 고정 (모델 파라미터)
│   ├── dataset.py            #   Mock 로더 — 파일 → 운영 입력 모양
│   ├── metrics.py            #   단계 고유 지표
│   ├── run.py                #   러너. python -m evals.<stage>.run
│   └── runs/                 #   런 기록 json — git 에 넣지 않음 (.gitignore)
└── docs/                     # 날짜별 측정 보고서 (7절)
```

- `tests/` 와 달리 pytest 가 수집하지 않는 디렉토리(`testpaths = ["tests"]`).
  - 파일명도 `test_` 로 시작하지 않음.

## 2. 실행 규약

```bash
.venv/bin/python -m evals.clustering.run                    # LLM 없음 — 자주 돌려도 됨
.venv/bin/python -m evals.relevance.run --dry-run           # 골드 파일 검증만 — LLM 없음
.venv/bin/python -m evals.relevance.run                     # jev 호출
.venv/bin/python -m evals.relevance.tune                    # 최근 런의 원시 확률로 임계값 스윕 — 호출 없음
.venv/bin/python -m evals.triples.run --dry-run             # 골든셋 파일 검증 + 문서별 골드 건수 — LLM·jev 없음
.venv/bin/python -m evals.triples.run                       # 운영 워크플로 전체 — jev + LLM 호출 비용
```

- 설정은 루트 `.env` 의 운영값(`NEWS_CLUSTER_*`, `GEMINI_*`, `JEV_*`)을 그대로 사용.
  - CLI 옵션이 있으면 그 값으로 덮어씀.
- LLM 호출은 캐시하지 않으므로 런마다 비용이 든다(jev 는 입력 토큰만 과금, Gemini 는 생성 호출).
  - `--limit N` 으로 기사 수를 줄여 확인 가능.
- 모든 런은 콘솔 요약과 `evals/<stage>/runs/<UTC시각>_<git sha>.json` 을 기록.
  - 런 기록에는 summary, 항목별 details, `git_dirty` 표시가 포함됨.
  - `runs/` 는 git 에 넣지 않고, 정리된 결과는 `docs/` 에 날짜별 보고서로 보관.
- 어느 평가도 DB 를 읽거나 쓰지 않음. Mock 파일만으로 동작.

## 3. 데이터셋

- 모든 단계가 **Mock** — `gold/` 폴더의 json 파일이 기사(관련성은 제목만)와 라벨을 같이 담아 코퍼스·종목 사전·DB id 없이 돈다. 종목은 이름으로 적는다. 스키마는 [relevance/README.md](relevance/README.md) 2절, [clustering/README.md](clustering/README.md) 2절, [triples/README.md](triples/README.md) 2절.
- 파일 하나에 들어가는 것: 기사 제목·본문 전문(문단 배열)·링크, 상류가 붙였을 종목 이름, 그 단계의 정답, `case`, `note`.
- 골드 파일 안의 기사 id·파일 이름은 원래 운영 DB 기사 id 를 쓰지만 러너에는 의미가 없다 — 새 기사는 아무 이름이나 된다.
- 기사 본문은 사람이 파일에 직접 넣는다(크롤링하면 `pipelines.news.extractors.text_fetcher.fetch_article_page` → `clean_article_body` 를 거친 본문).

## 4. 골드 공통 원칙

- 사람이 원문을 읽고 기록.
  - 파이프라인 출력에서 시작하지 않음(순환 평가 방지).
  - 운영 DB 의 현재 값은 참고만.
- 논쟁 여지가 있는 건은 `note` 에 이유 기록.
  - 다음 사람이 골드를 고칠 때의 근거.
- 기본 샘플 위에 어려운 경우를 `case` 필드로 묶어 추가.
  - 런이 케이스별 지표를 따로 내므로 전체 점수가 기본 샘플에 묻히지 않음.
- 골드 정책이 바뀌면(모회사 연결 허용 등) 바뀐 날짜와 영향받은 기사 id 를 README 에 기록.
- 채점은 골드와의 일치만 본다. LLM judge 는 쓰지 않는다 — 틀린 건의 이유는 런 기록의 기사별 상세와 골드 `note` 로 사람이 본다.

## 5. 공통 평가 지표

| 지표 | 정의 | 어디서 |
|---|---|---|
| precision | TP / (TP + FP) — 예측한 것 중 맞은 비율. 낮으면 **과잉**(섞음·오탐) | 전 단계 |
| recall | TP / (TP + FN) — 골드 중 잡아낸 비율. 낮으면 **누락**(쪼갬·미추출) | 전 단계 |
| F1 | P·R 의 조화평균 — 각 단계의 주 점수. precision 과 recall 이 모두 높아야 높아지는 값 | 전 단계 |
| micro P/R/F1 | 기사별 (예측 집합, 골드 집합)을 전부 합쳐 TP/FP/FN 을 세고 한 번 계산. 기사 크기에 비례해 가중 | 삼중항 |
| pairwise P/R/F1 | 클러스터링용. 문서 쌍마다 "같은 클러스터인가"를 비교. FP = 다른 사건을 섞음, FN = 같은 사건을 쪼갬 | 클러스터링 |
| ARI | Adjusted Rand Index. 우연 일치를 0 으로 보정한 분할 일치도, 1 이 완전 일치 | 클러스터링 |
| 유무 정확도 | 기사 단위 이진 정답률 — 삼중항이 하나라도 있다·없다가 맞는가 | 삼중항 |
| 저장 일치율 | 기사를 저장했을지(검색 종목 통과)가 골드와 같은 비율 | 관련성 필터 |

- 단계 고유 지표(통과·엔티티 이진 P/R/F1, strict/loose, 싱글턴 유지율, 밖과 섞임 등)는 각 README 의 "지표" 참조.

## 6. 성능 평가 결과

| 단계 | 기사 | 주 지표 | 값 | 측정일 |
|---|---|---|---|---|
| 관련성 필터 (jev) | 111 (기업 172) | 제목 종목 통과 P / R / F1 · is_company · 유형 일치 · 기사 저장 일치 | 0.989 / 0.845 / **0.911** · 1.000 · 0.897 · 91.9% (102 / 111) | 2026-11-15, 제목 종목 전부 판정 + 유형, is_company 는 그 기업 자체(붙은 표기는 코드가 확정), gate 0.65 |
| 클러스터링 | 181 | pairwise P / R / F1 | 0.873 / 0.971 / **0.919** (ARI 0.917) | 2026-10-17 |
| 삼중항 | 139 | strict P / R / F1 · 엔티티 F1 | 0.910 / 0.881 / **0.895** · 0.957 | 2026-11-16, 운영 워크플로 전체, `gpt-5.6-sol`, 라벨 초안 |

- 케이스별 수치와 오판 내역은 각 단계 README.

## 7. 결과 보고서

| 날짜 | 내용 |
|---|---|
| [2026-10-17](docs/2026-10-17-clustering-dev-issues.md) | dev 사이트의 잘못 묶인 이슈 2건을 클러스터링 회귀 케이스로 추가 — 통과, τ 까지의 여유 |
| [2026-10-26](docs/2026-10-26-portfolio-cost-performance.md) | 비용·성능 정리 — Sonnet 단일 모델 → 단계별 모델 → 판정 2단계 jev. 단가표·절감률·포트폴리오 문구. 관련성 필터 수치는 질문 다섯 설계 기준 |

- `docs/` 는 측정 당시의 설계·골드·모델 기준으로 적힌 기록이다. 현재 설계는 각 단계 README 가 기준이다.
