# Triples Pipeline

문서에서 종목 간 관계(삼중항)를 뽑는다. 추출 워크플로(`workflow.py`)는 제목과 본문만 받으며 원천을 모르고, 원천별 대상 조회와 적재는 `jobs/` 와 `repositories/` 가 맡는다.

## 뉴스 삼중항 (jobs/)

삼중항을 아직 처리하지 않은(`news.triple_extracted IS NULL`) 클러스터 대표 기사에서 종목 간 관계를 뽑아 원장 `news_triples` 에 쓴다. 추출 단계는 `pipelines/triples/workflow.py` 의 함수 셋(`filter_entities`·`extract_candidates`·`evaluate_candidates`)이고, job 은 대상 조회, 제목·본문 전달, 결과 저장, 처리 표시를 맡는다.

```
entity_extractor(사전 매치) → entity_filter(jev) → triple_extractor(LLM) → triple_evaluator(LLM) → triplet_builder
└──────── filter_news_entities ────────┘   └ extract_news_candidates ┘   └──── evaluate_news_triples ────┘
```

외부 호출 하나가 task 하나다. 단계 사이의 결과는 `news_triple_stages` 에 남아 다음 task 로 넘어간다.

| task (job) | 호출 | 대상 | 결과 |
|------------|------|------|------|
| `filter_news_entities` | jev 1회 | 미시도이고 `news_triple_stages` 에 행이 없는 대표 기사 | 종목이 2개 이상 남으면 `entities` 를 저장한다. 모자라면 `triple_extracted = FALSE` 로 끝낸다 |
| `extract_news_candidates` | LLM 1회 | `candidates IS NULL` 인 행 | 후보가 있으면 `candidates` 를 저장한다. 없으면 `triple_extracted = FALSE` 로 끝내고 행을 지운다 |
| `evaluate_news_triples` | LLM 1회 | `candidates` 가 있는 행 | 검증을 통과한 삼중항을 `news_triples` 에 적재하고 `triple_extracted` 를 표시한 뒤 행을 지운다 |

- 워크플로는 `news_stocks` 를 읽지 않고 제목과 본문만 받는다. 사전에 걸린 표기가 실제로 그 상장사인지를 제목 종목까지 다시 판정한다(`entity_filter`, 임계값 `NEWS_ENTITY_COMPANY_MIN`).
- 관계에는 종목 둘이 필요하므로, 사전에 걸린 종목이 2개 미만이면 jev 도 부르지 않고 끝낸다.
- LLM 은 `chat_model("triples")` 이고, 단계마다 문서를 `NEWS_LLM_MAX_CONCURRENCY` 개까지 동시에 처리한다.
- 술어는 `pipelines/triples/ontology/predicate_dict.py` 에 등록된 `OWNS_STAKE_IN`·`ACQUIRES`·`SUPPLIES_TO`·`COMPETES_WITH`·`PARTNERS_WITH` 다. 등록되지 않은 술어는 버리고, 한 기사 안에서 같은 (주체, 술어, 객체)는 하나만 남긴다.
- 각 단계의 결과 저장은 기사마다 한 트랜잭션이다. `evaluate_news_triples` 는 `news_triples` 적재, `news.triple_extracted` 표시, `news_triple_stages` 행 삭제를 함께 커밋한다.
- `extract_document(title, body)` 는 같은 세 단계를 DB 없이 메모리에서 이어 돌린다. 평가(`evals/triples`)가 쓴다.

## 실패 처리

세 job 모두 기사 단위로 격리해 성공분을 커밋한 뒤, 실패율이 10% 를 넘으면 `FailureRateExceeded` 로 task 를 실패시킨다(`common/failures.py`, `batch.run_stage`).

- 실패한 기사는 그 단계의 대상으로 남는다. retry 나 다음 런은 실패한 단계만 다시 호출하고, 앞 단계의 jev·LLM 호출은 반복하지 않는다.
- DAG 의 뒤 task 는 `all_done` 이라 앞 task 가 실패해도 이미 넘어와 있는 기사를 처리한다. 런의 실패 표시는 `fail_run_on_failure` 가 한다.
- 프롬프트나 엔티티 필터를 바꾼 뒤 진행 중이던 기사를 처음부터 다시 처리하려면 `news_triple_stages` 를 비운다.
