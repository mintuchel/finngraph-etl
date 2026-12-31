# DAGs

Airflow DAG 정의 폴더다. 하위 폴더는 **도메인**이고, Airflow 는 이 폴더를 재귀적으로 스캔해 `@dag` 가 선언된 파일을 모두 DAG 로 등록한다.

```
dags/
├── health/       # 운영 헬스체크
├── stocks/       # 종목 마스터·별칭·시세·수급·투자지표
├── companies/    # 회사 마스터·재무
├── themes/       # 테마 마스터·편입 종목·테마 지수 봉·핫테마
├── news/         # 뉴스 수집·클러스터·요약
├── triples/      # 뉴스 삼중항 추출
├── researches/   # 종목 리서치(네이버 증권) 수집
└── graph/        # Postgres → Neo4j 그래프 투영본 동기화
```

폴더 구조는 소스 정리용이다. Airflow UI 는 파일 경로가 아니라 `dag_id` 와 `tags` 로 DAG 를 나열한다. DAG 별 적재 테이블과 외부 API 는 `docs/dags.md` 에 있다.

## 코딩 컨벤션

### import

1. **`airflow.sdk` 처럼 DAG 를 정의할 때 필요한 것은 파일 맨 위에서 import 한다.**
   - `try/except ImportError` 로 감싸지 않는다. import 가 실패했을 때 오류를 삼키면 UI 에 import error 가 뜨지 않은 채 DAG 만 사라진다.
2. **task 실행에 필요한 것은 그 task 함수 안에서 import 한다.** `pipelines` 의 job 이 여기에 해당한다.
   - dag-processor 는 DAG 파일을 주기적으로 다시 실행하므로, 맨 위의 import 가 무거우면 파싱할 때마다 비용이 든다.

```python
from datetime import datetime

from airflow.sdk import dag, task


@dag(dag_id="stocks_aliases_sync", start_date=datetime(2026, 1, 1))
def stocks_aliases_sync():
    @task
    def sync_aliases() -> int:
        from pipelines.stocks.jobs.sync_aliases import sync_aliases

        return sync_aliases()

    sync_aliases()


stocks_aliases_sync()
```

### 증분 구간

정시 DAG 는 `date.today() - LOOKBACK` 같은 고정 구간을 직접 계산하지 않는다. job 모듈의 증분 시작점 함수(`incremental_start`·`incremental_since`·`incremental_start_year` 등)를 불러 얻은 값을 job 의 구간 인자로 넘긴다. 이 함수들은 대상 테이블의 최신 날짜를 읽어 구간을 정한다. 나중에 고쳐지는 값을 다시 받도록 최신 날짜보다 `OVERLAP` 만큼 앞에서 시작하는 곳이 많다. job 함수의 인자 기본값은 백필 DAG 가 쓰므로 바꾸지 않는다.

```python
@task(**DB)
def compute_period_candles() -> None:
    from pipelines.stocks.jobs.compute_period_candles import (
        compute_period_candles,
        incremental_start,
    )

    compute_period_candles(start=incremental_start())
```

같은 구간을 여러 task 가 쓰면 첫 task 가 한 번 정해 XCom 으로 넘긴다(`date`·`datetime` 은 ISO 문자열). 앞 task 가 적재한 뒤에 다시 읽으면 최신 일자가 움직여 공백이 가려진다. DAG 별 기준·겹침·최대 공백은 `docs/dags.md` 의 "증분 구간" 에 있다.

### retry

1. **모든 DAG 는 `default_args=DEFAULT_RETRY_POLICY`(1회, 1분)를 둔다.** `health_check` 는 실패를 바로 드러내야 하므로 제외한다. 여기에 `retry_policy=FAIL_FAST_POLICY` 가 함께 들어 있어, DAG 의 모든 task 가 키 오류처럼 다시 돌려도 같은 답인 실패(`NonRetryableError`)를 retry 없이 바로 실패시킨다. task 마다 따로 붙일 것은 없다. 기준은 `docs/exceptions.md` 에 있다.
2. **task 는 실패 원인에 맞는 정책을 `@task(**정책)` 으로 적용한다.** 정책은 `dags/common/retry_policies.py` 에 있다. 이 값들은 `retries`·대기 시간만 덮어쓰고 `retry_policy` 는 그대로 둔다.

| 정책 | 대상 | retries | 첫 대기 | 지수 백오프(최대 대기) |
|--------|------|---------|---------|------------------------|
| `DB_RETRY_POLICY` | DB 읽기·쓰기·계산 | 2 | 1분 | 없음 |
| `API_RETRY_POLICY` | 공식 API·파일 다운로드 | 2 | 2분 | 2배 (15분) |
| `CRAWLING_RETRY_POLICY` | 네이버 증권·주달·본문 크롤링(첫 대기만 5분) 등 | 2 | 15분 | 2배 (1시간) |
| `LLM_RETRY_POLICY` | 생성·판정 모델 호출 | 2 | 2분 | 2배 (15분) |

3. **정책과 달라야 하면 그 값만 덮어쓴다.** 예: `@task(**{**CRAWLING_RETRY_POLICY, "retry_delay": timedelta(minutes=5)})`

```python
@task(**CRAWLING_RETRY_POLICY, max_active_tis_per_dag=1)
def collect_indicators(tickers: list[str]) -> int: ...
```

지수 백오프를 쓰면 Airflow 가 jitter 를 더한다. 기준값은 첫 대기에서 시작해 retry 마다 2배가 되고, 실제 대기는 `기준값` 이상 `기준값의 2배` 미만에서 정해진 뒤 최대 대기를 넘지 않게 잘린다. 예: `CRAWLING_RETRY_POLICY` 의 첫 retry 는 15~30분 뒤다.
