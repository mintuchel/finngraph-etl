# pipelines/common

도메인 파이프라인(`stocks`·`companies`·`themes`·`news`·`triples`·`researches`·`graph`)이 함께 쓰는 **인프라 계층**이다. 설정, 로깅, 실패 처리, 외부 클라이언트를 한곳에 두고 각 job 과 extractor 가 가져다 쓴다. 도메인 코드는 무엇을 수집해 어디에 넣을지만 다룬다.

```
pipelines/common/
├── config.py          # .env·환경변수 → Settings
├── logging.py         # get_logger(name)
├── failures.py        # 항목 단위 실패율 판정
├── chunks.py          # 수집 대상을 mapped task 단위로 나누는 CHUNK_SIZE·chunked
├── timezone.py        # SEOUL_TIMEZONE: 시각을 만들거나 날짜 경계를 자를 때 쓰는 공통 시간대
└── clients/
    ├── http.py        # 외부 API 용 HttpClient (요청 간격·재시도·차단 감지·키 마스킹)
    ├── postgres.py    # 태스크 단위 DB 커넥션
    ├── neo4j.py       # 태스크 단위 Neo4j 세션 (그래프 투영본)
    ├── llm.py         # 역할별 채팅 모델 (Gemini·OpenAI)
    └── jev.py         # jev(TypeSafe System One) 비동기 클라이언트
```

의존 방향은 `config.py` → `logging.py` → `clients/` 순이다. 거꾸로 import 하지 않는다. 이 폴더의 코드는 도메인 폴더를 import 하지 않는다.

## `config.py`

`.env` 파일과 환경변수를 읽어 `Settings` 객체로 만든다. **환경변수가 `.env` 보다 우선**한다.

- **코드에 기본값이 없다.** `.env.example` 의 키가 모두 `.env` 에 있어야 한다. 값이 비어도 줄은 있어야 한다. 키가 빠지거나 값이 잘못되면 `get_settings()` 가 어떤 키인지 적어 `ConfigError` 로 실패한다.
- `get_settings()` 는 `lru_cache` 로 감싸져 있어 프로세스당 한 번만 파싱한다.
- `.env` 는 저장소 루트에서 찾는다. `Settings` 에 없는 키는 무시한다(`extra="ignore"`). `ETL_DB_*`, `NEO4J_HTTP_PORT`, `NEO4J_BOLT_PORT` 는 compose 만 읽는다.

| 키 묶음 | 용도 |
|---------|------|
| `LOG_LEVEL` | 로거 레벨 |
| `DATABASE_URL` | psycopg 접속 문자열 |
| `NEO4J_URI`, `NEO4J_USER`, `NEO4J_PASSWORD` | 그래프 투영본 접속 |
| `NAVER_CLIENT_ID`, `NAVER_CLIENT_SECRET` | 네이버 뉴스 검색 API |
| `KRX_ID`, `KRX_PW` | KRX 로그인 (pykrx) |
| `DART_API_KEY` | OpenDART 키 |
| `OPENAI_API_KEY`, `OPENAI_<ROLE>_MODEL`, `OPENAI_REQUEST_TIMEOUT`, `OPENAI_REASONING_EFFORT` | OpenAI 채팅 모델 |
| `GOOGLE_API_KEY`, `GEMINI_CHAT_MODEL`, `GEMINI_<ROLE>_MODEL`, `GEMINI_REQUEST_TIMEOUT` | Gemini 채팅 모델 |
| `JEV_API_KEY`, `JEV_MODEL`, `JEV_REQUEST_TIMEOUT` | jev 판정 모델 |
| `THEME_HOT_COUNT` | 핫테마 개수 (상승·하락 절반씩) |
| `NEWS_*` | 뉴스 수집·판정·클러스터 설정 (`pipelines/news/README.md`) |

- 채팅 모델의 역할은 `CHAT_MODEL_ROLES`(`cluster_title`·`summary`·`triples`)다. `Settings.chat_provider(role)` 은 `OPENAI_<ROLE>_MODEL` 이 채워져 있으면 `openai`, 비어 있으면 `gemini` 를 돌려준다. `Settings.chat_model(role)` 은 모델 ID 를 돌려준다. Gemini 역할은 `GEMINI_<ROLE>_MODEL` 을 쓰고, 비어 있으면 `GEMINI_CHAT_MODEL` 을 쓴다.
- pykrx 는 `os.environ` 의 `KRX_ID`/`KRX_PW` 를 직접 읽으므로, `stocks/extractors/krx.py` 가 호출 전에 설정값을 환경변수로 옮긴다.

## `logging.py`

`get_logger(name)` 하나를 제공한다. `LOG_LEVEL` 로 `basicConfig` 의 포맷과 레벨을 맞춘 뒤 표준 로거를 돌려준다. 잘못된 레벨 문자열이면 `INFO` 를 쓴다. 포맷은 `시각 레벨 모듈명 메시지` 다.

```python
from pipelines.common.logging import get_logger

logger = get_logger(__name__)
```

- 모든 job 파일 상단에서 이 한 줄로 로거를 만든다.
- 요청마다 INFO 를 한 줄씩 남기는 SDK 로거(`httpx`, `httpx2`, `typesafe_sdk`, `google_genai.models`)는 `LOG_LEVEL` 이 `DEBUG` 가 아니면 `WARNING` 으로 올린다.

## `clients/http.py`

네이버·stockplus·DART·KIS·주달 등 외부 소스로 가는 **모든 HTTP 요청이 `HttpClient` 를 거친다.**

```python
from pipelines.common.clients.http import Blocked, HttpClient

with HttpClient(per_second=2.0) as client:
    data = client.get_json(url, params={...}, headers={...})
```

`get_json`·`get_text`·`get_bytes` 가 있고, 세 메서드 모두 `(url, params=None, headers=None)` 을 받는다. 타임아웃은 30초다.

### 요청 간격

- `per_second=2` 이면 요청 사이를 **0.5초씩 띄운다**. 2개를 몰아서 보내지 않고 간격을 고르게 나눈다.
- 간격은 호스트별로 센다. 재시도도 같은 간격 제한을 거친다.
- 이 제한은 **프로세스 하나 안에서만** 걸린다. 같은 호스트를 호출하는 mapped task 는 DAG 에서 `max_active_tis_per_dag=1` 로 순서대로 돌린다(`dags/README.md`).

### 재시도와 차단

- `408, 429, 500, 502, 503, 504, 529` 는 최대 4회 시도하며 1초 → 2초 → 4초에 jitter(0~50%)를 더해 기다린다. 서버가 `Retry-After`(초)를 주면 그 값을 따른다. 60초를 넘으면 기다리지 않고 바로 예외를 올려 Airflow retry 에 맡긴다.
- `ConnectionError`, `Timeout` 도 같은 규칙으로 재시도한다. `SSLError` 는 다시 시도해도 결과가 같으므로 재시도하지 않는다. 그 외 상태 코드는 바로 `HttpError` 를 던진다.
- `401` 이면 재시도 없이 **`AuthError`**(`failures.py`)를 던진다. `HttpError` 가 아니므로 `except HttpError` 로 잡히지 않는다. 키가 틀렸거나 만료된 것이라 항목 단위 실패에 묻히면 안 된다.
- 재시도 뒤에도 `403` 또는 `429` 이면 **`Blocked`**(`HttpError` 의 하위 클래스)를 던진다. 계속 호출하면 차단이 길어지므로 job 은 그 자리에서 멈춘다. 네이버는 429 대신 403 을 주기도 해서 둘 다 차단으로 본다.
- `404`·`410` 은 **`NotFound`**(`HttpError` 의 하위 클래스)다. 목록·단일 파일 API 는 호출을 `endpoint_must_exist(고칠 파일)` 로 감싸 `EndpointGone` 으로 바꾼다. 종목·기사별 호출에는 쓰지 않는다.
- `HttpError` 는 응답의 상태 코드를 `status` 에 싣는다(응답이 없으면 `None`).
- urllib3 어댑터의 `Retry` 를 쓰지 않고 클라이언트 안에서 직접 재시도한다. 어댑터 안의 재시도는 rate limiter 를 거치지 않기 때문이다.

### API 키 마스킹

DART 는 `crtfc_key` 를 URL 쿼리로 받는다. 에러 메시지와 로그에 URL 이 실리면 키가 남으므로 다음과 같이 지운다.

- `HttpError` 메시지에서 쿼리 문자열을 지운다.
- urllib3 가 DEBUG 에서 찍는 `GET /path?crtfc_key=...` 로그에 필터를 걸어 쿼리를 지운다.
- `requests.RequestException` 을 `HttpError` 로 감쌀 때 `from None` 을 써서 원래 예외가 traceback 에 찍히지 않게 한다.

### 세션 수명

태스크마다 프로세스가 다르므로 **세션을 태스크 단위로 만들고 닫는다.** 모듈 최상단에 `HttpClient()` 를 두지 않고 job 함수 안에서 `with` 블록으로 연다.

## `clients/postgres.py`

`connection()` 은 태스크 단위 DB 커넥션을 여는 컨텍스트 매니저다. 블록을 정상적으로 나오면 commit, 예외가 나면 rollback 하고, 어느 쪽이든 close 한다.

```python
from pipelines.common.clients.postgres import connection

with connection() as conn:
    conn.execute(...)
```

- **커넥션은 모듈 최상단에서 만들지 않는다.** Airflow 가 DAG 파싱 프로세스에서 태스크 프로세스로 fork 할 때 열린 소켓이 깨진다. 항상 태스크 안에서 열고 블록을 나오면서 닫는다.
- **트랜잭션은 짧게 잡는다.** 외부 API 호출처럼 오래 걸리는 작업은 커넥션을 열기 전에 끝내고, 적재만 이 블록 안에서 한다.
- repository 함수는 `conn` 을 받아 쓰기만 하고 커밋하지 않는다. 트랜잭션 경계는 job 이 정한다.

## `clients/neo4j.py`

`session()` 은 그래프 투영본(Neo4j)에 쓰는 태스크 단위 세션이다. 블록을 나오면 세션과 드라이버를 닫는다.

```python
from pipelines.common.clients.neo4j import session

with session() as graph, graph.begin_transaction() as tx:
    upsert_stocks(tx, rows, run_at)
    tx.commit()
```

- **드라이버는 모듈 최상단에서 만들지 않는다.** Postgres 커넥션과 같은 이유다.
- **커밋은 job 이 한다.** `pipelines/graph/repositories/` 의 함수는 트랜잭션(`tx`)을 받아 쓰기만 한다. 커밋은 `tx.commit()` 으로 명시하고, 쓰지 않으려면 예외를 던져 블록을 나간다.
- **스키마 문장(제약·인덱스)만 세션의 자동 커밋**(`session.run`)으로 돌린다. 데이터 트랜잭션과 섞을 수 없다.
- Neo4j 는 원천이 아니다. 쓰기는 `MERGE` + `SET` 으로 멱등하게 하고, Postgres 의 동기화 표시(`news_triples.synced_at`)는 Neo4j 커밋이 끝난 뒤에 기록한다.

## `clients/llm.py`

`llm.chat_model(role, max_tokens=None)` 이 역할(`cluster_title`·`summary`·`triples`)의 LangChain 채팅 모델을 만든다. 클러스터 제목, 요약, 삼중항 추출은 이 함수만 부른다. 벤더와 모델 ID 는 `Settings.chat_provider(role)`·`Settings.chat_model(role)` 이 정한다. `.env.example` 의 구성은 요약·제목이 Gemini, 삼중항이 OpenAI 다. 두 벤더 모두 `BaseChatModel` 이므로 구조화 출력은 호출자가 `with_structured_output(schema, method="json_schema")` 로 똑같이 건다. 벤더 SDK 를 최상단에서 import 하므로, 호출하는 쪽은 DAG 파싱이 느려지지 않게 이 모듈을 함수 안에서 import 한다.

- Gemini: `ChatGoogleGenerativeAI` 를 만든다. 키는 `GOOGLE_API_KEY`, 타임아웃은 `GEMINI_REQUEST_TIMEOUT`, 자체 재시도는 2회다(SDK 가 첫 호출까지 세므로 `max_retries` 에는 3 을 준다). 온도는 넘기지 않는다. thinking 토큰은 `max_output_tokens` 에 포함되어 상한이 작은 호출이 잘릴 수 있으므로 `thinking_level="minimal"` 로 고정한다. 이 값은 Gemini 3 이상을 전제하며 2.x 모델은 지원하지 않는다.
- OpenAI: `ChatOpenAI` 를 만든다. 키는 `OPENAI_API_KEY`, 타임아웃은 `OPENAI_REQUEST_TIMEOUT` 이고, `max_tokens` 는 `max_completion_tokens` 로 넘긴다. gpt-5 계열 reasoning 모델은 temperature 를 거부하므로 넘기지 않고, `OPENAI_REASONING_EFFORT` 로 reasoning 토큰을 줄인다.

## `clients/jev.py`

jev 는 생성 모델이 아니라 Choice / Score / Noul 질문에 확률만 돌려주는 판정 모델이다. 뉴스 관련성 필터와 삼중항 엔티티 필터가 질문을 펼치고 임계값으로 결합한다. `typesafe_sdk` 는 호출 시점에 import 한다.

- `async_client()`: `JEV_API_KEY`·`JEV_MODEL`·`JEV_REQUEST_TIMEOUT` 으로 `AsyncTypeSafeClient` 를 만든다(재시도 2회). 커넥션이 이벤트 루프에 묶이므로 루프 안에서 만들고, `asyncio.run` 이 끝나기 전에 닫는다.
- `check_answers(questions, answers)`: 질문마다 답이 왔는지 확인하고, 빠진 키를 이름으로 알려 준다.
- `aclose_judge(judge)`: judge 객체가 `aclose` 를 가지면 닫는다.
- `latency_summary(latencies_ms)`: 호출 지연 시간의 건수·p50·p95·최대값을 로그용 한 줄로 만든다.

## `failures.py`

### `check_failure_rate(failed, total, threshold=0.1)`

항목(종목·회사·테마·기사) 단위 실패율이 임계치(기본 10%)를 넘으면 `FailureRateExceeded` 를 던진다. 한두 항목의 실패는 넘어가되, 응답 포맷 변경 같은 **전체 장애는 태스크 실패로 드러낸다.** 빈 결과를 조용히 적재하는 일을 막기 위한 장치다.

### 예외 클래스

언제 무엇을 던지는지는 [docs/exceptions.md](../../docs/exceptions.md) 가 정한다.

| 예외 | 뜻 | Airflow 결과 |
|------|----|--------------|
| `FailureRateExceeded` | 항목 단위 실패율이 임계치를 넘음 | 재시도 |
| `NonRetryableError` | 다시 실행해도 같은 답인 실패의 기반 클래스 | 즉시 실패 |
| `AuthError` | 인증 실패 (`NonRetryableError`) | 즉시 실패 |
| `ConfigError` | 키·설정이 비어 있거나 잘못됨 (`NonRetryableError`) | 즉시 실패 |
| `EndpointGone` | 목록·단일 파일 API 의 주소가 사라짐 (`NonRetryableError`) | 즉시 실패 |
| `QuotaExceeded` | 일·월 단위 호출 한도를 다 씀 (`NonRetryableError`) | 즉시 실패 |
| `UpstreamDataMissing` | 선행 DAG 가 채웠어야 할 데이터가 없음 (`NonRetryableError`) | 즉시 실패 |

`AuthError` 는 `HttpClient` 가 401 에, DART extractor 가 키 오류 `status` 에, `clients/sdk_errors.py` 의 `reraise_non_retryable()` 가 LLM·jev SDK 의 인증·권한·결제 오류에 던진다. `QuotaExceeded` 는 DART extractor 와 `reraise_non_retryable()`(OpenAI 의 크레딧·한도 소진)가 던진다. `ConfigError` 는 `get_settings()` 와 각 client·extractor 의 키 검사가 던진다. `UpstreamDataMissing` 는 종목·회사 목록이나 종목 사전이 비어 있을 때 이를 읽는 job 이 던진다.

### 항목마다 커밋

수집 job 은 항목 하나를 받을 때마다 바로 적재하고 커밋한다. 차단(`Blocked`)이나 다른 예외로 중간에 멈춰도 그 전 항목은 이미 들어가 있다.

```python
with HttpClient() as client:
    for code in codes:
        row = fetch(client, code)
        with connection() as conn:
            upsert(conn, row)
```

## 사용 패턴 요약

전형적인 수집 job 은 다음 순서로 공통 모듈을 쓴다.

1. `get_logger(__name__)` 으로 로거를 만든다.
2. `with HttpClient() as client:` 안에서 extractor 를 항목마다 호출하고, 받은 항목은 그 자리에서 `with connection() as conn:` 을 짧게 열어 적재·커밋한다.
3. 루프가 끝나면 `check_failure_rate` 로 실패율을 확인한다.
4. 호출이 긴 job 은 DAG 에서 항목을 청크로 나눠 mapped task 로 돌린다. retry 는 실패한 청크만 처음부터 다시 받으므로 적재는 upsert 로 쓴다(`stocks.jobs.ticker_chunks`, `companies.jobs.company_chunks`, `themes.jobs.theme_chunks`, `news.jobs.stock_chunks`).
5. 자격 증명이 필요한 extractor 와 설정값을 쓰는 job 만 `get_settings()` 를 직접 읽는다.
