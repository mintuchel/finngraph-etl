# News Pipeline

뉴스를 수집해 중복을 제거하고, 관련성을 판정한 뒤 본문을 받아 저장한다. 저장된 기사는 클러스터로 묶고, 클러스터의 대표 기사에서 요약을 만든다. 대표 기사의 삼중항 추출은 `pipelines/triples` 가 이어받는다.

```
수집(검색 → 제목 필터 → 중복 제거 → 관련성 판정 → 본문 수집 → 저장) → 클러스터 배정 → 대표·제목 → 요약
```

DAG 배선과 운영 규칙은 `dags/README.md` 의 "뉴스 체인"에 있다.

## 구조

```
pipelines/news/
├── extractors/     # 네이버 검색(search_collector), 본문 크롤링(text_fetcher), 페이지에서 본문·기자명·발행사 추출(article_html)
├── transformers/   # 저장 전 가공: 필터(filters/), 종목 매치, 제목 토큰, 요약, 클러스터 제목
├── clustering/     # 클러스터링 순수 함수(벡터화·피처·온라인 배정·대표 선정). DB·LLM 없음
├── prompts/        # LLM 프롬프트와 jev 질문 정의 (lint 제외)
├── repositories/   # 테이블 하나당 파일 하나
├── jobs/           # Airflow task 하나당 파일 하나, 진입점 함수는 파일명과 같다
├── cleaning/       # 제목·본문 텍스트 정제: 본문에 남은 안내 문구 제거(body)·제목(title)·공통(text)
└── utils/          # 본문 품질 판정(body_quality), 기사 dict 의 URL·발행 시각 읽기(article_fields)
```

| 단계 | job | 쓰는 테이블 |
|------|-----|-------------|
| 대상 선정 | `select_stocks`, `select_backfill_stocks` | 없음 |
| 수집 | `search_articles` → `dedupe_articles` → `judge_articles` → `crawl_articles` | `news_candidates`, `news`, `news_stocks` |
| 클러스터 | `vectorize_articles`, `rebuild_idf`, `assign_clusters`, `promote_clusters` | `news`, `news_cluster_idf_terms`, `news_cluster_idf_meta`, `news_clusters` |
| 요약 | `summarize_articles` | `news.summary` |

## 수집 (jobs/search_articles.py → dedupe_articles.py → judge_articles.py → crawl_articles.py)

대상은 `select_stocks`(`stocks` 의 국내·미국 전 종목) 또는 `select_backfill_stocks`(KRX100)가 고른 종목 전부다. 매 런이 대상 종목을 모두 검색하고, 검색 시각에서 수집 기간만큼 거슬러 읽는다. 정시 수집의 기간은 30일 고정(`news_articles_collect` 의 `COLLECT_LOOKBACK_DAYS`)이고, 백필의 기간은 DAG param `lookback_days`(기본 200일, 최대 365일)다. 런마다 읽는 기간이 겹치지만 장부에 있는 기사는 다시 넣지 않으므로 jev 판정과 본문 수집은 새 기사만 거친다.

task 넷은 **후보 장부 `news_candidates`** 로 일을 넘긴다. 장부는 제목 필터를 통과한 기사를 기사(`link`)당 한 행으로 두고 단계가 끝난 시각을 적는다. 각 task 는 런(`run_id`)이 아니라 행의 상태로 대상을 고른다. 대상은 탈락하지 않았고(`rejected_by IS NULL`) 자기 단계가 비어 있는 행이다. 그래서 실패한 청크의 기사는 그대로 남아 retry 나 다음 런이 이어받고, 끝난 기사는 다시 처리하지 않는다.

| task | 도는 단위 | 하는 일 | 트랜잭션 | 다시 돌 때 |
|------|-----------|---------|----------|------------|
| `search_articles` | 종목 청크 (`NEWS_COLLECT_CHUNK_SIZE`), 동시 1개 | 1~4단계. 네이버 검색 → 제목 필터 → 새 기사를 장부에 넣는다 | 종목 하나 | 그 청크의 종목을 처음부터 다시 검색한다. 앞선 시도가 넣은 기사는 장부에 있어 다시 들어가지 않는다 |
| `dedupe_articles` | 런에 한 번 | 5단계. 유사 제목을 탈락시키고, 판정이나 본문이 남은 기사를 청크로 나눈다 | 한 번 | LLM·네트워크 호출이 없으므로 다시 계산한다 |
| `judge_articles` | 기사 청크 (`NEWS_ARTICLE_CHUNK_SIZE`), 동시 2개 | 6단계. jev 판정 결과를 장부에 쓴다 | 청크 하나 | 청크에서 판정이 남은 기사만 jev 에 보낸다 |
| `crawl_articles` | 같은 기사 청크, 동시 2개 | 7~8단계. 본문 크롤링 → `news`·`news_stocks` 저장 | 청크 하나 | 청크에서 본문이 남은 기사만 크롤링한다 |

### 후보 장부 `news_candidates`

- 컬럼: 기사(`link`·`original_link`·`link_hash` UNIQUE·`original_link_hash`·`title`·`published_at`), 다음 단계의 입력(`title_stocks`: 제목 종목, `title_tokens`: 제목 형태소 토큰), 단계 시각(`collected_at`·`judged_at`·`crawled_at`), 판정 결과(`relevance`: 통과 종목과 유형 `[{stock_id, type}]`), 탈락 사유(`rejected_by`).
- `rejected_by` 는 `similar_title`(유사 제목)·`relevance`(통과 종목 없음)·`judge_failed`(마지막 시도에도 판정 실패)·`no_body`(본문이 없거나 기사로 보이지 않음)·`save_failed`(저장 실패) 중 하나다. `NULL` 은 진행 중이거나 끝난 기사다.
- 단계별 상태(모두 `rejected_by IS NULL` 일 때): 유사 제목 판정 전은 `title_tokens IS NULL`, 판정 대기는 `judged_at IS NULL`, 본문 대기는 `judged_at` 이 있고 `crawled_at IS NULL`, 완료는 `crawled_at` 이 있는 행이다.
- **행은 지우지 않는다.** 탈락한 기사도 남아 있어야 다른 종목 검색이나 백필에 다시 걸렸을 때 넣지 않고 jev 에 다시 보내지 않는다. 제목 필터에서 탈락한 기사만 장부에 넣지 않는다. 제목 필터는 검색 종목이 제목에 있는지를 보므로 같은 기사라도 검색 종목에 따라 결과가 다르고, 다시 계산해도 비용이 없기 때문이다.

진행 상황은 장부에서 바로 센다.

```sql
SELECT count(*) FILTER (WHERE rejected_by IS NULL AND title_tokens IS NULL)                     AS 유사제목_판정전,
       count(*) FILTER (WHERE rejected_by IS NULL AND title_tokens IS NOT NULL AND judged_at IS NULL) AS 판정_대기,
       count(*) FILTER (WHERE rejected_by IS NULL AND judged_at IS NOT NULL AND crawled_at IS NULL)   AS 본문_대기,
       count(*) FILTER (WHERE crawled_at IS NOT NULL)                                            AS 완료,
       count(*) FILTER (WHERE rejected_by IS NOT NULL)                                           AS 탈락
  FROM news_candidates
 WHERE collected_at >= now() - interval '1 day';
```

### 운영 규칙

- **수집 기간은 시각 기준이다.** `lookback_days=1` 은 오늘 0시부터가 아니라 최근 24시간이다. 검색에 실패한 종목도 다음 런이 같은 기간을 다시 읽는다.
- **정시 수집은 매 런 최근 30일을 다시 읽는다.** 마지막 수집 시각을 보지 않으므로, 멈췄다 돌아도 30일 안의 공백은 다음 런이 전 종목에서 메운다. 백필을 먼저 돌렸거나 일부 종목이 실패했어도 같다. 검색 호출은 종목 × 키워드마다 최소 한 번이라 기간을 늘려도 조금만 늘고, 장부에 있는 기사는 jev 에 다시 보내지 않는다. 30일보다 오래된 공백은 백필로 채운다.
- **기사가 많은 종목은 기간을 다 읽지 못할 수 있다.** 정시 수집은 검색어당 `NEWS_SEARCH_MAX_PAGES`(5) 페이지, 백필은 10페이지(네이버 상한인 1,000건)에서 멈춘다. 이때 `페이지 상한 N에 걸려` 경고가 남는다. 정시 수집이 멈추지 않고 돌 때는 앞선 런이 이미 읽은 구간이라 문제가 없고, 오래 멈췄던 뒤라면 백필로 보충한다.
- 검색 retry 와 백필 재트리거는 네이버를 다시 호출한다. 검색 청크 retry 는 최대 `NEWS_COLLECT_CHUNK_SIZE` 종목 × 키워드 수 × 페이지이고, 백필 재트리거는 KRX100 전체다. jev 판정과 본문 수집은 다시 하지 않는다.
- 청크 하나가 트랜잭션 하나이므로, task 가 도중에 죽으면 그 청크에서 이미 끝낸 jev 호출과 크롤링 결과를 잃는다. 손실 상한이 `NEWS_ARTICLE_CHUNK_SIZE` 다. 작게 잡으면 재처리가 줄고 task 수가 늘어난다.
- jev 판정에 실패한 기사가 남으면 `judge_articles` 는 판정된 기사만 기록하고 실패한다. retry 는 남은 기사만 다시 판정한다. 마지막 시도에도 실패한 기사는 `judge_failed` 로 기록해, 한 기사가 매 런을 실패시키지 않게 한다. 청크의 기사가 처음부터 전부 실패하면 jev 장애로 보고 아무것도 기록하지 않은 채 실패한다. 이 경우 행이 판정 대기로 남아 다음 런이 이어받는다. 마지막 시도에 대부분(5건 이상이고 청크의 절반 초과)이 실패한 경우도 장애로 보고, 실패한 기사를 `judge_failed` 로 적지 않은 채 실패한다.
- `dedupe_articles` 가 돌려주는 청크에는 이번 런이 넣은 기사뿐 아니라 지난 런에서 남은 기사도 들어 있다. 청크가 1000개(Airflow `max_map_length` 보다 작은 값)를 넘으면 앞의 1000개만 돌고 나머지는 다음 런이 이어받는다.
- 정시 수집과 백필이 같은 시각에 돌면 둘 다 같은 남은 기사를 청크에 넣을 수 있다. 각 task 가 시작할 때 행의 상태를 다시 읽으므로 먼저 끝난 쪽의 기사는 건너뛰지만, 정확히 겹쳐 도는 청크는 jev 를 두 번 호출한다. 게다가 정시 수집이 깨운 `news_articles_cluster` 가 백필 기사를 일부만 먼저 배정한다. 그래서 둘을 함께 돌리지 않는다.

### 단계

1~4단계는 종목마다(`search_articles`), 5단계는 새 후보 전체를 한 번에(`dedupe_articles`), 6단계와 7~8단계는 기사 청크마다(`judge_articles`·`crawl_articles`) 돈다.

1. **네이버 검색** (`extractors/search_collector.py`): 종목마다 `search_queries` 의 활성 키워드로 `종목명,키워드` 검색어를 만들어 최신순으로 읽는다. 수집 기간(`collection_cutoff`: 검색 시각에서 `lookback_days` 일 전)보다 오래된 기사가 나오거나 `max_pages` 에 닿으면 멈춘다(`fetch_query_hits`). 결과가 더 있는데 `max_pages` 에서 멈췄으면 경고를 남긴다. 응답 item 은 바로 제목을 정제하고, 자기를 가져온 종목을 `_query_stock = {stock_id, name}` 으로 붙인다(`article_from_hit`). `pubDate`(RFC 2822, `Tue, 27 Oct 2026 09:46:00 +0900`)가 없거나 읽히지 않는 기사는 여기서 버리므로 `published_at` 은 항상 채워진다. 네이버 호출은 초당 2회로 제한하고, 차단(`NewsSearchBlocked`)되면 남은 종목을 검색하지 않고 멈춘다.
2. **제목 필터** (`filters/title_filter.filter_titles`): 제목만 보고 두 가지를 거른다.
   - **검색 종목 포함 여부**: 개체 사전(FlashText, 최장 일치·별칭, `stock_matches.match_title_stocks`)으로 제목의 상장사를 찾아 `_title_stocks` 에 적는다(검색 종목이 먼저). 제목에 검색 종목이 없으면 버린다.
   - **제외 패턴**: 제외 패턴, 스포츠 경기, 감독 제목, 종목 나열 제목을 버린다. 구단 이름이 상장사 표기와 같아서(`DB`·`KT`·`KCC`) 관련성 필터가 기업으로 읽기 때문이다. `KBO`·`프로야구` 만으로는 거르지 않고, 중계·실적·매출 같은 사업 용어가 함께 있으면 남긴다.
3. **URL 중복 제거** (`filters/duplicate_filter.remove_duplicate_by_url`): 같은 기사가 그 종목의 여러 키워드에 걸리면 먼저 걸린 사본만 남긴다. URL 원문이 아니라 MD5 해시로 비교한다(`article_url_hashes`). URL 은 정규화하지 않고 `link`·`originallink` 의 앞뒤 공백만 지워 해싱한다. 기사 id 를 쿼리에 담는 CMS(`articleView.html?idxno=`)가 많아, 쿼리를 버리면 다른 기사가 하나로 묶인다.
4. **장부에 있는 기사 제거 → 후보 저장** (`repositories/news_candidates`): `link`·`originallink` 의 해시가 장부의 `link_hash`·`original_link_hash` 어느 쪽과 같으면 이미 처리했거나 처리 중인 기사다(탈락 포함). 남은 기사만 넣는다(`ON CONFLICT (link_hash) DO NOTHING`). 같은 기사가 여러 종목 검색에 걸리면 먼저 넣은 종목의 행 하나만 남는다. 관련성 필터가 그 행의 제목 종목을 전부 판정하므로 다른 검색 종목도 제목에 있으면 함께 판정된다.
5. **제목 유사 중복 제거** (`filters/duplicate_filter.remove_similar_titles`): 제목이 거의 같은 받아쓰기 기사를 jev 에 보내기 전에 탈락시킨다(`rejected_by = similar_title`). 청크끼리는 서로의 제목을 보지 못하므로 기사 청크로 나누기 전에 한 번에 한다. 규칙은 아래 "제목 유사 중복 제거"에 있다.
6. **jev 관련성 필터** (`filters/relevance_filter`): 제목만 보고 **제목 종목 전부**(`_title_stocks`)를 판정한다. 검색 종목도, 제목에 함께 나온 다른 상장사도 같은 질문으로 판정한다. 통과한 종목만 유형(`deal`·`risk`·`benefit`)과 함께 `_linked_stocks` 에 남고, 하나라도 통과하면 기사는 통과다. 검색 종목이 떨어져도 제목의 다른 종목이 통과하면 그 종목에 연결해 저장한다. 판정 결과는 청크가 끝날 때 장부의 `relevance`·`judged_at` 에 쓰고, 통과 종목이 없으면 `rejected_by = relevance` 로 기록한다.
7. **본문 크롤링** (`extractors/text_fetcher`): 기사 페이지에서 Trafilatura 로 본문을 뽑고(`extractors/article_html`) 남은 안내 문구를 줄 단위로 지운다(`cleaning/body`). Trafilatura 는 `<p>` 없이 `<br>` 로 이어진 본문에서 사진 뒤 문단을 빠뜨리므로, 사진 설명을 지우고 맨 텍스트를 `<p>` 로 감싼 뒤 넘긴다. 페이지가 본문 영역(`articleBody`)을 표시해 두었으면 그 안에서만 뽑는다. 기자명·발행사는 기사 dict 의 `_author`·`_publisher` 에 담기지만 DB 에는 저장하지 않는다. 기사로 보이지 않으면 탈락시킨다(`rejected_by = no_body`). `NEWS_BODY_FETCH_WORKERS` 개의 스레드로 받고, 스레드마다 호스트별 초당 5회로 요청 간격을 지킨다. 언론사 하나가 차단(403)해도 그 기사만 버린다. 다만 장애(차단·서버 오류·타임아웃)로 받지 못한 기사가 청크의 30%를 넘으면(20건 이상일 때) 받은 기사만 저장하고 task 를 실패시킨다. 장애 기사는 탈락으로 적지 않아 retry 나 다음 런이 다시 크롤링한다.
8. **저장**: `news` + `news_stocks`(종목 + `type`)와 장부의 `crawled_at` 을 같은 트랜잭션에 쓴다. 저장에 실패한 기사는 `rejected_by = save_failed` 로 기록한다.

기사에 연결되는 종목은 관련성 필터를 통과한 제목 종목뿐이다. 본문에만 나온 종목은 `news_stocks` 에 들어가지 않는다. 본문의 엔티티 추출, 표기 판정, 관계 추출은 삼중항 파이프라인이 한다.

**본문 품질** (`utils/body_quality.py`): 크롤러가 기사 대신 페이지 보일러플레이트(구독 안내·관련기사 목록·동영상 안내)나 깨진 인코딩을 가져오는 일이 있다. 100자 미만이거나, 8,000자를 넘거나, 한국어 문장이 2개 미만(300자 이상이면 1개 미만)이거나, 비공백 문자의 10% 넘게 latin-1 문자·C1 제어문자인 본문은 기사가 아니라고 본다. `text_fetcher` 는 정제한 본문에 이 판정을 적용한다. 네이버 링크에서 실패하면 언론사 원문 링크를 시도하고, 그래도 기사가 아니면 `_body_rejected` 에 이유를 남기고 버린다.

### 제목 유사 중복 제거

같은 보도자료를 받아쓴 기사가 한 사건에 수십 건씩 들어온다. 5단계는 제목만으로 이를 걸러 jev 호출을 줄인다.

- **유사도**: 제목을 형태소 토큰의 집합(1-gram)으로 바꿔 자카드 유사도를 잰다(`transformers/title_tokens.title_tokens`). 종목 사전에 걸린 표기는 제목에 적힌 그대로 한 토큰이고(표준명으로 바꾸지 않는다), 나머지는 Kiwi 가 뽑은 명사·영문·숫자다. 조사·어미·어순은 유사도에 들어가지 않는다. `NEWS_TITLE_DUPLICATE_MIN` 이상이면 중복이다.
- **비교 대상**: 발행 시각 차이가 `NEWS_TITLE_DUPLICATE_DAYS` 일 이내인 ① 장부에 남아 있는 기사(유사 제목 판정을 거쳤고 탈락하지 않은 행)의 제목, ② 이번 배치에서 이미 남긴 기사의 제목이다. 배치는 발행 시각순으로 보므로 먼저 발행된 기사가 남는다. 받아쓰기 기사는 여러 런에 나뉘어 들어오므로 ①이 있어야 런을 넘어 걸러진다.
- **토큰 저장**: 판정한 기사의 토큰은 남긴 것도 탈락시킨 것도 `news_candidates.title_tokens` 에 적고, ①은 이 값을 읽는다. 토큰이 적힌 행이 판정을 거친 행이다(토큰이 없는 제목은 빈 배열).
- **검색 종목**: 버린 기사의 검색 종목은 따로 넘기지 않는다. 관련성 필터가 남은 기사의 제목 종목을 전부 판정하므로, 그 종목이 남은 기사 제목에 있으면 거기서 판정된다.
- **한계**: 탈락한 기사(jev·본문 탈락 포함)는 비교 대상이 아니므로, 그 기사의 받아쓰기가 뒤 런에 들어오면 jev 에 보낸다. 표기가 다른 같은 종목("모비스"·"현대모비스")은 다른 토큰이다. 종목과 시황 표현만 같은 다른 사건이 묶일 수 있다. "삼성전자·SK하이닉스, 美 반도체 훈풍에 동반 강세"와 "삼성전자·SK하이닉스, 젠슨 황 사임에도 동반 강세"는 토큰 8개 중 4개가 같아 정확히 0.5 다. 종목명만 다른 템플릿 테마 기사도 묶인다.

청크당 수백~수천 건 규모에서는 형태소 분석과 자카드 계산이 충분히 빠르므로 MinHash·SimHash 를 쓰지 않는다. 방식별 비교와 오제거 유형은 [docs/news-title-dedup-experiment.md](../../docs/news-title-dedup-experiment.md) 에 있다.

### jev 관련성 판정

관련성 필터는 jev(TypeSafe System One, `common/clients/jev.py`)를 쓴다. jev 는 생성 모델이 아니라 `state` 에 대한 질문에 확률만 돌려주는 판정 모델이다. 한 기사의 질문을 모두 한 요청에 펼치고(기업 × 질문 넷), 임계값과 결합은 코드가 맡는다. 원시 확률은 `_relevance_judgements` 에 남겨, 골드 평가가 재호출 없이 임계값을 바꿔 볼 수 있게 한다.

**사전 판정** (`stands_alone`): 표기가 더 긴 이름이나 단어의 일부이면(`SK어드밴스드` 의 SK, `카카오워크` 의 카카오, `현대차그룹` 의 현대차) jev 에 묻지 않고 그 기업이 아니라고 확정한다. 그룹·계열사로 넓혀 읽지 않는다.

**state 와 질문** (`build_state`, `prompts/relevance.build_questions(len(companies))`): state 는 제목과 판정 기업(표기·표준명)이다. 질문은 기업마다 넷이고 키는 `c{i}_<질문>` 이다. 질문 본문은 영어, 예시는 한국어 제목이다.

```json
{"headline": "엘앤에프, 삼성SDI에 양극재 공급 계약",
 "companies": [{"surface": "엘앤에프", "name": "엘앤에프"}]}
```

| 질문 | 묻는 것 |
|------|---------|
| `is_company` | 제목의 표기가 그 상장사의 이름으로 쓰였는가. 일반 명사, 지수, 구단 이름으로 쓰였으면 false |
| `has_deal` | 주된 뉴스가 이 기업과 제목에 명시된 상대 사이의 실행된 거래·분쟁이거나, 이 기업이 결정한 소유·구조·자본·주주환원 조치인가 |
| `has_benefit` | 이 기업이 주체이고 자사 사업에 유리한 구체적 동인이 명시됐는가 (수주 기대, 추진 중인 거래, 정책 수혜 등) |
| `has_risk` | 주된 뉴스가 이 기업의 리스크 사안의 전개(발생·악화·해소)이거나 사업에 닿는 불리한 동인인가 |

세 게이트(`has_deal`·`has_benefit`·`has_risk`)에는 공통 규칙을 함께 준다. 원인 없는 주가 변동, 일상 실적 발표, 자사 제품 발표, 행사, 시황 기사는 뉴스로 보지 않는다(`NOT_NEWS`). 기업이 제목의 주어가 아니어도 같은 기준으로 판정한다(`POSITION_RULE`).

응답은 질문마다 확률(`noul`) 하나다.

```json
{"answers": {"c0_is_company": {"noul": 0.98}, "c0_has_deal": {"noul": 0.95}, "c0_has_benefit": {"noul": 0.41}, "c0_has_risk": {"noul": 0.02}}}
```

**판정** (`decide`, `THRESHOLDS`): `is_company ≥ NEWS_RELEVANCE_COMPANY_MIN` 이고 `max(has_deal, has_benefit, has_risk) ≥ NEWS_RELEVANCE_GATE_MIN` 인 종목만 통과해 기사에 연결된다. 제목 종목이 둘이면 `c1_…` 질문이 더 붙고, 응답은 종목 순서대로 `CompanyVerdict` 가 된다.

**유형** (`gate_type`, `news_stocks.type`): 임계값을 넘은 게이트 중 **deal → risk → benefit** 순으로 앞선 것이다. 체결된 계약은 `has_benefit` 도 함께 높게 나오므로 확률이 가장 높은 게이트가 아니라 우선순위로 고른다. 통과하려면 게이트 하나는 넘어야 하므로 유형이 비는 일은 없다.

질문을 고치면 `evals/relevance` 의 골드로 효과를 잰다.

## 클러스터 (jobs/vectorize_articles.py · rebuild_idf.py · assign_clusters.py · promote_clusters.py)

Miranda et al. 2018(*Multilingual Clustering of Streaming News*)의 단일 언어판이다.

- **vectorize_articles**: `term_weights` 가 없는 기사 전량에 서브벡터별 TF 가중치 `{"title", "body", "entities"}` 를 채운다. Kiwi 토큰화·복합명사·불용어 처리는 `clustering/preprocess.py` 에 있고, 개체는 `news_stocks` 의 stock_id 다. 본문 전체를 쓴다.
- **rebuild_idf**: 최근 `NEWS_CLUSTER_IDF_DAYS` 일의 벡터화된 뉴스 전체를 코퍼스로 삼아 `news_cluster_idf_terms`(field·token·df)를 통째로 교체한다. `news_articles_cluster` 매 런의 벡터화 뒤·배정 앞에 돌아 이번 런의 새 기사까지 센다. `all`(제목+본문)은 title∪body 로 따로 센다.
- **assign_clusters**: 벡터화됐고 `cluster_id` 가 없는 기사를 발행 시각순으로 본다.
  - 후보는 `last_published_at` 이 기사 발행 − `NEWS_CLUSTER_CANDIDATE_DAYS` 이후이고 `first_published_at` 이 기사 발행 − `NEWS_CLUSTER_MAX_SPAN_DAYS` 이후인 클러스터다. 뒤 조건은 클러스터의 수명 제한이다. 같은 종목 기사가 며칠에 한 번씩 나와 클러스터가 몇 달 동안 이어지는 것을 막는다.
  - 점수는 서브벡터 4개(title·body·all·entities)의 코사인 φ 와 시간 피처 3개(최신·평균·최초 멤버와의 가우시안, σ=`NEWS_CLUSTER_TIME_SIGMA_HOURS`) s 의 가중합 `Γ = Σ φ·NEWS_CLUSTER_TEXT_WEIGHTS + Σ s·NEWS_CLUSTER_TIME_WEIGHTS` 다.
  - Γ 가 가장 높은 클러스터가 `NEWS_CLUSTER_THRESHOLD` 를 넘으면 그 클러스터에 넣고, 아니면 새 클러스터를 만든다. `news.cluster_score`(Γ)와 `cluster_features`(피처 7개)를 남긴다.
  - centroid 는 TF 합(`centroids`)이고 배정은 바뀌지 않는다. IDF 는 저장하지 않고 판정할 때 곱하므로, 사전이 바뀌어도 기존 클러스터를 다시 만들지 않는다. 클러스터의 표시용 키워드는 centroid 상위 `NEWS_CLUSTER_KEYWORD_COUNT` 개다.
- **promote_clusters**: 두 가지를 한다.
  - 승격: `article_count >= NEWS_CLUSTER_PROMOTE_SIZE` 이고 대표가 없는 클러스터의 대표 기사를 정한다. 멤버 `term_weights` 의 all 벡터로 다른 멤버들과 가장 가까운 기사(메도이드)를 고르며, 본문이 `NEWS_CLUSTER_REPRESENTATIVE_MIN_CHARS` 자 이상인 기사를 우선한다. 최근 `NEWS_CLUSTER_PROMOTE_RETRY_DAYS` 일 안에 갱신된 클러스터만 본다.
  - 제목: 대표가 있고 제목이 없는 클러스터의 제목을 LLM(`chat_model("cluster_title")`)이 짓는다. 입력은 멤버 제목을 발행 시각순으로 최대 `NEWS_CLUSTER_TITLE_HEADLINES` 개이고, `NEWS_CLUSTER_TITLE_MAX_CHARS` 자를 넘으면 다시 요청한다.

`NEWS_CLUSTER_TEXT_WEIGHTS`·`NEWS_CLUSTER_TIME_WEIGHTS`·`NEWS_CLUSTER_THRESHOLD` 는 골드 데이터셋으로 정해 환경변수로 넣는다. 값을 정하는 쪽은 `clustering/` 의 순수 함수(`tokenize`, `build_term_weights`, `with_all`, `vectorize`, `cosine`, `similarity_features`)와 `news_cluster_idf_terms` 를 그대로 써야 피처 정의가 일치한다. 평가는 `evals/clustering` 에 있다.

## 요약 (jobs/summarize_articles.py)

승격된 클러스터의 대표 기사 중 `summary` 가 없는 기사를 요약한다(`transformers/summarizer.py`, `chat_model("summary")`).

- 입력 본문은 `NEWS_LLM_BODY_LIMIT` 자까지, 출력은 `NEWS_LLM_MAX_TOKENS` 토큰까지, 동시 호출은 `NEWS_LLM_MAX_CONCURRENCY` 개까지다.
- 출력은 요약 문단(80자 이하 문장 최대 4개)과 핵심 포인트 2~3개(각 60자 이하)다. 포인트의 종류(`PointKind`)는 `CHANGE`·`AFFECTED`·`SCALE`·`CAUSE`·`RIPPLE` 이다. 형식 검증에 실패하면 한 번 다시 요청한다.
- 결과는 `news.summary`(jsonb: `{"summary": 문단, "points": [{"kind", "text"}]}`)에 쓴다. 요약에 실패한 기사는 `NULL` 로 남아 retry 나 다음 런이 다시 요약한다.

## 실패 처리

`vectorize_articles`·`assign_clusters`·`promote_clusters`·`summarize_articles` 는 건별(기사·클러스터)로 격리해 성공분을 커밋한 뒤, 실패율이 10% 를 넘으면 `FailureRateExceeded` 로 task 를 실패시킨다(`common/failures.py`). 대상 조회가 미처리 상태 기준이므로 retry 는 실패한 건만 다시 처리한다. 대상이 9건 이하이면 1건 실패로도 10% 를 넘는다. `promote_clusters` 는 승격 기록 실패와 제목 생성 실패를 합쳐 판정하고, 대표를 고를 수 없는 클러스터는 실패로 세지 않는다.

## 설정

값은 루트 `.env` 에 둔다. 코드에 기본값이 없으므로 `.env.example` 의 키가 모두 있어야 한다. 괄호 안은 `.env.example` 의 값이다.

| 키 | 의미 |
|----|------|
| `NAVER_CLIENT_ID`, `NAVER_CLIENT_SECRET` | 네이버 뉴스 검색 API 자격 증명 |
| `NEWS_SEARCH_MAX_PAGES` (5) | 정시 수집에서 검색어당 읽는 최대 페이지 수 (페이지당 100건) |
| `NEWS_COLLECT_CHUNK_SIZE` (20) | `search_articles` 청크 하나의 종목 수 |
| `NEWS_ARTICLE_CHUNK_SIZE` (50) | `judge_articles`·`crawl_articles` 청크 하나의 기사 수 |
| `NEWS_BODY_FETCH_WORKERS` (8) | 본문 크롤링 스레드 수 |
| `NEWS_TITLE_DUPLICATE_DAYS` (1), `NEWS_TITLE_DUPLICATE_MIN` (0.5) | 제목 유사 중복의 비교 기간(일)과 자카드 임계값 |
| `NEWS_RELEVANCE_COMPANY_MIN` (0.7), `NEWS_RELEVANCE_GATE_MIN` (0.65) | 관련성 판정 임계값 |
| `NEWS_ENTITY_COMPANY_MIN` (0.7) | 삼중항 엔티티 필터 임계값 |
| `NEWS_LLM_BODY_LIMIT` (12000), `NEWS_LLM_MAX_TOKENS` (1024), `NEWS_LLM_MAX_CONCURRENCY` (8) | 요약 입력 본문 길이, 요약 출력 토큰 상한, LLM·jev 동시 호출 수 |
| `NEWS_CLUSTER_THRESHOLD` (1.0) | 클러스터 편입 임계값 τ |
| `NEWS_CLUSTER_TEXT_WEIGHTS` (1,1,1,1) | title, body, all, entities 순의 텍스트 가중치 |
| `NEWS_CLUSTER_TIME_WEIGHTS` (0.1,0.1,0.1) | last, mean, first 순의 시간 가중치 |
| `NEWS_CLUSTER_TIME_SIGMA_HOURS` (72) | 시간 피처의 가우시안 폭(시간) |
| `NEWS_CLUSTER_CANDIDATE_DAYS` (10), `NEWS_CLUSTER_MAX_SPAN_DAYS` (10) | 후보 클러스터 조회 범위(일), 클러스터 수명(일) |
| `NEWS_CLUSTER_IDF_DAYS` (90) | IDF 사전 코퍼스 기간(일) |
| `NEWS_CLUSTER_PROMOTE_SIZE` (3), `NEWS_CLUSTER_PROMOTE_RETRY_DAYS` (3) | 승격 기준 멤버 수, 승격 재시도 범위(일) |
| `NEWS_CLUSTER_REPRESENTATIVE_MIN_CHARS` (200) | 대표 기사 후보의 본문 길이 하한(자) |
| `NEWS_CLUSTER_KEYWORD_COUNT` (6) | 클러스터 표시용 키워드 수 |
| `NEWS_CLUSTER_TITLE_MAX_CHARS` (25), `NEWS_CLUSTER_TITLE_HEADLINES` (10) | 클러스터 제목 길이 상한(자), 제목 생성에 넣는 멤버 제목 수 |
| `JEV_*`, `GOOGLE_API_KEY`, `GEMINI_*`, `OPENAI_*` | 판정 모델과 채팅 모델 (`pipelines/common/README.md`) |

- 자격 증명이 비어 있으면 해당 task 가 시작할 때 실패한다.
- `NEWS_CLUSTER_TIME_SIGMA_HOURS` 를 바꾸면 `NEWS_CLUSTER_CANDIDATE_DAYS` 도 3σ 이상으로 맞춘다.
- 검색 키워드는 `search_queries` 테이블에서 읽는다. 행 추가·삭제와 `is_active` 변경은 다음 런부터 반영된다.
