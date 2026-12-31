# clustering — 같은 사건의 기사가 같은 클러스터로 묶이는가

- `document.build_term_weights` → `online.assign_online` 과정을 그대로 평가.
  - LLM 은 사용하지 않음.
- 골드 기사를 발행 시각순으로 넣고, 시드(기존 클러스터) 없이 골드 기사끼리만 경쟁시키는 방식.
- **Mock 데이터셋.** DB·종목 사전·DB id 에 기대지 않는다.
  - `gold/<case>/<scenario>.json` 파일 하나가 시나리오(테스트) 하나 — 사건 1~N 개와 그 기사 전문. 정답은 어느 `events[]` 밑에 있는지.
  - IDF 는 `gold/idf.json` (운영 스냅샷을 고정한 모델 파라미터).
  - entities 서브벡터는 파일에 적힌 종목 **이름**. 운영은 종목 id 를 쓰지만 키 문자열만 다르고 계산은 같다.
  - `--mode pooled`(기본)는 전 시나리오 기사가 한 풀에서 경쟁, `--mode isolated` 는 시나리오마다 따로.
- 공통 사항(디렉토리·데이터셋·실행 규약·지표 공통 정의)은 [evals/README.md](../README.md) 참조.

## 1. 실행 방법

```bash
.venv/bin/python -m evals.clustering.run --dry-run                 # 시나리오 파일 읽기·검증만
.venv/bin/python -m evals.clustering.run                           # pooled — 전 시나리오 기사 181건이 한 풀에서 경쟁 (기본)
.venv/bin/python -m evals.clustering.run --mode isolated           # 시나리오마다 따로 — 파일 하나가 독립 테스트
                                                                           # τ·가중치 기본값은 .env 의 NEWS_CLUSTER_*
.venv/bin/python -m evals.clustering.run --threshold 1.2                   # τ 덮어쓰기
.venv/bin/python -m evals.clustering.run --text-weights 1,1,1,0.5 --time-weights .1,.1,.1 --sigma-hours 72
.venv/bin/python -m evals.clustering.run --sweep 0.6:2.0:0.1               # τ 스윕 요약표 (기록하지 않음)
.venv/bin/python -m evals.clustering.run --time-weights 0,0,0 --candidate-days 400 --max-span-days 400   # 시간 피처 끈 변형
```

| 옵션 | 뜻 | 기본 |
|---|---|---|
| `--threshold` | 배정 점수 Γ 문턱 | `NEWS_CLUSTER_THRESHOLD` |
| `--text-weights` | 서브벡터 코사인 가중치 `title,body,all,entities` | `NEWS_CLUSTER_TEXT_WEIGHTS` |
| `--time-weights` | 시간 피처 가중치 `last,mean,first` | `NEWS_CLUSTER_TIME_WEIGHTS` |
| `--sigma-hours` | 시간 피처 가우시안 폭 | `NEWS_CLUSTER_TIME_SIGMA_HOURS` |
| `--candidate-days` / `--max-span-days` | 후보 컷·수명 컷(일) | `NEWS_CLUSTER_CANDIDATE_DAYS` / `_MAX_SPAN_DAYS` |

## 2. Mock Dataset

- `gold/<case>/<scenario>.json` — 파일 하나가 **시나리오(테스트) 하나**. 27개 파일, 사건 61개, 기사 181건.
  - 클러스터링의 정답은 기사 하나가 아니라 기사 **쌍**의 속성("같은 사건인가")이고, 케이스 대부분이 사건 둘을 맞붙이는 함정이다. 그래서 함정 쌍과 그 기사 전부를 파일 하나에 둔다 — 파일 하나를 혼자 읽고 혼자 채점할 수 있다.
  - DB 에 기대지 않는다. 종목은 이름으로 적는다.
  - 로더는 `evals/clustering/dataset.py` (`load_scenarios` · `flatten` · `load_idf_tables`). 폴더 이름과 `case` 가 다르거나 사건·기사 id 가 다른 파일과 겹치면 오류.
- **정답은 구조 자체다.** 어떤 `events[]` 밑에 있는지가 그 기사의 사건 라벨이라 별도 `event_id` 필드가 없다. 싱글턴은 기사 1건짜리 사건.
- `gold/idf.json` — 운영 IDF 스냅샷을 고정한 **모델 파라미터**(라벨 아님). 운영 6,077건의 문서빈도 중 골드 기사의 토큰만. entities 필드는 종목 id 를 이름으로 변환해 두었다. 운영과 같은 가중치라 수치가 10-17 측정과 이어진다.

```json
{
  "case": "similar_title_different_company",
  "title": "대한해운 vs 팬오션 — 같은 날(10-01) 포스코플로우 장기운송계약",
  "note": "제목 템플릿이 거의 같고 종목만 다름",
  "events": [
    {
      "id": "korealines_poscoflow",
      "title": "대한해운 포스코플로우 720억 장기운송계약 (10-01)",
      "articles": [
        {
          "id": "5774",
          "published_at": "2026-10-01T09:34:00+09:00",
          "title": "대한해운, 포스코플로우와 720억 규모 장기화물운송계약 체결",
          "body": ["문단 1", "문단 2", "..."],
          "stocks": ["대한해운"],
          "link": "https://...",
          "note": "같은 날 팬오션 포스코플로우 계약과 제목이 거의 같다"
        }
      ]
    },
    { "id": "panocean_poscoflow", "title": "팬오션 포스코플로우 958억 장기운송계약 (10-01)", "articles": ["..."] }
  ]
}
```

| 필드 | 필수 | 뜻 |
|---|---|---|
| `case` | ○ | 케이스 이름. 폴더 이름과 같아야 한다. 런이 케이스별 지표를 따로 냄 |
| `title` | ○ | 시나리오 한 줄 설명 — 무엇 vs 무엇 |
| `note` | | 함정의 이유, 운영 출력과의 차이 |
| `events[].id` | ○ | 사건 id. 데이터셋 전체에서 유일. 같은 사건의 기사는 같은 클러스터여야 한다 |
| `events[].title` | ○ | 사람이 읽는 사건 설명(날짜·금액 포함) |
| `articles[].id` | ○ | 기사 id(문자열). 데이터셋 전체에서 유일. 원래 DB id 를 쓰지만 의미는 없다 |
| `articles[].published_at` | ○ | ISO 8601. 발행순 투입과 시간 피처에 쓴다 |
| `articles[].title` · `body` | ○ | 제목·본문 전문. body 는 문단 배열(읽기 쉽게 줄마다 한 문단). 문자열도 받는다 |
| `articles[].stocks` | ○ | 상류(엔티티 연결)가 붙인 종목 **이름** 목록. entities 서브벡터의 키로 그대로 들어간다. **입력**이지 채점 대상이 아니다. 운영이 연결한 그대로라 '대상'·'태양'·'레이' 같은 매처 오탐도 들어 있다 |
| `articles[].link` · `note` | | 선택. note 는 논쟁 여지, 운영 클러스터와의 차이 |

- 기사 하나가 두 시나리오에 들어가면 오류. 같은 기사를 다른 함정에도 쓰고 싶으면 시나리오를 합친다.

### 라벨 규칙

- 골드는 기사 원문을 읽고 사람이 기록.
  - 파이프라인의 `cluster_id` 에서 시작하지 않음(순환 평가 방지). 운영 클러스터와의 차이는 `note` 에만 적는다.
- **같은 발표의 후속·분석·(종합) 기사는 같은 사건.**
  - 장초반 속보 → 마감 종합 → 다음날 분석까지 한 사건.
- **같은 회사의 다른 발표는 다른 사건.**
  - 분양 vs 수주, 공시 vs 증권사 리포트, 1분기 vs 2분기 실적, 같은 프로젝트의 다른 단계(수의계약 전망 vs 우선협상대상자 선정)는 분리.
- 한 거래를 공급사·고객사·매도자·매수자 어느 쪽에서 썼든 같은 사건(`both_protagonists`).
- 본문 품질은 수집 단계의 몫이라 본문 정상 기사만 골드에 포함.
  - 크롤링이 실패한(구독 안내 보일러플레이트) 기사는 같은 사건의 정상 기사로 교체.

## 3. 샘플링 기준

- **base 30건 (2026-10-15)** — 크기 3 이상 클러스터가 가장 많은 2주 창(2026-09-25 ~ 10-09)에서 10 사건 × 3건.
  - 같은 종목의 다른 사건이 같은 날 겹치는 조합(대웅제약 2건 + 스카이랩스, GS건설 3건, 리가켐 2건, 가온전선 2건)을 일부러 포함.
  - 처음 뽑은 30건 중 본문 크롤링이 실패한 3건(2732·2716·4388)은 같은 사건의 정상 기사(2734·2715·4386)로 교체.
- 처음에는 운영 DB 조회 스크립트로 후보를 뽑아 선택을 기록했지만, 그 스크립트와 기록(`scripts/`·`datasets/`)은 2026-10-22 에 지웠다. 새 기사는 시나리오 파일에 직접 넣는다.
- **2026-10-22 시나리오 파일로 재구성.** 181건·사건 61개는 그대로 두고 함정 단위로 27개 파일에 묶었다. 한 가지 이동: 삼양엔씨켐 1분기(`samyang_ncc_q1`)는 짝인 케이에엔제이 1분기(`knj_q1`)와 같은 파일에 두기 위해 `earnings_quarters` → `similar_title_different_company` 로 옮겼다. 그래서 아래 표의 케이스별 기사 수와 지금 폴더의 수가 두 케이스에서 다르다(earnings_quarters 9 → 6, similar_title_different_company 14 → 17).

### 시나리오 (파일) 목록

| case | 시나리오 | 사건 | 기사 |
|---|---|---|---|
| `base` | `gs_three_projects` GS건설 분양·우협·분양 · `daewoong_three_events` 대웅제약 제조소·판권·공급 · `gaon_report_vs_transmission` · `ligachem_sot106_vs_abion` | 10 | 30 |
| `earnings_quarters` | `panocean_q1_vs_q2` | 2 | 6 |
| `similar_title_different_time` | `fadu_ssd_three_contracts` 152·287·465억 · `techwing_107` | 4 | 10 |
| `similar_title_different_company` | `poscoflow_korealines_vs_panocean` · `treasury_trust_nk_vs_dreamtech` · `q2_lotte_fine_vs_ildong` · `q1_samyang_vs_knj` | 8 | 17 |
| `same_company_different_deal_same_period` | `gaon_floating_vs_us_solar` · `sec_order_vs_report` | 4 | 12 |
| `same_buyer_different_supplier_same_day` | `samsung_three_suppliers_0413` | 3 | 7 |
| `large_single_event` | `iljin_uk_1871` · `lseco_busduct` | 2 | 30 |
| `singleton` | `week_0926_unrelated` (사건 10개 × 기사 1건) | 10 | 10 |
| `breaking_roundup_followup` | `kepco_westinghouse` · `hyundai_pharma_mife` · `us_nuclear_8_units` | 3 | 12 |
| `long_running_chain` | `hlb_ripifto_vs_liver_inspection` · `dl_seongsu2_preview_vs_selected` | 4 | 13 |
| `both_protagonists` | `hanmi_skhynix_pm` · `skocean_sale` · `sodium_alliance` | 3 | 14 |
| `shared_topic_different_company` | `treasury_burn_yuhan_woori_naver` | 3 | 15 |
| `same_outlet_template_different_company` | `jobpost_template_5` (사건 5개 × 기사 1건) | 5 | 5 |

### 추가 케이스 (`case` 필드)

| case | 내용 | 기사 |
|---|---|---|
| `earnings_quarters` | 같은 종목의 다른 분기 실적 — 팬오션 1분기·2분기, 삼양엔씨켐 1분기 | 9 |
| `similar_title_different_time` | 제목·본문 템플릿이 같은 다른 시기의 공급계약 — 파두 152억(04-13)·287억(05-22)·465억(05-28), 테크윙 107억 | 10 |
| `similar_title_different_company` | 같은 주에 제목 템플릿이 같은 다른 회사 — 대한해운·팬오션 포스코플로우 계약(같은 날), 엔케이·드림텍 자사주 신탁, 롯데정밀화학·일동제약 2분기 실적(같은 날), 케이엔제이 1분기 | 14 |
| `same_company_different_deal_same_period` | 같은 회사의 다른 계약·사건이 하루 간격 — 가온전선 수상태양광 170억(09-14) vs 가온전선·LS에코에너지 美 태양광 케이블(09-15), 쎄크 한화에어로 74억 수주(09-15) vs 쎄크 HBM 검사장비 리포트(09-16) | 12 |
| `same_buyer_different_supplier_same_day` | 같은 날 같은 고객(삼성전자)에 다른 공급사가 같은 템플릿으로 공시 — 씨앤지하이테크 381억·에스티아이 395억·와이씨 422억(04-13) | 7 |
| `large_single_event` | 기준선: 같은 날 기사 15건짜리 단일 사건 둘 — 일진전기 영국 1871억 수주(10-02), LS에코에너지 버스덕트 투자(10-07) | 30 |
| `singleton` | 기준선: 같은 주의 어떤 사건과도 무관한 기사 10건 — 혼자 남아야 하는 기사. pairwise 대신 '싱글턴 유지율'과 '밖과 섞임' 수로 판단 | 10 |
| `breaking_roundup_followup` | 장초반 속보 → (종합) 마감 → 당일·다음날 긴 분석 기사가 한 사건 — 한전 웨스팅하우스, 현대약품 임신중지약, 美 원전 8기 | 12 |
| `long_running_chain` | 같은 종목의 체인 — HLB 리픽투 허가(09-28)와 8일 뒤 후속(10-06), 같은 날 다른 사건(간암 제조시설 실사 종결). DL이앤씨 성수2지구 전망(09-10)과 22일 뒤 선정(10-02)은 다른 단계로 라벨. DB 에 10일을 넘기는 같은 사건의 후속 보도는 없음 | 13 |
| `both_protagonists` | 한 거래를 공급사·고객사·매도자·매수자 쪽에서 쓴 기사 — 한미글로벌/SK하이닉스 PM, SK에코플랜트/디오션/SK오션플랜트 매각(운영은 두 클러스터로 쪼갬), 애경케미칼/에코프로비엠 소듐 동맹 | 14 |
| `shared_topic_different_company` | (10-17, dev 이슈 238) 같은 주제어(자사주·소각·강세)의 다른 회사 발표가 4일 안에 겹침 — 유한양행 4253억 소각(07-24, 3일 뒤 분석 포함) 5건, 우리금융 1500억 매입·소각(07-27) 7건, NAVER 엔비디아 투자 급등(07-27, 자사주 소각 각도 기사 190 포함) 3건. dev 의 구 파이프라인은 세 회사를 한 클러스터로 묶음 | 15 |
| `same_outlet_template_different_company` | (10-17, dev 이슈 3544) 같은 매체(잡포스트)의 '오늘의 증시' 템플릿 기사 — 대덕전자·NAVER·포스코퓨처엠·삼화전기·LS ELECTRIC, 10-08~10-15. 회사가 전부 다르니 각자 혼자 남아야 하는 기사. 운영 DB 에 없어 크롤링해 직접 추가(id 9000001~9000005) | 5 |

- 합계 181건, 사건 61개.

### 케이스가 말해 주는 것 — 시간 피처의 양면성

- `earnings_quarters` 와 `similar_title_different_time` 은 사건 간격이 1주~3개월.
  - 기본 설정(후보 컷 10일, 시간 피처)에서는 시간만으로 갈리는 케이스.
  - 텍스트 유사도 자체가 분기·계약을 구분하는지 보려면 시간을 끈 변형을 같이 실행(`--time-weights 0,0,0 --candidate-days 400 --max-span-days 400`).
- 첫 측정에서 시간을 끄면 팬오션 1·2분기와 파두 계약 3건이 전부 합쳐짐.
  - 분기·금액 토큰은 TF-IDF 에서 변별력이 없고, 시간 피처가 그 역할을 담당.
  - 6일 간격의 파두 287억·465억과 4일 간격의 드림텍·엔케이 자사주 신탁(다른 회사)은 기본 설정에서도 합쳐짐.
- 반대로 `same_company_different_deal_same_period` 는 시간을 끄면 완벽(F1 1.0)하고 기본 설정에서는 전부 합쳐짐(F1 0.571).
  - 하루 차이의 시간 피처(≈0.3)가 텍스트만으로는 τ 아래였던 쌍을 넘기는 구조.
- 시간 피처는 분기 구분을 돕고 같은 회사의 연속 사건 구분을 해치는 양면성.
  - 두 케이스를 함께 보며 가중치·τ 를 정해야 하는 이유.
- 10-17 의 두 케이스는 dev 사이트의 구 파이프라인 클러스터에서 가져온 회귀 가드.
  - 현 파이프라인(τ 1.5)은 둘 다 통과하지만 여유는 크지 않음.
  - 잡포스트 쌍 최고 Γ 1.18, NAVER 190 → 우리금융 centroid 1.17.
  - τ 를 1.2 아래로 내리거나 시간 가중치를 올리면 다시 섞이는 구간.
  - 상세는 [docs/2026-10-17](../docs/2026-10-17-clustering-dev-issues.md) 참조.

## 4. 평가 지표

- 문서 쌍 단위로 "같은 클러스터인가"를 예측과 골드에서 비교(`evals/common/metrics.pairwise_prf`).

| 지표 | 정의 | 읽는 법 |
|---|---|---|
| pairwise precision | 예측에서 같은 클러스터인 쌍 중 골드도 같은 사건인 비율 | 낮으면 **다른 사건을 섞음**(FP) |
| pairwise recall | 골드에서 같은 사건인 쌍 중 예측도 같은 클러스터인 비율 | 낮으면 **같은 사건을 쪼갬**(FN) |
| pairwise F1 | 둘의 조화평균 — 주 지표 | |
| ARI | Adjusted Rand Index. 우연 일치를 0 으로 보정한 분할 일치도, 1 이 완전 일치 | 큰 사건 하나가 지표를 지배하는 영향을 pairwise 보다 덜 받음 |
| 예측 클러스터 / 골드 사건 수 | 싱글턴 수 포함 | 예측이 많으면 쪼갬, 적으면 섞음 쪽 |
| 쪼개진 사건 / 섞인 클러스터 | 골드 사건마다 예측 클러스터 수 > 1 / 예측 클러스터마다 골드 사건 수 > 1 | 어떤 사건·클러스터가 문제인지 |

- **케이스별** — 그 케이스 기사끼리의 쌍만 집계(케이스 안의 사건끼리 섞였는지·쪼개졌는지).
  - 거기에 보조 지표 둘을 추가.
  - **밖과 섞임(cross_case_articles)** — 다른 케이스의 기사와 같은 클러스터가 된 기사 수.
    - 케이스 안 쌍만으로는 안 보이는 누출을 잡는 지표.
  - **싱글턴 유지율(singleton_kept)** — 골드가 혼자인 기사가 예측에서도 혼자 남은 비율.
  - 같은 사건 쌍이 없는 케이스(`singleton`, `same_outlet_template_different_company`)는 pairwise 가 "(쌍 없음)"이라 이 둘로 판단.
- **기사별 진단** — 섞이거나 쪼개진 기사마다 배정 점수 Γ 와 피처 7개(title·body·all·entities 코사인, last·mean·first 시간 유사도)를 출력.
  - "(새 클러스터)"는 어느 후보도 τ 를 못 넘어 새로 만든 경우.
  - 피처를 보면 무엇이 쌍을 넘겼는지(시간인지, 제목 템플릿인지, 종목 id 인지) 바로 확인 가능.

## 5. 성능 평가 결과

- 181건, 사건 61개.
- 2026-10-17, 코드 `e4a4569` 작업 트리, 운영 설정(τ 1.5, text 1/1/1/0.5, time 0.1/0.1/0.1, σ 72h, 후보 컷 10일).

### V1 → V2 비교

- **V1** — 2026-10-15 측정. 같은 모델·같은 설정, 골드 161건(dev 회귀 케이스 2개 추가 전).
- **V2** — 2026-10-17 측정, 골드 181건. 아래 표의 현재 수치와 동일.
- 두 측정은 데이터셋 크기가 다르므로 "더 어려운 케이스 20건을 넣고도 수치가 유지되는가"로 읽음.

| 지표 | V1 (161건) | V2 (181건) | Δ |
|---|---|---|---|
| pairwise precision | 0.863 | 0.873 | +0.010 |
| pairwise recall | 0.974 | 0.971 | −0.003 |
| pairwise F1 | 0.915 | **0.919** | +0.004 |
| ARI | 0.912 | **0.917** | +0.005 |

구 모델(dev 사이트, `2c33f0d` — cap 없는 centroid 배정, 서브벡터·시간 피처 이전)과의 비교는 회귀 케이스 2개에서만 가능:

| case | 구 모델 (dev 클러스터) | 현 모델 |
|---|---|---|
| `shared_topic_different_company` (15건, 사건 3개) | 유한양행·우리금융·NAVER 세 회사 발표가 **한 클러스터**(이슈 238) | 세 회사 세 클러스터 — pairwise F1 0.970, 밖과 섞임 0 |
| `same_outlet_template_different_company` (5건, 전부 싱글턴) | 잡포스트 템플릿 기사 5건이 **한 클러스터**(이슈 3544) | 싱글턴 유지 100%, 밖과 섞임 0 |

- 구 모델이 섞은 끈은 '자사주·소각·강세' 토큰과 매체 문장 틀.
  - 현 모델은 entities 서브벡터(종목 id)가 다른 회사를 0 으로 누르고, 제목·본문·전체 코사인이 따로 들어가 템플릿 본문 하나로는 τ 를 못 넘김.
- 구 모델의 pairwise 수치는 측정하지 않았음. 숫자로 비교하려면 `2c33f0d` 를 같은 181건에 돌려야 함.

### 현재 수치 (V2)

| 지표 | 값 |
|---|---|
| pairwise P / R / F1 | 0.873 / 0.971 / **0.919** (tp 371 · fp 54 · fn 11) |
| ARI | 0.917 |
| 예측 클러스터 / 골드 사건 | 57 / 61 |
| 예측 싱글턴 / 골드 싱글턴 | 20 / 19 |
| 밖과 섞임 | 전 케이스 0 |

| case | 기사 | pairwise F1 | 비고 |
|---|---|---|---|
| `base` | 30 | 1.000 | 같은 종목의 다른 사건이 같은 날 겹치는 조합 전부 분리 |
| `large_single_event` | 30 | 1.000 | 같은 날 15건짜리 사건 둘. centroid 가 흐려져 늦은 기사를 놓치는 일 없음 |
| `breaking_roundup_followup` | 12 | 1.000 | 시간 피처를 끄면 2~3천 자 분석 기사가 분리(F1 0.714) |
| `earnings_quarters` | 9 | 1.000 | 시간 피처를 끄면 팬오션 1·2분기가 합쳐짐(F1 0.667) |
| `singleton` | 10 | (쌍 없음) | 싱글턴 유지 100%, 밖과 섞임 0 |
| `same_outlet_template_different_company` | 5 | (쌍 없음) | 싱글턴 유지 100%, 밖과 섞임 0 |
| `shared_topic_different_company` | 15 | 0.970 (P 1.000, R 0.941) | 세 회사 세 클러스터. NAVER 190 만 191·192 와 갈려 혼자(Γ 1.33 < 1.5) |
| `both_protagonists` | 14 | 0.826 (P 1.000, R 0.704) | SK오션플랜트 매각에서 매도자(SK에코플랜트) 중심 기사 2건이 분리 — 운영과 동일 |
| `similar_title_different_time` | 10 | 0.800 (P 0.667, R 1.000) | 6일 간격의 파두 287억·465억 계약이 합쳐짐 — 운영과 동일 |
| `similar_title_different_company` | 14 | 0.720 (P 0.600, R 0.900) | 드림텍·엔케이 자사주 신탁(4일 간격, 다른 회사)이 합쳐짐 — 운영과 동일 |
| `long_running_chain` | 13 | 0.655 (P 0.487, R 1.000) | HLB 리픽투 허가 8일 뒤 같은 종목의 다른 사건(간암 실사)이 체인에 끼어듦 — 운영과 동일 |
| `same_buyer_different_supplier_same_day` | 7 | 0.625 (P 0.455, R 1.000) | 삼성전자에 같은 날 같은 템플릿으로 공시한 씨앤지하이테크·에스티아이가 합쳐짐 |
| `same_company_different_deal_same_period` | 12 | 0.571 (P 0.400, R 1.000) | 가온전선 수상태양광 vs 美 태양광 케이블, 쎄크 수주 vs 리포트가 합쳐짐 |

시간 피처를 끈 변형(`--time-weights 0,0,0 --candidate-days 400 --max-span-days 400`)과의 비교:

| case | 기본 F1 | 시간 0 F1 |
|---|---|---|
| `earnings_quarters` | 1.000 | 0.667 |
| `similar_title_different_time` | 0.800 | 0.500 |
| `breaking_roundup_followup` | 1.000 | 0.714 |
| `same_company_different_deal_same_period` | 0.571 | **1.000** |

- 이전 측정(161건, 2026-10-15)은 P 0.863 / R 0.974 / F1 0.915, ARI 0.912.
- 10-17 에 추가한 회귀 케이스 2개(20건)는 모두 통과.
- 결과 보고서: [2026-10-17 dev 이슈 회귀 케이스](../docs/2026-10-17-clustering-dev-issues.md).
