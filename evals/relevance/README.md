# relevance — 검색 종목의 페이지에 저장할 기사인가

- 뉴스 수집 경로의 **관련성 필터**(`filters.relevance_filter.filter_relevant_news`, jev)에 대한 골드 데이터셋.
  - 필터는 기사 제목만 보고, 이 기사를 가져온 **검색 종목**마다 `is_company`(그 표기가 그 상장사를 가리키는가)와 `valid`(`has_deal`·`has_benefit`·`has_risk` 중 하나를 만족하는가)를 판정한다. 둘 다 true 인 검색 종목이 하나라도 있으면 기사를 저장하고 그 종목에 연결한다.
  - 본문에만 나오는 상장사는 이 필터가 보지 않는다 — 본문 엔티티는 삼중항 파이프라인이 찾는다.
- **Mock 데이터셋.** 본문·종목 사전·DB 없이 `gold/<case>/<name>.json` 의 제목과 기업 목록만으로 돈다. 러너는 운영 `filter_relevant_news` 를 그대로 부른다.
- 공통 사항은 [evals/README.md](../README.md) 참조.

## 0. 실행 방법

```bash
.venv/bin/python -m evals.relevance.run --dry-run             # 케이스 파일 검증 + 첫 케이스의 state·질문 JSON. jev 없음
.venv/bin/python -m evals.relevance.run                       # 운영 filter_relevant_news 를 실제 jev 로 (110건 ≈ 15초, 기사당 1요청)
.venv/bin/python -m evals.relevance.run --model jev-1.14.0    # JEV_MODEL 고정 (별칭 jev-latest 는 릴리스마다 바뀐다)
.venv/bin/python -m evals.relevance.run --limit 5
.venv/bin/python -m evals.relevance.tune                      # 가장 최근 런의 원시 확률로 THRESHOLDS 격자 스윕 (호출 없음)
.venv/bin/python -m evals.relevance.tune runs/<file>.json
```

- jev 키는 `.env` 의 `JEV_API_KEY`. 런 파일 `runs/<UTC시각>_<git sha>.json` 에 실제 모델·임계값·기사별 원시 확률이 남는다.
- 런 파일의 기업 행(`kind: company`, 기사마다 검색 종목 하나)에 `scores`(`is_company`·`has_deal`·`has_benefit`·`has_risk`)와 예측·골드 값이, 기사 행(`kind: article`)에 운영 버킷(passed/invalid/failed)과 골드 버킷이 남는다.
- 단위 테스트는 `tests/evals/relevance/` — 가짜 judge 로 골드 로딩·지표·러너 채점·스윕 규칙을 검증한다. jev 는 부르지 않는다.

## 1. 필터의 판정 방식

운영 [relevance_filter.py](../../pipelines/news/transformers/filters/relevance_filter.py) 는 기사당 한 요청에 검색 종목 × Noul 셋을 펼치고 코드가 `THRESHOLDS` 로 결합한다. 질문은 [prompts/relevance.py](../../pipelines/news/prompts/relevance.py).

| 질문 | 뜻 | 결합 (`decide`) |
|---|---|---|
| `is_company` | 표기가 제목에서 그 상장사 자체의 이름으로 쓰였는가. 더 긴 이름·단어의 일부(`SK어드밴스드` 의 SK, `디오션컨소시엄` 의 디오, `현대차그룹` 의 현대차)면 코드(`relevance_filter.stands_alone`)가 jev 에 묻지 않고 false 로 확정한다. jev 는 홀로 선 낱말이 다른 뜻(일반 명사·구단·지수)인지만 본다. 그룹·모회사·비상장 계열사로 넓혀 읽지 않는다 | `stands_alone` ∧ `≥ company_min` (0.7, `NEWS_RELEVANCE_COMPANY_MIN`) |
| `has_deal` | 주된 뉴스가 이 기업과 제목에 명시된 상대 사이의 실행된 거래·분쟁인가 — 거래·공급(계약·수주·납품), 협력(MOU·합작·기술이전), 소유·지배(인수·합병·매각·지분), 분쟁(소송·특허침해). 상대로 명시된 기업(고객사·발주처)과 피인수 기업도 통과. 이미 따낸 수주·체결한 계약·결정한 인수는 상대가 안 적혀도 통과. 결정·발표된 자본·주주환원 조치(자사주 취득·소각·주주환원·배당·유상증자·무상증자·CB·물적분할)도 상대 없이 통과. 기대·검토·추진·설은 false | `max(has_deal, has_benefit, has_risk) ≥ gate_min` (0.65) |
| `has_benefit` | 이 기업이 주체이고 자사 사업에 유리한 구체적 동인이 명시됐는가 — 수주 기대, 추진·협상 중인 거래, 정책 수혜, 수요·가격·시장 확대, 반사이익, 근거를 댄 애널리스트 견해. 상대 없이 이 기업이 마친 유리한 일(품목허가·증설·준공)도 true. 시장 전체 요인과 불리한 동인은 false | |
| `has_risk` | 주된 뉴스가 이 기업의 리스크 사안의 전개(발생·악화·해소)인가 — 사고·생산중단, 품질·안전, 노무, 규제·수사·소송, 지배구조·주주, 실적·신용 충격. 이 기업 사업에 닿는 외부 위협(관세·수출규제·공급망)과 불리한 동인(우려·악재·타격)도 true. 일상적인 실적 감소와 지수·수급에만 닿는 위협은 false | |

- 일상 실적 보도·자사 제품 발표·전시회·시황은 세 게이트 공통 제외 규칙(`NOT_NEWS`)이다.
- 세 게이트는 배타적이지 않다(체결된 계약은 `has_deal`·`has_benefit` 이 함께 높다). 2026-11-09~14 저장분 998건 재채점에서 통과는 0.65 기준 868건(우선순위 deal → risk → benefit 로 유형을 하나만 붙이면 deal 292 / risk 102 / benefit 474)이다. 이전 두 게이트(`has_event`·`has_driver`)는 같은 998건에서 0.7 기준 959건을 통과시켰고, 빠진 기사는 대부분 일상 실적·수급·판매 기록이다.
- 골드는 2026-11-15 에 세 게이트 기준으로 재라벨했다. 이전 두 게이트 기준에서 valid 가 true → false 로 바뀐 것은 영업익 전망(`drop/skinno_skiet_alongside`) 1건이다.
- 통과 = is_company ∧ valid. 동반 상승·비교·나열은 세 게이트 모두의 false 기준이다.
- 같은 기사가 여러 종목 검색에 걸리면 남은 사본의 제목 종목을 모두 판정하고, 하나라도 통과하면 저장한다. 통과한 종목이 없는데 판정이 빠진 종목이 있으면 그 기사는 실패로 분류한다.

### 입력 — `POST /v1/systemone`

```json
{
  "model": "jev-latest",
  "state": {
    "headline": "엘앤에프, 삼성SDI에 양극재 공급 계약",
    "companies": [{"surface": "엘앤에프", "name": "엘앤에프"}]
  },
  "questions": {
    "c0_is_company": {"type": "noul",
      "instructions": {"question": "In `headline`, does the spelling `companies[0].surface` refer to the listed company `companies[0].name`, directly or through its group or an unlisted affiliate it owns?", "evidence": "The headline is the only evidence. …"},
      "criteria": {"true": "The spelling names the listed company itself …", "false": "The spelling is an ordinary word …"}},
    "c0_has_deal": {"type": "noul",
      "instructions": {"question": "Is the MAIN news of `headline` an executed deal or dispute between this company and a counterparty named in the headline? The company is the listed company `companies[0].name`, named in `headline` as `companies[0].surface`.", "main_news": "…", "not_news": "…", "affiliates": "…", "evidence": "…"},
      "criteria": {"true": {"what": "… The named counterparty passes as much as the actor …", "examples": ["…"]}, "false": {"what": "…", "examples": ["…"]}}},
    "c0_has_benefit": {"type": "noul", "…": "…"},
    "c0_has_risk": {"type": "noul", "…": "…"}
  }
}
```

- `companies` 는 이 기사를 가져온 검색 종목들이다. `surface` 는 제목 매치가 찾은 제목 표기('LG엔솔'), `name` 은 사전 표준명('LG에너지솔루션'). 본문은 이 단계에 없다.

### 출력 — 응답과 코드의 판정

```json
{
  "model": "jev-1.14.0",
  "answers": {
    "c0_is_company": {"type": "noul", "noul": 0.98},
    "c0_has_deal": {"type": "noul", "noul": 0.95},
    "c0_has_benefit": {"type": "noul", "noul": 0.72},
    "c0_has_risk": {"type": "noul", "noul": 0.02}
  },
  "usage": {"input_tokens": 1600, "output_tokens": 4}
}
```

```json
{
  "_relevance_judgements": [
    {"name": "엘앤에프", "is_company": true, "valid": true,
     "scores": {"is_company": 0.98, "has_deal": 0.95, "has_benefit": 0.72, "has_risk": 0.02}}
  ],
  "_linked_stocks": [{"stock_id": 66970, "name": "엘앤에프"}]
}
```

- `_relevance_judgements` 는 평가·임계값 조정용이고 저장에는 쓰이지 않는다. `_linked_stocks` 는 통과한 제목 종목이다.

## 2. 골드 형식

`gold/<case>/<name>.json` 하나가 기사 하나. 111건. 폴더 이름(`deal`·`benefit`·`risk`·`drop`)이 케이스이자 기대 결과다.

```json
{
  "title": "SNT에너지, 남부발전 1천282억 수주에 9% 상승",
  "companies": [
    {
      "surface": "SNT에너지",
      "name": "SNT에너지",
      "is_company": true,
      "type": "has_deal",
      "valid": true
    },
    {
      "surface": "남부발전",
      "name": "남부발전",
      "is_company": true,
      "type": "has_deal",
      "valid": true
    }
  ]
}
```

키와 순서는 위가 전부다(`title`, `companies[]` 의 `surface`·`name`·`is_company`·`type`·`valid`).

| 필드 | 뜻 |
|---|---|
| `title` | 기사 제목. 필터가 보는 유일한 입력 |
| `companies[]` | 매처가 제목에서 잡았을 상장사. **첫 번째가 검색 종목** |
| `companies[].surface` | 제목에 실제로 쓰인 표기. jev 가 보는 문자열이라 '대상'·'레이' 같은 오탐 표기, '한화큐셀' 같은 계열사 표기를 그대로 적는다 |
| `companies[].name` | 사전 표준명('한화큐셀' 의 name 은 '한화') |
| `companies[].is_company` | 표기가 제목에서 그 기업 자체의 이름으로 쓰였는가. 더 긴 이름의 일부(계열사 이름 포함)면 false |
| `companies[].type` | 이 기업을 통과시키는 게이트 — `has_deal`·`has_benefit`·`has_risk`. 걸러져야 하면 `""` |
| `companies[].valid` | 세 게이트 중 하나를 통과하는가. `type` 이 `""` 이면 false, 아니면 true. `is_company=false` 면 false |

- 로더가 검사한다: 키가 다 있는가, `type` 이 네 값 중 하나인가, `valid` 와 `type` 이 맞는가, 첫 번째 기업의 `type` 이 폴더(`deal`→`has_deal`, `drop`→`""`)와 맞는가.
- 파일에는 `stock_id` 가 없다. 운영 item 이 요구하는 번호는 `build_item` 이 파일 안 순서(1부터)로 붙인다.
- 2026-11-15 에 이 스키마로 바꾸면서 `stock_id`·`note`(라벨 근거)·`source`·`link` 를 지웠다. 근거 메모가 없으므로 애매한 라벨은 이 README 의 케이스 설명과 성능 절의 놓침 목록을 본다.
- **`companies` 의 모든 행을 채점한다.** 운영이 제목 종목 전부를 판정하기 때문이다(2026-11-15). 첫 행이 검색 종목이고, 폴더는 첫 행의 `type` 이다. 기사는 기업이 하나라도 통과하면 passed 라, `drop` 폴더의 기사도 제목의 다른 기업이 통과하면 저장된다.
- `is_company` 는 "그 기업 자체일 때만 true" 다(2026-11-15). `한화큐셀`·`LS전선`·`SK에코플랜트`·`LG엔솔`·`HD현대重`·`한화證` 의 그룹 표기는 false 이고, 홀로 선 표기(`한진 LCC 3사` 의 한진, `한화큐셀·OCI` 의 OCI, `한화 필리조선소` 의 한화, `삼전·닉스` 의 삼전)는 true 다. 이 기준으로 12개 파일의 라벨을 바꿨고 그중 8개가 `drop` 으로, 1개(`hanjin_lcc_jeju`)가 `deal` 로 옮겨졌다.

### 케이스

폴더가 곧 기대 결과다. 로더(`dataset._validate_folder`)가 첫 번째 기업의 라벨이 폴더와 맞는지 확인한다.

| case | 기사 | 뜻 |
|---|---|---|
| `deal` | 39 | `has_deal` 로 통과해야 하는 제목 — 계약·수주·공급·MOU·공동 개발, 인수·합병·분할·매각·지분, 자사주·주주환원·유상증자·CB, 명시된 상대와의 소송 |
| `benefit` | 20 | `has_benefit` 로 통과해야 하는 제목 — 수주 기대, 정책·수요·시장 수혜, 반사이익, 근거를 댄 애널리스트 견해, 상대 없는 승인·증설·가동 |
| `risk` | 13 | `has_risk` 로 통과해야 하는 제목 — 파업·임단협 쟁의, 제재, 가동 중단, 수주 실패, 자본잠식, 관세·경쟁 위협, 고객사 변화가 자사 제품에 닿는 불리한 동인 |
| `drop` | 39 | 걸러져야 하는 제목 — 그룹·계열사 이름에 붙은 표기만 있는 제목, 시황·수급·금리, 동인 없는 주가 움직임, 일상 실적, 자사 제품 발표·전시회·홍보·IR, 리포트 출처 증권사, 기업이 아닌 표기(대상·태양·구단 이름) |

- 파일 이름은 제목 내용을 줄인 영문 slug 다(`kakao_spinoff_growth.json`). 번호·출처 접두사는 붙이지 않는다.
- 통과 폴더는 "어느 게이트로 통과해야 하는가" 를 기록하지만 채점은 통과 여부만 본다 — 게이트 유형 일치는 재지 않는다. 한 제목이 두 게이트에 해당하면 deal → risk → benefit 순으로 앞선 폴더에 둔다.
- 자본·주주환원 제목은 통과 대상이다(2026-11-15 결정). 자사주 취득·소각·주주환원·유상증자·CB 6건(`woori_earnings_buyback`·`lake_materials_cb`·`kakao_buyback_cancel`·`kakao_shareholder_return`·`lnf_rights_offering`·`hyundai_buyback_review`)은 `deal`, 주주환원 기대 소멸(`shareholder_return_samsung`)은 결정된 조치가 아니라 `risk` 다.

## 3. 지표

| 층위 | 단위 | 지표 |
|---|---|---|
| 기업 단계 | 검색 종목 하나 | 통과(is_company ∧ valid) 이진 P/R/F1, `is_company` 정확도, `valid` 정확도 |
| 기사 단계 | 기사 하나 | passed / invalid 일치율 — 운영이 기사를 저장했을지가 골드와 같은가 |

- 임계값은 런 파일의 원시 확률(`scores`)로 재호출 없이 스윕한다.

## 4. 성능

`runs/20261114T180249Z_8e53295` (is_company = 그 기업 자체, 붙은 표기는 코드가 확정. 임계값 company 0.7 / gate 0.65, 기사 111건·기업 172개·골드 통과 103):

| 지표 | 값 |
|---|---|
| 기업 통과 P / R / F1 | 0.989 / 0.845 / 0.911 (fp 1 / fn 16) |
| is_company 정확도 | 1.000 (172 / 172) |
| 유형 일치 | 0.897 (87개 중 78개) |
| 기사 저장 일치 | 91.9% (102 / 111) |

- is_company 오판이 없다. 붙은 표기는 jev 를 거치지 않으므로 런마다 흔들리지도 않는다.
- 남은 놓침 16개와 오탐 1개(`LG이노텍`, "…삼성전기·LG이노텍 '실적 전망' 엇갈린 까닭")는 전부 게이트(deal·benefit·risk) 쪽이다.
- DB 998건(제목 종목 1,215개)에서 붙은 표기는 103개다 — HLB라이프케어·HLB제약의 HLB(27), 한화증권·한화손해보험의 한화(14), SK해운의 SK(12), 카카오워크의 카카오(11), GS그룹의 GS(10), 삼전닉스의 삼전(7) 등. 통과 기사는 814건, 연결은 942개다(기준을 바꾸기 전 873건·1,017개). 홀로 선 표기를 jev 가 떨어뜨린 것은 5개다(야구단 두산 2, 배구단 스폰서 대한항공, 연재 꼬리표의 포스코, "삼성·SK" 의 SK).

### is_company 를 그룹·계열사로 넓혀 읽던 때


`runs/20261114T175057Z_8e53295` (is_company 기준 보완, 임계값 company 0.7 / gate 0.65, 기사 111건·기업 172개·골드 통과 109):

| 지표 | 값 |
|---|---|
| 기업 통과 P / R / F1 | 0.979 / 0.853 / 0.912 (fp 2 / fn 16) — 직전 런은 1.000 / 0.862 / 0.926 (fp 0 / fn 15) |
| is_company 정확도 | 0.983 (직전 런 0.988, 기준 보완 전 0.965) |

- is_company 를 "그 표기로 시작하는 긴 이름은 그 회사" 에서 "그룹 브랜드 + 사업 단어일 때만" 으로 좁히고, 지수 이름과 "제목이 다른 상장사의 자회사로 적은 계열사" 를 false 기준에 넣었다. `디오`('디오션컨소시엄', 0.85 → 0.57), `SK`('SK가스…자회사 SK어드밴스드', 0.76 → 0.57), `코스피`(0.73 → 탈락)가 떨어진다.
- 남은 is_company 오판은 제목만으로는 가를 수 없는 것이다 — `한진`('한진 LCC 3사', 0.97)과 `OCI`(0.67~0.80)는 그룹의 상장 형제라는 지식이 있어야 하고, `한화`('한화큐셀·OCI', 0.5 안팎)는 런마다 임계값을 오간다.
- DB 998건에서 is_company 판정이 바뀐 종목은 6개다. 떨어진 3개는 두산(야구단), 포스코('포스코 자원보국' 연재 꼬리표), 스페이스X(0.84 → 0.68)이고, 새로 통과한 3개는 'SK온' 의 SK 다.

### is_company 기준 보완 전


`runs/20261114T174458Z_8e53295` (위치 무관 규칙 `POSITION_RULE` 추가, 임계값 company 0.7 / gate 0.65, 기사 111건·기업 172개·골드 통과 109):

| 지표 | 값 |
|---|---|
| 기업 통과 P / R / F1 | 0.968 / 0.844 / 0.902 (fp 3 / fn 17) |
| 유형 일치 (골드·예측 모두 통과한 92개) | 0.924 |
| 기사 저장 일치 | 91.9% (102 / 111) |

- 규칙 추가 전(바로 아래 런)보다 놓침이 27 → 17 로 줄었다. 제목의 다른 종목 놓침은 15 → 8 이다 — 거래 상대편(KSS해운·HMM·팬오션·아이비젼웍스·비투엔 등)이 통과한다. 삼성전자(네오셈 수주, 0.64)·테슬라(납품, 0.56)는 경계값 바로 밑이다.
- 오탐이 1 → 3 으로 늘었다. 셋 다 `is_company` 문제다 — `디오`('디오션컨소시엄' 의 일부, 0.85), `SK`(그룹 표기, 0.76), `OCI`(그룹의 상장 형제, 0.80). 게이트 확률이 올라가면서 is_company 가 느슨한 표기가 드러났다.
- DB 998건(제목 종목 1,215개)은 873건 통과, 연결 1,017개(deal 366 / benefit 542 / risk 109)다.

### 위치 무관 규칙 추가 전


`runs/20261114T174018Z_8e53295` (제목 종목 전부 판정, 임계값 company 0.7 / gate 0.65, 기사 111건·기업 172개·골드 통과 109):

| 지표 | 값 |
|---|---|
| 기업 통과 P / R / F1 | 0.988 / 0.752 / 0.854 (fp 1 / fn 27) |
| 유형 일치 (골드·예측 모두 통과한 82개) | 0.927 |
| 기사 저장 일치 | 89.2% (99 / 111) |

- 놓친 27개 중 12개는 검색 종목(첫 행), 15개는 제목의 다른 종목이다. 다른 종목의 놓침은 대부분 **거래 상대편**이다 — "네오셈, 삼성전자 86억 … 수주" 의 삼성전자(deal 0.21), "HD한국조선해양, KSS해운과 VLGC 3척 수주" 의 KSS해운(0.32), "삼성전기·LG이노텍, 테슬라 납품에 급등" 의 테슬라(0.08). 상대편도 통과시키는 기준이 있지만 제목의 주어가 아닌 기업에서는 확률이 낮다.
- 오탐 1개는 "SK가스도 리벨런싱…자회사 SK어드밴스드 합병" 의 `SK`(그룹 표기, is_company 0.78)다.
- 유형 불일치 6개는 전부 골드 `has_deal` 을 benefit 으로 낸 것이다 — deal 확률이 임계값 밑이고 benefit 만 넘은 경우다(대한항공·아시아나 합병, 삼성전기 테슬라 납품 등).
- 두 번째 이후 행의 라벨은 예전 메모에서 옮긴 것이라 첫 행보다 덜 검토됐다.

### 검색 종목만 판정하던 때(2026-11-15 이전)


`runs/20261114T160654Z_09c1b8e` (세 게이트, 임계값 company 0.7 / gate 0.65, 110건·골드 통과 77):

| 지표 | 값 |
|---|---|
| 통과 P / R / F1 | 1.000 / 0.831 / 0.908 (fp 0 / fn 13) |
| 기사 저장 일치 | 88.2% (97 / 110) |

| case | 기사 | 통과 재현율 (놓침) |
|---|---|---|
| `deal` | 42 | 0.833 (7) |
| `benefit` | 22 | 0.952 (1) |
| `risk` | 14 | 0.643 (5) |
| `drop` | 33 | 통과 없음, 오탐 0 |

- `drop` 33건은 전부 걸러졌다.
- 자본·주주환원 조치를 `has_deal` 에 넣은 뒤 자사주 소각·주주환원·유상증자 제목 4건과 카카오 인적분할·지배구조 개편 3건이 통과한다. CB 분석 기사(0.52)와 자사주 매입 "재검토"(0.28), 주주환원 기대 소멸(`risk`, 0.06)은 놓친다.
- `deal` 놓침 7건 중 5건은 0.52~0.59 에 몰려 있다 — 피인수 소식에 상한가, 테슬라 납품에 급등, 수주에 모회사 강세처럼 주가 반응으로 쓰인 제목과, 검색 종목이 발주처인 수주다. 경계값 근처라 런마다 2~3건이 오간다.
- `risk` 놓침 5건 중 4건은 "젠슨 황 퇴진" 류의 고객사·협력사 변화와 의문형·전망형 제목이다(라벨 자체가 애매한 제목).
- DB 998건(2026-11-09~14 저장분) 재판정은 통과 872건이다(자본 조치 추가 전 868건). 새로 통과한 것에 유상증자 청약·자사주 소각·자사주 매수 기사가 들어 있다.

### 재배치 전(84건, 2026-11-15 재라벨 직후)

`runs/20261114T154423Z_09c1b8e` (세 게이트, 임계값 company 0.7 / gate 0.65, 84건·골드 통과 51):

| 지표 | 값 |
|---|---|
| 통과 P / R / F1 | 1.000 / 0.882 / 0.938 (fp 0 / fn 6) |
| is_company 정확도 / valid 정확도 | 0.988 / 0.923 |
| 기사 저장 일치 | 92.9% (78 / 84) |

| case | 기사 | P / R / F1 (fp / fn) | 기사 일치 |
|---|---|---|---|
| `base` | 11 | 1.000 / 0.833 / 0.909 (0 / 1) | 91% |
| `counterparty` | 15 | 1.000 / 0.867 / 0.929 (0 / 2) | 87% |
| `affiliate_parent` | 12 | 1.000 / 0.889 / 0.941 (0 / 1) | 92% |
| `alongside_rally` | 9 | 1.000 / 1.000 / 1.000 | 100% |
| `macro` | 7 | 1.000 / 1.000 / 1.000 | 100% |
| `homonym` | 12 | 1.000 / 0.833 / 0.909 (0 / 1) | 92% |
| `routine_announce` | 11 | 1.000 / 0.800 / 0.889 (0 / 1) | 91% |
| `market_only` | 7 | 통과 없음, 오탐 0 | 100% |

- 오탐은 없다. 놓친 6건은 전부 `has_deal` 이 0.38~0.62 에 걸린 소유·구조 변경과 협력 기사다 — SK온 수주에 SK이노베이션 강세(0.39), 카카오 인적분할 폭락(0.53), 앤씨앤 피인수 소식에 상한가(0.50), 대한항공·아시아나 합병 시작(0.38, benefit 0.64), 삼성SDI 지분 매각에 강세(0.62), LG이노텍·엔비디아 공동 개발(0.42, benefit 0.58). 주가 반응이나 인용문으로 쓰인 제목에서 확률이 낮다.
- 임계값 스윕(`tune`): 골드만 보면 `gate_min 0.4` 가 P 1.000 R 1.000, `0.5` 가 P 1.000 R 0.980 으로 0.65 보다 높다. 운영이 0.65 인 것은 골드가 아니라 DB 998건 재채점 때문이다 — 0.55 는 915건을 통과시켜 이전 두 게이트(959건)와 거르는 양이 비슷해진다. 골드에는 0.4~0.65 구간의 음성(일상 실적·수급·판매 기록) 사례가 거의 없어, 이 구간의 정밀도는 골드로 재지 못한다.
- jev 는 경계값 근처에서 런마다 1~2건 흔들린다(직전 런은 대한항공이 통과했다).

### 이전 두 게이트(`has_event`·`has_driver`) 기록

아래는 재라벨 전 골드와 이전 질문으로 낸 수치다. 지금 골드·질문과는 비교할 수 없다.

`runs/20261026T141742Z_18bde8d` (jev-1.14.0, 임계값 company 0.5 / gate 0.5, 70건·골드 통과 51):

| 지표 | 값 |
|---|---|
| 통과 P / R / F1 | 0.942 / 0.961 / 0.951 (fp 3 / fn 2) |
| is_company 정확도 / valid 정확도 | 0.986 / 0.940 |
| 기사 저장 일치 | 92.9% (65 / 70) |
| 소요 | 70요청, 15초 안쪽 |

| case | 기사 | P / R / F1 (fp / fn) | 기사 일치 |
|---|---|---|---|
| `base` | 11 | 1.000 / 1.000 / 1.000 | 100% |
| `counterparty` | 15 | 1.000 / 1.000 / 1.000 | 100% |
| `affiliate_parent` | 12 | 0.900 / 1.000 / 0.947 (1 / 0) | 92% |
| `alongside_rally` | 9 | 1.000 / 0.875 / 0.933 (0 / 1) | 89% |
| `macro` | 7 | 0.800 / 1.000 / 0.889 (1 / 0) | 86% |
| `homonym` | 9 | 0.833 / 0.833 / 0.833 (1 / 1) | 78% |
| `market_only` | 7 | 통과 없음, 오탐 0 | 100% |

- 검색 종목이 계약 상대편·피인수 대상인 기사 3건(`counterparty/13~15`)은 전부 통과했다 — `has_event` 의 "명시된 상대·피인수 기업도 참여자" 기준이 작동한다. 국제정세 기사는 사업 연결이 명시된 4건을 전부 통과시키고 지수·환율 기사 2건을 떨어뜨렸다.
- 오판 5건: 한진(그룹의 상장 형제를 그룹으로 읽음, is_company 0.97), LG엔솔(관세 우려에 2차전지주 하락 — 섹터 하락을 자사 동인으로, has_driver 0.77, 골드 `note` 에 "애매"), 엑시콘(제품 상용화를 동인으로, has_driver 0.85, "애매"), SK이노베이션(두 기업 동반 강세 제목의 영업익 전망, has_driver 0.20, "애매"), 삼성SDI(삼성디스플레이 지분 매각, has_event 0.48 — 경계값).
- 임계값 스윕: `gate_min 0.4` 가 F1 0.952 로 0.001 높지만 오탐이 하나 늘어난다(삼성SDI 를 살리고 다른 경계 기업을 들인다). 운영은 2026-10-29 부터 0.55 다 — 골드에서는 0.50 보다 F1 이 0.011 낮지만(P 0.946 R 0.946 vs P 0.932 R 0.982), 10-26~29 수집분 15,899건 재채점에서 0.50~0.55 구간에 걸린 471건이 대부분 기부·학회 참가·기술 소개·기획 기사였다. 0.60 이상은 자사주 취득·생산거점 구축 같은 사건이 함께 빠져 쓰지 않는다. `company_min` 은 0.3~0.8 어디서도 같다.
- jev 는 경계값(0.4~0.6) 근처에서 런마다 1~2건 흔들린다. 같은 골드 60건에서 직전 런은 삼성SDI 가 통과하고 삼성전자(외국인 순매수)가 오탐이었다.
