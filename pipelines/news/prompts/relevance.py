"""관련성 필터 질문 — jev(TypeSafe System One)용.

기사 제목만 보고, 이 기사를 가져온 검색 종목마다 그 표기가 그 기업을 가리키는지(is_company)와
그 기업 페이지에 보여줄 기사인지(has_deal·has_benefit·has_risk)를 판정한다. 결과는 기업 페이지
피드와 저장 여부를 정하므로 애매하면 버린다. 제목의 다른 상장사는 묻지 않는다 — 엔티티 필터가
본문과 함께 판정한다.

jev 는 생성 모델이 아니다. 질문마다 확률만 돌려주므로 Noul 넷으로 따로 묻는다. "다른 기업의
뉴스에 동반 움직임일 뿐이면 통과 아님" 과 일상 실적·자사 제품 발표 같은 공통 제외 규칙은
`NOT_NEWS` 로 세 게이트에 똑같이 준다. 결합과 "애매하면 버림"(임계값)은
filters.relevance_filter 가 맡는다.
질문은 state 의 `companies[i]` 를 가리키는 경로로 쓰고, 한 요청에 기업 × 질문 넷을 모두
펼친다(speculative fan-out). 검색 종목은 대개 하나라 요청당 질문 넷이다.

- `is_company` (Noul): `companies[i].surface` 가 제목에서 상장사 `companies[i].name` 을
  이름으로 쓰였는가. 더 긴 이름·단어의 일부인 표기(SK어드밴스드의 SK, 태양광의 태양)는 코드
  (`relevance_filter.stands_alone`)가 먼저 떨어뜨리고 jev 에 오지 않는다. jev 는 홀로 선 낱말이 다른
  뜻(일반 명사 '대상', 구단, 지수)으로 쓰였는지만 본다 — 그룹·모회사·계열사로 넓혀 읽지 않는다.
- `has_deal` (Noul): 주된 뉴스가 이 기업과 제목에 명시된 상대 사이의 실행된 거래·분쟁인가 —
  거래·공급(계약·수주·납품), 협력(MOU·합작·기술이전), 소유·지배(인수·합병·매각·지분), 자본·
  주주환원(자사주 취득·소각·배당·유상증자·무상증자·CB·물적분할 — 상대 없이도 통과), 분쟁(소송·
  특허침해). 상대로 명시된 기업도 행위자와 같이 통과한다. 이미 따낸 수주·체결한 계약·결정한 인수는
  상대가 안 적혀도 통과한다. 기대·검토·추진·설은 false 다(has_benefit 이 받는다).
- `has_benefit` (Noul): 이 기업이 주체이고 자사 사업에 유리한 구체적 동인이 명시됐는가 — 수주
  기대, 추진·협상 중인 거래, 정책 수혜, 수요·가격·시장 확대, 반사이익, 근거를 댄 애널리스트 견해.
  상대 없이 이 기업이 마친 유리한 일(품목허가·증설·준공)도 여기다.
- `has_risk` (Noul): 주된 뉴스가 이 기업의 리스크 사안의 전개(발생·악화·해소)인가 — 사고·
  생산중단, 품질·안전, 노무, 규제·수사·소송, 지배구조·주주, 실적·신용 충격. 타결·재개·승소 같은
  해소도 통과한다. 이 기업 사업에 닿는 외부 위협(관세·수출규제·공급망)과 불리한 동인(우려·악재·
  타격, 실제든 전망이든)도 여기다.

판정 대상은 제목 종목 전부라 주어가 아닌 기업(고객사·발주처·피인수 대상·뒤 절의 기업)이 많다.
`POSITION_RULE` 이 세 게이트에 "제목에서의 위치와 무관하게 같은 기준" 을 준다 — 이 규칙을 넣기
전에는 거래 상대편의 has_deal 이 0.1~0.3 에 머물렀다(2026-11-15 골드: 재현율 0.752 → 0.844).

세 게이트는 서로 배타적이지 않다 — 체결된 계약은 has_deal 과 has_benefit 이 함께 높게 나온다.
한 게이트의 false 기준에 "다른 게이트 소관" 을 적으면 jev 가 양쪽 확률을 모두 낮춰 협력·인수
기사가 떨어진다(2026-11 DB 998건 재채점). 유형이 하나만 필요하면 호출 쪽이 우선순위로 고른다.

질문은 영어(jev 의 주 학습 언어), 예시는 한국어 제목이다. 규칙을 고치면 관련성 골드
(evals/relevance, 검색 종목 행만 유효)로 효과를 재야 한다.
"""

from __future__ import annotations

from typing import Any

EVIDENCE = (
    "The headline is the only evidence. Never supply an entity, relation, event, or driver from "
    "general knowledge. Judge this company on its own, as a desk editor deciding whether the "
    "article belongs on this listed company's news page."
)
MAIN_NEWS = (
    "The MAIN news is the event or relation the headline reports. A stock price move is not the "
    "news; the stated cause behind it is."
)
POSITION_RULE = (
    "This company does not have to be the grammatical subject or the first company named. Judge "
    "it the same wherever it stands in the headline — as the object, after 에·와·로부터·서, in "
    "a later clause, or inside a quotation: the buyer, customer, orderer, supplier, partner, "
    "acquirer, target, or the company a regulator, union, or rival acts on. What decides is "
    "whether the reported deal, driver, or risk is this company's own. A company the headline "
    "ties to the news only by a shared price move is still not part of it."
)
IS_COMPANY_TRUE = (
    "The spelling stands in the headline as a whole word, and that word is used as this listed "
    "company's name. The spelling given is already the company's registered name or one of its "
    "own short forms (LG엔솔 for LG에너지솔루션, 삼전 for 삼성전자, 한전 for 한국전력, 포스코 for "
    "POSCO홀딩스) — do not doubt the short form. Whatever follows after a space is not part of "
    "the name (HMM 특수화물, 삼성바이오 노조, 셀트리온 목표가, 두산 전자BG). Examples: "
    "'LG전자·삼성전자' names both; '삼성전자의 HBM 수주' names 삼성전자; 'LG전자와 "
    "한화에어로스페이스의 공급계약' names both."
)
IS_COMPANY_FALSE = (
    "The word is used with another meaning: an ordinary word or part of a phrase (대상 in "
    "'임직원 대상 성과급' or '조세 부과 대상'); a market index or exchange (코스피, 코스닥, "
    "나스닥); a sports team that shares the name — the headline is about a game, a player, a "
    "coach, or a league (KT in 'KT, 소노 잡고 2연승', DB in '프로농구 DB, 정관장 잡고 3연승', 두산 "
    "in '두산, 신인 계약금 5억'). Never reason about groups, parents, subsidiaries, or unlisted "
    "affiliates: the question is only whether this word names this company."
)

NOT_NEWS = (
    "Never news on its own, for any question: a price move with no stated cause; a routine "
    "earnings or sales report (실적 발표·영업이익 증감·역대 최대 매출·깜짝 실적·호실적), even "
    "with a figure; the company's own product or technology announcement "
    "(공개·출시·개발·선보인다); an exhibition or conference (참가·개최); a co-marketing or "
    "promotion tie-up; awards, "
    "appointments, CSR, employee compensation; a bare direction word (진출 가속·본격화·박차); "
    "market roundups (시황·수급 동향·특징주 종합); advertising and fragments. Also false when "
    "the news belongs to another company and this one only moves with it, or is named alongside "
    "as a peer or in a '관련주' grouping."
)

GATE_CRITERIA: dict[str, dict[str, Any]] = {
    "has_deal": {
        "question": (
            "Is the MAIN news of `headline` an executed deal or dispute between this company and "
            "a counterparty named in the headline, or a corporate action on its ownership, "
            "structure, capital, or shareholder return that this company has decided?"
        ),
        "true": {
            "what": (
                "The main news is executed, and both sides are named in the headline: this "
                "company and a counterparty (a company, government, agency, or institution). "
                "Supply or trade (계약·수주·공급·납품·선정·위탁·판매); cooperation in a concrete "
                "form (MOU·업무협약·합작·JV·공동개발·제휴·기술이전·라이선스); ownership or control "
                "(인수·합병·매각·분할·지분 취득·투자·최대주주 변경); or a dispute between the two "
                "(소송·특허침해·판결·중재·계약 해지). Executed means signed, awarded, decided, "
                "filed, or ruled. The named counterparty passes as much as the actor; the acquired "
                "or merged company and the company whose stake is sold pass as much as the buyer. "
                "An order, contract, or acquisition this company has already won, signed, or "
                "decided (수주·계약 체결·공급계약·시공사 선정·인수 결정) passes even when the "
                "other side is withheld or given only as a region, an industry, or a description "
                "(英 보험사), as long as the headline states it as done. A change of ownership "
                "or structure that is decided or done passes on its own, with or without a named "
                "buyer: a merger, a spin-off or split, the sale of a subsidiary, a business, or a "
                "stake (합병·인적분할·물적분할·매각·지분 매각·피인수) — for the company that "
                "decides it and for the unit or company being sold, merged, or acquired. A capital "
                "or shareholder-return action this company has decided or announced also passes "
                "on its own, with no counterparty: a share buyback or cancellation, a dividend or "
                "shareholder-return plan, a rights offering, a bonus issue, or a CB or BW issue "
                "(자사주 취득·소각·주주환원·배당 확대·유상증자·무상증자·CB 발행), and a change "
                "to or withdrawal of such a plan. It passes whichever way the stock moved. Match "
                "by "
                "meaning, not verb form."
            ),
            "examples": [
                "HD건설기계, 북미서 발전용 엔진 1600억 수주 → true (won order, buyer withheld)",
                "HD한국조선해양, LNG운반선 2척 수주…6629억원 규모 → true (won order)",
                "엘앤에프, 삼성SDI에 양극재 공급 계약 → true for 엘앤에프 and for 삼성SDI",
                "한미반도체, SK하이닉스서 300억 장비 수주에도 약세 "
                "→ true for SK하이닉스 too (the buyer named after 서)",
                "LG이노텍·삼성전기, 애플 납품 확대에 급등 "
                "→ true for both suppliers and for 애플 (the customer)",
                "카카오, SM엔터 인수…하이브는 지분 전량 매각 "
                "→ true for 카카오, SM엔터 (target), and 하이브 (seller)",
                "SNT에너지, 남부발전 1천282억 수주에 9% 상승 → true for SNT에너지 and 남부발전",
                "LG화학, 도요타와 배터리 소재 합작법인 설립 → true (joint venture)",
                "현대차, 엔비디아와 자율주행 MOU 체결 → true (signed cooperation)",
                "우리로, ETRI 광검출기 기술 이전에 상한가 → true for 우리로",
                "앤씨앤, 비투엔 피인수 소식에 상한가 → true for 앤씨앤 (the acquired company)",
                "SK에코플랜트, SK오션플랜트 지분 전량 매각…4100억 규모 "
                "→ true for SK오션플랜트 (the company whose stake is sold, buyer not named)",
                "SK가스, 자회사 SK어드밴스드 합병 → true (merger with its own subsidiary)",
                "LG화학, 배터리 사업 물적분할 결정 → true (split-off)",
                "KT&G, 3천억 규모 자사주 소각 결정 → true (share cancellation)",
                "에코프로, 1조 유상증자 결정에 급락 → true (rights offering)",
                "셀트리온, 1주당 0.5주 무상증자 → true (bonus issue)",
                "엘앤에프, 2천억 규모 CB 발행 결정 → true (CB issue)",
                "LG에너지솔루션, 中 신왕다에 특허침해 소송 제기 "
                "→ true (dispute with a named party)",
            ],
        },
        "false": {
            "what": (
                "The deal is only expected, considered, negotiated, or rumored "
                "(기대·검토·추진·협상·설·전망); for cooperation, ownership, or a dispute, "
                "the other side is a pronoun, a sector, or not named at all; a marketing or "
                "promotion tie-up; an event that happened at this company with no counterparty "
                "(accident, strike, earnings)."
            ),
            "examples": [
                "한화오션, 캐나다 잠수함 수주 기대감에 강세 → false (expected, not awarded)",
                "카카오, SM엔터 지분 매각 검토설 → false (rumor)",
                "삼성전자, 글로벌 빅테크에 HBM 공급 추진 "
                "→ false (unnamed counterparty, not signed)",
                "동화약품, 가마치통닭과 공동 마케팅 업무협약 → false (promotion tie-up)",
                "엘앤에프, 삼성SDI에 양극재 공급 계약…에코프로비엠도 동반 상승 "
                "→ false for 에코프로비엠",
            ],
        },
    },
    "has_benefit": {
        "question": (
            "Does `headline` name a concrete favorable driver that reaches this company's own "
            "business?"
        ),
        "true": {
            "what": (
                "The headline names which project, policy, product, or market works in this "
                "company's favor: an order or project it may win; a deal that is pursued, "
                "negotiated, considered, or rumored but not yet executed (추진·협상·검토·유력·설) "
                "— an unexecuted deal belongs here, and the counterparty need not be named; a "
                "policy, subsidy, or regulation that helps its industry; rising demand, price, or "
                "market size for its products; a rival's or another country's trouble that shifts "
                "business to it (반사이익); an analyst view that says what it rests on. The driver "
                "may be real or only expected (기대감·전망·수혜). A sector-led headline (방산주, "
                "반도체주) passes for a company it names as a mover when the driver concerns that "
                "sector's business. A geopolitical or macro event counts when the headline says "
                "how it reaches this company's own products, markets, or projects. A favorable "
                "step this company itself completed with no counterparty also counts: a regulatory "
                "approval or filing (품목허가·승인·허가 신청), a plant or capacity investment, "
                "start-up, or completion (증설·착공·준공·가동)."
            ),
            "examples": [
                "한화엔진, 데이터센터용 엔진 성장 기대감에 7%대 강세 "
                "→ true (demand for its own product)",
                "방산주, 폴란드 2차 계약 기대감에 강세…현대로템 6%↑ → true for 현대로템",
                "LS에코에너지, 美 태양광 전력망 시장 확대 → true (a named market for its product)",
                "한화에어로스페이스, 유럽 전쟁 장기화에 수출 기대감 강세 → true",
                "美 중국산 배터리 규제에 LG에너지솔루션 반사이익 전망 "
                "→ true (policy shifting demand)",
                "한화오션, 캐나다 잠수함 수주 기대감에 강세 → true (an order it may win)",
                "삼성전자, 글로벌 빅테크에 HBM 공급 추진 → true (a deal being pursued)",
                "테슬라 ESS 발주 기대에 LG에너지솔루션·삼성SDI 강세 "
                "→ true for both (an order they may win, named in a later clause)",
                "엔비디아, 차세대 HBM 공급사로 SK하이닉스 유력 "
                "→ true for SK하이닉스 (the object of a pursued deal)",
                "셀트리온 스테키마, 유럽 품목허가 승인 → true (regulatory approval)",
                "삼양식품, 2186억원 들여 베트남 공장 짓는다 → true (capacity investment)",
            ],
        },
        "false": {
            "what": (
                "No driver is named, or the driver is market-wide (지수, 외국인·기관 수급, 미국 "
                "증시 훈풍, 금리·환율, 차익 실현) or a bare sector or theme move; the driver is "
                "another company's contract, earnings, or event; politics with no stated link to "
                "this company's business; the driver is unfavorable (우려·타격·악재)."
            ),
            "examples": [
                "삼성전자 2% 강세, 미국발 훈풍 → false (market-wide factor)",
                "바이오주 일제히 급등…알테오젠 8%↑ → false (no driver named)",
                "우리금융지주, 2분기 '깜짝 실적'에 7%대 강세 → false (earnings figure only)",
                "뉴로핏, 미국 시장 진출 '가속페달' → false (direction word, no named driver)",
                "美 관세 우려에 현대차 약세 → false (unfavorable driver)",
            ],
        },
    },
    "has_risk": {
        "question": (
            "Is the MAIN news of `headline` a development in a risk matter at or to this company "
            "— it breaks out, escalates, or is resolved — or a named external threat that the "
            "headline says reaches its business?"
        ),
        "true": {
            "what": (
                "A development stated in the headline in a risk matter at or to this company: "
                "accident or production halt (화재·폭발·정전·가동중단·셧다운·중대재해); quality or "
                "safety (리콜·결함·판매중지·회수); labor (파업·쟁의·임단협·직장폐쇄); "
                "regulation, investigation, or law (과징금·제재·압수수색·기소·담합·영업정지·피소·"
                "패소); governance or shareholders (경영권 분쟁·횡령·배임·행동주의·주주 소송); an "
                "earnings or credit SHOCK (어닝쇼크·적자전환·신용등급 하향·감사의견 거절·유동성 "
                "위기·거래정지). The development may be the outbreak, an escalation, or the "
                "resolution of the matter: a settlement, restart, acquittal, win, or lifted "
                "sanction (타결·재개·무혐의·승소·해제) passes as much as the outbreak. Or an "
                "external threat (관세·수출규제·제재·공급망 차질·원자재 급등) when the headline "
                "says it reaches this company's own products, plants, exports, or costs; the "
                "threat may be executed or announced. Or a concrete unfavorable driver for this "
                "company's own business, real or only expected (우려·악재·타격·여파·차질·부담): "
                "the headline names which policy, price, cost, demand, product, or project works "
                "against this company — a rule or price cut aimed at its products, weak demand or "
                "a failed launch, rising input costs, a lost or cancelled order."
            ),
            "examples": [
                "현대차 울산공장 화재로 생산 중단 → true (accident halting production)",
                "기아, 美서 쏘렌토 14만대 리콜 → true (recall)",
                "삼성전자 노조, 총파업 돌입 → true (strike)",
                "현대차 노사, 임단협 무분규 타결 → true (labor matter resolved)",
                "현대차 울산공장, 화재 사흘 만에 생산 재개 → true (halt resolved)",
                "공정위, 쿠팡에 과징금 1천400억 부과 → true for 쿠팡 (fine)",
                "검찰, 담합 혐의로 현대제철·동국제강 압수수색 "
                "→ true for both (the companies acted on)",
                "협력사 파업에 현대차 생산 차질 → true for 현대차 (halt named in a later clause)",
                "애플, LG디스플레이에 특허 소송 제기 → true for LG디스플레이 (the company sued)",
                "고려아연 경영권 분쟁…영풍·MBK 공개매수 → true for 고려아연 and 영풍",
                "LG디스플레이, 4분기 적자전환…어닝쇼크 → true (earnings shock)",
                "SK온, 신용등급 하향…유동성 위기 우려 → true (credit-rating action)",
                "美 25% 관세에 현대차 수출 타격 불가피 → true (tariff reaching its exports)",
                "알테오젠, 美 약가협상 규정 여파에 16% 급락 → true (a rule hitting its product)",
                "NC, 10% 급락…신작 '아이온2' 흥행 기대 낮아져 "
                "→ true (weak outlook for its product)",
                "메모리도 LCD도 '줄인상'…삼성·LG전자 TV사업 '이중고' → true (rising input costs)",
            ],
        },
        "false": {
            "what": (
                "A price drop with no stated event; a routine earnings decline that is not a "
                "shock (영업이익 감소·실적 부진 전망); an external threat tied only to the index, "
                "foreign flows, or a sector move rather than to this company's business; a risk "
                "at another company, a supplier, or a customer that the headline does not connect "
                "to this one; an unfavorable driver that is market-wide (지수·수급·금리·환율) or "
                "names no cause; a favorable development that settles no risk matter (신용등급 "
                "상향, 수주, 실적 호조)."
            ),
            "examples": [
                "바이오주 일제히 급락…알테오젠 8%↓ → false (only a price move)",
                "관세 우려에 코스피 급락…삼성전자 3%↓ → false (threat reaching only the index)",
                "현대차, 2분기 영업이익 12% 감소 → false (routine earnings report)",
                "현대차 울산공장 화재…부품주 동반 약세 → false for the parts makers",
                "HD건설기계, 합병 효과에 신용등급 'A+' 상향 → false (favorable, no risk matter)",
                "반도체주 불확실성 확대…외국인, SK하이닉스 4700억 매도 → false (flows, no cause)",
            ],
        },
    },
}


def build_questions(count: int) -> dict[str, Any]:
    """state 의 `companies[0..count)` 에 대한 질문 4×count. 답은 `c{i}_<질문>` 키로 돌아온다."""
    from typesafe_sdk import Noul, NoulCriteria

    questions: dict[str, Any] = {}
    for i in range(count):
        ref = f"companies[{i}]"
        subject = f"the listed company `{ref}.name`, named in `headline` as `{ref}.surface`"
        questions[f"c{i}_is_company"] = Noul(
            instructions={
                "question": (
                    f"In `headline`, is the word `{ref}.surface` used as the name of the listed "
                    f"company `{ref}.name` itself?"
                ),
                "evidence": EVIDENCE,
            },
            criteria=NoulCriteria(true=IS_COMPANY_TRUE, false=IS_COMPANY_FALSE),
        )
        for gate, spec in GATE_CRITERIA.items():
            questions[f"c{i}_{gate}"] = Noul(
                instructions={
                    "question": f"{spec['question']} The company is {subject}.",
                    "main_news": MAIN_NEWS,
                    "not_news": NOT_NEWS,
                    "position": POSITION_RULE,
                    "evidence": EVIDENCE,
                },
                criteria=NoulCriteria(true=spec["true"], false=spec["false"]),
            )
    return questions
