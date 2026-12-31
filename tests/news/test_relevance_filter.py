"""jev 관련성 필터 단위 테스트. jev 는 부르지 않고 judge 를 페이크로 준다.

판정 대상은 제목 종목 전부다 — 검색 종목도, 제목에 함께 나온 다른 상장사도 같은 질문으로 판정한다.
통과한 종목만 유형(deal·risk·benefit)과 함께 연결된다."""

from __future__ import annotations

import asyncio
from types import SimpleNamespace

import pytest

from pipelines.news.prompts import relevance as questions
from pipelines.news.transformers.filters import relevance_filter
from pipelines.news.transformers.filters.relevance_filter import (
    GATES,
    ArticleInput,
    ArticleVerdict,
    CompanyVerdict,
    build_state,
    decide,
    filter_relevant_news,
    gate_type,
    stands_alone,
)


def _company(stock_id: int, name: str, surface: str | None = None) -> dict:
    return {"stock_id": stock_id, "name": name, "surface": surface or name}


def _item(title: str, company: str, stock_id: int = 100, others: tuple = ()) -> dict:
    """검색 종목이 첫 번째인 제목 기업 목록을 단 기사. others 는 검색하지 않은 제목 기업이다."""
    return {
        "title": title,
        "link": f"https://x/{hash(title)}",
        "_title_stocks": [_company(stock_id, company), *others],
    }


def _company_verdict(surface: str, valid: bool, type: str = "deal") -> CompanyVerdict:
    """is_company 는 true 인 판정. 통과하면 유형이 붙는다(운영 judge 와 같다)."""
    return CompanyVerdict(name=surface, is_company=True, valid=valid, type=type if valid else None)


def _verdict(
    article: ArticleInput, valid: bool = True, per_company: dict | None = None
) -> ArticleVerdict:
    """판정 기업 전부를 valid 로 판정한다. per_company 로 표기별 값을 바꾼다."""
    per_company = per_company or {}
    return ArticleVerdict(
        companies=[
            _company_verdict(c["surface"], per_company.get(c["surface"], valid))
            for c in article.companies
        ]
    )


def _judge_with(**type_by_surface):
    """표기별 유형을 정한 judge — None 이면 탈락. 목록에 없는 표기부터는 판정에서 빠진다."""

    async def judge(article):
        companies = []
        for c in article.companies:
            if c["surface"] not in type_by_surface:
                break
            link_type = type_by_surface[c["surface"]]
            companies.append(
                _company_verdict(c["surface"], link_type is not None, link_type or "deal")
            )
        return ArticleVerdict(companies=companies)

    return judge


def test_each_article_is_judged_once_and_items_without_target_are_invalid():
    good = _item("엘앤에프, 양극재 공급 계약", "엘앤에프")
    market = _item("코스피 7000선 사수… 엘앤에프 강세", "엘앤에프")
    no_target = {"title": "대상 없음", "link": "https://x/none"}
    sent: list[str] = []

    async def judge(article):
        sent.append(article.title)
        return _verdict(article, valid="코스피" not in article.title)

    result = filter_relevant_news([good, market, no_target], judge, 2)

    assert sorted(sent) == sorted([good["title"], market["title"]])
    assert result.passed == [good]
    assert result.invalid == [market, no_target]
    assert result.failed == []
    assert good["_linked_stocks"] == [{"stock_id": 100, "name": "엘앤에프", "type": "deal"}]
    assert "_linked_stocks" not in market


def test_judge_exception_fails_only_that_article():
    a = _item("엘앤에프 A 기사", "엘앤에프")
    b = _item("에코프로 B 기사", "에코프로", stock_id=200)
    c = _item("삼성SDI C 기사", "삼성SDI", stock_id=300)

    async def judge(article):
        if article.title == "에코프로 B 기사":
            raise RuntimeError("jev down")
        return _verdict(article)

    result = filter_relevant_news([a, b, c], judge, 2)

    assert result.passed == [a, c]
    assert result.failed == [b]
    assert result.invalid == []


def test_concurrency_is_bounded_by_max_concurrency():
    items = [_item(f"엘앤에프 기사 {i}", "엘앤에프") for i in range(9)]
    running = {"now": 0, "peak": 0}

    async def judge(article):
        running["now"] += 1
        running["peak"] = max(running["peak"], running["now"])
        await asyncio.sleep(0)
        running["now"] -= 1
        return _verdict(article)

    result = filter_relevant_news(items, judge, 3)

    assert result.passed == items
    assert running["peak"] <= 3


def test_empty_input_skips_llm():
    async def judge(article):
        raise AssertionError("LLM 호출됨")

    result = filter_relevant_news([], judge, 2)

    assert result.passed == [] and result.invalid == [] and result.failed == []


def test_raw_scores_are_kept_on_the_item_for_evaluation():
    item = _item("엘앤에프, 양극재 공급 계약", "엘앤에프")

    async def judge(article):
        return ArticleVerdict(
            companies=[
                CompanyVerdict(
                    name="엘앤에프",
                    is_company=True,
                    valid=True,
                    type="deal",
                    scores={"has_deal": 0.9},
                )
            ]
        )

    filter_relevant_news([item], judge, 1)

    assert item["_relevance_judgements"] == [
        {
            "name": "엘앤에프",
            "is_company": True,
            "valid": True,
            "type": "deal",
            "scores": {"has_deal": 0.9},
        }
    ]


def _three_stock_item() -> dict:
    """삼성전자(100) 검색으로 가져온 기사. SK하이닉스(200)·엔비디아(300)는 제목에 함께 나온 종목이다."""
    return _item(
        "삼성전자·하닉, 엔비디아에 HBM 공급",
        "삼성전자",
        others=(_company(200, "SK하이닉스", "하닉"), _company(300, "엔비디아")),
    )


def test_every_title_stock_is_sent_and_each_passing_one_is_linked_with_its_type():
    item = _three_stock_item()
    sent: list[tuple[dict, ...]] = []

    async def judge(article):
        sent.append(article.companies)
        return await _judge_with(삼성전자="deal", 하닉="benefit", 엔비디아=None)(article)

    result = filter_relevant_news([item], judge, 1)

    assert sent == [
        (
            {"surface": "삼성전자", "name": "삼성전자"},
            {"surface": "하닉", "name": "SK하이닉스"},
            {"surface": "엔비디아", "name": "엔비디아"},
        )
    ]
    assert result.passed == [item]
    assert item["_linked_stocks"] == [
        {"stock_id": 100, "name": "삼성전자", "type": "deal"},
        {"stock_id": 200, "name": "SK하이닉스", "type": "benefit"},
    ]


def test_article_passes_through_another_title_stock_when_the_search_stock_fails():
    item = _three_stock_item()
    judge = _judge_with(삼성전자=None, 하닉=None, 엔비디아="risk")

    result = filter_relevant_news([item], judge, 1)

    assert result.passed == [item]
    assert item["_linked_stocks"] == [{"stock_id": 300, "name": "엔비디아", "type": "risk"}]


def test_article_is_invalid_when_every_title_stock_fails():
    item = _three_stock_item()
    judge = _judge_with(삼성전자=None, 하닉=None, 엔비디아=None)

    result = filter_relevant_news([item], judge, 1)

    assert result.invalid == [item]
    assert "_linked_stocks" not in item


def test_missing_verdict_is_failed_when_no_stock_passes():
    item = _three_stock_item()
    judge = _judge_with(삼성전자=None, 하닉=None)

    result = filter_relevant_news([item], judge, 1)

    assert result.failed == [item]


def test_one_passing_stock_is_enough_even_if_another_verdict_is_missing():
    item = _three_stock_item()
    judge = _judge_with(삼성전자="deal")

    result = filter_relevant_news([item], judge, 1)

    assert result.passed == [item]
    assert item["_linked_stocks"] == [{"stock_id": 100, "name": "삼성전자", "type": "deal"}]


def test_empty_verdict_is_failed_while_other_articles_pass():
    a = _item("엘앤에프·삼성SDI A 기사", "엘앤에프", others=(_company(300, "삼성SDI"),))
    b = _item("에코프로 B 기사", "에코프로", stock_id=200)

    async def judge(article):
        if article.title == "엘앤에프·삼성SDI A 기사":
            return ArticleVerdict(companies=[])
        return _verdict(article)

    result = filter_relevant_news([a, b], judge, 2)

    assert result.passed == [b]
    assert result.failed == [a]


def test_stock_that_is_not_referred_to_is_not_linked():
    item = _item("폴로하이브머티리얼즈, 임직원 대상 성과급", "하이브")

    async def judge(article):
        return ArticleVerdict(
            companies=[CompanyVerdict(name="하이브", is_company=False, valid=True)]
        )

    result = filter_relevant_news([item], judge, 1)

    assert result.invalid == [item]
    assert "_linked_stocks" not in item


def _scores(deal=0.0, benefit=0.0, risk=0.0) -> dict:
    return {"is_company": 0.95, "has_deal": deal, "has_benefit": benefit, "has_risk": risk}


def test_gate_type_prefers_deal_then_risk_then_benefit_among_cleared_gates():
    gate_min = relevance_filter.THRESHOLDS["gate_min"]
    assert gate_type(_scores(deal=gate_min, benefit=0.99)) == "deal"
    assert gate_type(_scores(deal=gate_min, risk=0.99, benefit=0.99)) == "deal"
    assert gate_type(_scores(risk=gate_min, benefit=0.99)) == "risk"
    assert gate_type(_scores(benefit=gate_min)) == "benefit"


def test_gate_type_ignores_gates_below_the_threshold():
    below = relevance_filter.THRESHOLDS["gate_min"] - 0.01
    assert gate_type(_scores(deal=below, benefit=0.9)) == "benefit"
    assert gate_type(_scores(deal=below, risk=below, benefit=below)) is None


def test_build_state_sends_headline_and_companies_only():
    article = ArticleInput(
        title="엘앤에프, 삼성SDI에 양극재 공급",
        companies=(
            {"surface": "엘앤에프", "name": "엘앤에프"},
            {"surface": "삼성SDI", "name": "삼성SDI"},
        ),
    )

    assert build_state(article) == {
        "headline": "엘앤에프, 삼성SDI에 양극재 공급",
        "companies": [
            {"surface": "엘앤에프", "name": "엘앤에프"},
            {"surface": "삼성SDI", "name": "삼성SDI"},
        ],
    }


def _answers(is_company: float, **gates: float) -> dict:
    answers = {"c0_is_company": SimpleNamespace(noul=is_company)}
    for gate in GATES:
        answers[f"c0_{gate}"] = SimpleNamespace(noul=gates.get(gate, 0.0))
    return answers


def test_decide_is_valid_when_any_gate_clears_the_threshold():
    is_company, valid, scores = decide(_answers(0.95, has_risk=0.8), 0)

    assert is_company and valid
    assert scores == {"is_company": 0.95, "has_deal": 0.0, "has_benefit": 0.0, "has_risk": 0.8}


def test_decide_is_invalid_when_every_gate_is_below_threshold():
    _, valid, _ = decide(_answers(0.95, has_deal=0.49, has_benefit=0.3, has_risk=0.2), 0)

    assert not valid


def test_decide_separates_is_company_from_valid():
    is_company, valid, _ = decide(_answers(0.49, has_deal=0.9), 0)

    assert not is_company and valid


def test_questions_cover_every_company_with_four_questions_each():
    built = questions.build_questions(3)

    assert len(built) == 12
    assert {k for k in built if k.startswith("c2_")} == {
        "c2_is_company",
        "c2_has_deal",
        "c2_has_benefit",
        "c2_has_risk",
    }
    assert "`companies[2].surface`" in built["c2_is_company"].instructions["question"]
    assert "`companies[2].name`" in built["c2_has_deal"].instructions["question"]


def test_questions_keep_the_gate_boundaries_and_the_namesake_rule():
    built = questions.build_questions(1)

    deal = built["c0_has_deal"].criteria
    benefit = built["c0_has_benefit"].criteria
    risk = built["c0_has_risk"].criteria
    assert "counterparty passes as much as the actor" in deal["true"]["what"]
    assert "acquired or merged company" in deal["true"]["what"]
    assert "whose stake is sold" in deal["true"]["what"]
    assert "even when the other side is withheld" in deal["true"]["what"]
    assert "expected, considered, negotiated, or rumored" in deal["false"]["what"]
    for word in ("자사주 취득", "주주환원", "유상증자", "무상증자", "물적분할", "CB 발행"):
        assert word in deal["true"]["what"]
    assert "not yet executed" in benefit["true"]["what"]
    assert "market-wide" in benefit["false"]["what"]
    assert "the driver is unfavorable" in benefit["false"]["what"]
    assert "deal question" not in benefit["false"]["what"]
    assert "reaches this company's own products, markets, or projects" in benefit["true"]["what"]
    assert "resolution of the matter" in risk["true"]["what"] and "타결" in risk["true"]["what"]
    assert "unfavorable driver" in risk["true"]["what"]
    assert "earnings or credit SHOCK" in risk["true"]["what"] and "어닝쇼크" in risk["true"]["what"]
    assert "tied only to the index" in risk["false"]["what"]
    for gate in ("has_deal", "has_benefit", "has_risk"):
        not_news = built[f"c0_{gate}"].instructions["not_news"]
        assert "역대 최대 매출" in not_news and "only moves with it" in not_news
        assert "'관련주'" in not_news
    for gate in ("has_deal", "has_benefit", "has_risk"):
        position = built[f"c0_{gate}"].instructions["position"]
        assert "does not have to be the grammatical subject" in position
        assert "buyer, customer, orderer" in position
        assert "only by a shared price move" in position
    assert "subject of" not in built["c0_has_benefit"].instructions["question"]
    company = built["c0_is_company"].criteria
    assert "as a whole word" in company["true"]
    assert "do not doubt the short form" in company["true"]
    assert "임직원 대상 성과급" in company["false"]
    assert "코스피" in company["false"] and "프로농구 DB" in company["false"]
    assert (
        "Never reason about groups, parents, subsidiaries, or unlisted affiliates"
        in (company["false"])
    )
    assert "affiliate it owns" not in company["true"]
    assert "itself" in built["c0_is_company"].instructions["question"]
    for gate in ("has_deal", "has_benefit", "has_risk"):
        assert "affiliates" not in built[f"c0_{gate}"].instructions


@pytest.mark.parametrize(
    "title, surface",
    [
        ("LG전자·삼성전자, 가전 동맹", "LG전자"),
        ("LG전자·삼성전자, 가전 동맹", "삼성전자"),
        ("삼성전자의 HBM 수주", "삼성전자"),
        ("LG전자와 한화에어로스페이스의 공급계약", "LG전자"),
        ("LG전자와 한화에어로스페이스의 공급계약", "한화에어로스페이스"),
        ("HD한국조선해양, KSS해운서 LPG선 2척 수주", "KSS해운"),
        ("…한화에어로는 '수출'·KAI는 '양산'", "한화에어로"),
        ("젠슨 황 퇴진…삼전·닉스 HBM 공급전 변수", "삼전"),
        ("美삼성전자發 훈풍", "삼성전자"),
        ("한화 필리조선소, 적자 더 커졌다", "한화"),
        ("삼성바이오 노조, 파업 돌입", "삼성바이오"),
        ("KT 박윤영 대표…부담은 KT클라우드에", "KT"),
        ("삼성전자, 임직원 대상 성과급 지급", "대상"),
    ],
)
def test_stands_alone_when_the_spelling_is_a_whole_word(title, surface):
    assert stands_alone(title, surface)


@pytest.mark.parametrize(
    "title, surface",
    [
        ("SK가스도 리벨런싱…자회사 SK어드밴스드 합병", "SK"),
        ("SK오션플랜트…디오션컨소시엄이 인수", "디오"),
        ("한화큐셀, 美 조지아 솔라허브 가동 시작", "한화"),
        ("한화證 “피에스케이홀딩스, 수혜”", "한화"),
        ("HD현대重, KDDX 수주 실패", "HD현대"),
        ("LG엔솔, 美 2.4조 ESS 공급 계약", "LG"),
        ("현대차그룹, 에어리퀴드차이나와 협력", "현대차"),
        ("포스코-GS그룹, AI 데이터센터 협력", "GS"),
        ("삼전닉스 中공장 영향권", "삼전"),
        ("카카오워크 해킹…메일 유출", "카카오"),
        ("대한항공우·아시아나IDT 30% 급등", "대한항공"),
        ("폴로하이브머티리얼즈, 공급 계약 체결", "하이브"),
        ("부유체 공급 우선협상대상자 선정", "대상"),
        ("美 태양광 전력망 시장 확대", "태양"),
        ("엘앤에프 CB 발행", "삼성SDI"),
    ],
)
def test_does_not_stand_alone_inside_a_longer_name_or_word(title, surface):
    assert not stands_alone(title, surface)


def test_glued_spellings_are_not_sent_to_jev_and_are_never_linked():
    item = _item(
        "SK가스, 자회사 SK어드밴스드 합병",
        "SK가스",
        others=(_company(200, "SK"),),
    )
    sent: list[tuple[dict, ...]] = []

    async def judge(article):
        sent.append(article.companies)
        return _verdict(article)

    result = filter_relevant_news([item], judge, 1)

    assert sent == [({"surface": "SK가스", "name": "SK가스"},)]
    assert result.passed == [item]
    assert item["_linked_stocks"] == [{"stock_id": 100, "name": "SK가스", "type": "deal"}]
    assert [j["name"] for j in item["_relevance_judgements"]] == ["SK가스", "SK"]
    skipped = item["_relevance_judgements"][1]
    assert skipped["is_company"] is False and skipped["valid"] is False
    assert skipped["type"] is None and skipped["scores"]["is_company"] == 0.0


def test_article_whose_spellings_are_all_glued_is_invalid_without_calling_jev():
    item = _item("카카오워크 해킹…메일·첨부파일 유출", "카카오")

    async def judge(article):
        raise AssertionError("LLM 호출됨")

    result = filter_relevant_news([item], judge, 1)

    assert result.invalid == [item]
    assert "_linked_stocks" not in item
    assert [j["is_company"] for j in item["_relevance_judgements"]] == [False]


def test_latency_is_recorded_per_judge_call_including_failures():
    a = _item("엘앤에프 A 기사", "엘앤에프")
    b = _item("에코프로 B 기사", "에코프로", stock_id=200)
    c = {"title": "검색 종목 없음", "link": "https://x/none", "_title_stocks": []}

    async def judge(article):
        if article.title == "에코프로 B 기사":
            raise RuntimeError("jev down")
        return _verdict(article)

    result = filter_relevant_news([a, b, c], judge, 2)

    assert len(result.latencies_ms) == 2
    assert all(ms >= 0 for ms in result.latencies_ms)


class _FakeClient:
    """만든 루프에 묶인 클라이언트 흉내. 다른 루프에서 부르면 실제 SDK 처럼 루프가 닫혔다고 한다."""

    def __init__(self, drop: set[str]):
        self.loop = asyncio.get_running_loop()
        self.drop = drop
        self.closed = False

    async def system_one(self, state, questions):
        if asyncio.get_running_loop() is not self.loop:
            raise RuntimeError("Event loop is closed")
        return SimpleNamespace(
            answers={k: SimpleNamespace(noul=0.9) for k in questions if k not in self.drop}
        )

    async def aclose(self):
        self.closed = True


@pytest.fixture
def fake_jev(monkeypatch):
    from pipelines.common.clients import jev

    created: list[_FakeClient] = []
    drop: set[str] = set()

    def factory():
        client = _FakeClient(drop)
        created.append(client)
        return client

    monkeypatch.setattr(jev, "async_client", factory)
    relevance_filter.get_relevance_judge.cache_clear()
    yield created, drop
    relevance_filter.get_relevance_judge.cache_clear()


def test_production_judge_survives_a_second_asyncio_run(fake_jev):
    created, _ = fake_jev

    for _ in range(2):
        item = _item("엘앤에프, 양극재 공급 계약", "엘앤에프")
        result = filter_relevant_news([item], max_concurrency=1)
        assert result.passed == [item] and result.failed == []
        assert item["_linked_stocks"] == [{"stock_id": 100, "name": "엘앤에프", "type": "deal"}]

    assert len(created) == 2 and all(client.closed for client in created)


def test_production_judge_fails_the_article_naming_missing_answers(fake_jev, caplog):
    _, drop = fake_jev
    drop.add("c0_has_risk")
    item = _item("엘앤에프, 양극재 공급 계약", "엘앤에프")

    with caplog.at_level("WARNING"):
        result = filter_relevant_news([item], max_concurrency=1)

    assert result.failed == [item]
    assert "답이 없다" in caplog.text and "c0_has_risk" in caplog.text
    assert "KeyError" not in caplog.text
