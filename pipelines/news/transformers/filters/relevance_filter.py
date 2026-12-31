"""관련성 필터 — 제목의 종목마다 그 종목 페이지에 저장할 기사인가, 어떤 유형인가 (jev, 제목만).

판정 대상은 제목 필터가 종목 사전(StockMatcher)으로 찾은 제목 종목 전부(`_title_stocks`)다. 단
표기가 더 긴 이름·단어의 일부일 뿐이면(`stands_alone` — 'SK어드밴스드' 의 SK, '디오션컨소시엄' 의
디오) jev 에 묻지 않고 그 기업이 아니라고 확정한다. 그룹·계열사로 넓혀 읽지 않는다. 남은 종목은 이
기사를 가져온 검색 종목도, 제목에 함께 나온 다른 상장사도 같은 질문으로 판정한다. 통과한 종목만
기사에 연결(news_stocks)되고, 하나도 통과하지 못한 기사는 버린다. 본문에만 나온 종목은 여기서
다루지 않는다 — 본문의 엔티티·관계는 삼중항 파이프라인의 몫이다.
질문은 넷이다 — is_company(그 표기가 이 기업인가), has_deal(명시된 상대와의 실행된 거래·분쟁이거나
결정된 소유·자본·주주환원 조치인가), has_benefit(자사 사업에 유리한 구체적 동인이 명시됐는가),
has_risk(이 기업의 리스크 사안이거나 불리한 동인인가). "동반 움직임" 질문은 따로 없다: 남의 뉴스에
끌려 움직일 뿐인 종목은 세 게이트가 모두 false 다.
통과한 종목에는 유형(deal·risk·benefit) 하나를 붙인다 — 임계값을 넘은 게이트 중 deal → risk →
benefit 순으로 앞선 것이다(`gate_type`). 체결된 계약은 has_benefit 도 함께 높게 나오므로 확률이
가장 높은 게이트가 아니라 우선순위로 고른다.
"""

from __future__ import annotations

import asyncio
import re
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from functools import lru_cache
from typing import Any

from pydantic import BaseModel, Field

from pipelines.common.clients import jev
from pipelines.common.clients.sdk_errors import reraise_non_retryable
from pipelines.common.config import get_settings
from pipelines.common.failures import NonRetryableError
from pipelines.common.logging import get_logger
from pipelines.news.prompts.relevance import build_questions

logger = get_logger(__name__)

GATES = ("has_deal", "has_benefit", "has_risk")
TYPE_PRIORITY = (("has_deal", "deal"), ("has_risk", "risk"), ("has_benefit", "benefit"))

_NAME_CHAR = r"[가-힣A-Za-z0-9]"
_TRAILING_RUN = re.compile(r"[가-힣A-Za-z0-9\u4e00-\u9fff]*")
_PARTICLES = re.compile(
    r"(?:은|는|이|가|을|를|의|에|도|와|과|로|으로|서|만|랑|이랑|나|이나|엔|론|"
    r"에서|에게|에도|에는|에선|에만|와의|과의|로의|로는|으로의|으론|까지|부터|보다|마저|조차|처럼|"
    r"측|발|發|향|주|株|표|등|들|뿐)"
)


def stands_alone(title: str, surface: str) -> bool:
    """제목에서 표기가 한 번이라도 그 기업 이름 자체로 서 있는가. 더 긴 이름·단어의 일부면 False.

    앞 글자가 이름 글자(한글·영문·숫자)가 아니고, 뒤에 이어 붙은 글자가 없거나 조사뿐일 때 서
    있다. 'SK어드밴스드' 의 SK, '디오션컨소시엄' 의 디오, '현대차그룹' 의 현대차는 False 다.
    """

    start = title.find(surface)
    while start >= 0:
        end = start + len(surface)
        glued_before = start > 0 and re.match(_NAME_CHAR, title[start - 1]) is not None
        trailing = _TRAILING_RUN.match(title, end).group(0)
        if not glued_before and (not trailing or _PARTICLES.fullmatch(trailing)):
            return True
        start = title.find(surface, start + 1)
    return False


_settings = get_settings()
THRESHOLDS = {
    "company_min": _settings.relevance_company_min,
    "gate_min": _settings.relevance_gate_min,
}


class CompanyVerdict(BaseModel):
    """판정 기업 하나의 판정. `scores` 는 jev 원시 확률(평가·임계값 조정용)."""

    name: str
    is_company: bool
    valid: bool
    type: str | None = None
    scores: dict[str, float] = Field(default_factory=dict)


class ArticleVerdict(BaseModel):
    """기사 하나의 판정. 입력 기업 순서대로 하나씩."""

    companies: list[CompanyVerdict]


@dataclass(frozen=True)
class ArticleInput:
    title: str
    companies: tuple[dict[str, str], ...]


Judge = Callable[[ArticleInput], Awaitable[ArticleVerdict]]


@dataclass
class RelevanceResult:
    passed: list[dict[str, Any]] = field(default_factory=list)
    invalid: list[dict[str, Any]] = field(default_factory=list)
    failed: list[dict[str, Any]] = field(default_factory=list)
    latencies_ms: list[float] = field(default_factory=list)


def title_stocks_of(item: dict[str, Any]) -> list[dict[str, Any]]:
    """판정할 기업 — 제목 필터가 종목 사전으로 찾은 제목 종목 전부(`_title_stocks`).

    표기(surface)는 제목 매치의 것이다. 검색 종목이 첫 번째이고 나머지는 제목 등장 순서다
    (`match_title_stocks`). 없으면 빈 목록."""
    return list(item.get("_title_stocks") or [])


def resolve_verdict(
    companies: list[dict[str, Any]], verdict: ArticleVerdict
) -> tuple[bool | None, list[dict[str, Any]]]:
    """판정을 기업으로 되돌린다. (기사 통과 여부, 통과한 기업 [{stock_id, name, type}]) 을 돌려준다.

    판정은 입력 기업과 같은 순서(위치)로 짝을 맞춘다 — jev 는 질문마다 답을 돌려주므로 빠지지
    않지만, 판정이 짧으면 뒤쪽 기업은 판정 없음으로 본다.
    기업은 is_company 와 valid 가 모두 true 일 때만 통과이고 그때 유형(type)이 있다. 기사는 제목
    종목 중 하나라도 통과하면 통과다. 통과한 종목이 없는데 판정이 빠진 종목이 있으면 통과 여부는
    None — 호출자가 실패로 본다.
    """

    judged: dict[int, str | None] = {}
    for company, company_verdict in zip(companies, verdict.companies, strict=False):
        passed = company_verdict.is_company and company_verdict.valid
        judged.setdefault(company["stock_id"], company_verdict.type if passed else None)

    linked = [
        {
            "stock_id": company["stock_id"],
            "name": company["name"],
            "type": judged[company["stock_id"]],
        }
        for company in companies
        if judged.get(company["stock_id"])
    ]
    if linked:
        return True, linked
    if any(company["stock_id"] not in judged for company in companies):
        return None, linked
    return False, linked


def build_state(article: ArticleInput) -> dict[str, Any]:
    """기사 하나의 jev state. 제목과 판정 기업(표기·표준명)만 — 본문은 이 단계에 없다. 순수 함수."""

    return {
        "headline": article.title,
        "companies": [
            {"surface": company["surface"], "name": company["name"]}
            for company in article.companies
        ],
    }


def decide(answers: dict[str, Any], i: int) -> tuple[bool, bool, dict[str, float]]:
    """기업 i 의 (is_company, valid, 원시 확률). THRESHOLDS 로 정한다.

    valid 는 has_deal·has_benefit·has_risk 중 최댓값이 gate_min 이상일 때다. is_company 와 따로
    판정한다 — 연결은 둘 다 true 일 때만이고, 따로 두면 원시 확률을 읽기 쉽다.
    """

    scores = {
        "is_company": answers[f"c{i}_is_company"].noul,
        **{gate: answers[f"c{i}_{gate}"].noul for gate in GATES},
    }
    is_company = scores["is_company"] >= THRESHOLDS["company_min"]
    valid = max(scores[gate] for gate in GATES) >= THRESHOLDS["gate_min"]
    return is_company, valid, scores


def _not_standing(company: dict[str, Any]) -> CompanyVerdict:
    """더 긴 이름의 일부로만 나온 표기의 판정 — jev 를 부르지 않고 그 기업이 아니라고 확정한다."""

    return CompanyVerdict(
        name=company["surface"],
        is_company=False,
        valid=False,
        scores={"is_company": 0.0, **dict.fromkeys(GATES, 0.0)},
    )


def gate_type(scores: dict[str, float]) -> str | None:
    """통과 유형 — gate_min 을 넘은 게이트 중 deal → risk → benefit 순으로 앞선 것. 없으면 None."""

    for gate, name in TYPE_PRIORITY:
        if scores[gate] >= THRESHOLDS["gate_min"]:
            return name
    return None


class RelevanceJudge:
    """jev 호출. 클라이언트는 이벤트 루프 안에서 처음 부를 때 만들고 런이 끝나면 aclose 로 닫는다
    — asyncio.run 마다 루프가 새로 생기므로 루프에 묶인 커넥션을 넘겨 쓰지 않는다."""

    def __init__(self):
        self._client = None

    def _get_client(self):
        if self._client is None:
            self._client = jev.async_client()
        return self._client

    async def aclose(self) -> None:
        client, self._client = self._client, None
        if client is not None:
            await client.aclose()

    async def __call__(self, article: ArticleInput) -> ArticleVerdict:
        return await self.judge(article)

    async def judge(self, article: ArticleInput) -> ArticleVerdict:
        state = build_state(article)
        questions = build_questions(len(article.companies))
        with reraise_non_retryable():
            response = await self._get_client().system_one(state, questions)
        jev.check_answers(questions, response.answers)
        companies = []
        for i, company in enumerate(article.companies):
            is_company, valid, scores = decide(response.answers, i)
            companies.append(
                CompanyVerdict(
                    name=company["surface"],
                    is_company=is_company,
                    valid=valid,
                    type=gate_type(scores) if is_company and valid else None,
                    scores=scores,
                )
            )
        return ArticleVerdict(companies=companies)


@lru_cache
def get_relevance_judge() -> Judge:
    """프로세스당 하나. 처음 부를 때 typesafe_sdk 를 로드하므로 import 시점엔 비용이 없다.

    judge 객체를 돌려준다(호출 가능) — filter_relevant_news 가 런마다 aclose 로 닫을 수 있게."""

    return RelevanceJudge()


async def judge_items(
    items: list[dict[str, Any]], judge: Judge, max_concurrency: int
) -> RelevanceResult:
    buckets: dict[int, str] = {}
    linked: dict[int, list[dict[str, Any]]] = {}
    latencies: list[float] = []
    semaphore = asyncio.Semaphore(max(1, max_concurrency))

    async def one(index: int, item: dict[str, Any]) -> None:
        companies = title_stocks_of(item)
        title = item.get("title", "")
        asked = [company for company in companies if stands_alone(title, company["surface"])]
        if not asked:
            if companies:
                item["_relevance_judgements"] = [
                    _not_standing(company).model_dump() for company in companies
                ]
            buckets[index] = "invalid"
            return
        article = ArticleInput(
            title=title,
            companies=tuple(
                {"surface": company["surface"], "name": company["name"]} for company in asked
            ),
        )

        async with semaphore:
            started = time.monotonic()
            try:
                verdict = await judge(article)
            except NonRetryableError:
                raise
            except Exception as e:
                logger.warning(
                    "관련성 판정 호출 실패: %s / %s: %s", item.get("link", ""), type(e).__name__, e
                )
                buckets[index] = "failed"
                return
            finally:
                latencies.append((time.monotonic() - started) * 1000)

        answered = iter(verdict.companies)
        judgements: list[dict[str, Any]] = []
        for company in companies:
            if company in asked:
                company_verdict = next(answered, None)
                if company_verdict is None:
                    break
            else:
                company_verdict = _not_standing(company)
            judgements.append(company_verdict.model_dump())
        item["_relevance_judgements"] = judgements
        target_valid, passed = resolve_verdict(asked, verdict)
        if target_valid is None:
            buckets[index] = "failed"
            return
        buckets[index] = "passed" if target_valid else "invalid"
        if target_valid:
            linked[index] = passed

    await asyncio.gather(*(one(index, item) for index, item in enumerate(items)))

    result = RelevanceResult(latencies_ms=latencies)
    for index, item in enumerate(items):
        bucket = buckets[index]
        if bucket == "passed":
            item["_linked_stocks"] = linked[index]
        getattr(result, bucket).append(item)
    logger.debug(
        "[jev] 관련성 판정 %d건: 통과 %d / 무효 %d / 실패 %d",
        len(items),
        len(result.passed),
        len(result.invalid),
        len(result.failed),
    )
    return result


async def _judge_and_close(
    items: list[dict[str, Any]], judge: Judge, max_concurrency: int
) -> RelevanceResult:
    try:
        return await judge_items(items, judge, max_concurrency)
    finally:
        await jev.aclose_judge(judge)


def filter_relevant_news(
    items: list[dict[str, Any]],
    judge: Judge | None = None,
    max_concurrency: int | None = None,
) -> RelevanceResult:
    """judge 를 안 주면 jev 싱글톤을 쓴다. 테스트는 가짜 judge 를 넘긴다."""

    if not items:
        return RelevanceResult()

    if judge is None:
        judge = get_relevance_judge()

    if max_concurrency is None:
        max_concurrency = get_settings().llm_max_concurrency

    return asyncio.run(_judge_and_close(items, judge, max_concurrency))
