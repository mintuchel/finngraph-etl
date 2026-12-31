"""후보 기업 판정(엔티티 필터) 질문 — jev(TypeSafe System One)용.

후보(candidates)는 제목·본문에서 사전에 걸린 기업 전부다 — 제목에 나온 기업도 판정한다. state 는
후보 목록뿐이고, 모델은 후보마다 표기가 든 문장들(제목 포함)을 보고 질문 하나에 답한다.

- `is_company` (Noul): 그 표기가 이 상장사를 가리키는가. 코드 규칙이 못 거르는 동명(대상·DB·흥국생명)·
  원화 표기·페이지 보일러플레이트가 대상이다.

필터는 "이 표기가 그 회사가 맞는가" 만 본다. 기사에서 맡은 역할(당사자·배경·나열·인용 출처)은 묻지
않는다 — 회사가 맞으면 전부 삼중항 추출로 넘기고, 관계가 있는지는 추출 LLM 이 정한다.

jev 는 생성 모델이 아니다. 질문마다 확률만 돌려주므로 판정 기준은 criteria 에 적고, 통과 기준은
nodes.entity_filter 의 임계값이 맡는다. 긴 단어의 일부(SK하이닉스의 SK)는 질문 전에 코드가 거른다
— 같은 모듈의 토큰 규칙.

질문은 영어(jev 의 주 학습 언어), 예시는 한국어 기사 문장이다.
"""

from __future__ import annotations

from typing import Any

IS_COMPANY_TRUE = (
    "The surface form names the listed company itself (including an English or short name), "
    "or a group label or unlisted affiliate name that belongs to this listed company "
    "(SK그룹 → SK, 카카오 계열사 → 카카오, 한화큐셀 → 한화)."
)
IS_COMPANY_FALSE = (
    "An ordinary word that happens to be spelled like the name (대상, 전방, DB as in '재판매 및 "
    "DB 금지'), a sports team or league sponsor that shares the name (KCC in '2026-2027 KCC "
    "프로농구', KT in 'KT 이강철 감독'), won currency notation (한화 약 1조원), an unrelated company "
    "that merely shares "
    "the name (흥국생명 vs 흥국), or page boilerplate: share buttons (카카오톡 URL복사), bylines, "
    "copyright lines, other articles' headlines."
)


def build_questions(count: int) -> dict[str, Any]:
    """state 의 `candidates[0..count)` 에 대한 질문 count 개 — 후보마다 is_company 하나."""
    from typesafe_sdk import Noul, NoulCriteria

    questions: dict[str, Any] = {}
    for i in range(count):
        ref = f"candidates[{i}]"
        questions[f"c{i}_is_company"] = Noul(
            instructions={
                "question": (
                    f"In `{ref}.sentences`, does the surface form `{ref}.surface` refer to the "
                    f"listed company `{ref}.name`, directly or through its group or an "
                    f"unlisted affiliate?"
                ),
            },
            criteria=NoulCriteria(true=IS_COMPANY_TRUE, false=IS_COMPANY_FALSE),
        )
    return questions
