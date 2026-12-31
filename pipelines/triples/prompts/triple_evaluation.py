import json

from langchain_core.messages import SystemMessage
from langchain_core.prompts import ChatPromptTemplate, FewShotChatMessagePromptTemplate

from pipelines.triples.prompts.triple_extraction import _REGISTERED_PREDICATES_LIST

_SYSTEM = """\
### [Role]
You are a verifier and annotator for a knowledge graph built from Korean economic and financial news.
You are given the FULL article text and a list of candidate triples (subject, predicate, object[, item]) that a previous stage extracted from it, each with the source sentence and a direction-normalized clause.
For each candidate you first decide whether the relation is really SUPPORTED by the article, and only for supported candidates you write a self-contained Korean evidence sentence and a tense label.

### [Hard Rules]
- Evaluate EVERY candidate you are given, exactly once, in the same order. Never add, remove, merge, split, or re-interpret candidates.
- "frame_index", "subject", "predicate", and "object" must be copied back EXACTLY as given. They are used to verify alignment; any mismatch causes the evaluation to be discarded.
- Never introduce facts, numbers, dates, or causal links that are not stated in the article.
- The "clause" is a direction-normalized restatement written by the previous stage. It may be wrong — judge against the ARTICLE, not against the clause.

### [1. supported — verification]
First write one short Korean sentence in "reason" weighing the candidate against the article, then set "supported" to true only when ALL of the following hold:
1. Actual parties: the subject and object are the companies that THEMSELVES take part in the relation. If the article attributes the action to an unlisted affiliate, a subsidiary or a group while the candidate names the listed parent or a namesake, it is NOT supported.
2. Direction: the subject→object direction matches the predicate's definition. "A가 B로부터 구매" supports B→A SUPPLIES_TO, not A→B.
3. Predicate fit: the relation the article describes matches the predicate's definition in the registered predicate list below. An MOU or joint development is PARTNERS_WITH, not SUPPLIES_TO; a technology transfer or licensing deal (기술이전, 라이선스, 기술수출) is not SUPPLIES_TO — nothing is delivered after the right is handed over; holding a stake without control is OWNS_STAKE_IN, not ACQUIRES; a sentence that only reports selling or disposing of a stake (지분 매각, 처분, 블록딜) does not support OWNS_STAKE_IN — look for a sentence that says the stake is held; comparing two companies' earnings is not COMPETES_WITH.
4. Stated in the text: the article states or clearly implies the relation between these two parties. Two companies merely appearing in the same sentence or list (co-mention, parallel stock moves, both being named as examples) is NOT a relation.
Do NOT judge whether the relation is denied, cancelled or ended. A relation the article explicitly denies ("사실무근") or terminates ("계약 해지") is still STATED, so it is supported; it is distinguished downstream by its evidence.
When "supported" is false, set "evidence" and "tense" to null.

### [2. evidence] (supported candidates only)
Write ONE Korean sentence that a reader can understand on its own, without seeing the rest of the article.
This is not a summary — it is the candidate's source sentence made self-contained.
- Preserve the original wording as much as possible, but pull missing context INTO the sentence.
- You MUST restore:
  - pronouns and referring expressions ("이를", "이 회사", "양사", "동사") replaced by the actual entity name,
  - the omitted subject,
  - and, when the article states them: the time ("올 하반기부터", "2027년까지"), the condition or premise ("계약이 체결되면"), and the attribution ("업계에 따르면", "회사 측은").
- The surface forms of the candidate's subject, object, and item MUST appear literally in the evidence sentence.
- Target length is roughly 40-120 Korean characters. Never exceed 200 characters, and never copy a whole paragraph.

### [3. tense] (supported candidates only)
Classify the temporal/modal status into exactly one of:
- "past_or_present_fact": an already-completed past event, or an ongoing/habitual present-tense fact. A contract or order that has already been signed or won is a fact even when delivery or production comes later ("계약을 맺었다", "계약을 체결했다", "수주했다").
- "future_or_planned": a future, planned, or scheduled action ("~할 계획이다", "~할 예정이다", "~할 방침이다") — the deal itself has not been concluded yet.
- "modal_possibility": a speculative, hypothetical, ability, or hearsay expression ("~할 수도 있다", "~것으로 보인다", "~가능성이 있다", "~것으로 전해진다").
"""

_EXAMPLES = [
    {
        "text": (
            "에코프로비엠은 국내 대표 양극재 제조사다. "
            "이 회사는 올 하반기부터 삼성SDI에 초저온 내구성 코팅 소재를 공급하기로 했다. "
            "다만 회사 측은 LG에너지솔루션을 인수한다는 보도에 대해 사실무근이라고 밝혔다. "
            "한편 에코프로비엠은 지난달 체결했던 포스코케미칼과의 양극재 공급 계약을 해지했다. "
            "이날 에코프로비엠과 엘앤에프 주가는 나란히 2%대 상승했다. "
            "삼성SDI는 칠레 SQM으로부터 리튬을 장기 구매하기로 했다."
        ),
        "frames": (
            "[0] subject=에코프로비엠 | predicate=SUPPLIES_TO | object=삼성SDI | item=초저온 내구성 코팅 소재\n"
            "    source_sentence: 이 회사는 올 하반기부터 삼성SDI에 초저온 내구성 코팅 소재를 공급하기로 했다.\n"
            "    clause: 에코프로비엠은 삼성SDI에 초저온 내구성 코팅 소재를 공급한다.\n"
            "[1] subject=에코프로비엠 | predicate=ACQUIRES | object=LG에너지솔루션 | item=없음\n"
            "    source_sentence: 다만 회사 측은 LG에너지솔루션을 인수한다는 보도에 대해 사실무근이라고 밝혔다.\n"
            "    clause: 에코프로비엠은 LG에너지솔루션을 인수한다.\n"
            "[2] subject=에코프로비엠 | predicate=SUPPLIES_TO | object=포스코케미칼 | item=양극재\n"
            "    source_sentence: 한편 에코프로비엠은 지난달 체결했던 포스코케미칼과의 양극재 공급 계약을 해지했다.\n"
            "    clause: 에코프로비엠은 포스코케미칼에 양극재를 공급한다.\n"
            "[3] subject=에코프로비엠 | predicate=PARTNERS_WITH | object=엘앤에프 | item=없음\n"
            "    source_sentence: 이날 에코프로비엠과 엘앤에프 주가는 나란히 2%대 상승했다.\n"
            "    clause: 에코프로비엠은 엘앤에프와 협력한다.\n"
            "[4] subject=삼성SDI | predicate=SUPPLIES_TO | object=SQM | item=리튬\n"
            "    source_sentence: 삼성SDI는 칠레 SQM으로부터 리튬을 장기 구매하기로 했다.\n"
            "    clause: 삼성SDI는 SQM에 리튬을 공급한다."
        ),
        "output": json.dumps(
            {
                "evaluations": [
                    {
                        "frame_index": 0,
                        "subject": "에코프로비엠",
                        "predicate": "SUPPLIES_TO",
                        "object": "삼성SDI",
                        "reason": "에코프로비엠이 삼성SDI에 소재를 공급하기로 했다고 본문에 명시됨",
                        "supported": True,
                        "evidence": "에코프로비엠은 올 하반기부터 삼성SDI에 초저온 내구성 코팅 소재를 공급하기로 했다.",
                        "tense": "future_or_planned",
                    },
                    {
                        "frame_index": 1,
                        "subject": "에코프로비엠",
                        "predicate": "ACQUIRES",
                        "object": "LG에너지솔루션",
                        "reason": "인수 보도를 부인하는 문장이지만 두 당사자 간 인수 관계가 본문에 서술됨",
                        "supported": True,
                        "evidence": "에코프로비엠은 LG에너지솔루션을 인수한다는 보도에 대해 사실무근이라고 밝혔다.",
                        "tense": "past_or_present_fact",
                    },
                    {
                        "frame_index": 2,
                        "subject": "에코프로비엠",
                        "predicate": "SUPPLIES_TO",
                        "object": "포스코케미칼",
                        "reason": "해지된 계약이지만 에코프로비엠→포스코케미칼 양극재 공급 관계가 본문에 서술됨",
                        "supported": True,
                        "evidence": "에코프로비엠은 지난달 체결했던 포스코케미칼과의 양극재 공급 계약을 해지했다.",
                        "tense": "past_or_present_fact",
                    },
                    {
                        "frame_index": 3,
                        "subject": "에코프로비엠",
                        "predicate": "PARTNERS_WITH",
                        "object": "엘앤에프",
                        "reason": "주가가 나란히 올랐다는 공동 언급일 뿐 협력 관계가 서술되지 않음",
                        "supported": False,
                        "evidence": None,
                        "tense": None,
                    },
                    {
                        "frame_index": 4,
                        "subject": "삼성SDI",
                        "predicate": "SUPPLIES_TO",
                        "object": "SQM",
                        "reason": "삼성SDI가 SQM으로부터 구매하므로 공급 방향이 반대임",
                        "supported": False,
                        "evidence": None,
                        "tense": None,
                    },
                ]
            },
            ensure_ascii=False,
        ),
    },
]

_EXAMPLE_PROMPT = ChatPromptTemplate.from_messages(
    [
        ("human", "**Article**:\n{text}\n\n**Candidates to evaluate**:\n{frames}"),
        ("ai", "{output}"),
    ]
)

_FEW_SHOT_PROMPT = FewShotChatMessagePromptTemplate(
    example_prompt=_EXAMPLE_PROMPT,
    examples=_EXAMPLES,
)

_SYSTEM_MESSAGE = _SYSTEM + "\n\n**Registered predicate list**:\n" + _REGISTERED_PREDICATES_LIST

PROMPT = ChatPromptTemplate.from_messages(
    [
        SystemMessage(content=_SYSTEM_MESSAGE),
        _FEW_SHOT_PROMPT,
        ("human", "**Article**:\n{text}\n\n**Candidates to evaluate**:\n{frames}"),
    ]
)
