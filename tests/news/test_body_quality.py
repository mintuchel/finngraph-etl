"""본문 품질 판정(utils/body_quality) 단위 테스트. 각 케이스는 운영 DB 에서 실제로 저장됐던 보일러플레이트다."""

from __future__ import annotations

import pytest

from pipelines.news.utils.body_quality import (
    BODY_LONG_CHARS,
    BODY_MAX_CHARS,
    BODY_MIN_CHARS,
    assess_body,
    count_korean_sentences,
    has_article_sentences,
    mojibake_ratio,
)

SENTV_SUBSCRIPTION = (
    "02) 3153-2610\n이 기자의 기사를 구독하시려면 구독 신청 버튼을 눌러주세요.\n"
    "유진기업, 전국 사업장 안전보건 점검…취약 요인 집중 관리"
)
NEWS2DAY_HEADLINES = (
    "제넥신, 모더나發 훈풍 속 42억 기술료 청구에 17% 급등\n"
    "코미코, 액면분할 후 거래 재개 첫날 주가 급등…장중 상한가 ‘터치’\n"
    "아이에스동서, 기존 자사주 46만주 소각·100억 추가 매입에 주가 강세\n"
    "KCC, 특별배당·자사주 소각 기대에 주가 8% 급등\n"
    "씨에스, 30억원 자사주 취득에 10%대 급등…1분기 흑자전환\n"
    "워트, 삼성전자 반도체 장비 공급계약에 10%대 주가 강세"
)
KNN_VIDEO_NOTICE = (
    "To view this video please enable JavaScript, and consider upgrading to a\n"
    "web browser that\nsupports HTML5 video"
)
DIZZO_MOJIBAKE = (
    "ì\x95\x84ë¥´ë®¤ì \x9cì\x9e\x90ì\x9d´ ì\x8a¤ì¼\x80ì¹\x98ì»· /GSê±´ì\x84¤ ì \x9cê³µ\n"
    "GSê±´ì\x84¤ì\x9d\x80 ê²½ê¸°ë\x8f\x84 ì\x95\x88ì\x82°ì\x8b\x9c ì\x83\x81ë¡\x9dêµ¬ ì\x84±í\x8f¬ë\x8f\x99 "
    "ì\x9d¼ì\x9b\x90 ì\x98\x9b í\x99\x88í\x94\x8cë\x9f¬ì\x8a¤ ì\x95\x88ì\x82°ì \x90 ë¶\x80ì§\x80ì\x97\x90 "
    "ë\x93¤ì\x96´ì\x84\x9cë\x8a\x94 â\x80\x98ì\x95\x84ë¥´ë®¤ì \x9cì\x9e\x90ì\x9d´â\x80\x99ë¥¼ ì\x9d´ë\x8b¬ "
    "ë¶\x84ì\x96\x91í\x95\x9cë\x8b¤ê³ 1ì\x9d¼ ë°\x9dí\x98\x94ë\x8b¤."
)
TECHNOA_MOJIBAKE = "µå¸²ÅØÀÌ µ¿Åº »ç¾÷Àå ÀÌÀüÀ» ¸¶¹«¸®ÇÏ°í ¹ÝµµÃ¼ Á¶Á÷°ú ±Û·Î¹ú " * 5
MEDIGATE_HEADER = (
    "기사입력시간 26.08.03 08:36\n최종 업데이트 26.08.05 15:28\n"
    "글로벌 제약사 계열 신약연구소와 손잡고 진단·신약 개발 시장 공략"
)

NAVER_DISCLOSURE_90 = (
    "티엘비는 주가안정 및 주주가치 제고를 위해 NH투자증권과 30억원 규모의 자사주 취득 신탁계약을 "
    "체결했다고 6일 공시했다.\n계약기간은 2027년 2월 5일까지다."
)
SUPPLY_DISCLOSURE = (
    "LS ELECTRIC은 1689억원 규모의 '2027년 북미 데이터센터 전력설비 공급 프로젝트' 계약을 체결했다고 "
    "19일 공시했다.\n이는 지난해 매출액 대비 3.4%에 해당하는 규모로 계약 기간은 내년 12월까지다."
)
SPLIT_INLINE_BODY = (
    "LS\n에코에너지가 인공지능\n데이터센터\n(AIDC)\n용 대용량 버스덕트에 투자하며 전력 인프라 사업을 확대한다\n.\n"
    "LS\n에코에너지는 베트남 호찌민 생산법인\nLSCV\n가 약\n80\n억원을 투자\n,\n"
    "에폭시 절연 타입 버스덕트 생산설비를 신규 구축한다고\n7\n일 밝혔다\n.\n"
    "에폭시 타입은 높은 절연성과 내구성이 요구되는 대용량 전력 공급에 적합한 고부가 제품이다\n. 2027\n"
    "년 하반기부터 양산을 시작하며\n,\n기존 필름 타입에 에폭시 타입을 추가해 전체 버스덕트 생산능력은\n2\n배로 확대된다\n."
)
NORMAL_WITH_LATIN1 = (
    "GS건설은 ‘아트(ART)’와 미술관을 뜻하는 프랑스어 ‘뮤제(MUSÉE)’를 결합한 브랜드명을 택했다. "
    "단지는 전용 84·99·104㎡ 중대형으로 구성되며 Café Société 콘셉트의 커뮤니티를 둔다. "
    "분양 관계자는 “지역 실수요자들의 관심이 높다”고 말했다."
)


def test_korean_sentence_count_allows_split_punctuation_and_closing_quotes():
    assert count_korean_sentences(NAVER_DISCLOSURE_90) == 2
    assert count_korean_sentences(SPLIT_INLINE_BODY) == 4
    assert count_korean_sentences("관계자는 “관심이 높다”.\n이어 '문의가 많다'. 끝") == 2
    assert count_korean_sentences(NEWS2DAY_HEADLINES) == 0
    assert count_korean_sentences(KNN_VIDEO_NOTICE) == 0
    assert count_korean_sentences("매출 3.5% 증가\n2027.") == 0


def test_mojibake_ratio_counts_latin1_letters_and_c1_controls_only():
    assert mojibake_ratio(DIZZO_MOJIBAKE) > 0.6
    assert mojibake_ratio(TECHNOA_MOJIBAKE) > 0.4
    assert mojibake_ratio(NORMAL_WITH_LATIN1) < 0.05
    assert mojibake_ratio("") == 0.0


@pytest.mark.parametrize(
    ("text", "reason"),
    [
        ("", "too_short"),
        ("짧다.", "too_short"),
        (NAVER_DISCLOSURE_90, "too_short"),
        ("삼성전자가 신제품을 공개했다. " * 600, "too_long"),
        (SENTV_SUBSCRIPTION, "too_short"),
        (NEWS2DAY_HEADLINES, "few_sentences"),
        (KNN_VIDEO_NOTICE, "few_sentences"),
        (MEDIGATE_HEADER, "too_short"),
        (DIZZO_MOJIBAKE, "mojibake"),
        (TECHNOA_MOJIBAKE, "mojibake"),
        ("\n".join(f"{i}번 회사, 자사주 취득에 주가 강세" for i in range(30)), "few_sentences"),
    ],
)
def test_assess_body_rejects_boilerplate(text, reason):
    assert assess_body(text) == reason


@pytest.mark.parametrize(
    "text",
    [
        SUPPLY_DISCLOSURE,
        SPLIT_INLINE_BODY,
        NORMAL_WITH_LATIN1,
        "멧돼지용 미끼 백신 모습. "
        + "코미팜은 환경부와 공동 연구한 경구백신 후보물질 결과가 학술지에 게재됐다고 밝혔다 " * 8,
    ],
)
def test_assess_body_accepts_real_articles(text):
    assert assess_body(text) == ""


def test_assess_body_length_bounds_are_inclusive():
    sentences = "가나다라마바사. " * BODY_MAX_CHARS
    for length in (BODY_MIN_CHARS, BODY_MAX_CHARS):
        assert assess_body(sentences[: length - 1] + ".") == ""
    assert assess_body(sentences[: BODY_MIN_CHARS - 2] + ".") == "too_short"
    assert assess_body(sentences[:BODY_MAX_CHARS] + ".") == "too_long"


def test_has_article_sentences_ignores_length_bounds():
    """본문 영역을 고를 때 쓴다 — 긴 기사의 영역을 버리면 엉뚱한 곳이 뽑힌다."""
    assert has_article_sentences("삼성전자가 신제품을 공개했다. " * 600)
    assert has_article_sentences(NAVER_DISCLOSURE_90)
    assert not has_article_sentences(NEWS2DAY_HEADLINES)


def test_long_single_sentence_threshold_exceeds_headline_lists():
    assert BODY_LONG_CHARS > len(NEWS2DAY_HEADLINES)
