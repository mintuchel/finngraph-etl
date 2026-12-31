from __future__ import annotations

import pytest

from pipelines.news.cleaning.body import clean_article_body, noise_reason
from pipelines.news.cleaning.text import get_printable_text
from pipelines.news.cleaning.title import remove_leading_title_brackets, restore_truncated_title


def test_get_printable_text_strips_tags_and_entities():
    assert get_printable_text("<b>삼성전자</b>&amp; 실적") == "삼성전자& 실적"


def test_remove_leading_title_brackets():
    assert remove_leading_title_brackets("[속보] 삼성전자, 신제품 공개") == "삼성전자, 신제품 공개"
    assert remove_leading_title_brackets("[속보][마켓뷰] 코스피 반등") == "코스피 반등"
    assert remove_leading_title_brackets("삼성전자 [공식] 입장 발표") == "삼성전자 [공식] 입장 발표"
    assert remove_leading_title_brackets("브라켓 없는 제목") == "브라켓 없는 제목"
    assert remove_leading_title_brackets("") == ""
    assert remove_leading_title_brackets("[포토]") == ""


def test_restore_truncated_title():
    page = "[단독] LG엔솔, 북미 ESS 대규모 수주 성공 | 머니투데이"
    assert restore_truncated_title("LG엔솔, 북미 ESS 대규모...", page) == (
        "LG엔솔, 북미 ESS 대규모 수주 성공"
    )
    assert (
        restore_truncated_title("LG엔솔, 북미 ESS 대규모…", page)
        == "LG엔솔, 북미 ESS 대규모 수주 성공"
    )
    assert restore_truncated_title("A - B 합병...", "A - B 합병 완료") == "A - B 합병 완료"
    assert restore_truncated_title("삼성전자 실적 발표", page) == "삼성전자 실적 발표"
    assert restore_truncated_title("삼성전자 실적...", page) == "삼성전자 실적..."
    assert restore_truncated_title("삼성전자 결국...", "삼성전자 결국...") == "삼성전자 결국..."
    assert restore_truncated_title("...", page) == "..."


def test_clean_body_removes_site_subscription_and_video_player_notices():
    """sentv 구독 안내와 knn 동영상 안내는 본문 뒤에 붙어도, 본문 대신 와도 지운다."""
    body = "스카이랩스가 대웅제약에 카트 오투를 공급한다. 초도 물량은 49억원 규모다."
    sentv_tail = "\n02) 3153-2610\n이 기자의 기사를 구독하시려면 구독 신청 버튼을 눌러주세요."
    knn = (
        "To view this video please enable JavaScript, and consider upgrading to a\n"
        "web browser that\nsupports HTML5 video"
    )

    assert "구독" not in clean_article_body(body + sentv_tail)
    assert clean_article_body(body + sentv_tail).startswith("스카이랩스가")
    assert clean_article_body(knn) == ""


@pytest.mark.parametrize(
    ("line", "reason"),
    [
        ("저작권자 © 뉴시안 무단전재 및 재배포, AI학습 및 활용 금지", "copyright"),
        ("©'5개국어 글로벌 경제신문' 아주경제. 무단전재·재배포 금지", "copyright"),
        ("/신동선기자 elshadai@kbmaeil.com", "email"),
        ("김혜진기자 hj@mdilbo.com·박찬기자", "email"),
        ("[안재형 기자 ·사진 류준희 기자]", "reporter"),
        ("입력 2026-12-28 17:54:17 | 수정 2026-12-28 17:54:17", "timestamp"),
        ("#오늘의 마켓뷰", "hashtag"),
        ("[미디어펜=박재훈 기자] ▶다른기사보기", None),
        ("독자 여러분의 제보를 기다립니다.", "tip"),
        ("관련기사", "ui"),
        ("법원은 기사를 무단 전재한 업체에 배상을 명령했다.", None),
        ("경찰은 시민 제보를 받습니다라는 안내문을 게시했다.", None),
        ("관련기사 300건을 분석한 결과 투자 언급이 늘었다.", None),
    ],
)
def test_noise_reason(line, reason):
    assert noise_reason(line) == reason


@pytest.mark.parametrize(
    "line",
    [
        "정부는 《반도체 특별법》을 공포했다고 밝혔다.",
        "삼성전자[005930]는 3분기 실적을 발표했다.",
        "기자협회는 올해의 차 선정 과정에 변화를 줬다.",
        "[이민희 / BNK투자증권 연구원 : 메모리 가격 부담률이 너무 높아지고 있죠.]",
        "퀴즈 쇼 〈나에게는 비밀이 있어요〉에 한 남자가 나왔다.",
    ],
)
def test_clean_body_keeps_article_sentences_the_old_rules_damaged(line):
    assert clean_article_body(line) == line


def test_clean_body_keeps_text_after_a_related_articles_label():
    """아주경제: 본문 중간의 '관련기사' 뒤에도 기사가 이어진다."""
    assert (
        clean_article_body("앞 문단이다.\n관련기사\n뒤 문단이다.") == "앞 문단이다.\n뒤 문단이다."
    )


@pytest.mark.parametrize(
    "byline",
    [
        "[헤럴드경제=정찬수 기자] ",
        "[디지털데일리 윤서연 기자] ",
        "[서울=뉴시스]이소헌 기자 = ",
        "(서울=연합인포맥스) 신윤우 기자 = ",
        "민주신문=조환흠 기자｜",
    ],
)
def test_clean_body_strips_leading_byline(byline):
    assert clean_article_body(byline + "대원제약은 신제품을 냈다.") == "대원제약은 신제품을 냈다."


def test_clean_body_drops_repeated_title_and_is_idempotent():
    title = "삼성전자, 신제품 공개"
    text = f"{title}\n[미디어펜=박재훈 기자] ▶다른기사보기\n삼성전자가 신제품을 공개했다."
    once = clean_article_body(text, article_title=title)
    assert once == "삼성전자가 신제품을 공개했다."
    assert clean_article_body(once, article_title=title) == once
