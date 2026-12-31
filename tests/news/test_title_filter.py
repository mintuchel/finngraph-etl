"""title_filter의 검색 종목 매치 + 제외 패턴 탈락 + 제목 선두 브라켓 제거 단위 테스트."""

from __future__ import annotations


def _item(title: str) -> dict:
    return {"title": title, "link": f"https://x.com/{hash(title)}"}


def _filter(items: list[dict]) -> tuple[list[dict], list[dict]]:
    from pipelines.news.transformers.filters.title_filter import exclude_titles

    return exclude_titles(items)


def test_foreign_featured_stock_tags_are_filtered():
    items = [
        _item("[미국 특징주] 테슬라 급등"),
        _item("[일본 특징주] 도요타 상승"),
        _item("[중국 특징주] 비야디 강세"),
        _item("[이란 특징주] 정유주 급등"),
        _item("[홍콩 특징주] 텐센트 반등"),
        _item("[유럽 특징주] ASML 신고가"),
    ]

    kept, removed = _filter(items)

    assert kept == []
    assert len(removed) == 6


def test_featured_stock_tag_without_space_is_filtered():
    kept, removed = _filter([_item("[미국특징주] 테슬라 급등")])

    assert kept == []
    assert len(removed) == 1


def test_featured_stock_tag_with_html_title_is_filtered():
    kept, removed = _filter([_item("[미국 특징주] <b>테슬라</b> 급등")])

    assert kept == []
    assert len(removed) == 1


def test_bare_featured_stock_tag_is_kept():
    kept, removed = _filter([_item("[특징주] 삼성전자 급등")])

    assert len(kept) == 1
    assert removed == []


def test_normal_title_is_kept():
    kept, removed = _filter([_item("삼성전자, 3분기 영업이익 컨센서스 상회")])

    assert len(kept) == 1
    assert removed == []


def test_bot_price_notes_are_filtered():
    items = [
        _item("엘앤에프 주가, 9월 9일 장중 114,900원 1.06% 상승"),
        _item("비에이치 주가, 9월 9일 19,940원 1.37% 상승 마감"),
        _item("삼성전자 주가,10월 1일 장중 26만9500원 보합"),
    ]

    kept, removed = _filter(items)

    assert kept == []
    assert len(removed) == 3
    assert removed[0]["excluded_by"] == "주가, 9월 9일"


def test_price_mention_without_date_note_is_kept():
    kept, removed = _filter(
        [
            _item("엘앤에프 12만7600원, 12%대 급등…LFP·ESS 성장 기대에 매수세"),
            _item("삼성전자, 자사주 매입 결정…주가 방어 나서"),
        ]
    )

    assert len(kept) == 2
    assert removed == []


def test_kept_items_have_leading_brackets_removed():
    kept, removed = _filter(
        [
            _item("[특징주] 삼성전자 급등"),
            _item("[속보][마켓뷰] 코스피 반등"),
            _item("삼성전자 [공식] 입장 발표"),
        ]
    )

    assert [item["title"] for item in kept] == [
        "삼성전자 급등",
        "코스피 반등",
        "삼성전자 [공식] 입장 발표",
    ]
    assert removed == []


def test_removed_items_keep_original_title():
    kept, removed = _filter([_item("[포토] 이재용 회장 출근"), _item("[미국 특징주] 테슬라 급등")])

    assert kept == []
    assert [entry["removed_item"]["title"] for entry in removed] == [
        "[포토] 이재용 회장 출근",
        "[미국 특징주] 테슬라 급등",
    ]


def test_each_exclusion_rule_removes_on_its_own():
    kept, removed = _filter(
        [
            _item("[ 표 ] 외국인 순매수 상위"),
            _item("[단독] 삼성전자, 신규 투자"),
            _item("SK하이닉스 HBM 시장 분석"),
        ]
    )

    assert kept == []
    assert [entry["excluded_by"] for entry in removed] == ["[ 표 ]", "단독", "분석"]


def _listed(title: str, listing: int) -> dict:
    return {**_item(title), "_title_listing": listing}


def test_titles_listing_four_or_more_companies_are_filtered():
    kept, removed = _filter(
        [
            _listed("삼성전자, 하이브, 계양전기, 이노진 강세", 4),
            _listed("농심·동국제강·삼성화재·삼성생명·한화오션 '신고가'", 5),
        ]
    )

    assert kept == []
    assert [entry["excluded_by"] for entry in removed] == ["종목 나열 4개", "종목 나열 5개"]


def test_three_company_listing_with_content_is_kept():
    kept, removed = _filter(
        [
            _listed("SKT·카카오·KT, 10월 전국민 무료 '모두의 AI' 첫선", 3),
            _listed("마이크론, 퀄컴·현대모비스와 차량용 메모리 공급 장기계약", 3),
            _listed("현대차·기아, 서울시 자율주행 시내버스 구축", 2),
        ]
    )

    assert len(kept) == 3
    assert removed == []


def test_titles_that_are_nothing_but_a_listing_are_filtered():
    kept, removed = _filter(
        [
            _listed("삼성화재·삼성생명·LG 등", 3),
            _listed("일동제약·LS전선·현대모비스 등", 1),
            _listed("포스코인터내셔널ㆍ가온칩스 등", 2),
            _listed("SKT·LGU+·KT", 3),
            _listed("[공시] 한국콜마ㆍ한국타이어ㆍ코웨이 등", 3),
        ]
    )

    assert kept == []
    assert {entry["excluded_by"] for entry in removed} == {"나열뿐인 제목"}


def test_listing_followed_by_words_is_not_a_list_only_title():
    kept, removed = _filter(
        [
            _listed("삼성전기·LG이노텍 급등", 2),
            _listed("삼성전자 실적 발표 등", 1),
            _listed("KB금융·현대모비스·KT 등 코스피 38개사, 13일 자사주 매수", 3),
        ]
    )

    assert len(kept) == 3
    assert removed == []


def test_sports_game_and_coach_titles_are_filtered():
    titles = [
        "프로농구 DB, 정관장 잡고 3연승…알바노·해먼즈 59점 합작",
        "엘런슨 빠져도 끄떡없었다…원주DB, KT에 짜릿한 역전승",
        "부상·5반칙 퇴장 변수에도…DB, 102점 폭발하며 KT 격파",
        "KT 이강철 감독, '3년 34억' 재계약…KBO리그 감독 역대 최고 대우",
        "'정규시즌 우승' KT 이강철 감독, 2029년까지 KT 이끈다",
        "KT 스기모토가 연 NPB 문, 아시아쿼터 판 커질까 [프로야구]",
        "현대모비스, KT 완파 원정 최다연패 탈출",
    ]

    kept, removed = _filter([_item(title) for title in titles])

    assert kept == []
    assert len(removed) == len(titles)
    assert all(r["excluded_by"].startswith("스포츠 ") for r in removed)


def test_sports_business_titles_are_kept():
    titles = [
        "CJ ENM, KBO리그 독점 유무선 중계권 확보",
        "CJ ENM, 2분기 영업익 17%↑…티빙 흑자전환·KBO 중계권 5년 연장(종합)",
        "교촌에프앤비, 2분기 매출 전년比 4.9% ↑ … 프로야구·월드컵 등 치킨 수요 확대",
        "KBO가 밀고, 해외가 끌었다…롯데웰푸드, 2분기 영업익 89%↑",
    ]

    kept, removed = _filter([_item(title) for title in titles])

    assert len(kept) == len(titles)
    assert removed == []


def test_sports_words_inside_other_words_are_kept():
    titles = [
        "금융감독원, 증권사 내부통제 점검",
        "판매 감독 강화 속 '정종표 혁신'…DB손보, 설계사 정착률 업계 1.5배",
        "셀리드, '포베이커' 상표권 분쟁서 연승… 법적 리스크 해소 국면",
        "하이브 14억 인도 시장 정조준[연승의 엔터 만담]",
    ]

    kept, removed = _filter([_item(title) for title in titles])

    assert len(kept) == len(titles)
    assert removed == []


def _searched(title: str, stock_id: int = 100, name: str = "두산밥캣") -> dict:
    return {**_item(title), "_query_stock": {"stock_id": stock_id, "name": name}}


def _matcher():
    from pipelines.stocks.matcher import MatcherEntry, StockMatcher

    bobcat = MatcherEntry(stock_id=100, ticker="241560", name="두산밥캣")
    lges = MatcherEntry(stock_id=200, ticker="373220", name="LG에너지솔루션")
    return StockMatcher(
        {"두산밥캣": bobcat, "밥캣": bobcat, "LG에너지솔루션": lges, "LG엔솔": lges}
    )


def test_filter_titles_requires_query_stock_in_title_and_applies_exclusions():
    from pipelines.news.transformers.filters.title_filter import NO_QUERY_STOCK, filter_titles

    by_name = _searched("[특징주] 두산밥캣, 북미 공장 증설")
    by_alias = _searched("LG엔솔, 밥캣에 배터리 공급", 200, "LG에너지솔루션")
    no_stock = _searched("코스피 7000선 사수")
    other_stock_only = _searched("LG엔솔, 3분기 흑자 전환")
    excluded = _searched("[포토] 두산밥캣 신제품 공개")

    kept, removed = filter_titles(
        [by_name, by_alias, no_stock, other_stock_only, excluded], _matcher()
    )

    assert kept == [by_name, by_alias]
    assert by_name["title"] == "두산밥캣, 북미 공장 증설"
    assert [s["surface"] for s in by_alias["_title_stocks"]] == ["LG엔솔", "밥캣"]
    reasons = {entry["removed_item"]["title"]: entry["excluded_by"] for entry in removed}
    assert reasons == {
        "코스피 7000선 사수": NO_QUERY_STOCK,
        "LG엔솔, 3분기 흑자 전환": NO_QUERY_STOCK,
        "[포토] 두산밥캣 신제품 공개": "[포토]",
    }


def test_filter_titles_counts_listing_from_its_own_match():
    from pipelines.news.transformers.filters.title_filter import filter_titles
    from pipelines.stocks.matcher import MatcherEntry, StockMatcher

    names = ["두산밥캣", "현대차", "기아", "셀트리온"]
    matcher = StockMatcher(
        {n: MatcherEntry(stock_id=100 + i, ticker=f"00000{i}", name=n) for i, n in enumerate(names)}
    )

    kept, removed = filter_titles([_searched("두산밥캣·현대차·기아·셀트리온, 동반 상승")], matcher)

    assert kept == []
    assert removed[0]["excluded_by"] == "종목 나열 4개"


def test_filter_titles_with_no_items_does_not_load_the_dictionary():
    from pipelines.news.transformers.filters.title_filter import filter_titles

    assert filter_titles([]) == ([], [])
