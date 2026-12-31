import json
import sys
from datetime import datetime

from pipelines.common.clients.http import HttpClient
from pipelines.common.clients.postgres import connection
from pipelines.common.timezone import SEOUL_TIMEZONE
from pipelines.news.extractors.search_collector import (
    NAVER_PER_SECOND,
    StockQuery,
    article_from_hit,
    build_search_queries,
    collection_cutoff,
    fetch_query_hits,
)
from pipelines.news.transformers.filters.duplicate_filter import remove_duplicate_by_url
from pipelines.news.transformers.filters.title_filter import filter_titles
from pipelines.news.utils.article_fields import parse_pub_date

NAMES = [
    "삼성전자",
    "SK하이닉스",
    "현대차",
    "기아",
    "LG에너지솔루션",
    "삼성SDI",
    "한화에어로스페이스",
    "HD현대중공업",
    "한화오션",
    "셀트리온",
    "NAVER",
    "카카오",
    "POSCO홀딩스",
    "엘앤에프",
    "에코프로비엠",
    "두산에너빌리티",
]
with connection() as c:
    ids = dict(c.execute("select name, id from stocks where name = any(%s)", (NAMES,)).fetchall())
print("종목", len(ids), [n for n in NAMES if n not in ids])
qs = [StockQuery(ids[n], n) for n in NAMES if n in ids]
now = datetime.now(SEOUL_TIMEZONE)
items = []
with HttpClient(per_second=NAVER_PER_SECOND) as client:
    for q in qs:
        cutoff = collection_cutoff(now, 7)
        for search_query in build_search_queries(q, ["호재", "수혜", "리스크", "특징주"]):
            for hit in fetch_query_hits(client, search_query, cutoff, 5):
                item = article_from_hit(hit, q)
                if item is not None:
                    items.append(item)
print("수집", len(items))
titled, untitled = filter_titles(items)
unique, _ = remove_duplicate_by_url(titled)
print("제목 필터", len(titled), "URL 중복 제거", len(unique))
rows = [
    {
        "title": it["title"],
        "pub": parse_pub_date(it["pubDate"]).isoformat(),
        "query": it["_query_stock"]["name"],
    }
    for it in unique
]
json.dump(rows, open(sys.argv[1], "w"), ensure_ascii=False)
