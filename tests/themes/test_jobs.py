"""extract · merge · load job 테스트. HTTP는 fetch_* 를, DB는 connection을 바꿔 끼운다."""

from __future__ import annotations

import json
from contextlib import contextmanager
from pathlib import Path

import pytest

import pipelines.themes.jobs.extract_judal_themes as judal_job
import pipelines.themes.jobs.extract_naver_themes as naver_job
import pipelines.themes.jobs.load_themes as load_job
import pipelines.themes.jobs.merge_themes as merge_job
import pipelines.themes.jobs.theme_chunks as theme_chunks
import pipelines.themes.snapshots as snapshots
from pipelines.common.clients.http import Blocked
from pipelines.common.failures import FailureRateExceeded
from pipelines.stocks.models import MasterStock
from pipelines.stocks.repositories.stocks import upsert_stocks
from pipelines.themes.models import Theme, ThemeStock
from pipelines.themes.snapshots import read_snapshot, write_snapshot

FIXTURES = Path(__file__).parents[1] / "fixtures"


class _NoHttp:
    def __init__(self, *args, **kwargs) -> None:
        pass

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


@pytest.fixture
def data_root(tmp_path, monkeypatch) -> Path:
    monkeypatch.setattr(snapshots, "DATA_ROOT", tmp_path)
    return tmp_path


def _stub_naver(monkeypatch, info=None, stocks=None):
    page = json.loads((FIXTURES / "naver" / "theme_list_page2.json").read_text(encoding="utf-8"))
    rows = json.loads((FIXTURES / "naver" / "theme_stocklist.json").read_text(encoding="utf-8"))[
        "items"
    ]
    monkeypatch.setattr(naver_job, "HttpClient", _NoHttp)
    monkeypatch.setattr(naver_job, "fetch_theme_list", lambda client: page["items"])
    monkeypatch.setattr(
        naver_job,
        "fetch_theme_info",
        info or (lambda client, code: {"categoryInfo": f"설명 {code}"}),
    )
    monkeypatch.setattr(naver_job, "fetch_theme_stocks", stocks or (lambda client, code: rows))


def _run_all(list_chunks, extract) -> list[str]:
    """목록 → 청크 → 청크마다 extract. DAG가 하는 일을 테스트에서 한 번에 한다."""
    return [extract(chunk) for chunk in list_chunks()]


def test_extract_naver_writes_snapshot_and_returns_path(data_root, monkeypatch):
    _stub_naver(monkeypatch)

    [path] = _run_all(naver_job.list_chunks, naver_job.extract_naver_themes)

    themes = read_snapshot(path)
    assert Path(path).parent.parent == data_root
    assert Path(path).name == "naver_000.json"
    assert [t.name for t in themes] == ["아이폰", "온디바이스 AI", "IT 대표주"]
    assert themes[0].description == "설명 388"
    assert [s.ticker for s in themes[0].stocks] == ["000660", "005930", "036930", "298040"]


def test_extract_naver_drops_small_themes_and_raises_when_failure_rate_exceeded(
    data_root, monkeypatch
):
    def stocks(client, code):
        if code == 388:
            raise ValueError("깨진 응답")
        return (
            [{"itemCode": "000660", "itemName": "SK하이닉스"}]
            if code == 545
            else [{"itemCode": f"00000{i}", "itemName": f"종목{i}"} for i in range(3)]
        )

    _stub_naver(monkeypatch, stocks=stocks)

    with pytest.raises(FailureRateExceeded):
        _run_all(naver_job.list_chunks, naver_job.extract_naver_themes)
    assert [t.name for t in read_snapshot(next(data_root.iterdir()) / "naver_000.json")] == [
        "IT 대표주"
    ]


def test_extract_naver_saves_partial_snapshot_when_blocked(data_root, monkeypatch):
    calls = []

    def stocks(client, code):
        calls.append(code)
        if len(calls) == 2:
            raise Blocked("403")
        return [{"itemCode": f"00000{i}", "itemName": f"종목{i}"} for i in range(3)]

    _stub_naver(monkeypatch, stocks=stocks)

    with pytest.raises(Blocked):
        _run_all(naver_job.list_chunks, naver_job.extract_naver_themes)

    [folder] = list(data_root.iterdir())
    assert [t.name for t in read_snapshot(folder / "naver_000.json")] == ["아이폰"]


def test_list_chunks_splits_theme_list(data_root, monkeypatch):
    _stub_naver(monkeypatch)
    monkeypatch.setattr(theme_chunks, "THEME_CHUNK_SIZE", 2)

    paths = naver_job.list_chunks()

    assert [Path(p).name for p in paths] == ["naver_list_000.json", "naver_list_001.json"]
    assert [len(read_snapshot(p)) for p in paths] == [2, 1]
    assert theme_chunks.output_path(paths[1]).name == "naver_001.json"


def test_extract_judal_parses_fixture_html(data_root, monkeypatch):
    monkeypatch.setattr(judal_job, "HttpClient", _NoHttp)
    monkeypatch.setattr(
        judal_job,
        "fetch_theme_list",
        lambda client: (FIXTURES / "judal" / "theme_list.html").read_text(encoding="utf-8"),
    )
    monkeypatch.setattr(
        judal_job,
        "fetch_theme_stocks",
        lambda client, idx: (FIXTURES / "judal" / "stock_list.html").read_text(encoding="utf-8"),
    )

    [path] = _run_all(judal_job.list_chunks, judal_job.extract_judal_themes)
    themes = read_snapshot(path)

    assert len(themes) == 4
    assert themes[0].name == "2차전지" and themes[0].source_theme_id == 39
    assert themes[0].stocks[0] == ThemeStock("010130", "고려아연", themes[0].stocks[0].reason)
    assert themes[0].stocks[0].reason.startswith("아연 제련")


def test_merge_themes_filters_merges_and_writes_next_to_inputs(tmp_path, monkeypatch):
    folder = tmp_path / "20010101"
    folder.mkdir()
    judal = write_snapshot(
        [
            Theme(
                name="2차전지",
                sources=("judal",),
                stocks=(
                    ThemeStock("006400", "삼성SDI", "짧은 사유"),
                    ThemeStock("051910", "LG화학"),
                    ThemeStock("999999", "없는회사"),
                ),
            )
        ],
        folder / "judal.json",
    )
    naver = write_snapshot(
        [
            Theme(
                name="2차 전지",
                sources=("naver",),
                stocks=(
                    ThemeStock("006400", "삼성SDI", "훨씬 더 긴 편입 사유"),
                    ThemeStock("373220", "LG에너지솔루션"),
                    ThemeStock("000660", "하이닉스"),
                ),
            ),
            Theme(
                name="반도체",
                sources=("naver",),
                stocks=(
                    ThemeStock("005930", "삼성전자"),
                    ThemeStock("000990", "DB하이텍"),
                    ThemeStock("042700", "한미반도체"),
                ),
            ),
            Theme(
                name="소형",
                sources=("naver",),
                stocks=(
                    ThemeStock("005930", "삼성전자"),
                    ThemeStock("888888", "비대상1"),
                    ThemeStock("777777", "비대상2"),
                ),
            ),
            Theme(
                name="밸류업",
                sources=("naver",),
                stocks=tuple(ThemeStock(f"{i:06d}", f"대형{i}") for i in range(100000, 100040)),
            ),
        ],
        folder / "naver.json",
    )

    @contextmanager
    def dummy():
        yield object()

    monkeypatch.setattr(merge_job, "connection", dummy)
    monkeypatch.setattr(
        merge_job,
        "select_stock_names",
        lambda conn, tickers: {
            "006400": "삼성SDI",
            "051910": "LG화학",
            "373220": "LG에너지솔루션",
            "000660": "SK하이닉스",
            "005930": "삼성전자",
            "000990": "DB하이텍",
            "042700": "한미반도체",
            **{f"{i:06d}": f"대형{i}" for i in range(100000, 100040)},
        },
    )
    monkeypatch.setattr(merge_job, "select_existing_themes", lambda conn: {"반도체 ": {"005930"}})

    out = merge_job.merge_themes([str(judal), str(naver)])

    assert Path(out) == folder / "merged.json"
    merged = {t.name: t for t in read_snapshot(out)}
    assert merged["2차전지"].sources == ("judal", "naver")
    assert merged["2차전지"].stocks == (
        ThemeStock("006400", "삼성SDI", "훨씬 더 긴 편입 사유"),
        ThemeStock("051910", "LG화학"),
        ThemeStock("373220", "LG에너지솔루션"),
    )
    assert "반도체 " in merged
    assert "소형" not in merged
    assert "밸류업" not in merged
    assert set(merged) == {"2차전지", "반도체 "}


def test_load_themes_loads_snapshot_into_db(tmp_path, db_conn, bind_connection):
    upsert_stocks(db_conn, [MasterStock("TST001", "KRTST0000001", "테스트1", "KOSPI")])
    path = write_snapshot(
        [
            Theme(
                name="적재테마",
                sources=("judal",),
                stocks=(ThemeStock("TST001", "테스트1", "사유"),),
            )
        ],
        tmp_path / "merged.json",
    )
    bind_connection(load_job)

    assert load_job.load_themes(str(path)) == 1
    assert db_conn.execute(
        "SELECT ts.reason FROM theme_stocks ts JOIN themes t ON t.id = ts.theme_id"
        " WHERE t.name = '적재테마'"
    ).fetchall() == [("사유",)]
