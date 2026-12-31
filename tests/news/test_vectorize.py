"""전역 IDF 벡터화 단위 테스트 (DB/외부 인프라 불필요)."""

from __future__ import annotations

import math

import pytest

from pipelines.news.clustering.vectorize import IdfTable, cosine, vectorize


def test_idf_is_one_when_table_is_empty():
    table = IdfTable()

    assert table.idf("삼성전자") == pytest.approx(1.0)


def test_rare_token_gets_higher_idf_than_common_token():
    table = IdfTable(document_frequency={"삼성전자": 90, "해상변전소": 2}, article_count=100)

    assert table.idf("해상변전소") > table.idf("삼성전자")
    assert table.idf("처음보는토큰") > table.idf("해상변전소")
    assert table.idf("처음보는토큰") == pytest.approx(math.log(101.0) + 1.0)


def test_vectorize_is_l2_normalized_and_sums_duplicate_tokens():
    vector = vectorize([("엘앤에프", 2.0), ("양극재", 1.0), ("엘앤에프", 1.0)], IdfTable())

    assert set(vector) == {"엘앤에프", "양극재"}
    assert math.sqrt(sum(value * value for value in vector.values())) == pytest.approx(1.0)
    assert vector["엘앤에프"] / vector["양극재"] == pytest.approx(math.log1p(3.0) / math.log1p(1.0))


def test_vectorize_without_terms_is_empty():
    assert vectorize([], IdfTable()) == {}
    assert vectorize([("엘앤에프", 0.0)], IdfTable()) == {}


def test_vectorize_weights_rare_tokens_by_the_fixed_table():
    table = IdfTable(document_frequency={"삼성전자": 90}, article_count=100)

    vector = vectorize([("삼성전자", 1.0), ("해상변전소", 1.0)], table)

    assert vector["해상변전소"] > vector["삼성전자"]
    assert vector["해상변전소"] / vector["삼성전자"] == pytest.approx(
        table.idf("해상변전소") / table.idf("삼성전자")
    )


def test_cosine_of_identical_vectors_is_one_and_disjoint_is_zero():
    left = vectorize([("엘앤에프", 3.0), ("양극재", 1.0)], IdfTable())
    other = vectorize([("삼성전자", 3.0)], IdfTable())

    assert cosine(left, left) == pytest.approx(1.0)
    assert cosine(left, other) == 0.0
    assert cosine(left, {}) == 0.0


def test_vectorize_fields_uses_the_table_of_each_field():
    from pipelines.news.clustering.vectorize import vectorize_fields

    tables = {"title": IdfTable(document_frequency={"삼성전자": 90}, article_count=100)}
    weights = {
        "title": {"삼성전자": 1.0, "해상변전소": 1.0},
        "body": {"삼성전자": 1.0},
        "entities": {},
    }

    vectors = vectorize_fields(weights, tables)

    assert set(vectors) == {"title", "body", "entities"}
    assert vectors["title"]["해상변전소"] > vectors["title"]["삼성전자"]
    assert vectors["body"] == {"삼성전자": pytest.approx(1.0)}
    assert vectors["entities"] == {}
