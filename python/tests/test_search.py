import os
import tempfile

import pytest

from mongreldb_kit import (
    Database,
    ValidationError,
    embedding,
    index,
    int,
    table,
    text,
)

ROWS = [
    {"id": 1, "title": "alpha beta", "state": "active", "rank": 10, "vec": [1.0, 0.0, 0.0]},
    {"id": 2, "title": "beta gamma", "state": "active", "rank": 20, "vec": [0.9, 0.1, 0.0]},
    {"id": 3, "title": "alpha", "state": "archived", "rank": 30, "vec": [0.0, 1.0, 0.0]},
    {"id": 4, "title": "delta", "state": "active", "rank": None, "vec": [0.0, 0.0, 1.0]},
]

RETRIEVER = {
    "kind": "ann",
    "column": "vec",
    "name": "ann",
    "weight": 1.0,
    "k": 64,
    "query": [1.0, 0.0, 0.0],
}


def tmp_db():
    return os.path.join(tempfile.mkdtemp(), "db.kitdb")


def docs_schema():
    return {
        "tables": [
            table(
                name="docs",
                id=1,
                columns=[
                    int("id", 1, primary_key=True),
                    text("title", 2),
                    text("state", 3),
                    int("rank", 4, nullable=True),
                    embedding("vec", 5, 3),
                ],
                primary_key="id",
                indexes=[
                    index("idx_docs_state", "state"),
                    index("idx_docs_title_fm", "title", kind="fm"),
                    index("idx_docs_vec_ann", "vec", kind="ann"),
                ],
            )
        ]
    }


@pytest.fixture()
def db():
    handle = Database.create(tmp_db(), docs_schema())
    txn = handle.begin()
    for row in ROWS:
        txn.insert("docs", row)
    txn.commit()
    yield handle
    handle.close()


def search_ids(db, must=None):
    spec = {"retrievers": [RETRIEVER], "limit": 50}
    if must is not None:
        spec["must"] = must
    txn = db.begin()
    hits = txn.search("docs", spec)
    txn.commit()
    return sorted(hit["values"]["id"] for hit in hits)


def test_search_without_must_returns_every_row(db):
    assert search_ids(db) == [1, 2, 3, 4]


@pytest.mark.parametrize(
    "must,expected",
    [
        ({"state": "active"}, [1, 2, 4]),
        ({"state": {"eq": "active"}}, [1, 2, 4]),
        ({"state": {"in": ["active", "archived"]}}, [1, 2, 3, 4]),
        ({"rank": {"gte": 20}}, [2, 3]),
        ({"title": {"contains": "alpha"}}, [1, 3]),
        ({"rank": {"is_null": True}}, [4]),
        ({"rank": {"is_not_null": True}}, [1, 2, 3]),
        ([{"state": "active"}, {"title": {"contains": "beta"}}], [1, 2]),
    ],
)
def test_search_must_filters(db, must, expected):
    """`must` is a hard filter: hits must match it exactly, never a superset."""
    assert search_ids(db, must) == expected


@pytest.mark.parametrize(
    "must",
    [
        {"or": [{"state": "active"}, {"state": "archived"}]},
        {"not": {"state": "active"}},
        {"state": {"ne": "active"}},
        {"state": {"not_in": ["active"]}},
        {"title": {"like": "%alpha%"}},
        {"title": {"eq": "alpha"}},
    ],
)
def test_search_must_rejects_filters_the_engine_cannot_apply_exactly(db, must):
    with pytest.raises(ValidationError):
        search_ids(db, must)


@pytest.mark.parametrize("must", [5, [5], "active"])
def test_search_must_rejects_malformed_shapes(db, must):
    with pytest.raises(ValidationError):
        search_ids(db, must)


def test_search_must_sentinel_bounds(db):
    """An inclusive range cannot express "matches nothing".

    ``rank > i64::MAX`` and ``rank < i64::MIN`` must be rejected instead of
    clamping into an inclusive match on the sentinel value.
    """
    txn = db.begin()
    txn.insert(
        "docs",
        {
            "id": 5,
            "title": "omega",
            "state": "archived",
            "rank": 2**63 - 1,
            "vec": [0.5, 0.5, 0.0],
        },
    )
    txn.commit()

    assert search_ids(db, {"rank": {"gte": 2**63 - 1}}) == [5]
    assert search_ids(db, {"rank": {"gt": 2**63 - 2}}) == [5]

    with pytest.raises(ValidationError):
        search_ids(db, {"rank": {"gt": 2**63 - 1}})
    with pytest.raises(ValidationError):
        search_ids(db, {"rank": {"lt": -(2**63)}})
