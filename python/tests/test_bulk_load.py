"""Tests for native Rust/PyO3 bulk_load, bulk_load_columns, and sparse text encoding."""

import builtins
import os
import shutil
import tempfile

import pytest

from mongreldb_kit import (
    Database,
    DuplicateError,
    ForeignKeyError,
    PermissionDeniedError,
    ValidationError,
    bool_,
    bytes_col,
    check,
    embedding,
    encode_sparse_text,
    encode_sparse_texts,
    fk,
    float_,
    index,
    int,
    json_col,
    sparse_col,
    sparse_terms_from_text,
    table,
    text,
    unique,
)

py_int = builtins.int


def tmp_db():
    tmp = tempfile.mkdtemp(prefix="mdb_kit_bulk_")
    return tmp, os.path.join(tmp, "db.kitdb")


def chunks_schema():
    return {
        "tables": [
            table(
                name="chunks",
                id=1,
                columns=[
                    int("id", 1, primary_key=True),
                    int("pos_start", 2, min=0),
                    text("body", 3, min_length=1),
                    bytes_col("tokens", 4, nullable=True),
                    sparse_col("sparse", 5),
                    embedding("emb", 6, dim=4, nullable=True),
                    float_("score", 7, default={"static": 1.0}),
                    bool_("pinned", 8, default={"static": False}),
                ],
                primary_key="id",
                indexes=[
                    index("idx_sparse", "sparse", kind="sparse"),
                    index("idx_fm", "body", kind="fm"),
                    index("idx_ann", "emb", kind="ann", ann_quantization="dense"),
                ],
                check_constraints=[check("pos_nonneg", "pos_start >= 0")],
            )
        ]
    }


def test_sparse_text_encoding_helpers():
    terms = sparse_terms_from_text("Hello hello COBALT_7391!")
    assert len(terms) == 2
    assert all(isinstance(tid, py_int) and isinstance(wt, float) for tid, wt in terms)

    modded = sparse_terms_from_text("alpha beta gamma_1", vocab_mod=64)
    assert all(0 <= tid < 64 for tid, _ in modded)

    raw = encode_sparse_text("Hello hello COBALT_7391!")
    assert isinstance(raw, bytes)
    assert len(raw) == 8 + len(terms) * 8

    batch = encode_sparse_texts(["alpha", b"beta_2", bytearray(b"gamma")])
    assert len(batch) == 3
    assert batch[0] == encode_sparse_text("alpha")
    assert batch[1] == encode_sparse_text("beta_2")
    assert batch[2] == encode_sparse_text("gamma")


def test_bulk_load_columns_sparse_from_text_and_checkpoint():
    tmp, path = tmp_db()
    try:
        db = Database.create(path, chunks_schema())
        db.set_history_retention_epochs(0)

        n = 1000
        ids = list(range(n))
        pos = [i * 24 for i in range(n)]
        bodies = [
            "CRITICAL: ORBITAL_PORT_NUMBER is 48219 on uplink"
            if i == 742
            else f"telemetry block {i} nominal latency"
            for i in range(n)
        ]
        toks = [b"\x01\x00\x00\x00\x02\x00\x00\x00" for _ in range(n)]
        embs = [[1.0, 0.0, 0.0, 0.0] if i == 742 else [0.0, 1.0, 0.0, 0.0] for i in range(n)]

        inserted = db.bulk_load_columns(
            "chunks",
            {
                "id": ids,
                "pos_start": pos,
                "body": bodies,
                "tokens": toks,
                "emb": embs,
            },
            sparse_from={"sparse": "body"},
            checkpoint=True,
        )
        assert inserted == n

        q_terms = sparse_terms_from_text("ORBITAL_PORT_NUMBER uplink")
        with db.begin() as tx:
            hits = tx.sparse_match("chunks", "sparse", q_terms, 3)
            assert len(hits) >= 1
            assert hits[0]["id"] == 742
            assert hits[0]["score"] == 1.0
            assert hits[0]["pinned"] is False
        db.close()

        # Reopen after checkpoint and verify persistence.
        db2 = Database.open(path)
        with db2.begin() as tx:
            hits2 = tx.sparse_match("chunks", "sparse", q_terms, 2)
            assert hits2[0]["id"] == 742
        db2.close()
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def test_bulk_load_rows_and_preencoded_sparse_bytes():
    tmp, path = tmp_db()
    try:
        db = Database.create(path, chunks_schema())
        rows = [
            {
                "id": i,
                "pos_start": i * 10,
                "body": f"doc_{i} content",
                "sparse": encode_sparse_text(f"doc_{i} content"),
            }
            for i in range(50)
        ]
        assert db.bulk_load("chunks", rows, checkpoint=True) == 50
        with db.begin() as tx:
            hits = tx.sparse_match("chunks", "sparse", sparse_terms_from_text("doc_37"), 1)
            assert hits[0]["id"] == 37
        db.close()
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def test_bulk_load_validation_and_duplicate_pk():
    tmp, path = tmp_db()
    try:
        db = Database.create(path, chunks_schema())

        # Empty batch succeeds and inserts 0 rows.
        assert db.bulk_load_columns("chunks", {"id": [], "pos_start": [], "body": []}, sparse_from={"sparse": "body"}) == 0
        assert db.bulk_load("chunks", []) == 0

        # Mismatched column lengths rejected.
        with pytest.raises(ValidationError):
            db.bulk_load_columns(
                "chunks",
                {"id": [1, 2], "pos_start": [0], "body": ["a", "b"]},
                sparse_from={"sparse": "body"},
            )

        # Bool in int column rejected.
        with pytest.raises(ValidationError):
            db.bulk_load_columns(
                "chunks",
                {"id": [True], "pos_start": [0], "body": ["a"]},
                sparse_from={"sparse": "body"},
            )

        # min bound enforced.
        with pytest.raises(ValidationError):
            db.bulk_load_columns(
                "chunks",
                {"id": [1], "pos_start": [-5], "body": ["a"]},
                sparse_from={"sparse": "body"},
            )

        # Intra-batch duplicate PK rejected atomically.
        with pytest.raises(DuplicateError):
            db.bulk_load_columns(
                "chunks",
                {"id": [1, 1], "pos_start": [0, 10], "body": ["a", "b"]},
                sparse_from={"sparse": "body"},
            )

        # Commit 1 row, then verify collision with existing PK fails.
        assert (
            db.bulk_load_columns(
                "chunks",
                {"id": [1], "pos_start": [0], "body": ["hello"]},
                sparse_from={"sparse": "body"},
            )
            == 1
        )
        with pytest.raises(DuplicateError):
            db.bulk_load_columns(
                "chunks",
                {"id": [1, 2], "pos_start": [10, 20], "body": ["dup", "ok"]},
                sparse_from={"sparse": "body"},
            )
        db.close()
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def test_bulk_load_fallback_preserves_unique_fk_and_partial_defaults():
    tmp, path = tmp_db()
    try:
        schema = {
            "tables": [
                table(
                    name="orgs",
                    id=1,
                    columns=[int("id", 1, primary_key=True), text("name", 2)],
                    primary_key="id",
                    unique_constraints=[unique("uq_org_name", "name")],
                ),
                table(
                    name="members",
                    id=2,
                    columns=[
                        int("id", 1, primary_key=True),
                        int("org_id", 2),
                        text("role", 3, default={"static": "member"}),
                    ],
                    primary_key="id",
                    foreign_keys=[fk("fk_org", "org_id", "orgs", "id")],
                ),
            ]
        }
        db = Database.create(path, schema)
        assert db.bulk_load_columns("orgs", {"id": [1, 2], "name": ["Alpha", "Beta"]}) == 2

        with pytest.raises(DuplicateError):
            db.bulk_load_columns("orgs", {"id": [3], "name": ["Alpha"]})

        with pytest.raises(ForeignKeyError):
            db.bulk_load_columns("members", {"id": [10], "org_id": [999]})

        # Partial default in row-oriented bulk_load applies default where omitted.
        assert (
            db.bulk_load(
                "members",
                [
                    {"id": 10, "org_id": 1, "role": "admin"},
                    {"id": 11, "org_id": 2},
                ],
            )
            == 2
        )
        with db.begin() as tx:
            r10 = tx.get_by_pk("members", 10)
            r11 = tx.get_by_pk("members", 11)
            assert r10["role"] == "admin"
            assert r11["role"] == "member"
        db.close()
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def test_bulk_load_enforces_insert_permission_without_pk_oracle():
    tmp, path = tmp_db()
    try:
        db = Database.create_with_credentials(path, chunks_schema(), "admin", "secret-pass")
        assert (
            db.bulk_load_columns(
                "chunks",
                {"id": [1], "pos_start": [0], "body": ["secret"]},
                sparse_from={"sparse": "body"},
            )
            == 1
        )
        db.create_user("reader", "reader-pass")
        db.create_role("ro")
        db.grant_permission("ro", "select:chunks")
        db.grant_role("reader", "ro")
        db.close()

        ro_db = Database.open_with_credentials(path, "reader", "reader-pass")
        with pytest.raises(PermissionDeniedError):
            ro_db.bulk_load_columns(
                "chunks",
                {"id": [1], "pos_start": [0], "body": ["probe"]},
                sparse_from={"sparse": "body"},
            )
        with pytest.raises(PermissionDeniedError):
            ro_db.bulk_load(
                "chunks",
                [{"id": 1, "pos_start": 0, "body": "probe", "score": 2.0}, {"id": 2, "pos_start": 10, "body": "probe2"}],
                sparse_from={"sparse": "body"},
            )
        with pytest.raises(PermissionDeniedError):
            ro_db.bulk_load_columns("chunks", {})
        ro_db.close()
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def test_bulk_load_checkpoint_requires_ddl_before_commit():
    tmp, path = tmp_db()
    try:
        db = Database.create_with_credentials(path, chunks_schema(), "admin", "secret-pass")
        db.create_user("writer", "writer-pass")
        db.create_role("inserter")
        db.grant_permission("inserter", "insert:chunks")
        db.grant_permission("inserter", "select:chunks")
        db.grant_role("writer", "inserter")
        db.close()

        writer_db = Database.open_with_credentials(path, "writer", "writer-pass")
        with pytest.raises(PermissionDeniedError):
            writer_db.bulk_load_columns(
                "chunks",
                {"id": [1], "pos_start": [0], "body": ["should_not_commit"]},
                sparse_from={"sparse": "body"},
                checkpoint=True,
            )
        with pytest.raises(PermissionDeniedError):
            writer_db.bulk_load(
                "chunks",
                [{"id": 2, "pos_start": 0, "body": "also_should_not_commit"}],
                sparse_from={"sparse": "body"},
                checkpoint=True,
            )
        # Verify 0 rows committed before DDL permission rejection.
        with writer_db.begin() as tx:
            assert tx.get_by_pk("chunks", 1) is None
            assert tx.get_by_pk("chunks", 2) is None
        writer_db.close()
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def test_bulk_load_mutating_generator_and_bytes_in_partial_default_fallback():
    tmp, path = tmp_db()
    try:
        db = Database.create(path, chunks_schema())

        def reusing_gen():
            row = {}
            for i in range(10):
                row.clear()
                row["id"] = i
                row["pos_start"] = i * 24
                row["body"] = f"unique_chunk_{i}"
                row["tokens"] = bytes([i, i + 1, i + 2, i + 3])
                if i % 2 == 0:
                    row["score"] = 2.5
                yield row

        assert db.bulk_load("chunks", reusing_gen(), sparse_from={"sparse": "body"}) == 10
        with db.begin() as tx:
            r0 = tx.get_by_pk("chunks", 0)
            r1 = tx.get_by_pk("chunks", 1)
            r9 = tx.get_by_pk("chunks", 9)
            assert r0["body"] == "unique_chunk_0"
            assert r0["score"] == 2.5
            assert r1["body"] == "unique_chunk_1"
            assert r1["score"] == 1.0
            assert r9["body"] == "unique_chunk_9"
            assert r9["tokens"] == [9, 10, 11, 12]
        db.close()
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def test_bulk_load_all_default_empty_dicts_and_cyclic_json_rejected():
    tmp, path = tmp_db()
    try:
        schema = {
            "tables": [
                table(
                    name="auto_rows",
                    id=1,
                    columns=[
                        int("id", 1, primary_key=True, default={"sequence": "auto_seq"}),
                        text("tag", 2, default={"static": "ok"}),
                        json_col("meta", 3, nullable=True),
                    ],
                    primary_key="id",
                )
            ]
        }
        db = Database.create(path, schema)
        assert db.bulk_load("auto_rows", [{}, {}]) == 2
        with db.begin() as tx:
            rows = tx.select("auto_rows")
            assert len(rows) == 2
            assert all(r["tag"] == "ok" for r in rows)

        # Self-referencing container must raise ValidationError (never stack-overflow).
        cyc = []
        cyc.append(cyc)
        with pytest.raises(ValidationError):
            db.bulk_load("auto_rows", [{"meta": cyc}])

        # Non-finite float rejected cleanly.
        with pytest.raises(ValidationError):
            db.bulk_load("auto_rows", [{"meta": float("nan")}])

        # Mutable column generator in bulk_load_columns snapshots every yielded dict.
        def mut_meta_gen():
            d = {}
            for i in range(4):
                d.clear()
                d["step"] = i
                yield d

        assert (
            db.bulk_load_columns(
                "auto_rows",
                {"id": [100, 101, 102, 103], "meta": mut_meta_gen()},
            )
            == 4
        )
        with db.begin() as tx:
            import json as _json

            steps = [
                (_json.loads(v) if isinstance(v, str) else v)["step"]
                for v in (tx.get_by_pk("auto_rows", 100 + i)["meta"] for i in range(4))
            ]
            assert steps == [0, 1, 2, 3]

        # Sequence + explicit PK collision rejected.
        with pytest.raises(DuplicateError):
            db.bulk_load("auto_rows", [{"id": 500}, {"id": 500}])
        db.close()
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def test_checkpoint_compression_options_and_reopen():
    tmp = tempfile.mkdtemp(prefix="mongrel_kit_ckpt_opt_")
    try:
        path = os.path.join(tmp, "db")
        db = Database.create(path, chunks_schema())
        n = db.bulk_load_columns(
            "chunks",
            {
                "id": list(range(32)),
                "pos_start": [i * 32 for i in range(32)],
                "body": [f"checkpoint lz4 chunk {i} needle_{i}" for i in range(32)],
            },
            sparse_from={"sparse": "body"},
            checkpoint=True,
            checkpoint_compression="lz4",
        )
        assert n == 32
        db.checkpoint(compression="plain")
        db.checkpoint(compression="zstd", zstd_level=1)

        with pytest.raises(ValidationError):
            db.checkpoint(compression="bogus")
        with pytest.raises(ValidationError):
            db.checkpoint(compression="lz4", zstd_level=3)
        with pytest.raises(ValidationError):
            db.checkpoint(compression="zstd", zstd_level=99)
        db.close()

        db2 = Database.open(path)
        with db2.begin() as tx:
            hits = tx.sparse_match(
                "chunks",
                "sparse",
                sparse_terms_from_text("needle_17"),
                k=5,
            )
            assert hits and hits[0]["id"] == 17
        db2.close()
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
