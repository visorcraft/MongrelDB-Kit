use mongreldb_kit::{
    sparse_terms_from_text_v1, BulkColumn, Column, ColumnType, Database, DefaultKind, Index,
    IndexKind, KitError, Schema, Table, UniqueConstraint,
};
use std::collections::HashMap;
use tempfile::TempDir;

fn chunks_schema() -> Schema {
    let mut id = Column::new(1, "id", ColumnType::Int64);
    id.primary_key = true;
    let pos = Column::new(2, "pos", ColumnType::Int64);
    let body = Column::new(3, "body", ColumnType::Text);
    let mut note = Column::new(4, "note", ColumnType::Text);
    note.nullable = true;
    let sparse = Column::new(5, "sparse", ColumnType::Sparse);
    let mut emb = Column::new(6, "emb", ColumnType::Embedding);
    emb.embedding_dim = Some(4);
    emb.nullable = true;

    let table = Table {
        id: 1,
        name: "chunks".into(),
        columns: vec![id, pos, body, note, sparse, emb],
        primary_key: vec!["id".into()],
        indexes: vec![Index {
            name: "idx_sparse".into(),
            columns: vec!["sparse".into()],
            unique: false,
            kind: IndexKind::Sparse,
            ..Index::default()
        }],
        foreign_keys: vec![],
        unique_constraints: vec![],
        check_constraints: vec![],
    };
    Schema::new(vec![table]).unwrap()
}

#[test]
fn bulk_load_columns_sparse_from_text_and_query() {
    let tmp = TempDir::new().unwrap();
    let db = Database::create(tmp.path(), chunks_schema()).unwrap();
    db.set_history_retention_epochs(0).unwrap();

    let n = 500usize;
    let mut ids = Vec::with_capacity(n);
    let mut pos = Vec::with_capacity(n);
    let mut bodies = Vec::with_capacity(n);
    for i in 0..n {
        ids.push(Some(i as i64));
        pos.push(Some((i * 32) as i64));
        if i == 317 {
            bodies.push(Some(
                "CRITICAL_FACT: PROJECT_COBALT_PASSKEY is COBALT-7391-ZETA".to_string(),
            ));
        } else {
            bodies.push(Some(format!(
                "routine telemetry block {i} latency nominal status ok"
            )));
        }
    }

    let mut cols = HashMap::new();
    cols.insert("id".into(), BulkColumn::Int64(ids));
    cols.insert("pos".into(), BulkColumn::Int64(pos));
    cols.insert("body".into(), BulkColumn::Text(bodies));
    cols.insert(
        "sparse".into(),
        BulkColumn::SparseFromText {
            source_column: "body".into(),
            vocab_mod: 0,
        },
    );

    let inserted = db.bulk_load_columns("chunks", cols).unwrap();
    assert_eq!(inserted, n);
    db.checkpoint().unwrap();

    let q_terms = sparse_terms_from_text_v1(b"PROJECT_COBALT_PASSKEY calibration", 0);
    let tx = db.begin().unwrap();
    let hits = tx.sparse_match("chunks", "sparse", q_terms, 3).unwrap();
    assert!(!hits.is_empty());
    assert_eq!(hits[0].values["id"], serde_json::json!(317));
    assert!(hits[0].values["note"].is_null());
}

#[test]
fn bulk_load_columns_rejects_duplicate_pk_intra_batch_and_existing() {
    let tmp = TempDir::new().unwrap();
    let db = Database::create(tmp.path(), chunks_schema()).unwrap();

    // Intra-batch duplicate PK fails cleanly and writes 0 rows.
    let mut dup_cols = HashMap::new();
    dup_cols.insert("id".into(), BulkColumn::Int64(vec![Some(1), Some(1)]));
    dup_cols.insert("pos".into(), BulkColumn::Int64(vec![Some(0), Some(32)]));
    dup_cols.insert(
        "body".into(),
        BulkColumn::Text(vec![Some("a".into()), Some("b".into())]),
    );
    dup_cols.insert(
        "sparse".into(),
        BulkColumn::SparseFromText {
            source_column: "body".into(),
            vocab_mod: 0,
        },
    );
    assert!(matches!(
        db.bulk_load_columns("chunks", dup_cols),
        Err(KitError::Duplicate(_))
    ));

    let mut ok_cols = HashMap::new();
    ok_cols.insert("id".into(), BulkColumn::Int64(vec![Some(1), Some(2)]));
    ok_cols.insert("pos".into(), BulkColumn::Int64(vec![Some(0), Some(32)]));
    ok_cols.insert(
        "body".into(),
        BulkColumn::Text(vec![Some("alpha".into()), Some("beta".into())]),
    );
    ok_cols.insert(
        "sparse".into(),
        BulkColumn::SparseFromText {
            source_column: "body".into(),
            vocab_mod: 0,
        },
    );
    assert_eq!(db.bulk_load_columns("chunks", ok_cols).unwrap(), 2);

    // Colliding against an existing committed PK fails cleanly.
    let mut again = HashMap::new();
    again.insert("id".into(), BulkColumn::Int64(vec![Some(2), Some(3)]));
    again.insert("pos".into(), BulkColumn::Int64(vec![Some(64), Some(96)]));
    again.insert(
        "body".into(),
        BulkColumn::Text(vec![Some("dup".into()), Some("gamma".into())]),
    );
    again.insert(
        "sparse".into(),
        BulkColumn::SparseFromText {
            source_column: "body".into(),
            vocab_mod: 0,
        },
    );
    assert!(matches!(
        db.bulk_load_columns("chunks", again),
        Err(KitError::Duplicate(_))
    ));
}

#[test]
fn bulk_load_columns_falls_back_cleanly_for_unique_constraints_and_sequences() {
    let tmp = TempDir::new().unwrap();
    let mut id = Column::new(1, "id", ColumnType::Int64);
    id.primary_key = true;
    id.default = Some(DefaultKind::Sequence("users_id".into()));
    let email = Column::new(2, "email", ColumnType::Text);
    let table = Table {
        id: 1,
        name: "users".into(),
        columns: vec![id, email],
        primary_key: vec!["id".into()],
        indexes: vec![],
        foreign_keys: vec![],
        unique_constraints: vec![UniqueConstraint {
            name: "uq_email".into(),
            columns: vec!["email".into()],
        }],
        check_constraints: vec![],
    };

    let db = Database::create(tmp.path(), Schema::new(vec![table]).unwrap()).unwrap();

    let mut cols = HashMap::new();
    cols.insert(
        "email".into(),
        BulkColumn::Text(vec![
            Some("a@example.com".into()),
            Some("b@example.com".into()),
        ]),
    );
    assert_eq!(db.bulk_load_columns("users", cols).unwrap(), 2);

    let mut dup_uq = HashMap::new();
    dup_uq.insert(
        "email".into(),
        BulkColumn::Text(vec![Some("a@example.com".into())]),
    );
    assert!(matches!(
        db.bulk_load_columns("users", dup_uq),
        Err(KitError::Duplicate(_))
    ));
}

#[test]
fn bulk_load_rejects_duplicate_static_default_pk() {
    let tmp = TempDir::new().unwrap();
    let mut id = Column::new(1, "id", ColumnType::Int64);
    id.primary_key = true;
    id.default = Some(DefaultKind::Static(serde_json::json!(42)));
    let body = Column::new(2, "body", ColumnType::Text);
    let table = Table {
        id: 1,
        name: "singleton".into(),
        columns: vec![id, body],
        primary_key: vec!["id".into()],
        indexes: vec![],
        foreign_keys: vec![],
        unique_constraints: vec![],
        check_constraints: vec![],
    };
    let db = Database::create(tmp.path(), Schema::new(vec![table]).unwrap()).unwrap();

    // Two rows omitting a static-defaulted PK must reject intra-batch duplicate.
    let mut two_cols = HashMap::new();
    two_cols.insert(
        "body".into(),
        BulkColumn::Text(vec![Some("first".into()), Some("second".into())]),
    );
    assert!(matches!(
        db.bulk_load_columns("singleton", two_cols),
        Err(KitError::Duplicate(_))
    ));

    // One row succeeds, second call collides against committed row.
    let mut one_col = HashMap::new();
    one_col.insert("body".into(), BulkColumn::Text(vec![Some("first".into())]));
    assert_eq!(db.bulk_load_columns("singleton", one_col).unwrap(), 1);

    let mut again = HashMap::new();
    again.insert(
        "body".into(),
        BulkColumn::Text(vec![Some("overwrite".into())]),
    );
    assert!(matches!(
        db.bulk_load_columns("singleton", again),
        Err(KitError::Duplicate(_))
    ));
}

#[test]
fn bulk_load_all_default_empty_dicts_and_date_now_and_explicit_null_default() {
    let tmp = TempDir::new().unwrap();
    let mut id = Column::new(1, "id", ColumnType::Int64);
    id.primary_key = true;
    id.default = Some(DefaultKind::Sequence("alldef_seq".into()));
    let mut day = Column::new(2, "day", ColumnType::Date);
    day.default = Some(DefaultKind::Now);
    let mut tag = Column::new(3, "tag", ColumnType::Text);
    tag.default = Some(DefaultKind::Static(serde_json::json!("default-tag")));
    let table = Table {
        id: 1,
        name: "events".into(),
        columns: vec![id, day, tag],
        primary_key: vec!["id".into()],
        indexes: vec![],
        foreign_keys: vec![],
        unique_constraints: vec![],
        check_constraints: vec![],
    };
    let db = Database::create(tmp.path(), Schema::new(vec![table]).unwrap()).unwrap();

    // Empty dicts on an all-default table must insert all requested rows.
    let inserted = db
        .bulk_load(
            "events",
            vec![serde_json::Map::new(), serde_json::Map::new()],
        )
        .unwrap();
    assert_eq!(inserted, 2);

    // Explicit null on a non-nullable defaulted column applies the default.
    let mut cols = HashMap::new();
    cols.insert("id".into(), BulkColumn::Int64(vec![Some(100)]));
    cols.insert("tag".into(), BulkColumn::Text(vec![None]));
    assert_eq!(db.bulk_load_columns("events", cols).unwrap(), 1);

    let tx = db.begin().unwrap();
    let row = tx
        .get_by_pk("events", &serde_json::json!(100))
        .unwrap()
        .unwrap();
    assert_eq!(row.values["tag"], serde_json::json!("default-tag"));
    let day_str = row.values["day"].as_str().unwrap();
    assert_eq!(
        day_str.len(),
        10,
        "Date Now default must be YYYY-MM-DD, got {day_str}"
    );
}

#[test]
fn bulk_load_enforces_bytes_max_length_and_finite_floats() {
    let tmp = TempDir::new().unwrap();
    let mut id = Column::new(1, "id", ColumnType::Int64);
    id.primary_key = true;
    let body = Column::new(2, "body", ColumnType::Text);
    let mut packed = Column::new(3, "packed", ColumnType::Bytes);
    packed.max_length = Some(16);
    let score = Column::new(4, "score", ColumnType::Float64);
    let table = Table {
        id: 1,
        name: "bounded".into(),
        columns: vec![id, body, packed, score],
        primary_key: vec!["id".into()],
        indexes: vec![],
        foreign_keys: vec![],
        unique_constraints: vec![],
        check_constraints: vec![],
    };
    let db = Database::create(tmp.path(), Schema::new(vec![table]).unwrap()).unwrap();

    // SparseFromText into a bounded Bytes column exceeds max_length=16 (8 + 3*8 = 32 bytes).
    let mut too_long = HashMap::new();
    too_long.insert("id".into(), BulkColumn::Int64(vec![Some(1)]));
    too_long.insert(
        "body".into(),
        BulkColumn::Text(vec![Some("alpha beta gamma".into())]),
    );
    too_long.insert(
        "packed".into(),
        BulkColumn::SparseFromText {
            source_column: "body".into(),
            vocab_mod: 0,
        },
    );
    too_long.insert("score".into(), BulkColumn::Float64(vec![Some(1.0)]));
    assert!(matches!(
        db.bulk_load_columns("bounded", too_long),
        Err(KitError::Validation(_))
    ));

    // Non-finite float rejected.
    let mut bad_float = HashMap::new();
    bad_float.insert("id".into(), BulkColumn::Int64(vec![Some(2)]));
    bad_float.insert("body".into(), BulkColumn::Text(vec![Some("ok".into())]));
    bad_float.insert(
        "packed".into(),
        BulkColumn::SparseFromText {
            source_column: "body".into(),
            vocab_mod: 0,
        },
    );
    bad_float.insert("score".into(), BulkColumn::Float64(vec![Some(f64::NAN)]));
    assert!(matches!(
        db.bulk_load_columns("bounded", bad_float),
        Err(KitError::Validation(_))
    ));
}

#[test]
fn bulk_load_rejects_sequence_and_explicit_pk_collisions_both_orders() {
    let tmp = TempDir::new().unwrap();
    let mut id = Column::new(1, "id", ColumnType::Int64);
    id.primary_key = true;
    id.default = Some(DefaultKind::Sequence("mixed_pk_seq".into()));
    let name = Column::new(2, "name", ColumnType::Text);
    let table = Table {
        id: 1,
        name: "users".into(),
        columns: vec![id, name],
        primary_key: vec!["id".into()],
        indexes: vec![],
        foreign_keys: vec![],
        unique_constraints: vec![],
        check_constraints: vec![],
    };
    let db = Database::create(tmp.path(), Schema::new(vec![table]).unwrap()).unwrap();

    // Explicit id=1 followed by sequence-generated row (allocates 1) must collide.
    let mut r1 = serde_json::Map::new();
    r1.insert("id".into(), serde_json::json!(1));
    r1.insert("name".into(), serde_json::json!("Alice"));
    let mut r2 = serde_json::Map::new();
    r2.insert("name".into(), serde_json::json!("Bob"));
    assert!(matches!(
        db.bulk_load("users", vec![r1, r2]),
        Err(KitError::Duplicate(_))
    ));

    // Sequence-generated row (allocates 2) followed by explicit id=2 must collide.
    let mut s1 = serde_json::Map::new();
    s1.insert("name".into(), serde_json::json!("Carol"));
    let mut s2 = serde_json::Map::new();
    s2.insert("id".into(), serde_json::json!(2));
    s2.insert("name".into(), serde_json::json!("Dave"));
    assert!(matches!(
        db.bulk_load("users", vec![s1, s2]),
        Err(KitError::Duplicate(_))
    ));
}

#[test]
fn bulk_load_rejects_narrow_int_overflow_and_json_narrowing_and_schema_drift() {
    let tmp = TempDir::new().unwrap();
    let mut id = Column::new(1, "id", ColumnType::Int64);
    id.primary_key = true;
    let tiny = Column::new(2, "tiny", ColumnType::Int8);
    let mut raw = Column::new(3, "raw", ColumnType::Bytes);
    raw.nullable = true;
    let mut sp = Column::new(4, "sp", ColumnType::Sparse);
    sp.nullable = true;
    let mut emb = Column::new(5, "emb", ColumnType::Embedding);
    emb.embedding_dim = Some(2);
    emb.nullable = true;
    let mut day = Column::new(6, "day", ColumnType::Date);
    day.default = Some(DefaultKind::Now);
    let mut uid = Column::new(7, "uid", ColumnType::Text);
    uid.default = Some(DefaultKind::Uuid);

    let table = Table {
        id: 1,
        name: "strict".into(),
        columns: vec![id, tiny, raw, sp, emb, day, uid],
        primary_key: vec!["id".into()],
        indexes: vec![],
        foreign_keys: vec![],
        unique_constraints: vec![],
        check_constraints: vec![],
    };
    let db = Database::create(tmp.path(), Schema::new(vec![table]).unwrap()).unwrap();

    // Explicit PK with Date+Now and Text+Uuid defaults (no sequence) must resolve Kit defaults cleanly.
    let mut ok = HashMap::new();
    ok.insert("id".into(), BulkColumn::Int64(vec![Some(1)]));
    ok.insert("tiny".into(), BulkColumn::Int64(vec![Some(127)]));
    assert_eq!(db.bulk_load_columns("strict", ok).unwrap(), 1);
    let tx = db.begin().unwrap();
    let row = tx
        .get_by_pk("strict", &serde_json::json!(1))
        .unwrap()
        .unwrap();
    assert_eq!(row.values["day"].as_str().unwrap().len(), 10);
    assert_eq!(row.values["uid"].as_str().unwrap().len(), 36);
    drop(tx);

    // Int8 overflow (128) rejected even when fallback is active (Date+Now omitted).
    let mut overflow_i8 = HashMap::new();
    overflow_i8.insert("id".into(), BulkColumn::Int64(vec![Some(2)]));
    overflow_i8.insert("tiny".into(), BulkColumn::Int64(vec![Some(128)]));
    assert!(matches!(
        db.bulk_load_columns("strict", overflow_i8),
        Err(KitError::Validation(_))
    ));

    // Bytes [256], [-1], [1.5] rejected.
    for bad_bytes in [
        serde_json::json!([256]),
        serde_json::json!([-1]),
        serde_json::json!([1.5]),
    ] {
        let mut r = serde_json::Map::new();
        r.insert("id".into(), serde_json::json!(10));
        r.insert("tiny".into(), serde_json::json!(1));
        r.insert("raw".into(), bad_bytes);
        assert!(matches!(
            db.bulk_load("strict", vec![r]),
            Err(KitError::Validation(_))
        ));
    }

    // Sparse token > u32::MAX and 3-element pair rejected.
    for bad_sp in [
        serde_json::json!([[4294967296_u64, 1.0]]),
        serde_json::json!([[1, 0.5, 99]]),
    ] {
        let mut r = serde_json::Map::new();
        r.insert("id".into(), serde_json::json!(11));
        r.insert("tiny".into(), serde_json::json!(1));
        r.insert("sp".into(), bad_sp);
        assert!(matches!(
            db.bulk_load("strict", vec![r]),
            Err(KitError::Validation(_))
        ));
    }

    // Embedding 1e100 overflows f32 -> rejected.
    let mut bad_emb = serde_json::Map::new();
    bad_emb.insert("id".into(), serde_json::json!(12));
    bad_emb.insert("tiny".into(), serde_json::json!(1));
    bad_emb.insert("emb".into(), serde_json::json!([1e100, 0.0]));
    assert!(matches!(
        db.bulk_load("strict", vec![bad_emb]),
        Err(KitError::Validation(_))
    ));

    // Recreate table via raw SQL with different schema -> Kit bulk_load must reject schema drift.
    db.sql_rows("DROP TABLE strict").unwrap();
    db.sql_rows("CREATE TABLE strict (id INTEGER PRIMARY KEY, other TEXT)")
        .unwrap();
    let mut drifted = HashMap::new();
    drifted.insert("id".into(), BulkColumn::Int64(vec![Some(99)]));
    drifted.insert("tiny".into(), BulkColumn::Int64(vec![Some(1)]));
    assert!(matches!(
        db.bulk_load_columns("strict", drifted),
        Err(KitError::Migration(_))
    ));
}

#[test]
fn bulk_load_supports_enum_columns_and_defaulted_sparse_source_and_rejects_bad_int8_default() {
    let tmp = TempDir::new().unwrap();
    let mut id = Column::new(1, "id", ColumnType::Int64);
    id.primary_key = true;
    let mut status = Column::new(2, "status", ColumnType::Text);
    status.enum_values = Some(vec!["open".into(), "closed".into()]);
    let mut body = Column::new(3, "body", ColumnType::Text);
    body.default = Some(DefaultKind::Static(serde_json::json!("FALLBACK_TOKEN_99")));
    let sparse = Column::new(4, "sparse", ColumnType::Sparse);
    let mut bad_tiny = Column::new(5, "bad_tiny", ColumnType::Int8);
    bad_tiny.default = Some(DefaultKind::Static(serde_json::json!(128)));

    let table = Table {
        id: 1,
        name: "tickets".into(),
        columns: vec![id, status, body, sparse],
        primary_key: vec!["id".into()],
        indexes: vec![Index {
            name: "idx_sp".into(),
            columns: vec!["sparse".into()],
            unique: false,
            kind: IndexKind::Sparse,
            ..Index::default()
        }],
        foreign_keys: vec![],
        unique_constraints: vec![],
        check_constraints: vec![],
    };
    let bad_table = Table {
        id: 2,
        name: "bad_defaults".into(),
        columns: vec![
            {
                let mut pk = Column::new(1, "id", ColumnType::Int64);
                pk.primary_key = true;
                pk
            },
            bad_tiny,
        ],
        primary_key: vec!["id".into()],
        indexes: vec![],
        foreign_keys: vec![],
        unique_constraints: vec![],
        check_constraints: vec![],
    };

    let db = Database::create(tmp.path(), Schema::new(vec![table, bad_table]).unwrap()).unwrap();

    // Enum column passes live-schema verification; null defaulted source text resolves before SparseFromText.
    let mut cols = HashMap::new();
    cols.insert("id".into(), BulkColumn::Int64(vec![Some(1), Some(2)]));
    cols.insert(
        "status".into(),
        BulkColumn::Text(vec![Some("open".into()), Some("closed".into())]),
    );
    cols.insert(
        "body".into(),
        BulkColumn::Text(vec![None, Some("EXPLICIT_TEXT_77".into())]),
    );
    cols.insert(
        "sparse".into(),
        BulkColumn::SparseFromText {
            source_column: "body".into(),
            vocab_mod: 0,
        },
    );
    assert_eq!(db.bulk_load_columns("tickets", cols).unwrap(), 2);

    let tx = db.begin().unwrap();
    let hits = tx
        .sparse_match(
            "tickets",
            "sparse",
            sparse_terms_from_text_v1(b"FALLBACK_TOKEN_99", 0),
            2,
        )
        .unwrap();
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].values["id"], serde_json::json!(1));
    assert_eq!(
        hits[0].values["body"],
        serde_json::json!("FALLBACK_TOKEN_99")
    );
    drop(tx);

    // Out-of-range Int8 static default (128) rejected cleanly instead of silently narrowing to -128.
    let mut bad = HashMap::new();
    bad.insert("id".into(), BulkColumn::Int64(vec![Some(1)]));
    assert!(matches!(
        db.bulk_load_columns("bad_defaults", bad),
        Err(KitError::Validation(_))
    ));
}

#[test]
fn checkpoint_with_options_roundtrips_lz4_plain_and_zstd() {
    use mongreldb_kit::{CheckpointOptions, RunCompression};

    let tmp = tempfile::tempdir().unwrap();
    let schema = chunks_schema();
    {
        let db = Database::create(tmp.path(), schema.clone()).unwrap();
        let mut cols = HashMap::new();
        cols.insert(
            "id".into(),
            BulkColumn::Int64((0..64i64).map(Some).collect()),
        );
        cols.insert(
            "pos".into(),
            BulkColumn::Int64((0..64i64).map(|i| Some(i * 32)).collect()),
        );
        cols.insert(
            "body".into(),
            BulkColumn::Text(
                (0..64)
                    .map(|i| Some(format!("lz4 checkpoint chunk needle_{i} alpha beta")))
                    .collect(),
            ),
        );
        cols.insert(
            "sparse".into(),
            BulkColumn::SparseFromText {
                source_column: "body".into(),
                vocab_mod: 0,
            },
        );
        assert_eq!(db.bulk_load_columns("chunks", cols).unwrap(), 64);

        db.checkpoint_with_options(CheckpointOptions {
            compression: RunCompression::Lz4,
        })
        .unwrap();
        db.checkpoint_with_options(CheckpointOptions {
            compression: RunCompression::Plain,
        })
        .unwrap();
        db.checkpoint_with_options(CheckpointOptions {
            compression: RunCompression::Zstd(1),
        })
        .unwrap();
        assert!(db
            .checkpoint_with_options(CheckpointOptions {
                compression: RunCompression::Zstd(99),
            })
            .is_err());
    }

    let db = Database::open(tmp.path()).unwrap();
    let tx = db.begin().unwrap();
    let hits = tx
        .sparse_match(
            "chunks",
            "sparse",
            sparse_terms_from_text_v1(b"needle_42", 0),
            5,
        )
        .unwrap();
    assert!(!hits.is_empty());
    assert_eq!(hits[0].values["id"], serde_json::json!(42));
}
