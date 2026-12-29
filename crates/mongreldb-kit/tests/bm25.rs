//! Built-in BM25 retrieval through the Kit schema and search surface.
//!
//! MongrelDB 0.71 indexes Bytes/Text columns with `IndexKind::Bm25` and scores
//! queries with the in-engine analyzer. Kit must declare that index, lower
//! BM25 options onto the engine, and run a `bm25` retriever without mapping
//! the index onto FM substring search.

use mongreldb_kit::{
    Column, ColumnType, Database, Index, IndexKind, Schema, SearchRetriever, SearchSpec, Table,
};
use serde_json::{json, Map, Value};
use std::path::PathBuf;

fn temp_dir() -> PathBuf {
    tempfile::tempdir().unwrap().keep()
}

fn schema() -> Schema {
    Schema::new(vec![Table {
        id: 1,
        name: "docs".into(),
        columns: vec![
            Column::new(1, "id", ColumnType::Int64),
            Column::new(2, "body", ColumnType::Text),
        ],
        primary_key: vec!["id".into()],
        indexes: vec![Index {
            name: "idx_docs_body_bm25".into(),
            columns: vec!["body".into()],
            unique: false,
            kind: IndexKind::Bm25,
            bm25_k1: Some(1.2),
            bm25_b: Some(0.75),
            ..Default::default()
        }],
        foreign_keys: vec![],
        unique_constraints: vec![],
        check_constraints: vec![],
    }])
    .unwrap()
}

#[test]
fn bm25_index_ranks_stemmed_text_queries() {
    let db = Database::create(&temp_dir(), schema()).unwrap();
    let mut tx = db.begin().unwrap();
    for (id, body) in [
        (1, "portfolio losses after earnings report"),
        (2, "sunny weather and travel plans"),
        (3, "earnings losses hit the portfolio hard"),
        (4, "cooking recipes for dinner"),
    ] {
        let mut row = Map::new();
        row.insert("id".into(), json!(id));
        row.insert("body".into(), Value::String(body.into()));
        tx.insert("docs", row).unwrap();
    }
    tx.commit().unwrap();

    let tx = db.begin().unwrap();
    let hits = tx
        .search(
            "docs",
            SearchSpec {
                retrievers: vec![SearchRetriever::Bm25 {
                    column: "body".into(),
                    name: "bm25".into(),
                    weight: 1.0,
                    k: 2,
                    query: "portfolio loss".into(),
                }],
                limit: 2,
                ..Default::default()
            },
        )
        .unwrap();

    let ids: Vec<i64> = hits
        .iter()
        .map(|hit| hit.values["id"].as_i64().expect("id"))
        .collect();
    assert_eq!(hits.len(), 2, "BM25 hits {ids:?}");
    assert!(
        ids.contains(&1) || ids.contains(&3),
        "BM25 hits {ids:?} missed portfolio docs"
    );
    assert!(!ids.contains(&2), "BM25 hits {ids:?} included weather doc");
    assert!(!ids.contains(&4), "BM25 hits {ids:?} included cooking doc");
    assert_eq!(hits[0].components[0].raw_score_kind, "bm25");
    assert!(hits[0].components[0].raw_score_value > 0.0);
}

fn options_schema() -> Schema {
    Schema::new(vec![Table {
        id: 1,
        name: "docs".into(),
        columns: vec![
            Column::new(1, "id", ColumnType::Int64),
            Column::new(2, "body", ColumnType::Text),
        ],
        primary_key: vec!["id".into()],
        indexes: vec![Index {
            name: "idx_docs_body_bm25".into(),
            columns: vec!["body".into()],
            unique: false,
            kind: IndexKind::Bm25,
            bm25_k1: Some(1.6),
            bm25_b: Some(0.4),
            bm25_lowercase: Some(false),
            bm25_stopwords: Some(false),
            bm25_stemming: Some(false),
            ..Default::default()
        }],
        foreign_keys: vec![],
        unique_constraints: vec![],
        check_constraints: vec![],
    }])
    .unwrap()
}

#[test]
fn bm25_options_survive_reopen_and_rank_stemming() {
    let dir = temp_dir();
    {
        let db = Database::create(&dir, options_schema()).unwrap();
        let stored = db
            .schema()
            .table("docs")
            .unwrap()
            .indexes
            .iter()
            .find(|index| index.kind == IndexKind::Bm25)
            .cloned()
            .expect("bm25 index");
        assert_eq!(stored.bm25_k1, Some(1.6));
        assert_eq!(stored.bm25_b, Some(0.4));
        assert_eq!(stored.bm25_lowercase, Some(false));
        assert_eq!(stored.bm25_stopwords, Some(false));
        assert_eq!(stored.bm25_stemming, Some(false));

        let mut tx = db.begin().unwrap();
        for (id, body) in [
            (1, "Running portfolios after earnings"),
            (2, "sunny weather and travel plans"),
            (3, "PORTFOLIO losses"),
        ] {
            let mut row = Map::new();
            row.insert("id".into(), json!(id));
            row.insert("body".into(), Value::String(body.into()));
            tx.insert("docs", row).unwrap();
        }
        tx.commit().unwrap();
    }

    let db = Database::open(&dir).unwrap();
    let stored = db
        .schema()
        .table("docs")
        .unwrap()
        .indexes
        .iter()
        .find(|index| index.kind == IndexKind::Bm25)
        .cloned()
        .expect("bm25 index after reopen");
    assert_eq!(stored.bm25_k1, Some(1.6));
    assert_eq!(stored.bm25_b, Some(0.4));
    assert_eq!(stored.bm25_stemming, Some(false));

    let tx = db.begin().unwrap();
    let hits = tx
        .search(
            "docs",
            SearchSpec {
                retrievers: vec![SearchRetriever::Bm25 {
                    column: "body".into(),
                    name: "bm25".into(),
                    weight: 1.0,
                    k: 3,
                    query: "PORTFOLIO".into(),
                }],
                limit: 3,
                ..Default::default()
            },
        )
        .unwrap();
    let ids: Vec<i64> = hits
        .iter()
        .map(|hit| hit.values["id"].as_i64().expect("id"))
        .collect();
    assert!(
        ids.contains(&3),
        "exact token PORTFOLIO should match doc 3, got {ids:?}"
    );
    assert!(
        !ids.contains(&1),
        "stemming and lowercase disabled so portfolios should not match PORTFOLIO, got {ids:?}"
    );
}

#[test]
fn online_bm25_index_updates_kit_schema() {
    let dir = temp_dir();
    let schema = Schema::new(vec![Table {
        id: 1,
        name: "docs".into(),
        columns: vec![
            Column::new(1, "id", ColumnType::Int64),
            Column::new(2, "body", ColumnType::Text),
        ],
        primary_key: vec!["id".into()],
        indexes: vec![],
        foreign_keys: vec![],
        unique_constraints: vec![],
        check_constraints: vec![],
    }])
    .unwrap();
    let db = Database::create(&dir, schema).unwrap();
    let job = db
        .start_create_index(
            "docs",
            &Index {
                name: "idx_docs_body_bm25".into(),
                columns: vec!["body".into()],
                unique: false,
                kind: IndexKind::Bm25,
                bm25_k1: Some(1.5),
                bm25_b: Some(0.5),
                ..Default::default()
            },
        )
        .unwrap();
    let record = db
        .wait_index_build(job, std::time::Duration::from_secs(30))
        .unwrap();
    assert_eq!(format!("{:?}", record.state), "Succeeded");
    let stored = db.schema();
    let index = stored
        .table("docs")
        .unwrap()
        .indexes
        .iter()
        .find(|index| index.kind == IndexKind::Bm25)
        .expect("online BM25 index persisted");
    assert_eq!(index.bm25_k1, Some(1.5));
    drop(db);

    let reopened = Database::open(&dir).unwrap();
    assert!(reopened
        .schema()
        .table("docs")
        .unwrap()
        .indexes
        .iter()
        .any(|index| index.kind == IndexKind::Bm25));
}

#[test]
fn bm25_search_is_snapshot_consistent_inside_transaction() {
    let dir = temp_dir();
    let db = Database::create(&dir, schema()).unwrap();
    let mut tx1 = db.begin().unwrap();
    let mut row = Map::new();
    row.insert("id".into(), json!(1));
    row.insert(
        "body".into(),
        Value::String("portfolio losses after earnings".into()),
    );
    tx1.insert("docs", row).unwrap();
    tx1.commit().unwrap();

    // Begin a RepeatableRead reader before a concurrent commit adds a new matching doc.
    let reader = db.begin().unwrap();
    let mut writer = db.begin().unwrap();
    let mut row2 = Map::new();
    row2.insert("id".into(), json!(2));
    row2.insert(
        "body".into(),
        Value::String("portfolio emergency alert".into()),
    );
    writer.insert("docs", row2).unwrap();
    writer.commit().unwrap();

    let spec = SearchSpec {
        retrievers: vec![SearchRetriever::Bm25 {
            column: "body".into(),
            name: "bm25".into(),
            weight: 1.0,
            k: 5,
            query: "portfolio".into(),
        }],
        limit: 5,
        ..Default::default()
    };

    let reader_hits = reader.search("docs", spec.clone()).unwrap();
    let reader_ids: Vec<i64> = reader_hits
        .iter()
        .map(|h| h.values["id"].as_i64().unwrap())
        .collect();
    assert_eq!(
        reader_ids,
        vec![1],
        "transaction search must stay pinned to its begin snapshot"
    );

    let fresh = db.begin().unwrap();
    let fresh_hits = fresh.search("docs", spec).unwrap();
    let mut fresh_ids: Vec<i64> = fresh_hits
        .iter()
        .map(|h| h.values["id"].as_i64().unwrap())
        .collect();
    fresh_ids.sort();
    assert_eq!(fresh_ids, vec![1, 2]);
}

#[test]
fn renamed_online_bm25_replacement_prunes_stale_index_across_reopen() {
    let dir = temp_dir();
    let initial = Schema::new(vec![Table {
        id: 1,
        name: "docs".into(),
        columns: vec![
            Column::new(1, "id", ColumnType::Int64),
            Column::new(2, "body", ColumnType::Text),
        ],
        primary_key: vec!["id".into()],
        indexes: vec![Index {
            name: "old_body".into(),
            columns: vec!["body".into()],
            unique: false,
            kind: IndexKind::Bm25,
            bm25_k1: Some(1.2),
            bm25_b: Some(0.75),
            ..Default::default()
        }],
        foreign_keys: vec![],
        unique_constraints: vec![],
        check_constraints: vec![],
    }])
    .unwrap();
    let db = Database::create(&dir, initial).unwrap();
    let job = db
        .start_replace_index(
            "docs",
            "old_body",
            &Index {
                name: "new_body".into(),
                columns: vec!["body".into()],
                unique: false,
                kind: IndexKind::Bm25,
                bm25_k1: Some(1.7),
                bm25_b: Some(0.5),
                ..Default::default()
            },
        )
        .unwrap();
    let rec = db
        .wait_index_build(job, std::time::Duration::from_secs(30))
        .unwrap();
    assert_eq!(format!("{:?}", rec.state), "Succeeded");

    let names: Vec<String> = db
        .schema()
        .table("docs")
        .unwrap()
        .indexes
        .iter()
        .map(|i| i.name.clone())
        .collect();
    assert_eq!(names, vec!["new_body".to_string()]);
    drop(db);

    let reopened = Database::open(&dir).unwrap();
    let names_after: Vec<String> = reopened
        .schema()
        .table("docs")
        .unwrap()
        .indexes
        .iter()
        .map(|i| i.name.clone())
        .collect();
    assert_eq!(names_after, vec!["new_body".to_string()]);
}

#[test]
fn reconciliation_preserves_multi_column_and_unique_index_metadata() {
    let dir = temp_dir();
    let multi = Schema::new(vec![Table {
        id: 1,
        name: "docs".into(),
        columns: vec![
            Column::new(1, "id", ColumnType::Int64),
            Column::new(2, "title", ColumnType::Text),
            Column::new(3, "body", ColumnType::Text),
            Column::new(4, "slug", ColumnType::Text),
            Column::new(5, "summary", ColumnType::Text),
        ],
        primary_key: vec!["id".into()],
        indexes: vec![
            Index {
                name: "idx_docs_text".into(),
                columns: vec!["title".into(), "body".into()],
                unique: false,
                kind: IndexKind::Bm25,
                bm25_k1: Some(1.4),
                bm25_b: Some(0.6),
                ..Default::default()
            },
            Index {
                name: "idx_docs_slug".into(),
                columns: vec!["slug".into()],
                unique: true,
                kind: IndexKind::Bitmap,
                ..Default::default()
            },
        ],
        foreign_keys: vec![],
        unique_constraints: vec![],
        check_constraints: vec![],
    }])
    .unwrap();
    let db = Database::create(&dir, multi).unwrap();
    drop(db);

    let reopened = Database::open(&dir).unwrap();
    let docs = reopened.schema().table("docs").unwrap().clone();
    assert_eq!(docs.indexes.len(), 2, "got {:?}", docs.indexes);
    let text_idx = docs
        .indexes
        .iter()
        .find(|i| i.name == "idx_docs_text")
        .expect("multi-column bm25 index preserved");
    assert_eq!(
        text_idx.columns,
        vec!["title".to_string(), "body".to_string()]
    );
    assert_eq!(text_idx.kind, IndexKind::Bm25);
    assert_eq!(text_idx.bm25_k1, Some(1.4));
    assert_eq!(text_idx.bm25_b, Some(0.6));
    let slug_idx = docs
        .indexes
        .iter()
        .find(|i| i.name == "idx_docs_slug")
        .expect("unique index preserved");
    assert!(slug_idx.unique, "unique flag must not be erased");
    assert_eq!(slug_idx.columns, vec!["slug".to_string()]);
}

#[test]
fn bm25_preserves_case_when_lowercase_false_and_stemming_true() {
    let dir = temp_dir();
    let case_stemmed = Schema::new(vec![Table {
        id: 1,
        name: "docs".into(),
        columns: vec![
            Column::new(1, "id", ColumnType::Int64),
            Column::new(2, "body", ColumnType::Text),
        ],
        primary_key: vec!["id".into()],
        indexes: vec![Index {
            name: "idx_docs_body".into(),
            columns: vec!["body".into()],
            unique: false,
            kind: IndexKind::Bm25,
            bm25_lowercase: Some(false),
            bm25_stopwords: Some(true),
            bm25_stemming: Some(true),
            ..Default::default()
        }],
        foreign_keys: vec![],
        unique_constraints: vec![],
        check_constraints: vec![],
    }])
    .unwrap();
    let db = Database::create(&dir, case_stemmed).unwrap();
    let mut tx = db.begin().unwrap();
    for (id, body) in [(1, "Running faster"), (2, "running slower")] {
        let mut row = Map::new();
        row.insert("id".into(), json!(id));
        row.insert("body".into(), Value::String(body.into()));
        tx.insert("docs", row).unwrap();
    }
    tx.commit().unwrap();

    let tx = db.begin().unwrap();
    let hits = tx
        .search(
            "docs",
            SearchSpec {
                retrievers: vec![SearchRetriever::Bm25 {
                    column: "body".into(),
                    name: "bm25".into(),
                    weight: 1.0,
                    k: 4,
                    query: "Run".into(),
                }],
                limit: 4,
                ..Default::default()
            },
        )
        .unwrap();
    let ids: Vec<i64> = hits
        .iter()
        .map(|h| h.values["id"].as_i64().unwrap())
        .collect();
    assert_eq!(
        ids,
        vec![1],
        "lowercase:false + stemming:true must stem Running -> Run without matching lowercase running"
    );
}

#[test]
fn in_place_replacement_of_recovered_physical_name_avoids_double_suffix() {
    let dir = temp_dir();
    let bare = Schema::new(vec![Table {
        id: 1,
        name: "docs".into(),
        columns: vec![
            Column::new(1, "id", ColumnType::Int64),
            Column::new(2, "body", ColumnType::Text),
        ],
        primary_key: vec!["id".into()],
        indexes: vec![],
        foreign_keys: vec![],
        unique_constraints: vec![],
        check_constraints: vec![],
    }])
    .unwrap();
    let db = Database::create(&dir, bare).unwrap();
    // SQL-created BM25 index whose physical name does not carry a `_body` suffix.
    db.sql("CREATE INDEX fulltext_docs ON docs USING bm25 (body)")
        .unwrap();
    drop(db);

    let reopened = Database::open(&dir).unwrap();
    let job = reopened
        .start_replace_index(
            "docs",
            "fulltext_docs",
            &Index {
                name: "fulltext_docs".into(),
                columns: vec!["body".into()],
                unique: false,
                kind: IndexKind::Bm25,
                bm25_k1: Some(1.6),
                bm25_b: Some(0.5),
                ..Default::default()
            },
        )
        .unwrap();
    let rec = reopened
        .wait_index_build(job, std::time::Duration::from_secs(30))
        .unwrap();
    assert_eq!(format!("{:?}", rec.state), "Succeeded");
    let physical_names: Vec<String> = reopened
        .raw()
        .table("docs")
        .unwrap()
        .lock()
        .schema()
        .indexes
        .iter()
        .map(|i| i.name.clone())
        .collect();
    assert_eq!(physical_names, vec!["fulltext_docs".to_string()]);
}

#[test]
fn online_index_jobs_reject_unique_and_multi_column_replacements() {
    let dir = temp_dir();
    let s = Schema::new(vec![Table {
        id: 1,
        name: "docs".into(),
        columns: vec![
            Column::new(1, "id", ColumnType::Int64),
            Column::new(2, "title", ColumnType::Text),
            Column::new(3, "body", ColumnType::Text),
            Column::new(4, "slug", ColumnType::Text),
            Column::new(5, "summary", ColumnType::Text),
        ],
        primary_key: vec!["id".into()],
        indexes: vec![
            Index {
                name: "idx_docs_text".into(),
                columns: vec!["title".into(), "body".into()],
                unique: false,
                kind: IndexKind::Bm25,
                ..Default::default()
            },
            Index {
                name: "idx_docs_slug".into(),
                columns: vec!["slug".into()],
                unique: true,
                kind: IndexKind::Bm25,
                ..Default::default()
            },
        ],
        foreign_keys: vec![],
        unique_constraints: vec![],
        check_constraints: vec![],
    }])
    .unwrap();
    let db = Database::create(&dir, s).unwrap();

    // Unique create rejected.
    let err = db
        .start_create_index(
            "docs",
            &Index {
                name: "idx_u_title".into(),
                columns: vec!["title".into()],
                unique: true,
                kind: IndexKind::Bm25,
                ..Default::default()
            },
        )
        .unwrap_err();
    assert!(
        err.to_string().to_lowercase().contains("unique"),
        "expected unique error, got {err}"
    );

    // Replacing a unique index rejected.
    let err = db
        .start_replace_index(
            "docs",
            "idx_docs_slug",
            &Index {
                name: "idx_docs_slug_v2".into(),
                columns: vec!["slug".into()],
                unique: false,
                kind: IndexKind::Bm25,
                ..Default::default()
            },
        )
        .unwrap_err();
    assert!(
        err.to_string().to_lowercase().contains("unique"),
        "expected unique error, got {err}"
    );

    // Replacing a multi-column index rejected instead of partially replacing column 0.
    let err = db
        .start_replace_index(
            "docs",
            "idx_docs_text",
            &Index {
                name: "idx_docs_title".into(),
                columns: vec!["title".into()],
                unique: false,
                kind: IndexKind::Bm25,
                ..Default::default()
            },
        )
        .unwrap_err();
    assert!(
        err.to_string().to_lowercase().contains("single-column"),
        "expected single-column error, got {err}"
    );

    // Reusing an existing logical unique index name on another column is rejected
    // so it cannot corrupt logical uniqueness metadata.
    let err = db
        .start_create_index(
            "docs",
            &Index {
                name: "idx_docs_slug".into(),
                columns: vec!["title".into()],
                unique: false,
                kind: IndexKind::Bm25,
                ..Default::default()
            },
        )
        .unwrap_err();
    assert!(
        err.to_string().to_lowercase().contains("already exists"),
        "expected duplicate logical name error, got {err}"
    );

    // Even if a physical index with the same prefix is created via SQL, reconciliation
    // must never merge it into the existing `unique: true` logical index.
    db.sql("CREATE INDEX idx_docs_slug_summary ON docs USING bm25 (summary)")
        .unwrap();
    drop(db);
    let reopened = Database::open(&dir).unwrap();
    let docs = reopened.schema().table("docs").unwrap().clone();
    let slug_idx = docs
        .indexes
        .iter()
        .find(|i| i.name == "idx_docs_slug")
        .expect("unique logical index preserved");
    assert!(slug_idx.unique);
    assert_eq!(slug_idx.columns, vec!["slug".to_string()]);
    assert!(
        docs.indexes
            .iter()
            .any(|i| i.name == "idx_docs_slug_summary"),
        "non-unique SQL index must be disambiguated, got {:?}",
        docs.indexes
    );
}

#[test]
fn rename_idx_body_to_idx_updates_logical_name_across_reopen() {
    let dir = temp_dir();
    let initial = Schema::new(vec![Table {
        id: 1,
        name: "docs".into(),
        columns: vec![
            Column::new(1, "id", ColumnType::Int64),
            Column::new(2, "body", ColumnType::Text),
        ],
        primary_key: vec!["id".into()],
        indexes: vec![Index {
            name: "idx_body".into(),
            columns: vec!["body".into()],
            unique: false,
            kind: IndexKind::Bm25,
            bm25_k1: Some(1.2),
            ..Default::default()
        }],
        foreign_keys: vec![],
        unique_constraints: vec![],
        check_constraints: vec![],
    }])
    .unwrap();
    let db = Database::create(&dir, initial).unwrap();
    // Physical name is `idx_body_body`; renaming to `idx` produces physical `idx_body`,
    // which collides with the old logical name `idx_body`.
    let job = db
        .start_replace_index(
            "docs",
            "idx_body",
            &Index {
                name: "idx".into(),
                columns: vec!["body".into()],
                unique: false,
                kind: IndexKind::Bm25,
                bm25_k1: Some(1.5),
                ..Default::default()
            },
        )
        .unwrap();
    let rec = db
        .wait_index_build(job, std::time::Duration::from_secs(30))
        .unwrap();
    assert_eq!(format!("{:?}", rec.state), "Succeeded");

    let names: Vec<String> = db
        .schema()
        .table("docs")
        .unwrap()
        .indexes
        .iter()
        .map(|i| i.name.clone())
        .collect();
    assert_eq!(names, vec!["idx".to_string()]);
    drop(db);

    let reopened = Database::open(&dir).unwrap();
    let names_after: Vec<String> = reopened
        .schema()
        .table("docs")
        .unwrap()
        .indexes
        .iter()
        .map(|i| i.name.clone())
        .collect();
    assert_eq!(names_after, vec!["idx".to_string()]);
}

#[cfg(unix)]
#[test]
fn failed_schema_persistence_stays_retryable_until_persisted() {
    use std::os::unix::fs::PermissionsExt;

    let dir = temp_dir();
    let bare = Schema::new(vec![Table {
        id: 1,
        name: "docs".into(),
        columns: vec![
            Column::new(1, "id", ColumnType::Int64),
            Column::new(2, "body", ColumnType::Text),
        ],
        primary_key: vec!["id".into()],
        indexes: vec![],
        foreign_keys: vec![],
        unique_constraints: vec![],
        check_constraints: vec![],
    }])
    .unwrap();
    let db = Database::create(&dir, bare).unwrap();
    let job = db
        .start_create_index(
            "docs",
            &Index {
                name: "idx_retry_bm25".into(),
                columns: vec!["body".into()],
                unique: false,
                kind: IndexKind::Bm25,
                bm25_k1: Some(1.5),
                ..Default::default()
            },
        )
        .unwrap();
    // Wait on core registry so engine job finishes before we make dir read-only.
    let core_rec = db
        .raw()
        .job_registry()
        .wait_terminal(job, std::time::Duration::from_secs(30))
        .unwrap();
    assert_eq!(format!("{:?}", core_rec.state), "Succeeded");

    let orig_mode = std::fs::metadata(&dir).unwrap().permissions().mode();
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o555)).unwrap();
    let first_attempt = db.index_build(job);
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(orig_mode)).unwrap();

    assert!(
        first_attempt.is_err(),
        "read-only dir must fail kit_schema.json persistence"
    );
    // In-memory schema must NOT have mutated ahead of failed persistence.
    assert!(
        db.schema().table("docs").unwrap().indexes.is_empty(),
        "in-memory schema mutated despite failed store_schema"
    );

    // Retry once writable: persistence succeeds and updates both disk and memory.
    let retry = db.index_build(job).unwrap();
    assert_eq!(format!("{:?}", retry.state), "Succeeded");
    let names: Vec<String> = db
        .schema()
        .table("docs")
        .unwrap()
        .indexes
        .iter()
        .map(|i| i.name.clone())
        .collect();
    assert_eq!(names, vec!["idx_retry_bm25".to_string()]);
    drop(db);

    let reopened = Database::open(&dir).unwrap();
    let names_after: Vec<String> = reopened
        .schema()
        .table("docs")
        .unwrap()
        .indexes
        .iter()
        .map(|i| i.name.clone())
        .collect();
    assert_eq!(names_after, vec!["idx_retry_bm25".to_string()]);
}
