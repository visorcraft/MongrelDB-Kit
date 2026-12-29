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
