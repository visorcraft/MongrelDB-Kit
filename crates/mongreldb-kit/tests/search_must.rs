//! Hard `must` filters on `Transaction::search` must be exact.
//!
//! The engine resolves every `must` condition to a row-id set, intersects them,
//! and applies **no** residual re-check. A condition that silently widened the
//! set would return rows the caller filtered out, so each supported shape is
//! compared against ground truth computed from the visible rows — including
//! after updates and deletes, where stale index entries would surface.

use mongreldb_kit::pushdown::translate_hard_conditions;
use mongreldb_kit::{
    Column, ColumnType, Condition, Database, Expr, Index, IndexKind, Literal, Schema,
    SearchRetriever, SearchSpec, Table,
};
use serde_json::{json, Map, Value};
use std::path::PathBuf;

fn temp_dir() -> PathBuf {
    tempfile::tempdir().unwrap().keep()
}

fn schema() -> Schema {
    let mut rank = Column::new(4, "rank", ColumnType::Int64);
    rank.nullable = true;
    let mut vec_col = Column::new(5, "vec", ColumnType::Embedding);
    vec_col.embedding_dim = Some(3);

    Schema::new(vec![Table {
        id: 1,
        name: "docs".into(),
        columns: vec![
            Column::new(1, "id", ColumnType::Int64),
            Column::new(2, "title", ColumnType::Text),
            Column::new(3, "state", ColumnType::Text),
            rank,
            vec_col,
        ],
        primary_key: vec!["id".into()],
        indexes: vec![
            Index {
                name: "idx_docs_state".into(),
                columns: vec!["state".into()],
                unique: false,
                kind: IndexKind::Bitmap,
                ..Default::default()
            },
            Index {
                name: "idx_docs_title_fm".into(),
                columns: vec!["title".into()],
                unique: false,
                kind: IndexKind::Fm,
                ..Default::default()
            },
            Index {
                name: "idx_docs_vec_ann".into(),
                columns: vec!["vec".into()],
                unique: false,
                kind: IndexKind::Ann,
                ..Default::default()
            },
        ],
        foreign_keys: vec![],
        unique_constraints: vec![],
        check_constraints: vec![],
    }])
    .unwrap()
}

fn row(id: i64, title: &str, state: &str, rank: Option<i64>, vec: [f64; 3]) -> Map<String, Value> {
    let mut m = Map::new();
    m.insert("id".into(), json!(id));
    m.insert("title".into(), json!(title));
    m.insert("state".into(), json!(state));
    m.insert(
        "rank".into(),
        match rank {
            Some(r) => json!(r),
            None => Value::Null,
        },
    );
    m.insert("vec".into(), json!(vec));
    m
}

fn seed(db: &Database) {
    let mut tx = db.begin().unwrap();
    for r in [
        row(1, "alpha beta", "active", Some(10), [1.0, 0.0, 0.0]),
        row(2, "beta gamma", "active", Some(20), [0.9, 0.1, 0.0]),
        row(3, "alpha", "archived", Some(30), [0.0, 1.0, 0.0]),
        row(4, "delta", "active", None, [0.0, 0.0, 1.0]),
    ] {
        tx.insert("docs", r).unwrap();
    }
    tx.commit().unwrap();
}

fn must(db: &Database, expr: &Expr) -> Vec<Condition> {
    let txn = db.begin().unwrap();
    let table = txn.table("docs").unwrap();
    translate_hard_conditions(table, expr).unwrap()
}

fn search_ids(db: &Database, must: Vec<Condition>) -> Vec<i64> {
    let txn = db.begin().unwrap();
    let spec = SearchSpec {
        must,
        retrievers: vec![SearchRetriever::Ann {
            column: "vec".into(),
            name: "ann".into(),
            weight: 1.0,
            k: 64,
            query: vec![1.0, 0.0, 0.0],
        }],
        fusion_constant: 60,
        rerank: None,
        limit: 50,
        projection: None,
    };
    let mut ids: Vec<i64> = txn
        .search("docs", spec)
        .unwrap()
        .iter()
        .map(|hit| hit.values.get("id").and_then(Value::as_i64).unwrap())
        .collect();
    ids.sort_unstable();
    ids
}

fn truth(db: &Database, pred: impl Fn(&Map<String, Value>) -> bool) -> Vec<i64> {
    let txn = db.begin().unwrap();
    let mut ids: Vec<i64> = txn
        .all_rows("docs")
        .unwrap()
        .iter()
        .filter(|r| pred(&r.values))
        .map(|r| r.values.get("id").and_then(Value::as_i64).unwrap())
        .collect();
    ids.sort_unstable();
    ids
}

fn text(v: &Map<String, Value>, col: &str) -> String {
    v.get(col)
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string()
}

fn int(v: &Map<String, Value>, col: &str) -> Option<i64> {
    v.get(col).and_then(Value::as_i64)
}

#[test]
fn must_filters_are_exact() {
    let db = Database::create(&temp_dir(), schema()).unwrap();
    seed(&db);

    // No `must` at all: every row is reachable.
    assert_eq!(search_ids(&db, Vec::new()), vec![1, 2, 3, 4]);

    // eq on a bitmap-indexed column.
    let expr = Expr::Eq(
        Box::new(Expr::Column("state".into())),
        Box::new(Expr::Literal(Literal::Text("active".into()))),
    );
    assert_eq!(
        search_ids(&db, must(&db, &expr)),
        truth(&db, |v| text(v, "state") == "active")
    );

    // in on a bitmap-indexed column.
    let expr = Expr::In(
        Box::new(Expr::Column("state".into())),
        vec![
            Literal::Text("active".into()),
            Literal::Text("archived".into()),
        ],
    );
    assert_eq!(
        search_ids(&db, must(&db, &expr)),
        truth(&db, |v| matches!(
            text(v, "state").as_str(),
            "active" | "archived"
        ))
    );

    // Range on a nullable int column: NULL never satisfies a comparison.
    let expr = Expr::Gte(
        Box::new(Expr::Column("rank".into())),
        Box::new(Expr::Literal(Literal::Int(20))),
    );
    assert_eq!(
        search_ids(&db, must(&db, &expr)),
        truth(&db, |v| int(v, "rank").is_some_and(|r| r >= 20))
    );

    // contains on an FM-indexed column.
    let expr = Expr::Contains(Box::new(Expr::Column("title".into())), "alpha".into());
    assert_eq!(
        search_ids(&db, must(&db, &expr)),
        truth(&db, |v| text(v, "title").contains("alpha"))
    );

    // Null tests.
    let expr = Expr::IsNull(Box::new(Expr::Column("rank".into())));
    assert_eq!(
        search_ids(&db, must(&db, &expr)),
        truth(&db, |v| v.get("rank").map_or(true, Value::is_null))
    );
    let expr = Expr::IsNotNull(Box::new(Expr::Column("rank".into())));
    assert_eq!(
        search_ids(&db, must(&db, &expr)),
        truth(&db, |v| v.get("rank").map_or(false, |r| !r.is_null()))
    );

    // Conjunction of two index-served conditions.
    let expr = Expr::And(vec![
        Expr::Eq(
            Box::new(Expr::Column("state".into())),
            Box::new(Expr::Literal(Literal::Text("active".into()))),
        ),
        Expr::Contains(Box::new(Expr::Column("title".into())), "beta".into()),
    ]);
    assert_eq!(
        search_ids(&db, must(&db, &expr)),
        truth(&db, |v| text(v, "state") == "active"
            && text(v, "title").contains("beta"))
    );
}

#[test]
fn must_rejects_unsatisfiable_sentinel_bounds() {
    let db = Database::create(&temp_dir(), schema()).unwrap();
    seed(&db);
    let txn = db.begin().unwrap();
    let table = txn.table("docs").unwrap();

    // `rank > i64::MAX` matches nothing; an inclusive range clamped to the
    // sentinel would wrongly return the sentinel row instead.
    let gt_max = Expr::Gt(
        Box::new(Expr::Column("rank".into())),
        Box::new(Expr::Literal(Literal::Int(i64::MAX))),
    );
    let err = translate_hard_conditions(table, &gt_max)
        .expect_err("unsatisfiable bound must fail closed")
        .to_string();
    assert!(err.contains("no i64 value satisfies"), "{err}");

    let lt_min = Expr::Lt(
        Box::new(Expr::Column("rank".into())),
        Box::new(Expr::Literal(Literal::Int(i64::MIN))),
    );
    assert!(translate_hard_conditions(table, &lt_min).is_err());

    // The satisfiable sentinel bounds still translate.
    let gte_max = Expr::Gte(
        Box::new(Expr::Column("rank".into())),
        Box::new(Expr::Literal(Literal::Int(i64::MAX))),
    );
    assert_eq!(translate_hard_conditions(table, &gte_max).unwrap().len(), 1);
}

#[test]
fn must_filters_stay_exact_after_updates_and_deletes() {
    let db = Database::create(&temp_dir(), schema()).unwrap();
    seed(&db);

    {
        let mut tx = db.begin().unwrap();
        // Row 1 stops matching both `contains "alpha"` and `state = active`.
        let mut patch = Map::new();
        patch.insert("title".into(), json!("omega"));
        patch.insert("state".into(), json!("archived"));
        tx.update("docs", &json!(1), patch).unwrap();
        tx.delete("docs", &json!(2)).unwrap();
        tx.commit().unwrap();
    }

    let expr = Expr::Contains(Box::new(Expr::Column("title".into())), "alpha".into());
    assert_eq!(
        search_ids(&db, must(&db, &expr)),
        truth(&db, |v| text(v, "title").contains("alpha"))
    );

    let expr = Expr::Eq(
        Box::new(Expr::Column("state".into())),
        Box::new(Expr::Literal(Literal::Text("active".into()))),
    );
    assert_eq!(
        search_ids(&db, must(&db, &expr)),
        truth(&db, |v| text(v, "state") == "active")
    );

    let expr = Expr::IsNotNull(Box::new(Expr::Column("rank".into())));
    assert_eq!(
        search_ids(&db, must(&db, &expr)),
        truth(&db, |v| v.get("rank").map_or(false, |r| !r.is_null()))
    );
}
