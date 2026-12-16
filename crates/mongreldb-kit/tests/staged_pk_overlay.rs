//! A staged delete hides the committed primary key for the rest of the
//! transaction. Re-inserting that key, or checking a foreign key against it,
//! must follow the staged op, not the still-committed row.

use mongreldb_kit::{
    Column, ColumnType, Database, ForeignKey, ForeignKeyAction, KitError, Schema, Table,
};
use serde_json::{json, Map, Value};
use std::path::PathBuf;

fn temp_dir() -> PathBuf {
    tempfile::tempdir().unwrap().keep()
}

fn col(id: u32, name: &str, ty: ColumnType) -> Column {
    Column::new(id, name, ty)
}

fn row(pairs: &[(&str, Value)]) -> Map<String, Value> {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), v.clone()))
        .collect()
}

fn schema() -> Schema {
    let defs = Table {
        id: 1,
        name: "field_defs".into(),
        columns: vec![
            col(1, "name", ColumnType::Text),
            col(2, "label", ColumnType::Text),
        ],
        primary_key: vec!["name".into()],
        indexes: vec![],
        foreign_keys: vec![],
        unique_constraints: vec![],
        check_constraints: vec![],
    };
    let uses = Table {
        id: 2,
        name: "field_uses".into(),
        columns: vec![
            col(1, "id", ColumnType::Int64),
            col(2, "field_name", ColumnType::Text),
        ],
        primary_key: vec!["id".into()],
        indexes: vec![],
        foreign_keys: vec![ForeignKey {
            name: "fk_uses_field".into(),
            columns: vec!["field_name".into()],
            references_table: "field_defs".into(),
            references_columns: vec!["name".into()],
            on_delete: ForeignKeyAction::Restrict,
        }],
        unique_constraints: vec![],
        check_constraints: vec![],
    };
    Schema::new(vec![defs, uses]).unwrap()
}

fn field(name: &str) -> Map<String, Value> {
    row(&[("name", json!(name)), ("label", json!(name))])
}

#[test]
fn delete_and_reinsert_text_pk_in_one_txn_succeeds() {
    let dir = temp_dir();
    let db = Database::create(&dir, schema()).unwrap();
    let mut txn = db.begin().unwrap();
    txn.insert("field_defs", field("status")).unwrap();
    txn.commit().unwrap();

    let mut txn = db.begin().unwrap();
    txn.delete("field_defs", &json!("status")).unwrap();
    txn.insert("field_defs", field("status")).unwrap();
    txn.commit().unwrap();

    let txn = db.begin().unwrap();
    assert_eq!(
        txn.get_by_pk("field_defs", &json!("status"))
            .unwrap()
            .unwrap()
            .values
            .get("name"),
        Some(&json!("status"))
    );
}

#[test]
fn delete_then_reinsert_standard_set_in_one_txn_succeeds() {
    let dir = temp_dir();
    let db = Database::create(&dir, schema()).unwrap();
    let mut txn = db.begin().unwrap();
    txn.insert("field_defs", field("status")).unwrap();
    txn.insert("field_defs", field("source")).unwrap();
    txn.commit().unwrap();

    let mut txn = db.begin().unwrap();
    txn.delete("field_defs", &json!("status")).unwrap();
    txn.delete("field_defs", &json!("source")).unwrap();
    txn.insert("field_defs", field("status")).unwrap();
    txn.insert("field_defs", field("source")).unwrap();
    txn.commit().unwrap();

    let txn = db.begin().unwrap();
    assert!(txn
        .get_by_pk("field_defs", &json!("status"))
        .unwrap()
        .is_some());
    assert!(txn
        .get_by_pk("field_defs", &json!("source"))
        .unwrap()
        .is_some());
}

#[test]
fn child_of_parent_deleted_in_same_txn_fails_fk() {
    let dir = temp_dir();
    let db = Database::create(&dir, schema()).unwrap();
    let mut txn = db.begin().unwrap();
    txn.insert("field_defs", field("status")).unwrap();
    txn.commit().unwrap();

    let mut txn = db.begin().unwrap();
    txn.delete("field_defs", &json!("status")).unwrap();
    let err = txn
        .insert(
            "field_uses",
            row(&[("id", json!(1)), ("field_name", json!("status"))]),
        )
        .unwrap_err();
    assert!(matches!(err, KitError::ForeignKey(_)), "got {err:?}");
}

#[test]
fn committed_text_pk_still_rejects_a_duplicate() {
    let dir = temp_dir();
    let db = Database::create(&dir, schema()).unwrap();
    let mut txn = db.begin().unwrap();
    txn.insert("field_defs", field("status")).unwrap();
    txn.commit().unwrap();

    let mut txn = db.begin().unwrap();
    let err = txn.insert("field_defs", field("status")).unwrap_err();
    assert!(matches!(err, KitError::Duplicate(_)), "got {err:?}");
}

#[test]
fn staged_insert_parent_satisfies_fk_in_same_txn() {
    let dir = temp_dir();
    let db = Database::create(&dir, schema()).unwrap();
    let mut txn = db.begin().unwrap();
    txn.insert("field_defs", field("status")).unwrap();
    txn.insert(
        "field_uses",
        row(&[("id", json!(1)), ("field_name", json!("status"))]),
    )
    .unwrap();
    txn.commit().unwrap();

    let txn = db.begin().unwrap();
    assert!(txn.get_by_pk("field_uses", &json!(1)).unwrap().is_some());
}
