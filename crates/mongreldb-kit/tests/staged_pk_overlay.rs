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

#[test]
fn update_fast_enforces_outbound_fk_and_validation() {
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

    // Outbound FK on field_uses (no unique/check/inbound-FK) must be checked on update.
    let mut txn = db.begin().unwrap();
    let err = txn
        .update(
            "field_uses",
            &json!(1),
            row(&[("field_name", json!("missing"))]),
        )
        .unwrap_err();
    assert!(matches!(err, KitError::ForeignKey(_)), "got {err:?}");
    txn.rollback();

    // Non-nullable column must reject null on the fast update path.
    let mut simple_col = col(2, "title", ColumnType::Text);
    simple_col.nullable = false;
    let simple = Table {
        id: 1,
        name: "notes".into(),
        columns: vec![col(1, "id", ColumnType::Int64), simple_col],
        primary_key: vec!["id".into()],
        indexes: vec![],
        foreign_keys: vec![],
        unique_constraints: vec![],
        check_constraints: vec![],
    };
    let dir2 = temp_dir();
    let db2 = Database::create(&dir2, Schema::new(vec![simple]).unwrap()).unwrap();
    let mut txn = db2.begin().unwrap();
    txn.insert("notes", row(&[("id", json!(1)), ("title", json!("ok"))]))
        .unwrap();
    txn.commit().unwrap();

    let mut txn = db2.begin().unwrap();
    let err = txn
        .update("notes", &json!(1), row(&[("title", Value::Null)]))
        .unwrap_err();
    assert!(matches!(err, KitError::Validation(_)), "got {err:?}");
    txn.rollback();
}

#[test]
fn fast_update_and_delete_respect_staged_ops_and_real_row_id() {
    let notes = Table {
        id: 1,
        name: "notes".into(),
        columns: vec![
            col(1, "id", ColumnType::Int64),
            col(2, "a", ColumnType::Text),
            col(3, "b", ColumnType::Text),
        ],
        primary_key: vec!["id".into()],
        indexes: vec![],
        foreign_keys: vec![],
        unique_constraints: vec![],
        check_constraints: vec![],
    };
    let dir = temp_dir();
    let db = Database::create(&dir, Schema::new(vec![notes]).unwrap()).unwrap();

    // Row 1 gets RowId(0); Row 2 gets RowId(1).
    let mut txn = db.begin().unwrap();
    txn.insert(
        "notes",
        row(&[("id", json!(1)), ("a", json!("one")), ("b", json!("b1"))]),
    )
    .unwrap();
    txn.insert(
        "notes",
        row(&[("id", json!(2)), ("a", json!("two")), ("b", json!("b2"))]),
    )
    .unwrap();
    txn.commit().unwrap();

    // Two updates to the same row in one txn must merge rather than clobber.
    let mut txn = db.begin().unwrap();
    txn.update("notes", &json!(2), row(&[("a", json!("two-v2"))]))
        .unwrap();
    txn.update("notes", &json!(2), row(&[("b", json!("b2-v2"))]))
        .unwrap();
    txn.commit().unwrap();

    let txn = db.begin().unwrap();
    let r2 = txn.get_by_pk("notes", &json!(2)).unwrap().unwrap();
    assert_eq!(r2.values.get("a"), Some(&json!("two-v2")));
    assert_eq!(r2.values.get("b"), Some(&json!("b2-v2")));
    txn.rollback();

    // Updating row 2 then deleting it in the same txn must fail cleanly rather
    // than deleting the old RowId and leaving the updated row alive after commit.
    let mut txn = db.begin().unwrap();
    txn.update("notes", &json!(2), row(&[("a", json!("temp"))]))
        .unwrap();
    let err = txn.delete("notes", &json!(2)).unwrap_err();
    assert!(matches!(err, KitError::Validation(_)), "got {err:?}");
    txn.rollback();

    // Deleting row 2 once succeeds; a second delete or update in the same txn
    // must fail with Integrity (row not found) rather than resurrecting it.
    let mut txn = db.begin().unwrap();
    txn.delete("notes", &json!(2)).unwrap();
    let err = txn.delete("notes", &json!(2)).unwrap_err();
    assert!(matches!(err, KitError::Integrity(_)), "got {err:?}");
    let err = txn
        .update("notes", &json!(2), row(&[("a", json!("zombie"))]))
        .unwrap_err();
    assert!(matches!(err, KitError::Integrity(_)), "got {err:?}");
    txn.commit().unwrap();

    let txn = db.begin().unwrap();
    assert!(txn.get_by_pk("notes", &json!(1)).unwrap().is_some());
    assert!(txn.get_by_pk("notes", &json!(2)).unwrap().is_none());
}

#[test]
fn uncommitted_insert_update_does_not_corrupt_committed_row_zero() {
    let notes = Table {
        id: 1,
        name: "notes".into(),
        columns: vec![
            col(1, "id", ColumnType::Int64),
            col(2, "title", ColumnType::Text),
        ],
        primary_key: vec!["id".into()],
        indexes: vec![],
        foreign_keys: vec![],
        unique_constraints: vec![],
        check_constraints: vec![],
    };
    let dir = temp_dir();
    let db = Database::create(&dir, Schema::new(vec![notes]).unwrap()).unwrap();

    // Committed row 1 occupies RowId(0).
    let mut txn = db.begin().unwrap();
    txn.insert("notes", row(&[("id", json!(1)), ("title", json!("keep"))]))
        .unwrap();
    txn.commit().unwrap();

    // Inserting row 2 and updating it in the same txn must not delete RowId(0).
    let mut txn = db.begin().unwrap();
    txn.insert("notes", row(&[("id", json!(2)), ("title", json!("draft"))]))
        .unwrap();
    txn.update("notes", &json!(2), row(&[("title", json!("final"))]))
        .unwrap();
    // Deleting an uncommitted insert must fail cleanly rather than deleting RowId(0).
    let err = txn.delete("notes", &json!(2)).unwrap_err();
    assert!(matches!(err, KitError::Validation(_)), "got {err:?}");
    txn.commit().unwrap();

    let txn = db.begin().unwrap();
    assert_eq!(
        txn.get_by_pk("notes", &json!(1))
            .unwrap()
            .unwrap()
            .values
            .get("title"),
        Some(&json!("keep"))
    );
    assert_eq!(
        txn.get_by_pk("notes", &json!(2))
            .unwrap()
            .unwrap()
            .values
            .get("title"),
        Some(&json!("final"))
    );
}

#[test]
fn unique_and_composite_pk_guards_freed_in_same_txn_can_be_reused() {
    use mongreldb_kit::UniqueConstraint;

    let users = Table {
        id: 1,
        name: "users".into(),
        columns: vec![
            col(1, "id", ColumnType::Int64),
            col(2, "email", ColumnType::Text),
        ],
        primary_key: vec!["id".into()],
        indexes: vec![],
        foreign_keys: vec![],
        unique_constraints: vec![UniqueConstraint {
            name: "uq_users_email".into(),
            columns: vec!["email".into()],
        }],
        check_constraints: vec![],
    };
    let memberships = Table {
        id: 2,
        name: "memberships".into(),
        columns: vec![
            col(1, "org", ColumnType::Text),
            col(2, "user_id", ColumnType::Int64),
            col(3, "role", ColumnType::Text),
        ],
        primary_key: vec!["org".into(), "user_id".into()],
        indexes: vec![],
        foreign_keys: vec![],
        unique_constraints: vec![],
        check_constraints: vec![],
    };
    let dir = temp_dir();
    let db = Database::create(&dir, Schema::new(vec![users, memberships]).unwrap()).unwrap();

    let mut txn = db.begin().unwrap();
    txn.insert(
        "users",
        row(&[("id", json!(1)), ("email", json!("a@example.com"))]),
    )
    .unwrap();
    txn.insert(
        "users",
        row(&[("id", json!(2)), ("email", json!("b@example.com"))]),
    )
    .unwrap();
    txn.insert(
        "memberships",
        row(&[
            ("org", json!("acme")),
            ("user_id", json!(1)),
            ("role", json!("member")),
        ]),
    )
    .unwrap();
    txn.commit().unwrap();

    // Delete + re-insert same unique value and composite PK in one txn.
    let mut txn = db.begin().unwrap();
    txn.delete("users", &json!(1)).unwrap();
    txn.insert(
        "users",
        row(&[("id", json!(3)), ("email", json!("a@example.com"))]),
    )
    .unwrap();
    // Second insert of the same unique email must still fail.
    let err = txn
        .insert(
            "users",
            row(&[("id", json!(4)), ("email", json!("a@example.com"))]),
        )
        .unwrap_err();
    assert!(matches!(err, KitError::Duplicate(_)), "got {err:?}");

    // Changing row 2's email frees "b@example.com" for row 5 in the same txn.
    txn.update(
        "users",
        &json!(2),
        row(&[("email", json!("c@example.com"))]),
    )
    .unwrap();
    txn.insert(
        "users",
        row(&[("id", json!(5)), ("email", json!("b@example.com"))]),
    )
    .unwrap();

    // Updating PK to an existing PK must fail with Duplicate.
    let err = txn
        .update("users", &json!(2), row(&[("id", json!(3))]))
        .unwrap_err();
    assert!(matches!(err, KitError::Duplicate(_)), "got {err:?}");

    // Composite PK: delete + re-insert succeeds, duplicate still rejected.
    let composite_pk = json!({"org": "acme", "user_id": 1});
    txn.delete("memberships", &composite_pk).unwrap();
    txn.insert(
        "memberships",
        row(&[
            ("org", json!("acme")),
            ("user_id", json!(1)),
            ("role", json!("owner")),
        ]),
    )
    .unwrap();
    let err = txn
        .insert(
            "memberships",
            row(&[
                ("org", json!("acme")),
                ("user_id", json!(1)),
                ("role", json!("dup")),
            ]),
        )
        .unwrap_err();
    assert!(matches!(err, KitError::Duplicate(_)), "got {err:?}");
    txn.commit().unwrap();

    let txn = db.begin().unwrap();
    assert!(txn.get_by_pk("users", &json!(1)).unwrap().is_none());
    assert_eq!(
        txn.get_by_pk("users", &json!(3))
            .unwrap()
            .unwrap()
            .values
            .get("email"),
        Some(&json!("a@example.com"))
    );
    assert_eq!(
        txn.get_by_pk("users", &json!(5))
            .unwrap()
            .unwrap()
            .values
            .get("email"),
        Some(&json!("b@example.com"))
    );
    assert_eq!(
        txn.get_by_pk("memberships", &composite_pk)
            .unwrap()
            .unwrap()
            .values
            .get("role"),
        Some(&json!("owner"))
    );
}
