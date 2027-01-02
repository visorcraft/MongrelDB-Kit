//! A crash during `create` must not leave a path that can be neither opened
//! nor created.

use mongreldb_core::Database as CoreDatabase;
use mongreldb_kit::{Column, ColumnType, Database, KitError, Schema, Table};
use serde_json::json;
use std::path::Path;

const CREATING: &str = "kit_schema.creating.json";
const LOCK: &str = "kit_schema.creating.lock";
const LEFTOVER: &str = "kit_schema.creating.leftover.json";
const PUBLISHED: &str = "kit_schema.json";

fn schema() -> Schema {
    let table = |id: u32, name: &str| {
        let mut key = Column::new(1, "id", ColumnType::Int64);
        key.primary_key = true;
        Table {
            id,
            name: name.into(),
            columns: vec![key],
            primary_key: vec!["id".into()],
            indexes: vec![],
            foreign_keys: vec![],
            unique_constraints: vec![],
            check_constraints: vec![],
        }
    };
    Schema::new(vec![table(1, "first"), table(2, "second")]).unwrap()
}

fn write_marker(path: &Path) {
    std::fs::write(
        path.join(CREATING),
        serde_json::to_string(&schema()).unwrap(),
    )
    .unwrap();
}

fn assert_usable(path: &Path, db: &Database) {
    for table in ["first", "second"] {
        let mut txn = db.begin().unwrap();
        txn.insert(table, json!({"id": 1}).as_object().unwrap().clone())
            .unwrap();
        txn.commit().unwrap();
    }
    db.check_internal_tables().unwrap();
    assert!(path.join(PUBLISHED).exists());
    assert!(!path.join(CREATING).exists());
    assert!(!path.join(LOCK).exists());
    assert!(!path.join(LEFTOVER).exists());
}

#[test]
fn open_finishes_a_creation_interrupted_at_any_table() {
    for encrypted in [false, true] {
        let total = {
            let dir = tempfile::tempdir().unwrap();
            let db = Database::create(dir.path(), schema()).unwrap();
            db.raw().table_names().len()
        };
        // Undo a complete creation back to the point after `kept` tables.
        for kept in 0..=total {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path();
            let db = if encrypted {
                Database::create_encrypted(path, schema(), "pw").unwrap()
            } else {
                Database::create(path, schema()).unwrap()
            };
            assert!(!path.join(CREATING).exists());
            let names = db.raw().table_names();
            for name in &names[kept..] {
                db.raw().drop_table(name).unwrap();
            }
            drop(db);
            std::fs::remove_file(path.join(PUBLISHED)).unwrap();
            if kept == 0 {
                // Nothing has been committed at this point, not even a drop.
                std::fs::remove_dir_all(path).unwrap();
                drop(if encrypted {
                    CoreDatabase::create_encrypted(path, "pw").unwrap()
                } else {
                    CoreDatabase::create(path).unwrap()
                });
            }
            write_marker(path);
            std::fs::write(path.join(LOCK), "").unwrap();

            let db = if encrypted {
                Database::open_encrypted(path, "pw").unwrap()
            } else {
                Database::open(path).unwrap()
            };
            assert_usable(path, &db);
        }
    }
}

#[test]
fn create_succeeds_when_the_crash_came_before_the_engine_database() {
    let dir = tempfile::tempdir().unwrap();
    write_marker(dir.path());
    assert!(Database::open(dir.path()).is_err());
    let db = Database::create(dir.path(), schema()).unwrap();
    assert_usable(dir.path(), &db);
}

#[test]
fn a_leftover_marker_never_overrides_a_published_schema() {
    let dir = tempfile::tempdir().unwrap();
    let only_first = Schema::new(vec![schema().tables[0].clone()]).unwrap();
    drop(Database::create(dir.path(), only_first).unwrap());
    write_marker(dir.path());

    let db = Database::open(dir.path()).unwrap();
    assert!(db.raw().table_id("second").is_err());
    assert!(!dir.path().join(CREATING).exists());
}

#[test]
fn a_database_of_another_origin_is_not_adopted() {
    let dir = tempfile::tempdir().unwrap();
    let core = CoreDatabase::create(dir.path()).unwrap();
    let source = tempfile::tempdir().unwrap();
    let kit = Database::create(source.path(), schema()).unwrap();
    let columns = kit.raw().table("first").unwrap().lock().schema().clone();
    core.create_table("unrelated", columns).unwrap();
    drop(core);

    // `create` refuses, and must not leave a marker behind.
    assert!(Database::create(dir.path(), schema()).is_err());
    assert!(!dir.path().join(CREATING).exists());

    write_marker(dir.path());
    assert!(matches!(
        Database::open(dir.path()),
        Err(KitError::Migration(_))
    ));
}

#[test]
fn an_emptied_database_of_another_origin_is_not_adopted() {
    let dir = tempfile::tempdir().unwrap();
    let source = tempfile::tempdir().unwrap();
    let kit = Database::create(source.path(), schema()).unwrap();
    let columns = kit.raw().table("first").unwrap().lock().schema().clone();
    let core = CoreDatabase::create(dir.path()).unwrap();
    core.create_table("unrelated", columns).unwrap();
    core.drop_table("unrelated").unwrap();
    drop(core);
    write_marker(dir.path());

    assert!(matches!(
        Database::open(dir.path()),
        Err(KitError::Migration(_))
    ));
}

#[test]
fn open_finishes_a_credentialed_creation_without_any_table() {
    let dir = tempfile::tempdir().unwrap();
    drop(CoreDatabase::create_with_credentials(dir.path(), "admin", "pw").unwrap());
    write_marker(dir.path());
    let db = Database::open_with_credentials(dir.path(), "admin", "pw").unwrap();
    assert!(db.raw().table_id("second").is_ok());
    assert!(dir.path().join(PUBLISHED).exists());
}

#[test]
fn a_second_creator_keeps_the_schema_of_a_crashed_one() {
    // The first creator got as far as the engine database. The second one
    // looked before that and got the lock after it.
    for _ in 0..20 {
        let dir = tempfile::tempdir().unwrap();
        write_marker(dir.path());
        let first = std::fs::File::create(dir.path().join(LOCK)).unwrap();
        first.lock().unwrap();
        let other = Schema::new(vec![schema().tables[1].clone()]).unwrap();
        std::thread::scope(|scope| {
            let second = scope.spawn(|| loop {
                match Database::create(dir.path(), other.clone()) {
                    Err(KitError::DatabaseLocked(_)) => {}
                    result => break result.is_err(),
                }
            });
            drop(CoreDatabase::create(dir.path()).unwrap());
            drop(first);
            assert!(second.join().unwrap());
        });
        let db = Database::open(dir.path()).unwrap();
        assert_usable(dir.path(), &db);
    }
}

#[test]
fn a_matching_table_of_another_origin_is_not_adopted() {
    let source = tempfile::tempdir().unwrap();
    let kit = Database::create(source.path(), schema()).unwrap();
    let first = kit.raw().table("first").unwrap().lock().schema().clone();
    let dir = tempfile::tempdir().unwrap();
    let core = CoreDatabase::create(dir.path()).unwrap();
    // Kit makes its reserved tables before any other.
    core.create_table("first", first).unwrap();
    drop(core);
    write_marker(dir.path());

    assert!(matches!(
        Database::open(dir.path()),
        Err(KitError::Migration(_))
    ));
    let core = CoreDatabase::open(dir.path()).unwrap();
    assert_eq!(core.table_names(), ["first"]);
}

#[test]
fn a_database_with_rows_is_not_an_interrupted_creation() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create(dir.path(), schema()).unwrap();
    assert_usable(dir.path(), &db);
    drop(db);
    std::fs::remove_file(dir.path().join(PUBLISHED)).unwrap();
    write_marker(dir.path());

    assert!(matches!(
        Database::open(dir.path()),
        Err(KitError::Migration(_))
    ));
}

#[test]
fn an_existing_table_with_another_definition_is_not_adopted() {
    let mut other = schema();
    other.tables[0].columns[0].storage_type = ColumnType::Text;
    let dir = tempfile::tempdir().unwrap();
    drop(Database::create(dir.path(), other).unwrap());
    std::fs::remove_file(dir.path().join(PUBLISHED)).unwrap();
    write_marker(dir.path());

    assert!(matches!(
        Database::open(dir.path()),
        Err(KitError::Migration(_))
    ));
    assert!(!dir.path().join(PUBLISHED).exists());
}

#[test]
fn tables_created_in_another_order_are_not_adopted() {
    let source = tempfile::tempdir().unwrap();
    let kit = Database::create(source.path(), schema()).unwrap();
    let mut tables: Vec<_> = kit
        .raw()
        .table_names()
        .into_iter()
        .map(|name| (kit.raw().table_id(&name).unwrap(), name))
        .collect();
    tables.sort();
    for reversed in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let core = CoreDatabase::create(dir.path()).unwrap();
        let mut first_two = tables[..2].to_vec();
        if reversed {
            first_two.reverse();
        }
        for (_, name) in &first_two {
            let definition = kit.raw().table(name).unwrap().lock().schema().clone();
            core.create_table(name, definition).unwrap();
        }
        drop(core);
        write_marker(dir.path());
        assert_eq!(Database::open(dir.path()).is_err(), reversed);
    }
}

#[test]
fn a_schema_file_from_before_the_creation_does_not_hide_the_crash() {
    let old = Schema::new(vec![schema().tables[0].clone()]).unwrap();
    for same in [false, true] {
        // A leftover schema file does not stop a creation.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path();
        let leftover =
            serde_json::to_vec_pretty(&if same { schema() } else { old.clone() }).unwrap();
        std::fs::write(path.join(PUBLISHED), &leftover).unwrap();
        // The engine refuses, and the leftover stays as it was.
        std::fs::create_dir(path.join("_wal")).unwrap();
        std::fs::write(path.join("_wal/seg-000000.wal"), "x").unwrap();
        assert!(Database::create(path, schema()).is_err());
        assert_eq!(std::fs::read(path.join(PUBLISHED)).unwrap(), leftover);
        assert_eq!(std::fs::read(path.join(LEFTOVER)).unwrap(), leftover);

        // The creation crashes once the engine database exists.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path();
        drop(CoreDatabase::create(path).unwrap());
        for name in [PUBLISHED, LEFTOVER] {
            std::fs::write(path.join(name), &leftover).unwrap();
        }
        write_marker(path);
        // A second creator must not discard the recorded schema either.
        assert!(Database::create(path, old.clone()).is_err());
        let db = Database::open(path).unwrap();
        assert_usable(path, &db);
    }
}

#[test]
fn a_leftover_schema_file_is_never_used_for_another_database() {
    let old = Schema::new(vec![schema().tables[0].clone()]).unwrap();
    let source = tempfile::tempdir().unwrap();
    let kit = Database::create(source.path(), schema()).unwrap();
    let columns = kit.raw().table("first").unwrap().lock().schema().clone();
    let dir = tempfile::tempdir().unwrap();
    let core = CoreDatabase::create(dir.path()).unwrap();
    core.create_table("unrelated", columns).unwrap();
    drop(core);
    for name in [PUBLISHED, LEFTOVER] {
        std::fs::write(dir.path().join(name), serde_json::to_vec(&old).unwrap()).unwrap();
    }
    write_marker(dir.path());

    assert!(matches!(
        Database::open(dir.path()),
        Err(KitError::Migration(_))
    ));
    let core = CoreDatabase::open(dir.path()).unwrap();
    assert_eq!(core.table_names(), ["unrelated"]);
}

#[test]
fn a_finished_database_stays_usable_when_its_creation_files_remain() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let db = Database::create(path, schema()).unwrap();
    assert_usable(path, &db);
    drop(db);
    std::fs::copy(path.join(PUBLISHED), path.join(LEFTOVER)).unwrap();
    write_marker(path);

    let db = Database::open(path).unwrap();
    let mut txn = db.begin().unwrap();
    txn.insert("first", json!({"id": 2}).as_object().unwrap().clone())
        .unwrap();
    txn.commit().unwrap();
}

#[test]
fn a_second_creator_cannot_replace_the_recorded_schema() {
    let dir = tempfile::tempdir().unwrap();
    write_marker(dir.path());
    let first = std::fs::File::create(dir.path().join(LOCK)).unwrap();
    first.lock().unwrap();
    let recorded = std::fs::read(dir.path().join(CREATING)).unwrap();

    let other = Schema::new(vec![schema().tables[1].clone()]).unwrap();
    assert!(matches!(
        Database::create(dir.path(), other.clone()),
        Err(KitError::DatabaseLocked(_))
    ));
    assert_eq!(std::fs::read(dir.path().join(CREATING)).unwrap(), recorded);

    // The lock dies with its holder; the next creator starts over.
    drop(first);
    let db = Database::create(dir.path(), other).unwrap();
    assert!(db.raw().table_id("first").is_err());
}

#[test]
fn concurrent_creators_leave_the_winners_schema() {
    for _ in 0..20 {
        let dir = tempfile::tempdir().unwrap();
        let barrier = std::sync::Barrier::new(4);
        let winners: Vec<usize> = std::thread::scope(|scope| {
            let creators: Vec<_> = (0..4)
                .map(|creator| {
                    let (path, barrier) = (dir.path(), &barrier);
                    scope.spawn(move || {
                        let only = Schema::new(vec![schema().tables[creator % 2].clone()]).unwrap();
                        barrier.wait();
                        Database::create(path, only).is_ok()
                    })
                })
                .collect();
            creators
                .into_iter()
                .enumerate()
                .filter_map(|(creator, thread)| thread.join().unwrap().then_some(creator))
                .collect()
        });
        assert_eq!(winners.len(), 1);
        let db = Database::open(dir.path()).unwrap();
        let (made, absent) = match winners[0] % 2 {
            0 => ("first", "second"),
            _ => ("second", "first"),
        };
        assert!(db.raw().table_id(made).is_ok());
        assert!(db.raw().table_id(absent).is_err());
        assert!(!dir.path().join(CREATING).exists());
    }
}
