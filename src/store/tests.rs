use std::panic::{AssertUnwindSafe, catch_unwind};

use super::*;
use crate::domain::{Message, WorkState};

fn version(db: &Connection) -> Result<u32> {
    Ok(db.pragma_query_value(None, "user_version", |row| row.get(0))?)
}

fn objective() -> Objective {
    Objective {
        id: Id::new_v4(),
        description: "Investigate".into(),
        project: None,
        supervisor: None,
        state: WorkState::Open,
        assessment: None,
    }
}

#[test]
fn unsupported_schema_requires_a_fresh_database() -> Result<()> {
    for unsupported in [1, SCHEMA_VERSION + 1] {
        let db = Connection::open_in_memory()?;
        db.pragma_update(None, "user_version", unsupported)?;
        let error = Store::initialize(db)
            .err()
            .context("unsupported database was unexpectedly opened")?;
        assert!(error.to_string().contains("use a fresh state directory"));
    }
    Ok(())
}

#[test]
fn baseline_databases_are_migrated_in_place() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("state.db");
    let db = Connection::open(&path)?;
    db.execute_batch(include_str!("../schema.sql"))?;
    db.execute(
        "INSERT INTO events (id, data) VALUES ('e1', '{\"observed_at\":5}')",
        [],
    )?;
    db.pragma_update(None, "user_version", BASELINE_VERSION)?;
    drop(db);

    // Reopening a migrated database applies nothing again.
    for _ in 0..2 {
        let store = Store::open(&path)?;
        let db = store.read();
        assert_eq!(version(&db)?, SCHEMA_VERSION);
        let observed: i64 =
            db.query_row("SELECT observed_at FROM events WHERE id='e1'", [], |row| {
                row.get(0)
            })?;
        assert_eq!(observed, 5);
    }
    let store = Store::open(&path)?;
    assert_eq!(
        prune(&store.read(), 6)?,
        json!({"messages": 0, "events": 1})
    );
    Ok(())
}

#[test]
fn failed_migrations_leave_the_database_unchanged() -> Result<()> {
    let db = Connection::open_in_memory()?;
    db.pragma_update(None, "user_version", BASELINE_VERSION)?;
    let error = Store::initialize(db)
        .err()
        .context("a database without tables cannot be migrated")?;
    assert_eq!(
        error.to_string(),
        format!("migrating the database to schema {SCHEMA_VERSION}")
    );

    let directory = tempfile::tempdir()?;
    let error = Store::open(directory.path())
        .err()
        .context("a directory is not a database")?;
    assert!(format!("{error:#}").contains("unable to open database file"));
    let text = directory.path().join("notes.txt");
    std::fs::write(&text, "not a database\n".repeat(100))?;
    let error = Store::open(&text)
        .err()
        .context("a text file is not a database")?;
    assert!(format!("{error:#}").contains("file is not a database"));
    Ok(())
}

#[test]
fn a_panic_while_holding_the_connection_does_not_disable_the_store() -> Result<()> {
    let store = Store::memory()?;
    let panicked = catch_unwind(AssertUnwindSafe(|| {
        let _connection = store.read();
        panic!("simulated failure while holding the connection");
    }));
    assert!(panicked.is_err());
    let record = objective();
    store.transaction(|db| save(db, &record))?;
    assert_eq!(get::<Objective>(&store.read(), record.id)?.id, record.id);
    Ok(())
}

#[test]
fn malformed_records_are_reported_as_decoding_errors() -> Result<()> {
    let store = Store::memory()?;
    let id = Id::new_v4();
    store.read().execute(
        "INSERT INTO records (kind, id, data) VALUES ('objective', ?1, '{}')",
        [id.to_string()],
    )?;
    let error = get::<Objective>(&store.read(), id)
        .err()
        .context("an incomplete record cannot be decoded")?;
    assert!(format!("{error:#}").contains("missing field"));
    assert!(list::<Objective>(&store.read(), None, 0, 10).is_err());

    // Every query that lists rows reports a row it cannot decode.
    let db = store.read();
    let recipient = Id::new_v4();
    db.execute_batch(&format!(
        "INSERT INTO records (kind, id, data) VALUES
             ('agent', 'a', '{{\"state\":\"running\"}}'),
             ('workspace', 'w', '{{\"state\":\"preparing\"}}'),
             ('check', 'c', '{{\"active\":true,\"next_poll\":0}}');
         INSERT INTO messages (id, recipient, data) VALUES ('m', '{recipient}', '{{}}');
         INSERT INTO events (id, data) VALUES ('e', '{{}}');"
    ))?;
    for (name, result) in [
        ("tracked agents", tracked_agents(&db).map(drop)),
        (
            "interrupted workspaces",
            interrupted_workspaces(&db).map(drop),
        ),
        ("due checks", due_checks(&db, 10).map(drop)),
        ("inbox", inbox(&db, recipient, false, 0, 10).map(drop)),
        ("events", events(&db, None, 0, 10).map(drop)),
    ] {
        let error = result
            .err()
            .with_context(|| format!("{name} should fail"))?;
        assert!(
            format!("{error:#}").contains("missing field"),
            "{name}: {error:#}"
        );
    }
    Ok(())
}

#[test]
fn database_failures_are_reported_by_every_operation() -> Result<()> {
    let store = Store::memory()?;
    let db = store.read();
    db.execute_batch(
        "CREATE TRIGGER reject_records BEFORE INSERT ON records
         BEGIN SELECT RAISE(ABORT, 'records unavailable'); END;
         CREATE TRIGGER reject_acknowledgements BEFORE UPDATE ON messages
         BEGIN SELECT RAISE(ABORT, 'messages unavailable'); END;",
    )?;
    assert!(save(&db, &objective()).is_err());
    let pending = Message {
        id: Id::new_v4(),
        sender: None,
        recipient: Id::new_v4(),
        kind: "direct".into(),
        content: json!({"text": "Hello"}),
        objective: None,
        task: None,
        event: None,
        created_at: now(),
        acknowledged_at: None,
    };
    message(&db, &pending)?;
    assert!(acknowledge(&db, pending.recipient, pending.id).is_err());

    db.execute_batch(
        "ALTER TABLE records RENAME TO hidden_records;
         ALTER TABLE messages RENAME TO hidden_messages;
         ALTER TABLE events RENAME TO hidden_events;",
    )?;
    assert!(list::<Objective>(&db, None, 0, 10).is_err());
    assert!(tracked_agents(&db).is_err());
    assert!(interrupted_workspaces(&db).is_err());
    assert!(due_checks(&db, 4).is_err());
    assert!(inbox(&db, pending.recipient, false, 0, 10).is_err());
    assert!(events(&db, None, 0, 10).is_err());
    assert!(prune(&db, now()).is_err());
    Ok(())
}
