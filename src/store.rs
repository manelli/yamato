use std::{
    path::Path,
    sync::{Mutex, MutexGuard, PoisonError},
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, OptionalExtension, Row, Transaction, params};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Value, json};

use crate::domain::{Agent, Check, Event, Id, Message, Objective, Plan, Task, Workspace, now};

/// The schema in schema.sql. Fresh databases start here and then apply every migration.
const BASELINE_VERSION: u32 = 2;
const SCHEMA_VERSION: u32 = 3;
/// Each migration upgrades the schema to the version it names, in order.
const MIGRATIONS: &[(u32, &str)] = &[(
    3,
    "ALTER TABLE events ADD COLUMN observed_at INTEGER;
     UPDATE events SET observed_at = json_extract(data, '$.observed_at');
     CREATE INDEX events_observed ON events (observed_at);
     CREATE INDEX messages_acknowledged ON messages (acknowledged_at)
         WHERE acknowledged_at IS NOT NULL;",
)];

pub struct Store(Mutex<Connection>);

pub trait Record: Serialize + DeserializeOwned {
    const KIND: &'static str;
    fn id(&self) -> Id;
    fn scope(&self) -> Option<Id> {
        None
    }
}

impl Record for Objective {
    const KIND: &'static str = "objective";
    fn id(&self) -> Id {
        self.id
    }
}
impl Record for Agent {
    const KIND: &'static str = "agent";
    fn id(&self) -> Id {
        self.id
    }
    fn scope(&self) -> Option<Id> {
        self.objective
    }
}
impl Record for Task {
    const KIND: &'static str = "task";
    fn id(&self) -> Id {
        self.id
    }
    fn scope(&self) -> Option<Id> {
        Some(self.objective)
    }
}
impl Record for Plan {
    const KIND: &'static str = "plan";
    fn id(&self) -> Id {
        self.id
    }
    fn scope(&self) -> Option<Id> {
        Some(self.objective)
    }
}
impl Record for Workspace {
    const KIND: &'static str = "workspace";
    fn id(&self) -> Id {
        self.id
    }
    fn scope(&self) -> Option<Id> {
        self.objective
    }
}
impl Record for Check {
    const KIND: &'static str = "check";
    fn id(&self) -> Id {
        self.id
    }
    fn scope(&self) -> Option<Id> {
        self.objective
    }
}

impl Store {
    pub fn open(path: &Path) -> Result<Self> {
        Self::initialize(
            Connection::open(path).with_context(|| format!("opening {}", path.display()))?,
        )
    }

    fn initialize(mut db: Connection) -> Result<Self> {
        db.busy_timeout(Duration::from_secs(5))?;
        db.execute_batch(
            "PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL; PRAGMA foreign_keys = ON;",
        )?;
        let tx = db.transaction()?;
        let mut version: u32 = tx.pragma_query_value(None, "user_version", |r| r.get(0))?;
        if version == 0 {
            tx.execute_batch(include_str!("schema.sql"))?;
            version = BASELINE_VERSION;
        }
        ensure!(
            (BASELINE_VERSION..=SCHEMA_VERSION).contains(&version),
            "database schema {version} is unsupported (expected {BASELINE_VERSION}–{SCHEMA_VERSION}); use a fresh state directory"
        );
        for (target, migration) in MIGRATIONS.iter().filter(|(target, _)| *target > version) {
            tx.execute_batch(migration)
                .with_context(|| format!("migrating the database to schema {target}"))?;
        }
        tx.pragma_update(None, "user_version", SCHEMA_VERSION)?;
        tx.commit()?;
        Ok(Self(Mutex::new(db)))
    }

    #[cfg(test)]
    pub fn memory() -> Result<Self> {
        Self::initialize(Connection::open_in_memory()?)
    }

    /// Locks the connection. A panic cannot leave a transaction open, because dropping a
    /// transaction rolls it back, so a poisoned lock still guards a consistent connection.
    pub fn read(&self) -> MutexGuard<'_, Connection> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn transaction<T>(&self, update: impl FnOnce(&Transaction<'_>) -> Result<T>) -> Result<T> {
        let mut db = self.read();
        let tx = db.transaction()?;
        let result = update(&tx)?;
        tx.commit()?;
        Ok(result)
    }
}

pub fn save<T: Record>(db: &Connection, data: &T) -> Result<()> {
    db.execute(
        "INSERT INTO records (kind, id, scope, data) VALUES (?1, ?2, ?3, ?4)
         ON CONFLICT(kind, id) DO UPDATE SET scope=excluded.scope, data=excluded.data",
        params![
            T::KIND,
            data.id().to_string(),
            data.scope().map(|id| id.to_string()),
            serde_json::to_string(data)?
        ],
    )?;
    Ok(())
}

pub fn find<T: Record>(db: &Connection, id: Id) -> Result<Option<T>> {
    Ok(db
        .query_row(
            "SELECT data FROM records WHERE kind=?1 AND id=?2",
            params![T::KIND, id.to_string()],
            decode::<T>,
        )
        .optional()?)
}

pub fn get<T: Record>(db: &Connection, id: Id) -> Result<T> {
    find(db, id)?.with_context(|| format!("{} {id} does not exist", T::KIND))
}

/// Reads the record an optional reference points to. A reference to a missing record is an error.
pub fn referenced<T: Record>(db: &Connection, id: Option<Id>) -> Result<Option<T>> {
    id.map(|id| get(db, id)).transpose()
}

pub fn list<T: Record>(
    db: &Connection,
    scope: Option<Id>,
    offset: u32,
    limit: u32,
) -> Result<Vec<T>> {
    let scope = scope.map(|id| id.to_string());
    let mut statement = db.prepare(
        "SELECT data FROM records WHERE kind=?1 AND (?2 IS NULL OR scope=?2)
         ORDER BY sequence DESC LIMIT ?3 OFFSET ?4",
    )?;
    Ok(statement
        .query_map(params![T::KIND, scope, limit, offset], decode::<T>)?
        .collect::<rusqlite::Result<_>>()?)
}

pub fn tracked_agents(db: &Connection) -> Result<Vec<Agent>> {
    let mut statement = db.prepare(
        "SELECT data FROM records WHERE kind='agent'
         AND json_extract(data, '$.state') IN ('launching', 'running', 'unknown')",
    )?;
    Ok(statement
        .query_map([], decode::<Agent>)?
        .collect::<rusqlite::Result<_>>()?)
}

pub fn interrupted_workspaces(db: &Connection) -> Result<Vec<Workspace>> {
    let mut statement = db.prepare(
        "SELECT data FROM records WHERE kind='workspace' AND json_extract(data, '$.state')='preparing'",
    )?;
    Ok(statement
        .query_map([], decode::<Workspace>)?
        .collect::<rusqlite::Result<_>>()?)
}

pub fn due_checks(db: &Connection, limit: u32) -> Result<Vec<Check>> {
    let mut statement = db.prepare(
        "SELECT data FROM records WHERE kind='check'
         AND json_extract(data, '$.active')=1 AND json_extract(data, '$.next_poll')<=?1
         ORDER BY json_extract(data, '$.next_poll'), sequence LIMIT ?2",
    )?;
    Ok(statement
        .query_map(params![now(), limit], decode::<Check>)?
        .collect::<rusqlite::Result<_>>()?)
}

pub fn message(db: &Connection, message: &Message) -> Result<()> {
    db.execute(
        "INSERT INTO messages (id, recipient, acknowledged_at, data) VALUES (?1, ?2, ?3, ?4)",
        params![
            message.id.to_string(),
            message.recipient.to_string(),
            message.acknowledged_at,
            serde_json::to_string(message)?
        ],
    )?;
    Ok(())
}

pub fn inbox(
    db: &Connection,
    recipient: Id,
    history: bool,
    after: i64,
    limit: u32,
) -> Result<Value> {
    let mut statement = db.prepare(
        "SELECT data, sequence FROM messages
         WHERE recipient=?1 AND (?2 OR acknowledged_at IS NULL) AND sequence>?3
         ORDER BY sequence LIMIT ?4",
    )?;
    let recipient = recipient.to_string();
    let rows: Vec<(Message, i64)> = statement
        .query_map(params![recipient, history, after, limit], sequenced)?
        .collect::<rusqlite::Result<_>>()?;
    let cursor = rows.last().map_or(after, |row| row.1);
    Ok(json!({"messages": rows.into_iter().map(|row| row.0).collect::<Vec<_>>(), "cursor": cursor}))
}

pub fn acknowledge(db: &Connection, recipient: Id, id: Id) -> Result<Message> {
    let key = id.to_string();
    let mut message: Message = db
        .query_row(
            "SELECT data FROM messages WHERE id=?1 AND recipient=?2",
            params![key, recipient.to_string()],
            decode::<Message>,
        )
        .optional()?
        .with_context(|| format!("message {id} is not in this inbox"))?;
    if message.acknowledged_at.is_none() {
        message.acknowledged_at = Some(now());
        db.execute(
            "UPDATE messages SET acknowledged_at=?2, data=?3 WHERE id=?1",
            params![
                key,
                message.acknowledged_at,
                serde_json::to_string(&message)?
            ],
        )?;
    }
    Ok(message)
}

pub fn event(db: &Connection, event: &Event) -> Result<()> {
    db.execute(
        "INSERT INTO events (id, objective, observed_at, data) VALUES (?1, ?2, ?3, ?4)",
        params![
            event.id.to_string(),
            event.objective.map(|id| id.to_string()),
            event.observed_at,
            serde_json::to_string(event)?
        ],
    )?;
    Ok(())
}

/// Deletes acknowledged messages and events recorded before the cutoff. Pending messages and
/// the current state of records are kept.
pub fn prune(db: &Connection, before: i64) -> Result<Value> {
    let messages = db.execute(
        "DELETE FROM messages WHERE acknowledged_at IS NOT NULL AND acknowledged_at < ?1",
        [before],
    )?;
    let events = db.execute("DELETE FROM events WHERE observed_at < ?1", [before])?;
    Ok(json!({"messages": messages, "events": events}))
}

pub fn events(db: &Connection, objective: Option<Id>, after: i64, limit: u32) -> Result<Value> {
    let mut statement = db.prepare(
        "SELECT data, sequence FROM events WHERE (?1 IS NULL OR objective=?1) AND sequence>?2
         ORDER BY sequence LIMIT ?3",
    )?;
    let objective = objective.map(|id| id.to_string());
    let rows: Vec<(Event, i64)> = statement
        .query_map(params![objective, after, limit], sequenced)?
        .collect::<rusqlite::Result<_>>()?;
    let cursor = rows.last().map_or(after, |row| row.1);
    Ok(json!({"events": rows.into_iter().map(|row| row.0).collect::<Vec<_>>(), "cursor": cursor}))
}

/// Decodes a row of data and its sequence number, which pages use as their cursor.
fn sequenced<T: DeserializeOwned>(row: &Row<'_>) -> rusqlite::Result<(T, i64)> {
    Ok((decode(row)?, row.get(1)?))
}

fn decode<T: DeserializeOwned>(row: &Row<'_>) -> rusqlite::Result<T> {
    serde_json::from_str(row.get_ref(0)?.as_str()?).map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, Box::new(error))
    })
}

#[cfg(test)]
mod tests;
