mod agents;
mod observation;
#[cfg(test)]
mod tests;
mod work;

use std::{path::PathBuf, time::Duration};

use anyhow::{Context, Result, ensure};
use rusqlite::Connection;
use serde_json::{Value, json};
use tokio::sync::{Mutex, Semaphore, watch};

use crate::{
    adapters::{providers, runtimes},
    config::Config,
    domain::{Agent, Event, Id, Message, Objective, Task, now},
    observe,
    store::{self, Record, Store},
    tools::{Acknowledge, EventQuery, Inbox, Query, Send},
};

/// How many inbox reads may wait at once. Each wait holds a daemon connection, so the rest of
/// the connection limit stays available to other calls.
pub const MAX_INBOX_WAITERS: usize = 128;

pub struct Core {
    pub config: Config,
    pub store: Store,
    state: PathBuf,
    binary: PathBuf,
    lifecycle: Mutex<()>,
    inbox_changed: watch::Sender<()>,
    inbox_waiters: Semaphore,
}

impl Core {
    pub fn new(config: Config, store: Store, state: PathBuf, binary: PathBuf) -> Self {
        Self {
            config,
            store,
            state,
            binary,
            lifecycle: Mutex::new(()),
            inbox_changed: watch::channel(()).0,
            inbox_waiters: Semaphore::new(MAX_INBOX_WAITERS),
        }
    }

    pub async fn capabilities(&self) -> Result<Value> {
        Ok(Self::describe_capabilities(&self.config, &self.state).await)
    }

    pub async fn describe_capabilities(config: &Config, state: &std::path::Path) -> Value {
        let mut provider_info = Vec::new();
        let mut runtime_info = Vec::new();
        for provider in providers::discover(config) {
            provider_info.push(provider.describe().await);
        }
        for runtime in runtimes::discover(config, state) {
            runtime_info.push(runtime.describe().await);
        }
        json!({
            "providers": provider_info,
            "runtimes": runtime_info,
            "checks": {"scheduler": true, "formats": ["json", "text"], "default_interval_seconds": observe::DEFAULT_INTERVAL},
            "mailbox": {"durable": true, "delivery": "pull", "long_poll_seconds": 20}
        })
    }

    pub fn validate_actor(&self, actor: Option<Id>) -> Result<()> {
        if let Some(actor) = actor {
            store::get::<Agent>(&self.store.read(), actor)?;
        }
        Ok(())
    }

    pub fn list<T: Record>(&self, query: Query) -> Result<Vec<T>> {
        store::list(
            &self.store.read(),
            query.objective,
            query.offset,
            page_size(query.limit),
        )
    }

    pub fn events(&self, query: EventQuery) -> Result<Value> {
        store::events(
            &self.store.read(),
            query.objective,
            query.after.max(0),
            page_size(query.limit),
        )
    }

    pub fn send(&self, actor: Option<Id>, args: Send) -> Result<Vec<Message>> {
        check_text(&args.text, "message", 16_000)?;
        ensure!(
            (1..=32).contains(&args.recipients.len()),
            "supply 1–32 recipients"
        );
        let mut recipients = args.recipients;
        recipients.sort_unstable();
        recipients.dedup();
        let messages = self.store.transaction(|db| {
            let objective = scope(db, args.objective, args.task)?;
            let source = if actor.is_some() {
                "agent"
            } else {
                "application"
            };
            let mut event = Event::new(source, "message_queued", json!({"recipients": recipients}));
            event.agent = actor;
            event.objective = objective;
            event.task = args.task;
            store::event(db, &event)?;
            recipients
                .into_iter()
                .map(|recipient| {
                    let message =
                        event_message(&event, recipient, "direct", json!({"text":args.text}));
                    queue(db, &message)?;
                    Ok(message)
                })
                .collect::<Result<Vec<_>>>()
        })?;
        self.signal_inboxes();
        Ok(messages)
    }

    pub async fn inbox(&self, actor: Option<Id>, args: Inbox) -> Result<Value> {
        let recipient = inbox_owner(actor, args.recipient)?;
        let after = args.after.max(0);
        let limit = page_size(args.limit);
        let read = || {
            let db = self.store.read();
            store::get::<Agent>(&db, recipient)?;
            store::inbox(&db, recipient, args.history, after, limit)
        };
        let mut change = self.inbox_changed.subscribe();
        let wait = async {
            loop {
                change.borrow_and_update();
                let page = read()?;
                if page["cursor"].as_i64() != Some(after) {
                    return Ok(page);
                }
                change.changed().await?;
            }
        };
        let seconds = args.wait_seconds.unwrap_or(0).min(20);
        // Without a free waiter slot the read returns at once, as if no wait was requested.
        match (seconds > 0).then(|| self.inbox_waiters.try_acquire().ok()) {
            Some(Some(_permit)) => tokio::time::timeout(Duration::from_secs(seconds), wait)
                .await
                .unwrap_or_else(|_| read()),
            _ => read(),
        }
    }

    /// Deletes acknowledged messages and events older than the configured retention period.
    pub fn prune(&self) -> Result<Value> {
        let days = i64::try_from(self.config.limits.retention_days)?;
        self.store
            .transaction(|db| store::prune(db, now() - days * 86_400))
    }

    pub fn acknowledge(&self, actor: Option<Id>, args: Acknowledge) -> Result<Message> {
        let recipient = inbox_owner(actor, args.recipient)?;
        self.store
            .transaction(|db| store::acknowledge(db, recipient, args.id))
    }

    fn signal_inboxes(&self) {
        self.inbox_changed.send_modify(|_| {});
    }
}

pub(super) fn queue(db: &Connection, message: &Message) -> Result<()> {
    store::get::<Agent>(db, message.recipient)?;
    store::message(db, message)
}

pub(super) fn event_message(event: &Event, recipient: Id, kind: &str, content: Value) -> Message {
    Message {
        id: Id::new_v4(),
        sender: event.agent.filter(|_| event.source == "agent"),
        recipient,
        kind: kind.into(),
        content,
        objective: event.objective,
        task: event.task,
        event: Some(event.id),
        created_at: now(),
        acknowledged_at: None,
    }
}

pub(super) fn scope(
    db: &Connection,
    objective: Option<Id>,
    task: Option<Id>,
) -> Result<Option<Id>> {
    if let Some(task_id) = task {
        let task: Task = store::get(db, task_id)?;
        ensure!(
            objective.is_none_or(|id| id == task.objective),
            "task belongs to a different objective"
        );
        return Ok(Some(task.objective));
    }
    if let Some(id) = objective {
        store::get::<Objective>(db, id)?;
    }
    Ok(objective)
}

pub(super) fn check_text(text: &str, field: &str, max_bytes: usize) -> Result<()> {
    ensure!(!text.trim().is_empty(), "{field} must not be empty");
    ensure!(text.len() <= max_bytes, "{field} exceeds {max_bytes} bytes");
    ensure!(!text.contains('\0'), "{field} contains a NUL character");
    Ok(())
}

fn inbox_owner(actor: Option<Id>, recipient: Option<Id>) -> Result<Id> {
    match (actor, recipient) {
        (Some(actor), Some(other)) if actor != other => anyhow::bail!("use your own inbox"),
        (Some(actor), _) => Ok(actor),
        (None, recipient) => recipient.context("specify a recipient when calling from the CLI"),
    }
}

/// Logs a failed background operation so its loop can continue.
fn log_failure<T>(result: Result<T>, operation: &str) -> Option<T> {
    result
        .inspect_err(|error| tracing::warn!(error = format!("{error:#}"), "{operation} failed"))
        .ok()
}

fn page_size(limit: Option<u32>) -> u32 {
    limit.unwrap_or(30).clamp(1, 100)
}
