use std::{collections::HashMap, time::Duration};

use anyhow::{Result, ensure};
use serde_json::{Value, json};
use tokio::task::JoinSet;

use crate::{
    domain::{Agent, Check, CheckObservation, Event, Id, Objective, now},
    observe, store,
    tools::NewCheck,
};

use super::{Core, check_text, event_message, queue};

const MAX_CONCURRENT_CHECKS: u32 = 4;

impl Core {
    pub fn register_check(&self, actor: Option<Id>, args: NewCheck) -> Result<Check> {
        check_text(&args.name, "check name", 240)?;
        let interval = args.interval_seconds.unwrap_or(observe::DEFAULT_INTERVAL);
        let timeout = args.timeout_seconds.unwrap_or(observe::DEFAULT_TIMEOUT);
        ensure!(
            (1..=86_400).contains(&interval),
            "check interval must be 1–86400 seconds"
        );
        ensure!(
            (1..=300).contains(&timeout),
            "check timeout must be 1–300 seconds"
        );
        let agent = actor
            .map(|id| store::get::<Agent>(&*self.store.read()?, id))
            .transpose()?;
        let cwd = agent
            .as_ref()
            .map(|agent| &agent.cwd)
            .unwrap_or(&self.state);
        let command = observe::resolve(args.command, cwd)?;
        self.store.transaction(|db| {
            if let Some(id) = args.objective {
                store::get::<Objective>(db, id)?;
            }
            if let Some(id) = args.recipient {
                store::get::<Agent>(db, id)?;
            }
            let id = args.request_id.unwrap_or_else(Id::new_v4);
            if let Some(existing) = store::find::<Check>(db, id)? {
                ensure!(
                    existing.registered_by == actor
                        && existing.name == args.name
                        && existing.command == command
                        && existing.objective == args.objective
                        && existing.recipient == args.recipient
                        && existing.interval_seconds == interval
                        && existing.timeout_seconds == timeout,
                    "request id is already used by a different check registration"
                );
                return Ok(existing);
            }
            let check = Check {
                id,
                name: args.name,
                command,
                registered_by: actor,
                objective: args.objective,
                recipient: args.recipient,
                active: true,
                interval_seconds: interval,
                timeout_seconds: timeout,
                next_poll: now(),
                failures: 0,
                last_error: None,
                observation: None,
            };
            store::save(db, &check)?;
            store::event(
                db,
                &check_event(
                    &check,
                    "application",
                    "check_registered",
                    actor,
                    Value::Null,
                ),
            )?;
            Ok(check)
        })
    }

    pub fn get_check(&self, id: Id) -> Result<Check> {
        store::get(&*self.store.read()?, id)
    }

    pub fn stop_check(&self, id: Id) -> Result<Check> {
        self.store.transaction(|db| {
            let mut check: Check = store::get(db, id)?;
            if check.active {
                check.active = false;
                store::save(db, &check)?;
                store::event(
                    db,
                    &check_event(&check, "application", "check_stopped", None, Value::Null),
                )?;
            }
            Ok(check)
        })
    }

    pub async fn observation_loop(&self) {
        let mut timer = tokio::time::interval(Duration::from_secs(1));
        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut requests = JoinSet::new();
        let mut running = HashMap::new();
        loop {
            tokio::select! {
                _ = timer.tick(), if requests.len() < MAX_CONCURRENT_CHECKS as usize => {
                    match self.store.read().and_then(|db| store::due_checks(&db, MAX_CONCURRENT_CHECKS)) {
                        Ok(due) => {
                            for check in due {
                                if running.values().any(|id| *id == check.id) { continue; }
                                let id = check.id;
                                let task = requests.spawn(async move { observe::sample(&check).await });
                                running.insert(task.id(), id);
                                if requests.len() == MAX_CONCURRENT_CHECKS as usize { break; }
                            }
                        }
                        Err(error) => tracing::warn!(%error, "check scheduling failed"),
                    }
                }
                Some(result) = requests.join_next_with_id() => {
                    let (task, sample) = match result {
                        Ok(output) => output,
                        Err(error) => (error.id(), Err(error.into())),
                    };
                    if let Some(id) = running.remove(&task)
                        && let Err(error) = self.record_sample(id, sample)
                    {
                        tracing::warn!(check = %id, %error, "could not record check result");
                    }
                }
            }
        }
    }

    fn record_sample(&self, id: Id, sample: Result<Value>) -> Result<()> {
        let routed = self.store.transaction(|db| {
            let mut check: Check = store::get(db, id)?;
            if !check.active {
                return Ok(false);
            }
            let mut events = Vec::new();
            let observed_at = now();
            match sample {
                Ok(value) => {
                    if check.failures > 0 {
                        events.push(check_event(
                            &check,
                            "application",
                            "check_recovered",
                            None,
                            Value::Null,
                        ));
                    }
                    let kind = match &check.observation {
                        None => Some("check_observed"),
                        Some(previous) if previous.value != value => Some("check_changed"),
                        Some(_) => None,
                    };
                    if let Some(kind) = kind {
                        events.push(check_event(
                            &check,
                            "external",
                            kind,
                            None,
                            json!({"value":value}),
                        ));
                    }
                    check.observation = Some(CheckObservation { observed_at, value });
                    check.failures = 0;
                    check.last_error = None;
                    check.next_poll = observed_at + check.interval_seconds as i64;
                }
                Err(error) => {
                    if check.failures == 0 {
                        events.push(check_event(
                            &check,
                            "application",
                            "check_failed",
                            None,
                            json!({"error":error.to_string()}),
                        ));
                    }
                    check.failures = check.failures.saturating_add(1);
                    check.last_error = Some(error.to_string());
                    let backoff = check
                        .interval_seconds
                        .saturating_mul(1 << check.failures.min(8))
                        .min(86_400);
                    check.next_poll = observed_at + backoff as i64;
                }
            }
            store::save(db, &check)?;
            for event in &events {
                store::event(db, event)?;
            }
            let Some(last) = events.last() else {
                return Ok(false);
            };
            let supervisor = if check.recipient.is_none() {
                check
                    .objective
                    .map(|id| store::get::<Objective>(db, id))
                    .transpose()?
                    .and_then(|objective| objective.supervisor)
            } else {
                None
            };
            if let Some(recipient) = check.recipient.or(supervisor).or(check.registered_by) {
                let content = json!({"check":check.id,"name":check.name,"events":events});
                queue(
                    db,
                    &event_message(last, recipient, "check_notification", content),
                )?;
                return Ok(true);
            }
            Ok(false)
        })?;
        if routed {
            self.signal_inboxes();
        }
        Ok(())
    }
}

fn check_event(
    check: &Check,
    source: &str,
    kind: &str,
    agent: Option<Id>,
    details: Value,
) -> Event {
    let mut event = Event::new(source, kind, json!({"name":check.name,"details":details}));
    event.objective = check.objective;
    event.check = Some(check.id);
    event.agent = agent;
    event
}

#[cfg(test)]
mod tests {
    use anyhow::Result;
    use serde_json::{Value, json};

    use crate::{
        config::Config,
        domain::{CheckCommand, CheckFormat},
        store::{self, Store},
        tools::NewCheck,
    };

    use super::Core;

    #[test]
    fn failed_checks_preserve_the_snapshot_and_retry_without_repeating_notifications() -> Result<()>
    {
        let state = tempfile::tempdir()?;
        let service = Core::new(
            Config::default(),
            Store::memory()?,
            state.path().into(),
            "/yamato".into(),
        );
        let check = service.register_check(
            None,
            NewCheck {
                request_id: None,
                name: "Fixture".into(),
                command: CheckCommand {
                    program: "/bin/echo".into(),
                    args: vec!["null".into()],
                    cwd: None,
                    format: CheckFormat::Json,
                },
                interval_seconds: Some(10),
                timeout_seconds: None,
                objective: None,
                recipient: None,
            },
        )?;
        let id = check.id;
        service.record_sample(id, Ok(Value::Null))?;
        service.record_sample(id, Ok(Value::Null))?;
        service.record_sample(id, Err(anyhow::anyhow!("read failed")))?;
        let failed = service.get_check(id)?;
        assert_eq!(failed.observation.unwrap().value, Value::Null);
        assert_eq!(failed.failures, 1);
        service.record_sample(id, Err(anyhow::anyhow!("read failed again")))?;
        let failed_again = service.get_check(id)?;
        assert!(failed_again.next_poll > failed.next_poll);

        service.record_sample(id, Ok(json!({"state":"ready"})))?;
        let recovered = service.get_check(id)?;
        assert!(recovered.last_error.is_none());
        assert_eq!(recovered.failures, 0);
        service.stop_check(id)?;
        service.record_sample(id, Ok(json!({"state":"late result"})))?;
        assert_eq!(
            service.get_check(id)?.observation.unwrap().value["state"],
            "ready"
        );
        assert!(store::due_checks(&*service.store.read()?, 4)?.is_empty());

        let journal = store::events(&*service.store.read()?, None, 0, 100)?;
        assert_eq!(
            journal["events"]
                .as_array()
                .unwrap()
                .iter()
                .map(|event| event["kind"].as_str().unwrap())
                .collect::<Vec<_>>(),
            [
                "check_registered",
                "check_observed",
                "check_failed",
                "check_recovered",
                "check_changed",
                "check_stopped"
            ]
        );
        Ok(())
    }
}
