use std::{fmt::Debug, fs, time::Duration};

use anyhow::Result;
use serde_json::{Value, json};

use crate::{
    config::Config,
    domain::{CheckCommand, CheckFormat, Id, Objective, Role},
    store::{self, Store},
    testing::{Harness, script},
    tools::{NewCheck, NewObjective, Query},
};

use super::Core;

fn failure<T: Debug>(result: Result<T>) -> String {
    match result {
        Ok(value) => panic!("expected an error, got {value:?}"),
        Err(error) => format!("{error:#}"),
    }
}

fn shell(script: &str) -> CheckCommand {
    CheckCommand {
        program: "/bin/sh".into(),
        args: vec!["-c".into(), script.into()],
        cwd: None,
        format: CheckFormat::Json,
    }
}

fn check(name: &str, command: CheckCommand) -> NewCheck {
    NewCheck {
        request_id: None,
        name: name.into(),
        command,
        objective: None,
        recipient: None,
        interval_seconds: None,
        timeout_seconds: None,
    }
}

fn notifications(core: &Core, recipient: Id) -> Result<usize> {
    let page = store::inbox(&core.store.read(), recipient, true, 0, 100)?;
    Ok(page["messages"].as_array().map_or(0, Vec::len))
}

fn objective(core: &Core, actor: Option<Id>) -> Result<Objective> {
    core.create_objective(
        actor,
        NewObjective {
            description: "Watch the deployment".into(),
            project: None,
        },
    )
}

#[test]
fn failed_checks_preserve_the_snapshot_and_retry_without_repeating_notifications() -> Result<()> {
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
    assert!(store::due_checks(&service.store.read(), 4)?.is_empty());

    let journal = store::events(&service.store.read(), None, 0, 100)?;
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

#[test]
fn registration_validates_and_is_idempotent() -> Result<()> {
    let harness = Harness::new("herdr")?;
    let core = &harness.core;
    let probe = || shell("echo 1");
    for (args, message) in [
        (
            NewCheck {
                interval_seconds: Some(0),
                ..check("Probe", probe())
            },
            "check interval must be 1–86400 seconds".to_owned(),
        ),
        (
            NewCheck {
                timeout_seconds: Some(301),
                ..check("Probe", probe())
            },
            "check timeout must be 1–300 seconds".into(),
        ),
        (check(" ", probe()), "check name must not be empty".into()),
    ] {
        assert_eq!(failure(core.register_check(None, args)), message);
    }
    let ghost = Id::new_v4();
    let unscoped = NewCheck {
        objective: Some(ghost),
        ..check("Probe", probe())
    };
    assert_eq!(
        failure(core.register_check(None, unscoped)),
        format!("objective {ghost} does not exist")
    );
    let unaddressed = NewCheck {
        recipient: Some(ghost),
        ..check("Probe", probe())
    };
    assert_eq!(
        failure(core.register_check(None, unaddressed)),
        format!("agent {ghost} does not exist")
    );
    assert_eq!(
        failure(core.register_check(Some(ghost), check("Probe", probe()))),
        format!("agent {ghost} does not exist")
    );

    // Relative programs and the default working directory come from the registering agent.
    let agent = harness.agent(Role::Worker, "herdr")?;
    fs::create_dir(agent.cwd.join("bin"))?;
    script(&agent.cwd.join("bin/probe"), "#!/bin/sh\necho 1\n")?;
    let relative = CheckCommand {
        program: "bin/probe".into(),
        ..probe()
    };
    let request = NewCheck {
        request_id: Some(Id::new_v4()),
        ..check("Probe", relative.clone())
    };
    let registered = core.register_check(Some(agent.id), request)?;
    assert_eq!(registered.command.program, agent.cwd.join("bin/probe"));
    assert_eq!(registered.command.cwd.as_ref(), Some(&agent.cwd));
    assert_eq!(registered.interval_seconds, 120);
    let repeat = |name: &str| NewCheck {
        request_id: Some(registered.id),
        ..check(name, relative.clone())
    };
    assert_eq!(
        core.register_check(Some(agent.id), repeat("Probe"))?
            .next_poll,
        registered.next_poll
    );
    assert_eq!(
        failure(core.register_check(Some(agent.id), repeat("Other"))),
        "request id is already used by a different check registration"
    );
    assert_eq!(
        failure(core.stop_check(ghost)),
        format!("check {ghost} does not exist")
    );
    assert!(!core.stop_check(registered.id)?.active);
    // Stopping again changes nothing and records no further event.
    assert!(!core.stop_check(registered.id)?.active);
    let journal = store::events(&core.store.read(), None, 0, 100)?;
    let stops = journal["events"].as_array().map_or(0, |events| {
        events
            .iter()
            .filter(|e| e["kind"] == "check_stopped")
            .count()
    });
    assert_eq!(stops, 1);
    let listed: Vec<crate::domain::Check> = core.list(Query {
        objective: None,
        offset: 0,
        limit: None,
    })?;
    assert_eq!(listed.len(), 1);
    Ok(())
}

#[test]
fn notifications_go_to_the_recipient_supervisor_or_registrant() -> Result<()> {
    let harness = Harness::new("herdr")?;
    let core = &harness.core;
    let lead = harness.agent(Role::Supervisor, "herdr")?.id;
    let worker = harness.agent(Role::Worker, "herdr")?.id;
    let supervised = objective(core, Some(lead))?;
    let unsupervised = objective(core, None)?;
    let register = |actor, objective, recipient| {
        core.register_check(
            actor,
            NewCheck {
                objective,
                recipient,
                ..check("Probe", shell("echo 1"))
            },
        )
    };
    let observe = |id| core.record_sample(id, Ok(json!(1)));

    observe(register(Some(lead), Some(supervised.id), Some(worker))?.id)?;
    assert_eq!(notifications(core, worker)?, 1);
    observe(register(Some(worker), Some(supervised.id), None)?.id)?;
    assert_eq!(notifications(core, lead)?, 1);
    observe(register(Some(worker), Some(unsupervised.id), None)?.id)?;
    assert_eq!(notifications(core, worker)?, 2);
    let unrouted = register(None, None, None)?.id;
    observe(unrouted)?;
    assert_eq!(notifications(core, lead)? + notifications(core, worker)?, 3);
    assert!(core.get_check(unrouted)?.observation.is_some());
    Ok(())
}

#[tokio::test]
async fn the_loop_samples_due_checks_without_overlapping_runs() -> Result<()> {
    let harness = Harness::new("herdr")?;
    let core = &harness.core;
    let register = |name: &str, script: &str| {
        core.register_check(
            None,
            NewCheck {
                interval_seconds: Some(1),
                ..check(name, shell(script))
            },
        )
    };
    let slow = register("Slow", "sleep 2; echo 1")?.id;
    let fast = [
        register("First", "echo 1")?.id,
        register("Second", "echo 2")?.id,
        register("Failing", "echo broken >&2; exit 1")?.id,
    ];
    let waiting = register("Waiting", "echo 3")?.id;
    let background = tokio::time::timeout(Duration::from_millis(3500), core.observation_loop());
    assert!(background.await.is_err(), "the loop runs until cancelled");

    let samples = |id: Id| -> Result<usize> {
        let events = store::events(&core.store.read(), None, 0, 1000)?;
        Ok(events["events"].as_array().map_or(0, |events| {
            events
                .iter()
                .filter(|event| event["check"] == id.to_string())
                .filter(|event| event["kind"] != "check_registered")
                .count()
        }))
    };
    assert_eq!(samples(slow)?, 1, "a running check is not started again");
    assert_eq!(
        core.get_check(slow)?.observation.map(|o| o.value),
        Some(json!(1))
    );
    assert_eq!(
        core.get_check(fast[0])?.observation.map(|o| o.value),
        Some(json!(1))
    );
    assert_eq!(
        core.get_check(fast[2])?.last_error.as_deref(),
        Some("check process returned exit status: 1: broken")
    );
    assert!(core.get_check(waiting)?.observation.is_some());
    Ok(())
}

#[test]
fn notifications_that_cannot_be_queued_leave_the_check_unchanged() -> Result<()> {
    let harness = Harness::new("herdr")?;
    let core = &harness.core;
    let worker = harness.agent(Role::Worker, "herdr")?.id;
    let addressed = NewCheck {
        recipient: Some(worker),
        ..check("Probe", shell("echo 1"))
    };
    let id = core.register_check(None, addressed)?.id;
    core.store.read().execute_batch(
        "CREATE TRIGGER fail_messages BEFORE INSERT ON messages
         BEGIN SELECT RAISE(ABORT, 'messages unavailable'); END;",
    )?;
    let error = failure(core.record_sample(id, Ok(json!(1))));
    assert!(error.starts_with("messages unavailable"), "{error}");
    assert!(core.get_check(id)?.observation.is_none());
    Ok(())
}
