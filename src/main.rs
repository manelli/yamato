#![forbid(unsafe_code)]

mod adapters;
mod config;
mod core;
mod domain;
mod mcp;
mod observe;
mod store;
#[cfg(test)]
mod testing;
mod tools;
mod transport;

use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail, ensure};
use clap::{Parser, Subcommand};
use config::Config;
use domain::Id;
use serde_json::{Value, json};
use tracing_subscriber::EnvFilter;

use crate::{tools::Spawn, transport::Request};

#[derive(Parser)]
#[command(version, about)]
struct Cli {
    #[arg(long, global = true, env = "YAMATO_STATE_DIR")]
    state_dir: Option<PathBuf>,
    #[arg(long, global = true, env = "YAMATO_CONFIG")]
    config: Option<PathBuf>,
    #[command(subcommand)]
    command: Action,
}

#[derive(Subcommand)]
enum Action {
    /// Run the persistent local service.
    Daemon,
    /// Discover integrations and check whether the daemon responds.
    Doctor,
    /// Open a supervised provider conversation in a managed terminal.
    StartSupervisor {
        #[arg(long)]
        project: Option<String>,
        #[arg(long)]
        provider: Option<String>,
        #[arg(long)]
        runtime: Option<String>,
        #[arg(long)]
        model: Option<String>,
        #[arg(long)]
        attach: bool,
    },
    /// Attach to a managed terminal using its native runtime client.
    Attach { agent: Id },
    /// List orchestration tools and their JSON argument schemas.
    Tools,
    /// Call an orchestration tool as the local operator. Use "-" to read JSON from stdin.
    Call {
        tool: String,
        #[arg(default_value = "{}")]
        arguments: String,
    },
    /// Serve orchestration MCP over stdio for a specific logical agent.
    Mcp {
        #[arg(long, env = "YAMATO_AGENT")]
        agent: Id,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .try_init()
        .ok();
    let Cli {
        state_dir,
        config,
        command,
    } = Cli::parse();
    let state = std::path::absolute(state_dir.map_or_else(config::default_state_dir, Ok)?)?;
    match command {
        Action::Daemon => {
            transport::daemon(
                state,
                Config::load(config.as_deref())?,
                std::env::current_exe()?,
            )
            .await
        }
        Action::Mcp { agent } => mcp::serve(&state, agent).await,
        Action::Tools => print(&json!(tools::definitions())),
        Action::Doctor => {
            let config = Config::load(config.as_deref())?;
            let mut data = core::Core::describe_capabilities(&config, &state).await;
            data["daemon"] = match transport::request(&state, &Request::Ping).await {
                Ok(status) => status,
                Err(error) => json!({"ready":false,"detail":format!("{error:#}")}),
            };
            print(&data)?;
            ensure!(
                data["daemon"]["ready"] == true,
                "the daemon is not reachable"
            );
            Ok(())
        }
        Action::StartSupervisor {
            project,
            provider,
            runtime,
            model,
            attach,
        } => {
            let cwd = if project.is_none() {
                Some(std::env::current_dir()?)
            } else {
                None
            };
            let result = transport::request(
                &state,
                &Request::StartSupervisor {
                    args: Spawn {
                        cwd,
                        project,
                        provider,
                        runtime,
                        model,
                        ..Spawn::default()
                    },
                },
            )
            .await?;
            print(&result)?;
            ensure!(
                result["state"] == "running",
                "supervisor launch is uncertain; inspect the persisted agent"
            );
            if attach {
                attach_terminal(&result)?;
            }
            Ok(())
        }
        Action::Attach { agent } => {
            let result = call(&state, "get_agent".into(), json!({"id":agent})).await?;
            attach_terminal(&result)
        }
        Action::Call { tool, arguments } => {
            let arguments = if arguments == "-" {
                transport::read_arguments().await?
            } else {
                serde_json::from_str(&arguments).context("arguments must be JSON")?
            };
            print(&call(&state, tool, arguments).await?)
        }
    }
}

async fn call(state: &Path, name: String, arguments: Value) -> Result<Value> {
    transport::request(
        state,
        &Request::Tool {
            agent: None,
            name,
            arguments,
        },
    )
    .await
}

fn print(value: &Value) -> Result<()> {
    let stdout = std::io::stdout().lock();
    serde_json::to_writer_pretty(stdout, value)?;
    println!();
    Ok(())
}

fn attach_terminal(value: &Value) -> Result<()> {
    if let Some(session) = value.get("native_session") {
        bail!(
            "open session {} in the {} client",
            session["label"],
            session["client"]
        );
    }
    let args: Vec<String> = serde_json::from_value(value["attach"].clone())
        .context("agent has no native terminal attachment")?;
    let (executable, arguments) = args.split_first().context("invalid native attachment")?;
    adapters::runtimes::attach_client(executable, arguments)
}
