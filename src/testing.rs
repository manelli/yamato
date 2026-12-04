//! Shared unit-test fixtures: fake runtime and provider executables and a core wired to them.

use std::{
    fs,
    os::unix::{fs::PermissionsExt, net::UnixListener},
    path::{Path, PathBuf},
};

use anyhow::Result;
use tempfile::TempDir;
use tracing_subscriber::EnvFilter;

use crate::{
    config::{Config, Executable},
    core::Core,
    domain::{Agent, AgentState, Id, Role},
    store::{self, Store},
};

pub const HERDR: &str = include_str!("../tests/fixtures/herdr.sh");
pub const TMUX: &str = include_str!("../tests/fixtures/tmux.sh");
pub const REX: &str = include_str!("../tests/fixtures/rex.sh");
pub const PROVIDER: &str = include_str!("../tests/fixtures/provider.sh");

pub fn script(path: &Path, body: &str) -> Result<PathBuf> {
    fs::write(path, body)?;
    fs::set_permissions(path, fs::Permissions::from_mode(0o755))?;
    Ok(path.into())
}

pub struct Harness {
    pub directory: TempDir,
    pub fixtures: PathBuf,
    pub state: PathBuf,
    pub core: Core,
}

impl Harness {
    pub fn new(runtime: &str) -> Result<Self> {
        Self::with(runtime, |_| {})
    }

    /// Builds a core whose runtimes and providers are the fake executables. A listener on the
    /// private tmux socket stands in for a running tmux server.
    pub fn with(runtime: &str, adjust: impl FnOnce(&mut Config)) -> Result<Self> {
        // Logged background failures appear with a failing test's output.
        let _ = tracing_subscriber::fmt()
            .with_test_writer()
            .with_env_filter(EnvFilter::new("warn"))
            .try_init();
        let directory = tempfile::tempdir()?;
        let fixtures = directory.path().join("fixtures");
        let state = directory.path().join("state");
        fs::create_dir(&fixtures)?;
        fs::create_dir(&state)?;
        let mut config = Config::default();
        config.runtime.provider = Some(runtime.into());
        config.runtime.herdr = Some(script(&fixtures.join("hc"), HERDR)?);
        config.runtime.tmux = Some(script(&fixtures.join("tmux"), TMUX)?);
        config.runtime.rex = Some(script(&fixtures.join("rex"), REX)?);
        for (name, program) in [
            ("codex", "codex"),
            ("claude", "claude"),
            ("antigravity", "agy"),
        ] {
            let executable = script(&fixtures.join(program), PROVIDER)?;
            config
                .providers
                .insert(name.into(), Executable { executable });
        }
        adjust(&mut config);
        let server = UnixListener::bind(state.join("t.sock"))?;
        std::thread::spawn(move || server.incoming().for_each(drop));
        let core = Core::new(
            config,
            Store::memory()?,
            state.clone(),
            "/fixtures/yamato".into(),
        );
        Ok(Self {
            directory,
            fixtures,
            state,
            core,
        })
    }

    pub fn flag(&self, name: &str) -> Result<()> {
        fs::write(self.fixtures.join(name), "")?;
        Ok(())
    }

    pub fn unflag(&self, name: &str) -> Result<()> {
        fs::remove_file(self.fixtures.join(name))?;
        Ok(())
    }

    /// Returns the command lines a fake executable received.
    pub fn calls(&self, program: &str) -> String {
        fs::read_to_string(self.fixtures.join(format!("{program}.calls"))).unwrap_or_default()
    }

    /// Records a running agent directly, bypassing any runtime.
    pub fn agent(&self, role: Role, runtime: &str) -> Result<Agent> {
        let agent = Agent {
            id: Id::new_v4(),
            role,
            provider: "codex".into(),
            runtime: runtime.into(),
            model: None,
            parent: None,
            objective: None,
            task: None,
            project: None,
            workspace: None,
            cwd: self.state.clone(),
            reason: None,
            state: AgentState::Running,
            launch_id: Id::new_v4(),
            runtime_ref: None,
            provider_ref: None,
            detail: None,
            reported_unknown: false,
        };
        self.save(&agent)?;
        Ok(agent)
    }

    pub fn save(&self, agent: &Agent) -> Result<()> {
        self.core.store.transaction(|db| store::save(db, agent))
    }

    pub fn load(&self, id: Id) -> Result<Agent> {
        store::get(&self.core.store.read(), id)
    }
}
