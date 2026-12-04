use std::{
    collections::BTreeMap,
    env, fs,
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};

use crate::adapters::{providers, runtimes};

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    pub supervisor: Supervisor,
    pub runtime: Runtime,
    pub providers: BTreeMap<String, Executable>,
    pub projects: BTreeMap<String, Project>,
    pub workflows: BTreeMap<String, Workflow>,
    pub limits: Limits,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Supervisor {
    pub provider: Option<String>,
    pub model: Option<String>,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Runtime {
    pub provider: Option<String>,
    #[serde(alias = "herdr_core")]
    pub herdr: Option<PathBuf>,
    pub tmux: Option<PathBuf>,
    pub rex: Option<PathBuf>,
    pub rex_socket: Option<PathBuf>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Executable {
    pub executable: PathBuf,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Project {
    pub path: PathBuf,
    pub workspace_setup: Option<PathBuf>,
    pub instructions: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Workflow {
    pub description: Option<String>,
    #[serde(default)]
    pub steps: Vec<Step>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Step {
    pub id: String,
    pub objective: String,
    #[serde(default)]
    pub depends_on: Vec<String>,
    pub provider: Option<String>,
    pub model: Option<String>,
}

#[derive(Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Limits {
    pub max_workers: Option<usize>,
    pub reconcile_seconds: u64,
    pub workspace_timeout_seconds: u64,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_workers: None,
            reconcile_seconds: 5,
            workspace_timeout_seconds: 120,
        }
    }
}

pub fn default_state_dir() -> Result<PathBuf> {
    user_directory("XDG_STATE_HOME", ".local/state").map(|path| path.join("yamato"))
}

fn user_directory(variable: &str, fallback: &str) -> Result<PathBuf> {
    if let Some(path) = env::var_os(variable).filter(|value| !value.is_empty()) {
        return Ok(PathBuf::from(path));
    }
    Ok(PathBuf::from(env::var_os("HOME").context("HOME is unset")?).join(fallback))
}

impl Config {
    pub fn load(explicit: Option<&Path>) -> Result<Self> {
        let file = match explicit {
            Some(path) => path.to_owned(),
            None => user_directory("XDG_CONFIG_HOME", ".config")?.join("yamato/config.toml"),
        };
        let contents = match fs::read_to_string(&file) {
            Ok(contents) => contents,
            Err(error) if explicit.is_none() && error.kind() == std::io::ErrorKind::NotFound => {
                return Ok(Self::default());
            }
            Err(error) => return Err(error).with_context(|| format!("reading {}", file.display())),
        };
        let mut config: Self =
            toml::from_str(&contents).with_context(|| format!("parsing {}", file.display()))?;
        let base = fs::canonicalize(
            file.parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or(Path::new(".")),
        )?;
        for project in config.projects.values_mut() {
            project.path = resolve(&base, &project.path)?;
            if let Some(path) = &mut project.workspace_setup {
                *path = resolve(&base, path)?;
            }
        }
        for path in config
            .providers
            .values_mut()
            .map(|provider| &mut provider.executable)
            .chain(config.runtime.herdr.iter_mut())
            .chain(config.runtime.tmux.iter_mut())
            .chain(config.runtime.rex.iter_mut())
        {
            if path.components().count() > 1 || path.is_absolute() {
                *path = resolve(&base, path)?;
            }
        }
        if let Some(path) = &mut config.runtime.rex_socket {
            *path = resolve(&base, path)?;
        }
        config
            .validate()
            .with_context(|| format!("validating {}", file.display()))?;
        Ok(config)
    }

    fn validate(&self) -> Result<()> {
        ensure!(
            (1..=3600).contains(&self.limits.reconcile_seconds),
            "limits.reconcile_seconds must be 1–3600"
        );
        ensure!(
            (1..=3600).contains(&self.limits.workspace_timeout_seconds),
            "limits.workspace_timeout_seconds must be 1–3600"
        );
        ensure!(
            self.limits.max_workers != Some(0),
            "limits.max_workers must be positive"
        );
        for provider in self.providers.keys().chain(self.supervisor.provider.iter()) {
            ensure!(
                providers::is_supported(provider),
                "unknown agent provider {provider}"
            );
        }
        if let Some(runtime) = &self.runtime.provider {
            ensure!(runtimes::is_supported(runtime), "unknown runtime {runtime}");
        }
        for (name, workflow) in &self.workflows {
            let mut steps = BTreeMap::new();
            for step in &workflow.steps {
                ensure!(
                    !step.id.trim().is_empty() && !step.objective.trim().is_empty(),
                    "workflow {name} has a step with an empty id or objective"
                );
                ensure!(
                    steps.insert(&step.id, &step.depends_on).is_none(),
                    "workflow {name} repeats step {}",
                    step.id
                );
            }
            ensure!(
                !steps.is_empty()
                    || workflow
                        .description
                        .as_ref()
                        .is_some_and(|text| !text.trim().is_empty()),
                "workflow {name} is empty"
            );
            check_dependencies(&steps)
                .with_context(|| format!("invalid steps in workflow {name}"))?;
        }
        Ok(())
    }
}

pub fn check_dependencies<T: std::fmt::Display + Ord>(graph: &BTreeMap<&T, &Vec<T>>) -> Result<()> {
    let mut remaining = BTreeMap::new();
    let mut dependents = BTreeMap::<&T, Vec<&T>>::new();
    let mut ready = Vec::new();
    for (&node, dependencies) in graph {
        remaining.insert(node, dependencies.len());
        if dependencies.is_empty() {
            ready.push(node);
        }
        for dep in *dependencies {
            ensure!(
                graph.contains_key(dep),
                "{node} depends on unknown item {dep}"
            );
            dependents.entry(dep).or_default().push(node);
        }
    }
    let mut processed = 0;
    while let Some(node) = ready.pop() {
        processed += 1;
        for next in dependents.get(node).into_iter().flatten() {
            let count = remaining.get_mut(next).expect("dependent in graph");
            *count -= 1;
            if *count == 0 {
                ready.push(next);
            }
        }
    }
    ensure!(
        processed == graph.len(),
        "execution dependencies contain a cycle"
    );
    Ok(())
}

fn resolve(base: &Path, path: &Path) -> Result<PathBuf> {
    if let Ok(rest) = path.strip_prefix("~") {
        return Ok(PathBuf::from(env::var_os("HOME").context("HOME is unset")?).join(rest));
    }
    Ok(base.join(path))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn config_rejects_cycles_and_resolves_relative_paths() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let file = directory.path().join("yamato.toml");
        fs::write(
            &file,
            r#"
            [[workflows.example.steps]]
            id = "first"
            objective = "Start"
            depends_on = ["second"]
            [[workflows.example.steps]]
            id = "second"
            objective = "Finish"
            depends_on = ["first"]
        "#,
        )?;
        let error = Config::load(Some(&file))
            .err()
            .context("configuration should reject the cycle")?;
        assert!(format!("{error:#}").contains("cycle"));
        fs::write(
            &file,
            r#"
            [projects.example]
            path = "project"
            workspace_setup = "bin/setup"
        "#,
        )?;
        let config = Config::load(Some(&file))?;
        let base = fs::canonicalize(directory.path())?;
        assert_eq!(config.projects["example"].path, base.join("project"));
        assert_eq!(
            config.projects["example"].workspace_setup,
            Some(base.join("bin/setup"))
        );
        Ok(())
    }
}
