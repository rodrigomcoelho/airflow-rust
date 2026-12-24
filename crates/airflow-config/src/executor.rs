//! `[core] executor`: the configured executor list of `ExecutorLoader._get_executor_names`
//! (`executor_loader.py:53-219`) and the lookups built on it (`executor_loader.py:321-445`):
//! core names, aliases, module paths, class names and the per-team syntax.
//!
//! Teams are only parsed here. Validating them against the database and routing work per team
//! stay in the caller.

use crate::{get, multi_team};

pub const LOCAL_EXECUTOR: &str = "LocalExecutor";
pub const CELERY_EXECUTOR: &str = "CeleryExecutor";
pub const KUBERNETES_EXECUTOR: &str = "KubernetesExecutor";

pub const LOCAL_EXECUTOR_PATH: &str = "airflow.executors.local_executor.LocalExecutor";
pub const CELERY_EXECUTOR_PATH: &str =
    "airflow.providers.celery.executors.celery_executor.CeleryExecutor";
pub const KUBERNETES_EXECUTOR_PATH: &str =
    "airflow.providers.cncf.kubernetes.executors.kubernetes_executor.KubernetesExecutor";

/// The core names `CORE_EXECUTOR_NAMES` knows (`executor_constants.py:30-39`).
pub const CORE_EXECUTOR_NAMES: [&str; 3] = [LOCAL_EXECUTOR, CELERY_EXECUTOR, KUBERNETES_EXECUTOR];

/// The module path of a core executor name, or `None` for a custom name/path.
pub fn core_executor_path(name: &str) -> Option<&'static str> {
    match name {
        LOCAL_EXECUTOR => Some(LOCAL_EXECUTOR_PATH),
        CELERY_EXECUTOR => Some(CELERY_EXECUTOR_PATH),
        KUBERNETES_EXECUTOR => Some(KUBERNETES_EXECUTOR_PATH),
        _ => None,
    }
}

/// One configured executor (`executor_utils.ExecutorName`): the alias it was given, its module
/// path and the team it belongs to (`None` is the global executor).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecutorName {
    pub alias: Option<String>,
    pub module_path: String,
    pub team_name: Option<String>,
}

impl ExecutorName {
    /// The class name at the end of the module path, the loader's last lookup key.
    pub fn class_name(&self) -> &str {
        self.module_path
            .rsplit('.')
            .next()
            .unwrap_or(&self.module_path)
    }

    /// How the executor is named in operator-facing messages: its alias, else its class name.
    pub fn display_name(&self) -> &str {
        self.alias.as_deref().unwrap_or_else(|| self.class_name())
    }

    pub fn team_label(&self) -> Option<&str> {
        self.team_name.as_deref()
    }
}

/// A configuration or lookup error, carrying the reference's message text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecutorError(pub String);

impl std::fmt::Display for ExecutorError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for ExecutorError {}

fn error(message: impl Into<String>) -> ExecutorError {
    ExecutorError(message.into())
}

fn incorrect_format() -> ExecutorError {
    error("Incorrectly formatted executor configuration")
}

/// The configured executors, in configuration order (`ExecutorLoader.get_executor_names`).
pub fn executor_names() -> Result<Vec<ExecutorName>, ExecutorError> {
    parse_executor_names(&configured(), multi_team())
}

/// `[core] executor` as the loader reads it: an absent option is the 3.4.1 default,
/// `LocalExecutor` (`default_cfg.txt`: `executor = LocalExecutor`); an explicitly empty one is
/// rejected by [`parse_executor_names`].
pub fn configured() -> String {
    match get("core", "executor") {
        Some(value) if !value.trim().is_empty() => value,
        _ => LOCAL_EXECUTOR.to_string(),
    }
}

/// `ExecutorLoader._get_executor_names` over one value: `Name`, `Alias:Name`,
/// `module.path.Class`, `Name;team=Name` and their comma-separated combinations.
pub fn parse_executor_names(
    configured: &str,
    multi_team: bool,
) -> Result<Vec<ExecutorName>, ExecutorError> {
    if configured.is_empty() {
        return Err(error(
            "The 'executor' key in the 'core' section of the configuration is mandatory and cannot be empty",
        ));
    }
    let mut configs: Vec<(Option<String>, Vec<String>)> = Vec::new();
    let mut seen_teams: Vec<Option<String>> = Vec::new();
    for team_executor_config in configured.split(';') {
        // The first item may have no team id (nothing before the `=`), the global config.
        let (team_name, executor_names) =
            if !team_executor_config.contains('=') || team_executor_config.starts_with('=') {
                (None, team_executor_config.trim_matches('='))
            } else if multi_team {
                let Some((team, names)) = team_executor_config.split_once('=') else {
                    return Err(incorrect_format());
                };
                (Some(team.to_string()), names)
            } else {
                eprintln!(
                    "The 'multi_team' config is not enabled, but team executors were configured. \
                     The following team executor config will be ignored: {team_executor_config}"
                );
                continue;
            };
        if seen_teams.contains(&team_name) {
            let team = team_name.as_deref().unwrap_or("None");
            return Err(error(format!(
                "Team '{team}' appears more than once in executor configuration. \
                 Each team can only be specified once in the executor config."
            )));
        }
        seen_teams.push(team_name.clone());
        configs.push((
            team_name,
            executor_names
                .split(',')
                .map(|name| name.trim().to_string())
                .collect(),
        ));
    }

    if !configs.iter().any(|(team, _)| team.is_none()) {
        return Err(error(
            "At least one global executor must be configured. Current configuration only contains \
             team-based executors. Please add a global executor configuration (e.g., \
             'CeleryExecutor;team1=LocalExecutor' instead of 'team1=CeleryExecutor;team2=LocalExecutor').",
        ));
    }
    let mut seen_team_executor = false;
    for (team_name, _) in &configs {
        if team_name.is_some() {
            seen_team_executor = true;
        } else if seen_team_executor {
            return Err(error(
                "Global executors must be specified before team-based executors. \
                 Current configuration has team executors before global executors. \
                 Please reorder your configuration so that all global executors (those without a team prefix) \
                 appear before any team-based executors (e.g., 'CeleryExecutor;team1=LocalExecutor' \
                 instead of 'team1=CeleryExecutor;LocalExecutor').",
            ));
        }
    }

    let mut executors: Vec<ExecutorName> = Vec::new();
    for (team_name, names) in configs {
        let mut per_team: Vec<ExecutorName> = Vec::new();
        for entry in names {
            let parts: Vec<&str> = entry.split(':').collect();
            let name = match parts.as_slice() {
                [name] => match core_executor_path(name) {
                    Some(path) => ExecutorName {
                        alias: Some(name.to_string()),
                        module_path: path.to_string(),
                        team_name: team_name.clone(),
                    },
                    // A module path was provided.
                    None => ExecutorName {
                        alias: None,
                        module_path: name.to_string(),
                        team_name: team_name.clone(),
                    },
                },
                [alias, module_or_name] => {
                    if module_or_name.is_empty() {
                        return Err(error(format!(
                            "Incorrectly formatted executor configuration. Second portion of an executor \
                             configuration must be a core executor name or module path but received: {module_or_name}"
                        )));
                    }
                    match core_executor_path(module_or_name) {
                        Some(path) => ExecutorName {
                            alias: Some(alias.to_string()),
                            module_path: path.to_string(),
                            team_name: team_name.clone(),
                        },
                        None if module_or_name.contains('.') => ExecutorName {
                            alias: Some(alias.to_string()),
                            module_path: module_or_name.to_string(),
                            team_name: team_name.clone(),
                        },
                        None => {
                            return Err(error(format!(
                                "Incorrectly formatted executor configuration. Second portion of an executor \
                                 configuration must be a core executor name or module path but received: {module_or_name}"
                            )));
                        }
                    }
                }
                _ => {
                    return Err(error(format!(
                        "Incorrectly formatted executor configuration: {entry}"
                    )));
                }
            };
            per_team.push(name);
        }
        // As of now, we do not allow duplicate executors (within teams).
        let unique: std::collections::HashSet<&str> = per_team
            .iter()
            .map(|name| name.module_path.as_str())
            .collect();
        if unique.len() < per_team.len() {
            return Err(error(
                "At least one executor was configured twice. Duplicate executors are not yet supported.\n\
                 Please check your configuration again to correct the issue.",
            ));
        }
        executors.extend(per_team);
    }
    Ok(executors)
}

/// `repr()` of an optional name, so the messages match the reference's `{executor!r}`.
fn repr(value: Option<&str>) -> String {
    match value {
        Some(value) => format!("'{value}'"),
        None => "None".to_string(),
    }
}

fn matches_name(name: &ExecutorName, executor: &str) -> bool {
    name.alias.as_deref() == Some(executor)
        || name.module_path == executor
        || name.class_name() == executor
}

/// `ExecutorLoader.resolve_executor_name`: the team's own executor wins over a global one, and
/// a named executor that matches nothing is an error instead of the default.
pub fn resolve_executor_name(
    executor: Option<&str>,
    team_name: Option<&str>,
    names: &[ExecutorName],
) -> Result<ExecutorName, ExecutorError> {
    let mut global_match: Option<&ExecutorName> = None;
    for name in names {
        if let Some(executor) = executor
            && !matches_name(name, executor)
        {
            continue;
        }
        if team_name.is_some_and(|team| !team.is_empty()) && name.team_name.as_deref() == team_name
        {
            return Ok(name.clone());
        }
        if name.team_name.is_none() && global_match.is_none() {
            global_match = Some(name);
        }
    }
    global_match.cloned().ok_or_else(|| {
        error(format!(
            "Unknown executor {} for team {}",
            repr(executor),
            repr(team_name)
        ))
    })
}

/// `ExecutorLoader.lookup_executor_name_by_str`: alias, then module path, then class name.
pub fn lookup_executor_name_by_str(
    executor: &str,
    team_name: Option<&str>,
    names: &[ExecutorName],
) -> Result<ExecutorName, ExecutorError> {
    let in_team = |name: &&ExecutorName| name.team_name.as_deref() == team_name;
    names
        .iter()
        .filter(in_team)
        .find(|name| name.alias.as_deref() == Some(executor))
        .or_else(|| {
            names
                .iter()
                .filter(in_team)
                .find(|name| name.module_path == executor)
        })
        .or_else(|| {
            names
                .iter()
                .filter(in_team)
                .find(|name| name.class_name() == executor)
        })
        .cloned()
        .ok_or_else(|| error(format!("Unknown executor being loaded: {executor}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn names(configured: &str) -> Vec<ExecutorName> {
        parse_executor_names(configured, false).expect("valid executor config")
    }

    #[test]
    fn core_names_aliases_and_module_paths_resolve_like_the_loader() {
        let configured = names("LocalExecutor");
        assert_eq!(
            resolve_executor_name(None, None, &configured)
                .unwrap()
                .module_path,
            LOCAL_EXECUTOR_PATH
        );
        assert_eq!(
            resolve_executor_name(Some("LocalExecutor"), None, &configured)
                .unwrap()
                .module_path,
            LOCAL_EXECUTOR_PATH
        );
        assert_eq!(
            resolve_executor_name(Some("LocalExecutor"), None, &configured)
                .unwrap()
                .alias
                .as_deref(),
            Some("LocalExecutor")
        );
        let both = names("LocalExecutor,CeleryExecutor");
        assert_eq!(
            resolve_executor_name(Some("CeleryExecutor"), None, &both)
                .unwrap()
                .module_path,
            CELERY_EXECUTOR_PATH
        );
        let aliased = names("MyLocal:LocalExecutor");
        assert_eq!(
            resolve_executor_name(Some("MyLocal"), None, &aliased)
                .unwrap()
                .module_path,
            LOCAL_EXECUTOR_PATH
        );
        let module = names("foo.LocalExecutor");
        assert_eq!(
            resolve_executor_name(Some("LocalExecutor"), None, &module)
                .unwrap()
                .module_path,
            "foo.LocalExecutor"
        );
        // A class name resolves last, and only against a configured path.
        assert_eq!(
            resolve_executor_name(Some("LocalExecutor"), None, &module)
                .unwrap()
                .module_path,
            "foo.LocalExecutor"
        );
        assert!(resolve_executor_name(Some("CeleryExecutor"), None, &configured).is_err());
    }

    #[test]
    fn an_unknown_executor_names_the_team_and_the_request_in_the_error() {
        let configured = names("CeleryExecutor");
        let err = resolve_executor_name(Some("NoSuch"), Some("team1"), &configured).unwrap_err();
        assert_eq!(err.0, "Unknown executor 'NoSuch' for team 'team1'");
        let err = resolve_executor_name(Some("NoSuch"), None, &configured).unwrap_err();
        assert_eq!(err.0, "Unknown executor 'NoSuch' for team None");
        let err = lookup_executor_name_by_str("NoSuch", None, &configured).unwrap_err();
        assert_eq!(err.0, "Unknown executor being loaded: NoSuch");
    }

    #[test]
    fn duplicates_are_rejected_with_the_loader_text() {
        let err = parse_executor_names("CeleryExecutor,CeleryExecutor", false).unwrap_err();
        assert_eq!(
            err.0,
            "At least one executor was configured twice. Duplicate executors are not yet supported.\n\
             Please check your configuration again to correct the issue."
        );
        // An alias does not hide a duplicate module path.
        let err = parse_executor_names("A:CeleryExecutor,CeleryExecutor", false).unwrap_err();
        assert!(
            err.0
                .starts_with("At least one executor was configured twice.")
        );
    }

    #[test]
    fn malformed_entries_use_the_loader_texts() {
        let err = parse_executor_names("Alias:NotCore", false).unwrap_err();
        assert_eq!(
            err.0,
            "Incorrectly formatted executor configuration. Second portion of an executor \
             configuration must be a core executor name or module path but received: NotCore"
        );
        let err = parse_executor_names("a:b:c", false).unwrap_err();
        assert_eq!(err.0, "Incorrectly formatted executor configuration: a:b:c");
    }

    #[test]
    fn an_explicitly_empty_value_is_the_mandatory_error() {
        let err = parse_executor_names("", false).unwrap_err();
        assert_eq!(
            err.0,
            "The 'executor' key in the 'core' section of the configuration is mandatory and cannot be empty"
        );
    }

    #[test]
    fn team_config_is_ignored_when_multi_team_is_off() {
        let configured = names("LocalExecutor;team=KubernetesExecutor");
        assert_eq!(configured.len(), 1);
        assert_eq!(configured[0].team_name, None);
        assert_eq!(configured[0].module_path, LOCAL_EXECUTOR_PATH);
    }

    #[test]
    fn team_config_parses_in_order_when_multi_team_is_on() {
        let configured = parse_executor_names(
            "LocalExecutor;team1=CeleryExecutor;team2=KubernetesExecutor,module.path.Custom",
            true,
        )
        .unwrap();
        assert_eq!(configured.len(), 4);
        assert_eq!(configured[0].team_name, None);
        assert_eq!(configured[1].team_name.as_deref(), Some("team1"));
        assert_eq!(configured[2].team_name.as_deref(), Some("team2"));
        assert_eq!(configured[3].module_path, "module.path.Custom");
        // The team's executor wins over the global one with the same class.
        assert_eq!(
            resolve_executor_name(Some("CeleryExecutor"), Some("team1"), &configured)
                .unwrap()
                .team_name
                .as_deref(),
            Some("team1")
        );
        // A team executor is not visible to the global team.
        assert!(resolve_executor_name(Some("CeleryExecutor"), None, &configured).is_err());
        assert_eq!(
            resolve_executor_name(Some("LocalExecutor"), None, &configured)
                .unwrap()
                .team_name,
            None
        );
    }

    #[test]
    fn a_team_only_or_misordered_or_repeated_config_is_an_error() {
        let err = parse_executor_names("team=KubernetesExecutor", true).unwrap_err();
        assert!(
            err.0
                .starts_with("At least one global executor must be configured.")
        );
        let err = parse_executor_names("team1=LocalExecutor;CeleryExecutor", true).unwrap_err();
        assert!(
            err.0
                .starts_with("Global executors must be specified before team-based executors.")
        );
        let err = parse_executor_names(
            "LocalExecutor;team1=CeleryExecutor;team1=KubernetesExecutor",
            true,
        )
        .unwrap_err();
        assert_eq!(
            err.0,
            "Team 'team1' appears more than once in executor configuration. \
             Each team can only be specified once in the executor config."
        );
    }
}
