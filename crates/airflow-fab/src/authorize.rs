//! FAB authorization: the `(action, resource)` set of a user's roles and the DAG checks.
//!
//! Sources: `fab_auth_manager.py:456-514` (`is_authorized_dag`), `:786-805`
//! (`_is_authorized`), `:832-848` (list DAGs), `:851-875` (method/action and access-entity
//! resources), `airflow/security/permissions.py:34-70` (resource names).
//!
//! A `SimpleAuthManager` role becomes the same kind of set ([`Permissions::for_claims`]), so every
//! check below serves both managers.

use std::collections::HashSet;

use airflow_auth::Claims;
use airflow_auth::simple::{self, User};
use sqlx::Row;

const WRITES: [&str; 3] = ["can_create", "can_edit", "can_delete"];

/// `SimpleAuthManagerRole` in `order`; the `is_authorized_*` methods compare against a minimum.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Role {
    Viewer,
    User,
    Op,
    Admin,
}

impl Role {
    /// Case-insensitive like `SimpleAuthManagerRole[role.upper()]`; an unknown role has no rights.
    fn parse(role: &str) -> Option<Self> {
        match role.to_ascii_lowercase().as_str() {
            "viewer" => Some(Role::Viewer),
            "user" => Some(Role::User),
            "op" => Some(Role::Op),
            "admin" => Some(Role::Admin),
            _ => None,
        }
    }
}

/// The SimpleAuthManager role required to write a team-owned resource (`Connections`, `Pools`,
/// `Variables`): OP or ADMIN (`simple_auth_manager.py:244-396`).
pub fn can_write_team_resource(role: &str) -> bool {
    Role::parse(role).is_some_and(|role| role >= Role::Op)
}

/// The resources whose rows belong to a team, besides the Dags.
const TEAM_OWNED: [&str; 3] = ["Connections", "Pools", "Variables"];

/// `(resources, minimum role to read, minimum role to write)` of `simple_auth_manager.py:244-396`;
/// a view has no write.
const SIMPLE_ROLES: &[(&[&str], Role, Option<Role>)] = &[
    (
        &[
            "DAGs",
            "Audit Logs",
            "DAG Code",
            "DAG Dependencies",
            "DAG Runs",
            "DAG Versions",
            "DAG Warnings",
            "HITL Detail",
            "Task Instances",
            "Task Logs",
            "XComs",
        ],
        Role::Viewer,
        Some(Role::User),
    ),
    (
        &["Asset Aliases", "Assets", "Configurations", "Pools"],
        Role::Viewer,
        Some(Role::Op),
    ),
    (&["Connections", "Variables"], Role::Op, Some(Role::Op)),
    (
        &["ImportError", "Jobs", "Plugins", "Providers"],
        Role::Viewer,
        None,
    ),
    // `is_authorized_view`: `DAG_BUNDLES` shows every deployed file, so it is operator-level.
    (&["Dag Bundles"], Role::Op, None),
    (
        &["All Audit Logs", "All Import Errors", "All Reparses"],
        Role::Admin,
        None,
    ),
];

/// `DagAccessEntity` members we serve, with their FAB resource types (`_MAP_...:131-147`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Entity {
    None,
    AuditLog,
    Code,
    Dependencies,
    HitlDetail,
    Run,
    Task,
    TaskInstance,
    TaskLogs,
    Version,
    Warning,
    Xcom,
}

impl Entity {
    fn resources(self) -> &'static [&'static str] {
        match self {
            Entity::None => &[],
            Entity::AuditLog => &["Audit Logs"],
            Entity::Code => &["DAG Code"],
            Entity::Dependencies => &["DAG Dependencies"],
            Entity::HitlDetail => &["HITL Detail"],
            Entity::Run => &["DAG Runs"],
            // TASK was historically the task-instance resource (`:136-142`).
            Entity::Task => &["Task Instances"],
            Entity::TaskInstance => &["DAG Runs", "Task Instances"],
            Entity::TaskLogs => &["Task Logs"],
            Entity::Version => &["DAG Versions"],
            Entity::Warning => &["DAG Warnings"],
            Entity::Xcom => &["XComs"],
        }
    }
}

/// `_MAP_METHOD_NAME_TO_FAB_ACTION_NAME` (`fab/www/utils.py:40-47`).
pub fn action(method: &str) -> &'static str {
    match method {
        "POST" => "can_create",
        "PUT" | "PATCH" => "can_edit",
        "DELETE" => "can_delete",
        _ => "can_read",
    }
}

#[derive(Debug, Default)]
pub struct Permissions {
    allowed: HashSet<(String, String)>,
    /// The caller could read some Dag list before a team restriction narrowed the global read to
    /// zero concrete Dags. Reference SimpleAuthManager still allows the empty list (200) because
    /// the role check precedes the team check (`_is_authorized`).
    had_dag_read: bool,
    /// The Simple role of a team-restricted caller; `None` otherwise.
    team_role: Option<Role>,
    /// The Simple multi-team Dag bundle scope (`PermittedDagBundleFilter`): `None` leaves every
    /// bundle visible, `Some` holds the allowed `team_name`s plus `None` for bundles without a
    /// team.
    bundle_teams: Option<HashSet<Option<String>>>,
}

impl PartialEq for Permissions {
    fn eq(&self, other: &Self) -> bool {
        self.allowed == other.allowed
    }
}

/// Builds a set from `(action, resource)` pairs without a database.
impl<'a> FromIterator<(&'a str, &'a str)> for Permissions {
    fn from_iter<I: IntoIterator<Item = (&'a str, &'a str)>>(items: I) -> Self {
        Permissions {
            allowed: items
                .into_iter()
                .map(|(action, resource)| (action.to_string(), resource.to_string()))
                .collect(),
            had_dag_read: false,
            team_role: None,
            bundle_teams: None,
        }
    }
}

impl Permissions {
    /// The permissions of a verified token's user under the configured auth manager.
    pub async fn for_claims(claims: &Claims) -> Result<Self, String> {
        if !simple::enabled() {
            return match claims.sub.as_deref() {
                Some(user_id) => Self::load(user_id).await,
                None => Ok(Permissions::default()),
            };
        }
        let Some(user) = User::from_claims(claims) else {
            return Ok(Permissions::default());
        };
        let mut permissions = Self::for_role(&user.role);
        permissions.bundle_teams =
            bundle_team_scope(&permissions, &user, airflow_config::multi_team());
        if team_restricted(&user).await? {
            permissions.team_role = Role::parse(&user.role);
            permissions.restrict_to_dags(&team_dags(&user.teams).await?);
            // Connections/Pools/Variables writes stay out of the permission set: the REST admin
            // routes check the row/body team explicitly, while the Dioxus server functions keep
            // refusing them.
            permissions.allowed = without_team_owned_writes(permissions.allowed);
        }
        Ok(permissions)
    }

    fn for_role(role: &str) -> Self {
        let Some(role) = Role::parse(role) else {
            return Permissions::default();
        };
        let mut allowed = HashSet::new();
        for (resources, read, write) in SIMPLE_ROLES {
            for resource in *resources {
                if role >= *read {
                    allowed.insert(("can_read".to_string(), resource.to_string()));
                }
                if write.is_some_and(|write| role >= write) {
                    allowed.extend(WRITES.map(|act| (act.to_string(), resource.to_string())));
                }
            }
        }
        Permissions {
            allowed,
            had_dag_read: false,
            team_role: None,
            bundle_teams: None,
        }
    }

    /// Intersects the Dag grants with `dags`: a global grant becomes one grant per Dag of the set,
    /// and a per-Dag grant outside it is dropped.
    fn restrict_to_dags(&mut self, dags: &HashSet<String>) {
        self.had_dag_read |= self.can_read_any_dag();
        let (grants, mut allowed): (HashSet<_>, HashSet<_>) =
            self.allowed.drain().partition(|(_, resource)| {
                resource == "DAGs"
                    || resource.starts_with("DAG:")
                    || resource.starts_with("DAG Run:")
            });
        for (act, resource) in grants {
            if resource == "DAGs" {
                allowed.extend(dags.iter().map(|dag| (act.clone(), format!("DAG:{dag}"))));
            } else if resource
                .split_once(':')
                .is_some_and(|(_, dag)| dags.contains(dag))
            {
                allowed.insert((act, resource));
            }
        }
        self.allowed = allowed;
    }

    /// The FAB permissions of an account id.
    pub async fn load(user_id: &str) -> Result<Self, String> {
        // A Simple username may be a number, which must not select the FAB account with that id.
        if airflow_auth::simple::enabled() {
            return Ok(Permissions::default());
        }
        let Ok(id) = user_id.parse::<i32>() else {
            return Ok(Permissions::default());
        };
        let pool = airflow_db::pool()
            .await
            .ok_or_else(|| "database unavailable".to_string())?;
        // `deserialize_user` re-reads the account on every request and rejects an inactive one
        // (`fab_auth_manager.py:314-327`); the join keeps the same rule for the permission set.
        let rows = sqlx::query(
            r#"
            select p.name as action, vm.name as resource
              from ab_user u
              join ab_user_role ur on ur.user_id = u.id
              join ab_permission_view_role pvr on pvr.role_id = ur.role_id
              join ab_permission_view pv on pv.id = pvr.permission_view_id
              join ab_permission p on p.id = pv.permission_id
              join ab_view_menu vm on vm.id = pv.view_menu_id
             where u.id = $1 and u.active
            "#,
        )
        .bind(id)
        .fetch_all(pool)
        .await
        .map_err(|err| err.to_string())?;
        let mut allowed = HashSet::with_capacity(rows.len());
        for row in &rows {
            allowed.insert((
                row.try_get::<String, _>("action")
                    .map_err(|err| err.to_string())?,
                row.try_get::<String, _>("resource")
                    .map_err(|err| err.to_string())?,
            ));
        }
        Ok(Permissions {
            allowed,
            had_dag_read: false,
            team_role: None,
            bundle_teams: None,
        })
    }

    pub fn has(&self, action: &str, resource: &str) -> bool {
        self.allowed
            .contains(&(action.to_string(), resource.to_string()))
    }

    fn has_read_on_any_dag(&self) -> bool {
        self.allowed
            .iter()
            .any(|(action, resource)| action == "can_read" && resource.starts_with("DAG:"))
    }

    /// Whether the user may use a Dag list at all: the global read or any per-Dag grant
    /// (`_is_authorized_list_dags`, `fab_auth_manager.py:134-137`).
    pub fn can_read_any_dag(&self) -> bool {
        self.had_dag_read || self.has("can_read", "DAGs") || self.has_read_on_any_dag()
    }

    /// The role half of [`missing_dag_allowed`].
    pub fn missing_dag_role_allowed(&self, method: &str) -> bool {
        let Some(role) = self.team_role else {
            return false;
        };
        let minimum = if method == "GET" {
            Role::Viewer
        } else {
            Role::User
        };
        role >= minimum
    }

    /// `PermittedDagBundleFilter.value`: `None` leaves every bundle visible; `Some` restricts them
    /// to the allowed team names plus team-less bundles when it contains `None`.
    pub fn readable_bundle_teams(&self) -> Option<HashSet<Option<String>>> {
        self.bundle_teams.clone()
    }

    /// `readable_dags`: `None` when the global read makes every Dag readable, otherwise the
    /// concrete `DAG:<id>` grants the list may show.
    pub fn readable_dags(&self) -> Option<HashSet<String>> {
        if self.has("can_read", "DAGs") {
            return None;
        }
        Some(
            self.allowed
                .iter()
                .filter(|(action, _)| action == "can_read")
                .filter_map(|(_, resource)| resource.strip_prefix("DAG:"))
                .map(str::to_string)
                .collect(),
        )
    }

    /// `editable_dags`: `None` when the global edit makes every Dag editable, otherwise the
    /// concrete `DAG:<id>` grants allowed to modify rows.
    pub fn editable_dags(&self) -> Option<HashSet<String>> {
        if self.has("can_edit", "DAGs") {
            return None;
        }
        Some(
            self.allowed
                .iter()
                .filter(|(action, _)| action == "can_edit")
                .filter_map(|(_, resource)| resource.strip_prefix("DAG:"))
                .map(str::to_string)
                .collect(),
        )
    }
}

/// `readable_dag_bundles_filter_factory`: outside multi-team mode the route's
/// `requires_access_dag_bundles` decides the global read; in multi-team mode a Simple caller's
/// bundles are narrowed to its teams plus team-less bundles, and only for a role allowed
/// `AccessView.DAG_BUNDLES`. FAB and admin callers stay unfiltered.
fn bundle_team_scope(
    permissions: &Permissions,
    user: &User,
    multi_team: bool,
) -> Option<HashSet<Option<String>>> {
    if !multi_team || user.is_admin() {
        return None;
    }
    if !permissions.has("can_read", "Dag Bundles") {
        return Some(HashSet::new());
    }
    let mut teams = HashSet::new();
    teams.insert(None);
    teams.extend(user.teams.iter().cloned().map(Some));
    Some(teams)
}

/// Whether another team may own rows this user must not see. `_is_authorized` compares the teams
/// without reading `[core] multi_team`, so rows left from a multi-team setup stay hidden.
pub async fn team_restricted(user: &User) -> Result<bool, String> {
    if user.is_admin() {
        return Ok(false);
    }
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    sqlx::query_scalar("select exists(select 1 from team)")
        .fetch_one(pool)
        .await
        .map_err(|err| err.to_string())
}

/// Whether a missing Dag must pass a team-restricted Simple caller's authorization: the role
/// check runs first and the team lookup only rejects an existing Dag owned by another team
/// (`SimpleAuthManager._is_authorized`), so the handler answers 404 like the reference.
pub async fn missing_dag_allowed(
    permissions: &Permissions,
    method: &str,
    dag_id: Option<&str>,
) -> Result<bool, String> {
    let Some(dag_id) = dag_id else {
        return Ok(false);
    };
    if !permissions.missing_dag_role_allowed(method) {
        return Ok(false);
    }
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    let exists: bool = sqlx::query_scalar("select exists(select 1 from dag where dag_id = $1)")
        .bind(dag_id)
        .fetch_one(pool)
        .await
        .map_err(|err| err.to_string())?;
    Ok(!exists)
}

/// `missing_dag_allowed` with the no-concrete-Dag wildcard (`~`, passed as `None`): the reference
/// team lookup has no team to compare for a wildcard, so only the role minimum decides.
pub fn no_dag_allowed(permissions: &Permissions, method: &str) -> bool {
    permissions.missing_dag_role_allowed(method)
}

/// [`authorize_dag`] plus the reference's missing/wildcard Dag role check for team-restricted
/// Simple users.
pub async fn authorize_dag_or_missing(
    permissions: &Permissions,
    method: &str,
    dag_id: Option<&str>,
    entity: Entity,
) -> bool {
    if authorize_dag(permissions, method, dag_id, entity) {
        return true;
    }
    match dag_id {
        None => no_dag_allowed(permissions, method),
        Some(dag_id) => missing_dag_allowed(permissions, method, Some(dag_id))
            .await
            .unwrap_or(false),
    }
}

/// The Dags a member of `teams` may see: those of its teams and those without a team
/// (`DagModel.get_team_name`, `models/dag.py:900`; a bundle has at most one team).
async fn team_dags(teams: &[String]) -> Result<HashSet<String>, String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    let dags: Vec<String> = sqlx::query_scalar(
        "select d.dag_id from dag d
           left join dag_bundle_team t on t.dag_bundle_name = d.bundle_name
          where t.team_name is null or t.team_name = any($1)",
    )
    .bind(teams)
    .fetch_all(pool)
    .await
    .map_err(|err| err.to_string())?;
    Ok(dags.into_iter().collect())
}

fn without_team_owned_writes(allowed: HashSet<(String, String)>) -> HashSet<(String, String)> {
    allowed
        .into_iter()
        .filter(|(action, resource)| {
            action == "can_read" || !TEAM_OWNED.contains(&resource.as_str())
        })
        .collect()
}

/// `is_authorized_dag` (`:456-514`).
pub fn authorize_dag(
    permissions: &Permissions,
    method: &str,
    dag_id: Option<&str>,
    entity: Entity,
) -> bool {
    let act = action(method);
    if entity != Entity::None {
        let entity_ok = entity
            .resources()
            .iter()
            .all(|resource| permissions.has(act, resource));
        if entity == Entity::Run
            && let Some(dag_id) = dag_id
        {
            let deprecated = permissions.has(act, &format!("DAG Run:{dag_id}"));
            if !(deprecated || entity_ok) {
                return false;
            }
        } else if !entity_ok {
            return false;
        }
    }
    if method == "GET" && dag_id.is_none() {
        // `_is_authorized_list_dags`: the global `DAGs` read or any per-DAG read.
        return permissions.can_read_any_dag();
    }
    if entity == Entity::None {
        return dag_object(permissions, method, dag_id);
    }
    let dag_method = if method == "GET" { "GET" } else { "PUT" };
    match dag_id {
        Some(dag_id) => dag_object(permissions, dag_method, Some(dag_id)),
        None => true,
    }
}

fn dag_object(permissions: &Permissions, method: &str, dag_id: Option<&str>) -> bool {
    let act = action(method);
    if permissions.has(act, "DAGs") {
        return true;
    }
    match dag_id {
        Some(dag_id) => permissions.has(act, &format!("DAG:{dag_id}")),
        None => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn perms(items: &[(&str, &str)]) -> Permissions {
        items.iter().copied().collect()
    }

    #[test]
    fn simple_roles_grant_what_each_minimum_allows() {
        // (resource, first role that reads, first role that writes) with 4 for "never".
        for (resource, read, write) in [
            ("DAGs", 0, 1),
            ("XComs", 0, 1),
            ("Pools", 0, 2),
            ("Assets", 0, 2),
            ("Connections", 2, 2),
            ("Variables", 2, 2),
            ("Dag Bundles", 2, 4),
            ("Jobs", 0, 4),
            ("All Import Errors", 3, 4),
            ("All Audit Logs", 3, 4),
            ("All Reparses", 3, 4),
            ("Unlisted", 4, 4),
        ] {
            for (order, role) in ["viewer", "User", "OP", "admin"].iter().enumerate() {
                let permissions = Permissions::for_role(role);
                assert_eq!(
                    permissions.has("can_read", resource),
                    order >= read,
                    "{role} {resource}"
                );
                for act in WRITES {
                    assert_eq!(
                        permissions.has(act, resource),
                        order >= write,
                        "{role} {act} {resource}"
                    );
                }
            }
        }
        assert!(Permissions::for_role("superuser").allowed.is_empty());
    }

    #[test]
    fn dag_bundles_read_is_op_and_admin_only_and_has_no_writes() {
        for (role, allowed) in [
            ("viewer", false),
            ("user", false),
            ("op", true),
            ("admin", true),
        ] {
            let permissions = Permissions::for_role(role);
            assert_eq!(
                permissions.has("can_read", "Dag Bundles"),
                allowed,
                "{role}"
            );
            for action in WRITES {
                assert!(!permissions.has(action, "Dag Bundles"), "{role} {action}");
            }
        }
    }

    #[test]
    fn dag_bundle_teams_follow_the_reference_filter() {
        let op = Permissions::for_role("op");
        let viewer = Permissions::for_role("viewer");
        let team_a = User {
            username: "a".into(),
            role: "op".into(),
            teams: vec!["team_a".into()],
        };
        assert_eq!(bundle_team_scope(&op, &team_a, false), None);
        assert_eq!(
            bundle_team_scope(&op, &team_a, true),
            Some(HashSet::from([None, Some("team_a".to_string())]))
        );
        let teamless = User {
            teams: Vec::new(),
            ..team_a.clone()
        };
        assert_eq!(
            bundle_team_scope(&op, &teamless, true),
            Some(HashSet::from([None]))
        );
        // A role without the view gets an empty filter (and the route answers 403 first).
        assert_eq!(
            bundle_team_scope(&viewer, &team_a, true),
            Some(HashSet::new())
        );
        let admin = User {
            role: "admin".into(),
            ..team_a
        };
        assert_eq!(bundle_team_scope(&op, &admin, true), None);
    }

    #[test]
    fn team_owned_reads_survive_and_writes_are_dropped() {
        let allowed = without_team_owned_writes(Permissions::for_role("op").allowed);
        for resource in TEAM_OWNED {
            assert!(allowed.contains(&("can_read".to_string(), resource.to_string())));
            for action in WRITES {
                assert!(!allowed.contains(&(action.to_string(), resource.to_string())));
            }
        }
        assert!(allowed.contains(&("can_read".to_string(), "DAGs".to_string())));
    }

    #[test]
    fn a_team_restriction_intersects_the_dag_grants() {
        let dags = HashSet::from(["ours".to_string(), "shared".to_string()]);
        let mut user = Permissions::for_role("user");
        user.restrict_to_dags(&dags);
        assert_eq!(user.readable_dags(), Some(dags.clone()));
        assert!(authorize_dag(&user, "POST", Some("ours"), Entity::Run));
        assert!(authorize_dag(&user, "DELETE", Some("ours"), Entity::None));
        for method in ["GET", "POST", "PUT", "DELETE"] {
            for entity in [Entity::None, Entity::Run, Entity::Xcom] {
                assert!(!authorize_dag(&user, method, Some("theirs"), entity));
            }
        }

        let mut granted = perms(&[
            ("can_read", "DAG:ours"),
            ("can_read", "DAG:theirs"),
            ("can_read", "DAG Run:theirs"),
            ("can_read", "DAG Runs"),
        ]);
        granted.restrict_to_dags(&dags);
        assert_eq!(
            granted,
            perms(&[("can_read", "DAG:ours"), ("can_read", "DAG Runs")])
        );
    }

    #[test]
    fn a_team_user_with_no_readable_dags_still_gets_the_empty_list() {
        let mut user = Permissions::for_role("viewer");
        user.team_role = Role::parse("viewer");
        user.restrict_to_dags(&HashSet::new());
        assert!(user.can_read_any_dag());
        assert_eq!(user.readable_dags(), Some(HashSet::new()));
        assert!(authorize_dag(&user, "GET", None, Entity::None));
        assert!(authorize_dag(&user, "GET", None, Entity::Run));
        assert!(!authorize_dag(&user, "GET", Some("theirs"), Entity::None));
    }

    #[test]
    fn only_a_team_restricted_role_passes_a_missing_dag() {
        let mut viewer = Permissions::for_role("viewer");
        viewer.team_role = Some(Role::Viewer);
        assert!(viewer.missing_dag_role_allowed("GET"));
        assert!(!viewer.missing_dag_role_allowed("PATCH"));
        let mut user = Permissions::for_role("user");
        user.team_role = Some(Role::User);
        assert!(user.missing_dag_role_allowed("PATCH"));
        let plain = Permissions::for_role("admin");
        assert!(!plain.missing_dag_role_allowed("GET"));
    }

    #[test]
    fn a_wildcard_dag_passes_only_the_team_restricted_role_check() {
        let mut user = perms(&[("can_edit", "DAG:ours")]);
        user.team_role = Some(Role::User);
        assert!(authorize_dag(&user, "PATCH", Some("ours"), Entity::None));
        assert!(no_dag_allowed(&user, "PATCH"));
        let mut viewer = perms(&[("can_read", "DAG:ours")]);
        viewer.team_role = Some(Role::Viewer);
        assert!(no_dag_allowed(&viewer, "GET"));
        assert!(!no_dag_allowed(&viewer, "PATCH"));
        let fab = perms(&[("can_edit", "DAGs")]);
        assert!(!no_dag_allowed(&fab, "PATCH"));
    }

    #[test]
    fn viewer_reads_a_dag_but_cannot_edit_it() {
        let viewer = perms(&[
            ("can_read", "DAGs"),
            ("can_read", "DAG Runs"),
            ("can_read", "Task Instances"),
        ]);
        assert!(authorize_dag(&viewer, "GET", Some("canary"), Entity::None));
        assert!(!authorize_dag(
            &viewer,
            "PATCH",
            Some("canary"),
            Entity::None
        ));
        assert!(authorize_dag(&viewer, "GET", Some("canary"), Entity::Run));
        assert!(!authorize_dag(&viewer, "POST", Some("canary"), Entity::Run));
    }

    #[test]
    fn per_dag_grant_does_not_leak_to_another_dag() {
        let limited = perms(&[("can_read", "DAG:canary"), ("can_read", "DAGs")]);
        assert!(authorize_dag(&limited, "GET", Some("other"), Entity::None));
        let only_canary = perms(&[("can_read", "DAG:canary")]);
        assert!(authorize_dag(
            &only_canary,
            "GET",
            Some("canary"),
            Entity::None
        ));
        assert!(!authorize_dag(
            &only_canary,
            "GET",
            Some("other"),
            Entity::None
        ));
        assert!(
            authorize_dag(&only_canary, "GET", None, Entity::None),
            "any DAG read lists DAGs"
        );
    }

    #[test]
    fn simple_roles_read_both_hitl_entities_including_team_restricted() {
        for role in ["viewer", "user", "op", "admin"] {
            let permissions = Permissions::for_role(role);
            for entity in [Entity::HitlDetail, Entity::TaskInstance] {
                assert!(
                    authorize_dag(&permissions, "GET", Some("canary"), entity),
                    "{role} {entity:?}"
                );
            }
        }
        let mut restricted = Permissions::for_role("viewer");
        restricted.team_role = Role::parse("viewer");
        restricted.restrict_to_dags(&HashSet::from(["ours".to_string()]));
        for entity in [Entity::HitlDetail, Entity::TaskInstance] {
            assert!(authorize_dag(&restricted, "GET", Some("ours"), entity));
            assert!(!authorize_dag(&restricted, "GET", Some("theirs"), entity));
            // The list wildcard maps to no Dag and passes the role half; the handler narrows rows.
            assert!(authorize_dag(&restricted, "GET", None, entity));
            assert!(restricted.missing_dag_role_allowed("GET"));
        }
    }

    #[test]
    fn xcom_and_warning_need_their_entity() {
        let reader = perms(&[("can_read", "DAGs"), ("can_read", "XComs")]);
        assert!(authorize_dag(&reader, "GET", Some("canary"), Entity::Xcom));
        assert!(!authorize_dag(
            &reader,
            "GET",
            Some("canary"),
            Entity::Warning
        ));
    }

    #[test]
    fn readable_dags_is_none_for_the_global_grant_and_the_grants_otherwise() {
        let global = perms(&[("can_read", "DAGs")]);
        assert!(global.readable_dags().is_none());

        let limited = perms(&[
            ("can_read", "DAG:canary"),
            ("can_read", "DAG:etl"),
            ("can_read", "DAG Runs"),
            ("can_edit", "DAG:other"),
        ]);
        let scope = limited.readable_dags().expect("per-Dag scope");
        assert_eq!(scope.len(), 2);
        assert!(scope.contains("canary"));
        assert!(scope.contains("etl"));
    }

    #[test]
    fn editable_dags_is_none_for_the_global_grant_and_the_grants_otherwise() {
        let global = perms(&[("can_edit", "DAGs")]);
        assert!(global.editable_dags().is_none());

        let limited = perms(&[
            ("can_edit", "DAG:canary"),
            ("can_edit", "DAG:etl"),
            ("can_edit", "Assets"),
            ("can_read", "DAG:other"),
        ]);
        let scope = limited.editable_dags().expect("per-Dag scope");
        assert_eq!(scope.len(), 2);
        assert!(scope.contains("canary"));
        assert!(scope.contains("etl"));
        assert!(!scope.contains("other"));
    }
}
