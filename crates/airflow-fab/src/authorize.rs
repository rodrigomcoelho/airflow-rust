//! FAB authorization: the `(action, resource)` set of a user's roles and the DAG checks.
//!
//! Sources: `fab_auth_manager.py:456-514` (`is_authorized_dag`), `:786-805`
//! (`_is_authorized`), `:832-848` (list DAGs), `:851-875` (method/action and access-entity
//! resources), `airflow/security/permissions.py:34-70` (resource names).

use std::collections::HashSet;

use sqlx::Row;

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
}

/// Builds a set from `(action, resource)` pairs without a database.
impl<'a> FromIterator<(&'a str, &'a str)> for Permissions {
    fn from_iter<I: IntoIterator<Item = (&'a str, &'a str)>>(items: I) -> Self {
        Permissions {
            allowed: items
                .into_iter()
                .map(|(action, resource)| (action.to_string(), resource.to_string()))
                .collect(),
        }
    }
}

impl Permissions {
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
        Ok(Permissions { allowed })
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
        self.has("can_read", "DAGs") || self.has_read_on_any_dag()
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
        return permissions.has("can_read", "DAGs") || permissions.has_read_on_any_dag();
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
}
