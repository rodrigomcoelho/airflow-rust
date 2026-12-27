//! Which FAB permission each native route needs (`core_api/security.py` decorators).
//!
//! The reference declares `requires_access_dag(method, access_entity)` on the DAG routes,
//! `requires_access_{variable,connection,pool}` on those families, and `requires_access_view` on
//! the global views. Favorites authorize as a read (`dags.py:461-521`).

use airflow_fab::authorize::Entity;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Need {
    /// No authentication at all (`/api/v2/version`, `/api/v2/monitor/health`).
    Public,
    /// A valid token is enough (`/ui/auth/*`).
    Auth,
    /// One `(action, resource)` pair.
    Resource(&'static str),
    /// `is_authorized_dag`: `dag` says the route carries `{dag_id}`; `method` overrides the HTTP
    /// method when the reference authorizes a different one (favorites authorize as GET).
    Dag {
        entity: Entity,
        /// Further entities every `requires_access_dag` dependency on the route requires.
        extra: &'static [Entity],
        dag: bool,
        method: Option<&'static str>,
    },
}

pub fn need(route: &str) -> Need {
    let (method, path) = route.split_once(' ').unwrap_or(("GET", route));
    if matches!(path, "/api/v2/version" | "/api/v2/monitor/health") {
        return Need::Public;
    }
    if path.starts_with("/api/v2/config") {
        return Need::Resource("Configurations");
    }
    if path == "/api/v2/plugins" || path == "/api/v2/plugins/importErrors" {
        return Need::Resource("Plugins");
    }
    if path == "/api/v2/providers" {
        return Need::Resource("Providers");
    }
    if path.starts_with("/api/v2/connections") {
        return Need::Resource("Connections");
    }
    if path.starts_with("/api/v2/variables") {
        return Need::Resource("Variables");
    }
    if path.starts_with("/api/v2/pools") {
        return Need::Resource("Pools");
    }
    if path.starts_with("/api/v2/assets/aliases") {
        return Need::Resource("Asset Aliases");
    }
    if path.starts_with("/api/v2/assets") {
        return Need::Resource("Assets");
    }
    if path.starts_with("/api/v2/backfills") {
        // `requires_access_backfill` (`security.py:565-640`): GET/PUT RUN on the query Dag (list) or
        // on the Dag the `backfill_id` names; only the handler has both.
        return Need::Auth;
    }
    if path.starts_with("/api/v2/importErrors") {
        return Need::Resource("ImportError");
    }
    if path == "/api/v2/eventLogs/{event_log_id}" {
        // `requires_access_event_log` authorizes against the row itself; the handler does it after
        // parsing the id so 400/403/404 ordering matches the reference.
        return Need::Auth;
    }
    if path.starts_with("/api/v2/eventLogs") {
        return Need::Resource("Audit Logs");
    }
    if path.starts_with("/api/v2/jobs") {
        return Need::Resource("Jobs");
    }
    if path == "/api/v2/dagStats" {
        return Need::Dag {
            entity: Entity::Run,
            extra: &[],
            dag: false,
            method: None,
        };
    }
    if path == "/api/v2/dagWarnings" {
        return Need::Dag {
            entity: Entity::Warning,
            extra: &[],
            dag: false,
            method: None,
        };
    }
    if path == "/api/v2/dagTags" {
        return Need::Dag {
            entity: Entity::None,
            extra: &[],
            dag: false,
            method: None,
        };
    }
    // `requires_access_dag_bundles` reads `AccessView.DAG_BUNDLES`, a resource separate from Dags.
    if path.starts_with("/api/v2/dagBundles") {
        return Need::Resource("Dag Bundles");
    }
    // `GET /ui/dagBundles/count` uses `requires_access_dag(method="GET")` (any readable Dag).
    if path == "/ui/dagBundles/count" {
        return Need::Dag {
            entity: Entity::None,
            extra: &[],
            dag: false,
            method: None,
        };
    }
    if path.starts_with("/api/v2/dagSources/") {
        return Need::Dag {
            entity: Entity::Code,
            extra: &[],
            dag: true,
            method: None,
        };
    }
    if path == "/api/v2/dags" {
        return Need::Dag {
            entity: Entity::None,
            extra: &[],
            dag: false,
            method: None,
        };
    }
    if path == "/api/v2/dags/bulk" || (method == "PATCH" && path == "/api/v2/dags/{dag_id}/dagRuns")
    {
        // The bulk handlers authorize every concrete Dag named in the body themselves.
        return Need::Auth;
    }
    if path.starts_with("/api/v2/dags/")
        && (path.ends_with("/assets/queuedEvents")
            || path.ends_with("/assets/{asset_id}/queuedEvents"))
    {
        return Need::Dag {
            entity: Entity::None,
            extra: &[],
            dag: true,
            method: (method == "DELETE").then_some("PUT"),
        };
    }
    if path.starts_with("/api/v2/dags/") {
        if path.ends_with("/clearPartitions") {
            // `dag_run.py:480-485`: PUT/RUN on the URL Dag.
            return Need::Dag {
                entity: Entity::Run,
                extra: &[],
                dag: true,
                method: Some("PUT"),
            };
        }
        if path.ends_with("/clearDagRuns") {
            // `security.py:1141-1164`: PUT/RUN per entry Dag, which only the body names; the
            // handler checks it before mutating.
            return Need::Auth;
        }
        if path.ends_with("/dagRuns/{dag_run_id}/clear") {
            return Need::Dag {
                entity: Entity::Run,
                extra: &[],
                dag: true,
                method: Some("PUT"),
            };
        }
        if path.ends_with("/clearTaskInstances") {
            // `task_instances.py:1030-1041`: PUT semantics (edit), not POST.
            return Need::Dag {
                entity: Entity::TaskInstance,
                extra: &[],
                dag: true,
                method: Some("PUT"),
            };
        }
        if path.ends_with("/favorite") || path.ends_with("/unfavorite") {
            return Need::Dag {
                entity: Entity::None,
                extra: &[],
                dag: true,
                method: Some("GET"),
            };
        }
        if path.ends_with("/hitlDetails") || path.contains("/hitlDetails/tries/") {
            // The three GET reads add `TASK_INSTANCE` alongside `HITL_DETAIL`; PATCH needs only
            // `HITL_DETAIL` (`hitl.py:206,345-347,386-388,426-428`).
            let extra: &'static [Entity] = if method == "GET" {
                &[Entity::TaskInstance]
            } else {
                &[]
            };
            return Need::Dag {
                entity: Entity::HitlDetail,
                extra,
                dag: true,
                method: None,
            };
        }
        if path.ends_with("/dagRuns/list") || path.ends_with("/taskInstances/list") {
            // Reads sent as POST: `requires_access_dag(method="GET")`.
            return Need::Dag {
                entity: if path.ends_with("/dagRuns/list") {
                    Entity::Run
                } else {
                    Entity::TaskInstance
                },
                extra: &[],
                dag: true,
                method: Some("GET"),
            };
        }
        if path.contains("/logs/") || path.contains("/externalLogUrl/") {
            return Need::Dag {
                entity: Entity::TaskLogs,
                extra: &[],
                dag: true,
                method: None,
            };
        }
        let entity = if path.contains("/xcomEntries") {
            Entity::Xcom
        } else if path.contains("/taskInstances") || path.contains("/taskGroupInstances") {
            Entity::TaskInstance
        } else if path.contains("/tasks") {
            Entity::Task
        } else if path.contains("/dagVersions") {
            Entity::Version
        } else if path.contains("/dagRuns") {
            Entity::Run
        } else {
            Entity::None
        };
        return Need::Dag {
            entity,
            extra: &[],
            dag: true,
            method: None,
        };
    }
    Need::Auth
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dag_sub_entities_map_to_their_access_entity() {
        assert!(matches!(
            need("POST /api/v2/dags/{dag_id}/dagRuns"),
            Need::Dag {
                entity: Entity::Run,
                extra: &[],
                dag: true,
                ..
            }
        ));
        assert!(matches!(
            need("PATCH /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}"),
            Need::Dag {
                entity: Entity::TaskInstance,
                extra: &[],
                dag: true,
                ..
            }
        ));
        assert!(matches!(
            need("PATCH /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskGroupInstances/{group_id}"),
            Need::Dag {
                entity: Entity::TaskInstance,
                extra: &[],
                dag: true,
                ..
            }
        ));
        assert!(matches!(
            need("GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/wait"),
            Need::Dag {
                entity: Entity::Run,
                extra: &[],
                dag: true,
                ..
            }
        ));
        assert!(matches!(
            need("GET /api/v2/dags/{dag_id}/details"),
            Need::Dag {
                entity: Entity::None,
                extra: &[],
                dag: true,
                ..
            }
        ));
        assert!(matches!(
            need("GET /api/v2/dags"),
            Need::Dag {
                entity: Entity::None,
                extra: &[],
                dag: false,
                ..
            }
        ));
        assert!(matches!(
            need("GET /api/v2/dagBundles/ui_parity/files"),
            Need::Resource("Dag Bundles")
        ));
        assert!(matches!(
            need("GET /ui/dagBundles/count"),
            Need::Dag {
                entity: Entity::None,
                extra: &[],
                dag: false,
                ..
            }
        ));
        assert!(matches!(
            need("GET /api/v2/dags/{dag_id}/assets/queuedEvents"),
            Need::Dag {
                entity: Entity::None,
                extra: &[],
                dag: true,
                method: None,
                ..
            }
        ));
        assert!(matches!(
            need("DELETE /api/v2/dags/{dag_id}/assets/{asset_id}/queuedEvents"),
            Need::Dag {
                entity: Entity::None,
                extra: &[],
                dag: true,
                method: Some("PUT"),
                ..
            }
        ));
        assert!(matches!(
            need("GET /api/v2/plugins/importErrors"),
            Need::Resource("Plugins")
        ));
    }

    #[test]
    fn hitl_reads_need_the_hitl_detail_and_task_instance_entities() {
        for route in [
            "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/hitlDetails",
            "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/hitlDetails",
            "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/hitlDetails/tries/{try_number}",
        ] {
            let Need::Dag {
                entity, extra, dag, ..
            } = need(route)
            else {
                panic!("expected a Dag need for {route}");
            };
            assert_eq!(entity, Entity::HitlDetail, "{route}");
            assert_eq!(extra, &[Entity::TaskInstance], "{route}");
            assert!(dag, "{route}");
        }
    }

    #[test]
    fn hitl_writes_need_only_the_hitl_detail_entity() {
        let Need::Dag { entity, extra, .. } = need(
            "PATCH /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/hitlDetails",
        ) else {
            panic!("expected a Dag need");
        };
        assert_eq!(entity, Entity::HitlDetail);
        assert!(extra.is_empty());
    }

    #[test]
    fn logs_need_the_task_logs_entity() {
        assert!(matches!(
            need(
                "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/logs/{try_number}"
            ),
            Need::Dag {
                entity: Entity::TaskLogs,
                extra: &[],
                dag: true,
                ..
            }
        ));
        assert!(matches!(
            need(
                "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/externalLogUrl/{try_number}"
            ),
            Need::Dag {
                entity: Entity::TaskLogs,
                extra: &[],
                dag: true,
                ..
            }
        ));
    }

    #[test]
    fn state_store_writes_authorize_as_task_instance_edits() {
        for method in ["GET", "PUT", "PATCH", "DELETE"] {
            let route = format!(
                "{method} /api/v2/dags/{{dag_id}}/dagRuns/{{dag_run_id}}/taskInstances/{{task_id}}/state-store/{{*key}}"
            );
            assert!(matches!(
                need(&route),
                Need::Dag {
                    entity: Entity::TaskInstance,
                    extra: &[],
                    dag: true,
                    ..
                }
            ));
        }
    }

    #[test]
    fn favorites_authorize_as_read() {
        assert_eq!(
            need("POST /api/v2/dags/{dag_id}/favorite"),
            Need::Dag {
                entity: Entity::None,
                extra: &[],
                dag: true,
                method: Some("GET")
            }
        );
    }

    #[test]
    fn event_logs_item_authorizes_per_row_while_the_list_keeps_the_entity_check() {
        assert!(matches!(
            need("GET /api/v2/eventLogs"),
            Need::Resource("Audit Logs")
        ));
        assert!(matches!(
            need("GET /api/v2/eventLogs/{event_log_id}"),
            Need::Auth
        ));
    }

    #[test]
    fn global_families_keep_their_resource() {
        assert_eq!(need("GET /api/v2/variables"), Need::Resource("Variables"));
        assert_eq!(
            need("GET /api/v2/dags/canary"),
            Need::Dag {
                entity: Entity::None,
                extra: &[],
                dag: true,
                method: None
            }
        );
        assert_eq!(need("GET /api/v2/config"), Need::Resource("Configurations"));
        assert_eq!(need("GET /api/v2/version"), Need::Public);
    }
}
