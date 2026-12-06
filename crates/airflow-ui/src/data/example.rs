//! A reference wiring of the data layer against the Pools and Variables services.
//!
//! This is not mounted on a route: the Pools and Variables pages own their layout and table
//! (RT-25/RT-26). It documents and type-checks the pattern pages copy: one `use_query` per list, a
//! `use_mutation` that invalidates the list's operation on success, and the same error/loading
//! states the React pages show (`pages/Pools/Pools.tsx:73-85`).
//!
//! The delete mutations exist so invalidation is exercised end to end; the reference's add/edit
//! forms arrive with the page units (`queries/useAddPool.ts`, `queries/useDeletePool.ts`).

use dioxus::prelude::*;

use crate::data::error::QueryError;
use crate::data::hooks::{MutationOptions, QueryOptions, use_mutation, use_query};
use crate::data::operations::{POOL_LIST, VARIABLE_LIST, pool_list_key, variable_list_key};
use crate::data::server_fns;

#[component]
pub fn PoolsVariablesExample() -> Element {
    let pools = use_query(
        pool_list_key(&airflow_ui_api::QueryParams::new()),
        || async {
            server_fns::pools(None)
                .await
                .map_err(QueryError::from_server_fn)
        },
        QueryOptions::default(),
    )?;
    let variables = use_query(
        variable_list_key(),
        || async {
            server_fns::variables(None)
                .await
                .map_err(QueryError::from_server_fn)
        },
        QueryOptions::default(),
    )?;

    // `useDeletePool`/`useDeleteVariable` invalidate the list key only; that is enough because
    // every page of the list shares the operation name.
    let delete_pool = use_mutation(
        |name: String| async move {
            server_fns::delete_pool(name)
                .await
                .map_err(QueryError::from_server_fn)
        },
        MutationOptions {
            invalidate: vec![POOL_LIST],
            ..Default::default()
        },
    );
    let delete_variable = use_mutation(
        |key: String| async move {
            server_fns::delete_variable(key)
                .await
                .map_err(QueryError::from_server_fn)
        },
        MutationOptions {
            invalidate: vec![VARIABLE_LIST],
            ..Default::default()
        },
    );

    let pool_rows = pools
        .data
        .clone()
        .map(|collection| collection.pools)
        .unwrap_or_default();
    let variable_rows = variables
        .data
        .clone()
        .map(|collection| collection.variables)
        .unwrap_or_default();

    rsx! {
        section { class: "af-data-example",
            h2 { "Pools" }
            if let Some(error) = pools.error.clone() {
                p { role: "alert", "{error.message}" }
            } else if pools.is_loading() {
                p { "Loading pools..." }
            } else {
                ul {
                    for pool in pool_rows {
                        li { key: "{pool.name}",
                            span { "{pool.name}" }
                            button {
                                disabled: delete_pool.is_pending(),
                                onclick: {
                                    let name = pool.name.clone();
                                    move |_| delete_pool.mutate().call(name.clone())
                                },
                                "Delete"
                            }
                        }
                    }
                }
            }

            h2 { "Variables" }
            if let Some(error) = variables.error.clone() {
                p { role: "alert", "{error.message}" }
            } else if variables.is_loading() {
                p { "Loading variables..." }
            } else {
                ul {
                    for variable in variable_rows {
                        li { key: "{variable.key}",
                            span { "{variable.key}" }
                            button {
                                disabled: delete_variable.is_pending(),
                                onclick: {
                                    let key = variable.key.clone();
                                    move |_| delete_variable.mutate().call(key.clone())
                                },
                                "Delete"
                            }
                        }
                    }
                }
            }
        }
    }
}

#[cfg(all(test, feature = "server"))]
mod tests {
    use super::*;
    use crate::data::QueryClient;
    use dioxus::server::{DioxusRouterExt, ServeConfig, axum};
    use tower::ServiceExt;

    #[component]
    fn ExampleUnderTheAppProvider() -> Element {
        use_context_provider(QueryClient::new);
        rsx! { PoolsVariablesExample {} }
    }

    #[tokio::test]
    async fn the_example_renders_both_unauthorized_alerts_without_a_cookie() {
        // The real server functions run in-process during SSR; without a token they fail closed
        // before any database access, and the example renders the two error states.
        let response = axum::Router::new()
            .serve_api_application(ServeConfig::new(), ExampleUnderTheAppProvider)
            .oneshot(
                axum::http::Request::builder()
                    .uri("/")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .expect("render");
        assert_eq!(response.status(), axum::http::StatusCode::OK);
        let bytes = axum::body::to_bytes(response.into_body(), 2 << 20)
            .await
            .expect("body");
        let body = String::from_utf8_lossy(&bytes);
        assert_eq!(body.matches("Not authenticated").count(), 2, "{body}");
    }
}
