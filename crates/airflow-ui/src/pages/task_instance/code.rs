//! RT-13: the task-instance Code tab.
//!
//! `TaskInstance.tsx` mounts the same `pages/Dag/Code/Code.tsx` component as the Dag Code tab, so
//! this tab reuses `dag::CodeTab` over the existing Dag-details read and the FND-14 viewer, and
//! keeps the version selector on the tab's own URL.

use dioxus::prelude::*;

use crate::data::detail::{self, DagDetails};
use crate::data::error::QueryError;
use crate::data::hooks::{QueryOptions, use_query};
use crate::pages::dag::CodeTab;

/// The tab.
#[component]
pub(crate) fn TaskInstanceCodeTab(dag_id: String, path: String) -> Element {
    let dag_query = use_query(
        detail::dag_details_key(&dag_id),
        {
            let dag_id = dag_id.clone();
            move || {
                let dag_id = dag_id.clone();
                async move {
                    detail::dag_details(dag_id)
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions::default(),
    )?;
    let dag: Option<DagDetails> = dag_query.data.clone();
    rsx! {
        CodeTab { dag_id: dag_id.clone(), dag, path: Some(path.clone()) }
    }
}
