//! Shared Dag list reads used by `/api/v2/dags`.

use airflow_dags::dag_list::{DagCollection, ListParams};

use crate::error::ApiError;

/// The public Dag list. The SQL stays in `airflow-dags`; this is the single in-process entry
/// point so the REST handler and future server functions share it.
pub async fn list(params: &ListParams) -> Result<DagCollection, ApiError> {
    airflow_dags::dag_list::list_dags(params)
        .await
        .map_err(ApiError::Internal)
}

/// The public Dag list narrowed to `readable_dags` (`None` = every Dag).
pub async fn list_scoped(
    params: &ListParams,
    readable_dags: Option<&std::collections::HashSet<String>>,
) -> Result<DagCollection, ApiError> {
    airflow_dags::dag_list::list_dags_scoped(params, readable_dags)
        .await
        .map_err(ApiError::Internal)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_params_are_the_documented_page() {
        let params = ListParams::default();
        assert_eq!(params.limit, 50);
        assert_eq!(params.offset, 0);
    }
}
