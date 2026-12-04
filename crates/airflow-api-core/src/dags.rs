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
