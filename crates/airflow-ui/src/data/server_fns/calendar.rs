//! `/ui/api/calendar/*`: the reads of the Dag calendar tab (RT-08).
//!
//! Sources (Apache Airflow 3.4.0): `pages/Dag/Calendar/Calendar.tsx` reads
//! `GET /ui/calendar/{dag_id}` (historical plus planned runs) and
//! `GET /ui/calendar/{dag_id}/deadlines` (deadline counts). Both reads call `airflow-api-core` in
//! process (ADR-118) with the caller's `DAGs` read.

#[cfg(feature = "server")]
use dioxus::prelude::ServerFnError;
use dioxus::prelude::*;

use airflow_ui_api::dto::calendar::{CalendarDeadlineCollection, CalendarRunCollection};

use crate::data::key::QueryKey;

/// Generated operation names, used for cache identity.
pub const CALENDAR: &str = "CalendarServiceGetCalendar";
pub const CALENDAR_DEADLINES: &str = "CalendarServiceGetCalendarDeadlines";

/// The cache key of one calendar range: the Dag plus the granularity and range the page asked.
pub fn calendar_key(dag_id: &str, granularity: &str, gte: &str, lte: &str) -> QueryKey {
    QueryKey::new(CALENDAR)
        .param("dag_id", dag_id)
        .param("granularity", granularity)
        .param("gte", gte)
        .param("lte", lte)
}

/// The cache key of one deadline range.
pub fn deadlines_key(dag_id: &str, granularity: &str, gte: &str, lte: &str) -> QueryKey {
    QueryKey::new(CALENDAR_DEADLINES)
        .param("dag_id", dag_id)
        .param("granularity", granularity)
        .param("gte", gte)
        .param("lte", lte)
}

/// `GET /ui/calendar/{dag_id}` with `granularity` and a date range.
#[get("/ui/api/calendar/{dag_id}?query")]
pub async fn calendar(
    dag_id: String,
    query: Option<String>,
) -> Result<CalendarRunCollection, ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::auth;

        auth::require_dag_or_wildcard(
            "GET",
            &dag_id,
            &[auth::Entity::TaskInstance, auth::Entity::Run],
        )
        .await?;
        airflow_api_core::ui::calendar::calendar(&dag_id, query.as_deref().unwrap_or_default())
            .await
            .map_err(crate::data::server_fns::api_error)
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}

/// `GET /ui/calendar/{dag_id}/deadlines` with `granularity` and a deadline-time range.
#[get("/ui/api/calendar/{dag_id}/deadlines?query")]
pub async fn calendar_deadlines(
    dag_id: String,
    query: Option<String>,
) -> Result<CalendarDeadlineCollection, ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::auth;

        auth::require_dag_or_wildcard("GET", &dag_id, &[auth::Entity::Run]).await?;
        airflow_api_core::ui::calendar::calendar_deadlines(
            &dag_id,
            query.as_deref().unwrap_or_default(),
        )
        .await
        .map_err(crate::data::server_fns::api_error)
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}

#[cfg(all(test, feature = "server"))]
mod tests {
    use super::*;
    use crate::data::server_fns::common::test_support::unauthorized;

    #[tokio::test]
    async fn every_read_requires_authentication_before_any_work() {
        for future in [
            unauthorized(calendar("canary".to_string(), None)).await,
            unauthorized(calendar_deadlines("canary".to_string(), None)).await,
        ] {
            match future {
                ServerFnError::ServerError { code, .. } => assert_eq!(code, 401),
                other => panic!("expected a 401, got {other:?}"),
            }
        }
    }
}
