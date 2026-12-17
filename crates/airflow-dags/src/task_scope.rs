//! The `TaskScopeDep`/`UnmappedTaskScopeDep` query coordinates of the public task instance routes.
//!
//! Source: `services/public/task_coordinates.py:104-255`. The reference resolves dynamic regions
//! through `TaskCoordinateResolver`; this port validates the same coordinates and addresses a
//! region's stored `(region_id, region_index)` directly. The resolver-dependent shapes are
//! proxied by the route glue until the resolver is ported.

use serde_json::json;
use uuid::Uuid;

use crate::dag_list::parse_uuid;
use crate::query::{self, QueryParamError};

/// The region every non-regional task instance sits in (`models/dynamic_region.py:55`).
pub const SENTINEL: Uuid = Uuid::from_u128(0);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Error {
    status: u16,
    body: String,
}

impl Error {
    pub fn status(&self) -> u16 {
        self.status
    }

    pub fn body(&self) -> String {
        self.body.clone()
    }

    fn detail(status: u16, message: &str) -> Self {
        Error {
            status,
            body: json!({ "detail": message }).to_string(),
        }
    }

    fn invalid(errors: &[QueryParamError]) -> Self {
        Error {
            status: 422,
            body: query::invalid_body(errors),
        }
    }
}

/// How the route declares `map_index` next to `TaskScopeDep`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MapIndex {
    /// Declared once by the scope dependency.
    Query,
    /// Declared by both the route and the dependency: FastAPI validates it twice.
    QueryTwice,
    /// Not part of `UnmappedTaskScopeDep`; the query value is ignored.
    Ignored,
}

/// The validated coordinates, before the direct-region fallback.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Scope {
    pub map_index: i32,
    pub region_id: Option<Uuid>,
    pub region_index: Option<i32>,
}

impl Scope {
    /// The direct address a stored row uses when no dynamic resolution is needed.
    pub fn resolved(self) -> (Uuid, i32) {
        match (self.region_id, self.region_index) {
            (Some(region_id), Some(region_index)) => (region_id, region_index),
            (Some(region_id), None) => (region_id, self.map_index),
            (None, _) => (SENTINEL, self.map_index),
        }
    }

    /// Whether the query carried an explicit region coordinate.
    pub fn has_explicit_region(self) -> bool {
        self.region_id.is_some() || self.region_index.is_some()
    }
}

/// Validate the scope query parameters in FastAPI's order and apply the route's 400/422 rules.
///
/// `route_errors` are the route's own pydantic errors (a bad path `task_try_number`, for example),
/// which FastAPI reports after the dependency parameters and before the route's duplicate
/// `map_index`.
pub fn parse(
    query: &str,
    mode: MapIndex,
    route_errors: &[QueryParamError],
) -> Result<Scope, Error> {
    let pairs = query::pairs(query);
    let last = |name: &str| query::last(&pairs, name);
    let mut errors = Vec::new();

    let raw_map_index = last("map_index");
    let mut map_index = -1;
    if mode != MapIndex::Ignored
        && let Some(raw) = raw_map_index
    {
        match raw.parse::<i32>() {
            Ok(value) => map_index = value,
            Err(_) => errors.push(query::int_parsing("map_index", raw)),
        }
    }

    let region_id = match last("region_id") {
        Some(raw) => match parse_uuid(raw) {
            Ok(id) => Some(id),
            Err(error) => {
                errors.push(
                    QueryParamError::new(
                        "region_id",
                        raw,
                        format!("Input should be a valid UUID, {error}"),
                        "uuid_parsing",
                    )
                    .with_ctx(json!({ "error": error })),
                );
                None
            }
        },
        None => None,
    };

    let region_index = match last("region_index") {
        Some(raw) => match raw.parse::<i32>() {
            Ok(value) if value >= -1 => Some(value),
            Ok(_) => {
                errors.push(query::greater_than_equal("region_index", raw, -1));
                None
            }
            Err(_) => {
                errors.push(query::int_parsing("region_index", raw));
                None
            }
        },
        None => None,
    };

    errors.extend(route_errors.iter().cloned());
    if mode == MapIndex::QueryTwice
        && let Some(raw) = raw_map_index
        && raw.parse::<i32>().is_err()
    {
        errors.push(query::int_parsing("map_index", raw));
    }
    if !errors.is_empty() {
        return Err(Error::invalid(&errors));
    }

    if mode != MapIndex::Ignored && map_index < -1 {
        return Err(Error::detail(
            422,
            "map_index must be greater than or equal to -1",
        ));
    }
    if region_index.is_some() && region_id.is_none() {
        return Err(Error::detail(400, "region_index requires region_id"));
    }
    if let (Some(_), Some(index)) = (region_id, region_index)
        && mode != MapIndex::Ignored
        && map_index != -1
        && map_index != index
    {
        return Err(Error::detail(400, "map_index conflicts with region_index"));
    }

    Ok(Scope {
        map_index: if mode == MapIndex::Ignored {
            -1
        } else {
            map_index
        },
        region_id,
        region_index,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;

    const REGION: &str = "11111111-1111-4111-8111-111111111111";

    fn error_body(result: Result<Scope, Error>) -> (u16, Value) {
        let err = result.expect_err("invalid scope");
        (
            err.status(),
            serde_json::from_str(&err.body()).expect("valid JSON"),
        )
    }

    #[test]
    fn direct_coordinates_resolve_the_region_and_index() {
        let scope = parse("", MapIndex::Query, &[]).unwrap();
        assert_eq!(scope.resolved(), (SENTINEL, -1));
        let scope = parse("map_index=2", MapIndex::Query, &[]).unwrap();
        assert_eq!(scope.resolved(), (SENTINEL, 2));
        let raw = format!("region_id={REGION}&region_index=3");
        let scope = parse(&raw, MapIndex::Query, &[]).unwrap();
        assert_eq!(scope.resolved(), (Uuid::parse_str(REGION).unwrap(), 3));
        let scope = parse(&format!("region_id={REGION}"), MapIndex::Query, &[]).unwrap();
        assert_eq!(scope.resolved(), (Uuid::parse_str(REGION).unwrap(), -1));
        let scope = parse(&raw, MapIndex::Ignored, &[]).unwrap();
        assert_eq!(scope.map_index, -1);
        assert_eq!(scope.resolved(), (Uuid::parse_str(REGION).unwrap(), 3));
        assert!(scope.has_explicit_region());
        assert!(
            !parse("", MapIndex::Ignored, &[])
                .unwrap()
                .has_explicit_region()
        );
    }

    #[test]
    fn only_an_explicit_region_query_targets_the_mapped_404() {
        assert!(
            !parse("", MapIndex::Ignored, &[])
                .unwrap()
                .has_explicit_region()
        );
        assert!(
            !parse("map_index=0", MapIndex::Ignored, &[])
                .unwrap()
                .has_explicit_region()
        );
        assert!(
            parse(
                "region_id=11111111-1111-4111-8111-111111111111&region_index=0",
                MapIndex::Ignored,
                &[],
            )
            .unwrap()
            .has_explicit_region()
        );
    }

    #[test]
    fn unmapped_detail_ignores_map_index() {
        let scope = parse("map_index=x&map_index=-2", MapIndex::Ignored, &[]).unwrap();
        assert_eq!(scope.map_index, -1);
        assert_eq!(scope.resolved(), (SENTINEL, -1));
    }

    #[test]
    fn scope_rules_keep_the_reference_status_and_detail() {
        let (status, body) = error_body(parse(
            &format!("region_id={REGION}&region_index=2&map_index=3"),
            MapIndex::Query,
            &[],
        ));
        assert_eq!(status, 400);
        assert_eq!(
            body,
            json!({ "detail": "map_index conflicts with region_index" })
        );

        let (status, body) = error_body(parse("region_index=0", MapIndex::Query, &[]));
        assert_eq!(status, 400);
        assert_eq!(body, json!({ "detail": "region_index requires region_id" }));

        let (status, body) = error_body(parse("map_index=-2", MapIndex::Query, &[]));
        assert_eq!(status, 422);
        assert_eq!(
            body,
            json!({ "detail": "map_index must be greater than or equal to -1" })
        );
    }

    #[test]
    fn dependency_errors_precede_route_parameters_and_duplicate_map_index() {
        let route_error = query::path_int_parsing("task_try_number", "abc");
        let (status, body) = error_body(parse(
            "map_index=x&region_id=nope&region_index=-2",
            MapIndex::QueryTwice,
            &[route_error],
        ));
        assert_eq!(status, 422);
        let detail = body["detail"].as_array().expect("detail array");
        let observed: Vec<(&str, &str)> = detail
            .iter()
            .map(|error| {
                (
                    error["loc"][0].as_str().unwrap(),
                    error["loc"][1].as_str().unwrap(),
                )
            })
            .collect();
        assert_eq!(
            observed,
            vec![
                ("query", "map_index"),
                ("query", "region_id"),
                ("query", "region_index"),
                ("path", "task_try_number"),
                ("query", "map_index"),
            ]
        );
        assert_eq!(
            detail[1]["ctx"]["error"],
            "invalid character: found `n` at 0"
        );
        assert_eq!(detail[2]["ctx"]["ge"], -1);
    }

    #[test]
    fn a_region_index_below_minus_one_is_a_pydantic_error() {
        let (status, body) = error_body(parse("region_index=-2", MapIndex::Query, &[]));
        assert_eq!(status, 422);
        assert_eq!(body["detail"][0]["type"], "greater_than_equal");
        assert_eq!(body["detail"][0]["ctx"]["ge"], -1);
    }

    #[test]
    fn a_bad_path_error_with_valid_scope_is_reported_once() {
        let route_error = query::path_int_parsing("task_try_number", "abc");
        let (status, body) = error_body(parse(
            "region_id=11111111-1111-4111-8111-111111111111&region_index=0",
            MapIndex::QueryTwice,
            &[route_error],
        ));
        assert_eq!(status, 422);
        assert_eq!(body["detail"].as_array().unwrap().len(), 1);
        assert_eq!(body["detail"][0]["loc"], json!(["path", "task_try_number"]));
    }
}
