//! The `TaskScopeDep`/`UnmappedTaskScopeDep` query coordinates of the public task instance routes.
//!
//! Source: `services/public/task_coordinates.py:208-255`. The query validation stays here; the
//! `resolve_task_scope` rules and the `TaskCoordinateResolver` subset live in `task_coordinates`.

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

    /// Whether this is the pydantic `detail` array from query parsing, before the scope
    /// dependency function runs its range/resolution rules.
    pub fn is_query_validation(&self) -> bool {
        self.body.starts_with(r#"{"detail":["#)
    }

    pub(crate) fn detail(status: u16, message: &str) -> Self {
        Error {
            status,
            body: json!({ "detail": message }).to_string(),
        }
    }

    pub(crate) fn invalid(errors: &[QueryParamError]) -> Self {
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
    /// Whether the query carried an explicit region coordinate.
    pub fn has_explicit_region(self) -> bool {
        self.region_id.is_some() || self.region_index.is_some()
    }
}

fn parse_region(
    pairs: &[(String, String)],
    errors: &mut Vec<QueryParamError>,
) -> (Option<Uuid>, Option<i32>) {
    let last = |name: &str| query::last(pairs, name);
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
    (region_id, region_index)
}

fn finish_scope(
    map_index: i32,
    region_id: Option<Uuid>,
    region_index: Option<i32>,
    check_map_index: bool,
) -> Result<Scope, Error> {
    if check_map_index && map_index < -1 {
        return Err(Error::detail(
            422,
            "map_index must be greater than or equal to -1",
        ));
    }
    if region_index.is_some() && region_id.is_none() {
        return Err(Error::detail(400, "region_index requires region_id"));
    }
    if let (Some(_), Some(index)) = (region_id, region_index)
        && check_map_index
        && map_index != -1
        && map_index != index
    {
        return Err(Error::detail(400, "map_index conflicts with region_index"));
    }
    Ok(Scope {
        map_index,
        region_id,
        region_index,
    })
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

    let (region_id, region_index) = parse_region(&pairs, &mut errors);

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

    finish_scope(
        if mode == MapIndex::Ignored {
            -1
        } else {
            map_index
        },
        region_id,
        region_index,
        mode != MapIndex::Ignored,
    )
}

/// The mapped path routes declare `map_index` in the path: the query `map_index` is ignored and
/// the path value is validated twice, once before and once after the query errors.
pub fn parse_mapped(
    query: &str,
    raw_map_index: &str,
    route_errors: &[QueryParamError],
) -> Result<Scope, Error> {
    let pairs = query::pairs(query);
    let mut errors = Vec::new();
    let parsed = raw_map_index.parse::<i32>();
    if parsed.is_err() {
        errors.push(query::path_int_parsing("map_index", raw_map_index));
    }
    let (region_id, region_index) = parse_region(&pairs, &mut errors);
    errors.extend(route_errors.iter().cloned());
    if parsed.is_err() {
        errors.push(query::path_int_parsing("map_index", raw_map_index));
    }
    if !errors.is_empty() {
        return Err(Error::invalid(&errors));
    }
    let map_index = parsed.expect("parsed scope only succeeds without path errors");
    finish_scope(map_index, region_id, region_index, true)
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
    #[rustfmt::skip]
    fn direct_coordinates_carry_the_region_and_index() {
        let read = |q: &str, mode| { let s = parse(q, mode, &[]).unwrap(); (s.map_index, s.region_id, s.region_index) };
        let region = Some(Uuid::parse_str(REGION).unwrap());
        assert_eq!(read("", MapIndex::Query), (-1, None, None));
        assert_eq!(read("map_index=2", MapIndex::Query), (2, None, None));
        let raw = format!("region_id={REGION}&region_index=3");
        assert_eq!(read(&raw, MapIndex::Query), (-1, region, Some(3)));
        assert_eq!(read(&format!("region_id={REGION}"), MapIndex::Query), (-1, region, None));
        assert_eq!(read(&raw, MapIndex::Ignored), (-1, region, Some(3)));
        assert!(parse(&raw, MapIndex::Query, &[]).unwrap().has_explicit_region());
        assert!(!parse("", MapIndex::Ignored, &[]).unwrap().has_explicit_region());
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
    #[rustfmt::skip]
    fn unmapped_detail_ignores_map_index() {
        let scope = parse("map_index=x&map_index=-2", MapIndex::Ignored, &[]).unwrap();
        assert_eq!((scope.map_index, scope.region_id, scope.region_index), (-1, None, None));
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

    #[test]
    #[rustfmt::skip]
    fn mapped_scope_uses_the_path_map_index_and_ignores_the_query_one() {
        let scope = parse_mapped("map_index=x&map_index=2", "0", &[]).unwrap();
        assert_eq!((scope.map_index, scope.region_id, scope.region_index), (0, None, None));
        let raw = format!("region_id={REGION}&region_index=0&map_index=x");
        let scope = parse_mapped(&raw, "0", &[]).unwrap();
        assert_eq!(scope.map_index, 0);
        assert_eq!(scope.region_index, Some(0));
        let scope = parse_mapped(&raw, "-1", &[]).unwrap();
        assert_eq!(scope.map_index, -1);
        let (status, body) = error_body(parse_mapped("region_index=0", "0", &[]));
        assert_eq!(status, 400);
        assert_eq!(body, json!({ "detail": "region_index requires region_id" }));
        let (status, body) = error_body(parse_mapped(&format!("region_id={REGION}&region_index=2"), "0", &[]));
        assert_eq!(status, 400);
        assert_eq!(body, json!({ "detail": "map_index conflicts with region_index" }));
        let (status, body) = error_body(parse_mapped("", "-2", &[]));
        assert_eq!(status, 422);
        assert_eq!(body, json!({ "detail": "map_index must be greater than or equal to -1" }));
    }

    #[test]
    fn mapped_path_errors_bracket_the_dependency_and_route_errors() {
        let route_error = query::path_int_parsing("task_try_number", "abc");
        let (status, body) = error_body(parse_mapped(
            "region_id=nope&region_index=-2",
            "x",
            &[route_error],
        ));
        assert_eq!(status, 422);
        let detail = body["detail"].as_array().expect("detail array");
        let observed: Vec<(String, String)> = detail
            .iter()
            .map(|error| {
                (
                    error["loc"][0].as_str().unwrap().to_string(),
                    error["loc"][1].as_str().unwrap().to_string(),
                )
            })
            .collect();
        assert_eq!(
            observed,
            vec![
                ("path".to_string(), "map_index".to_string()),
                ("query".to_string(), "region_id".to_string()),
                ("query".to_string(), "region_index".to_string()),
                ("path".to_string(), "task_try_number".to_string()),
                ("path".to_string(), "map_index".to_string()),
            ]
        );
    }
}
