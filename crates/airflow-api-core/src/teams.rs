//! `GET /ui/teams`: the teams a multi-team caller may pick in the UI.
//!
//! Source: `core_api/routes/ui/teams.py:46-70`, `core_api/security.py:920-941` and
//! `core_api/datamodels/ui/teams.py:22-32`. An admin belongs to every team in the database;
//! anyone else sees the intersection of its token's teams with the existing rows.

use serde::Serialize;
use sqlx::{PgPool, Postgres, QueryBuilder};

use airflow_auth::Claims;
use airflow_auth::simple::User;
use airflow_ui_api::QueryParams;

use crate::error::ApiError;

const MAX_SORT_PARAMS: usize = 10;
const ORDER_ATTRIBUTE: &str = "name";

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TeamResponse {
    pub name: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TeamCollection {
    pub teams: Vec<TeamResponse>,
    pub total_entries: i64,
}

impl TeamCollection {
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).expect("TeamCollection always serialises")
    }
}

/// The query string of `GET /ui/teams`: `limit`, `offset` and repeated `order_by` (`name` only).
#[derive(Debug, Default, PartialEq, Eq)]
pub struct TeamListParams {
    pub limit: Option<i64>,
    pub offset: i64,
    pub order_by: Vec<String>,
}

fn config_int(key: &str, default: i64) -> i64 {
    airflow_config::get("api", key)
        .and_then(|value| value.trim().parse().ok())
        .unwrap_or(default)
}

fn parse_non_negative(field: &'static str, value: &str) -> Result<i64, ApiError> {
    let text = value.trim();
    let digits = text
        .strip_prefix('-')
        .or_else(|| text.strip_prefix('+'))
        .unwrap_or(text);
    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(ApiError::Invalid {
            field: field.to_string(),
            input: value.to_string(),
            message: "Input should be a valid integer, unable to parse string as an integer"
                .to_string(),
            kind: "int_parsing",
        });
    }
    let parsed = text.parse::<i128>().unwrap_or(if text.starts_with('-') {
        i128::MIN
    } else {
        i128::MAX
    });
    if parsed < 0 {
        return Err(ApiError::Invalid {
            field: field.to_string(),
            input: value.to_string(),
            message: "Input should be greater than or equal to 0".to_string(),
            kind: "greater_than_equal",
        });
    }
    Ok(parsed.min(i64::MAX as i128) as i64)
}

/// Python `repr()` of a list of strings, used in `SortParam`'s 400 body.
fn python_list(values: &[String]) -> String {
    let items: Vec<String> = values
        .iter()
        .map(|value| format!("'{}'", value.replace('\\', "\\\\").replace('\'', "\\'")))
        .collect();
    format!("[{}]", items.join(", "))
}

impl TeamListParams {
    pub fn parse(query: &str) -> Result<Self, ApiError> {
        let params = QueryParams::parse(query);
        let maximum = config_int("maximum_page_limit", 100);
        let fallback = config_int("fallback_page_limit", 50).min(maximum);
        let limit = params
            .get_raw("limit")
            .map(|value| parse_non_negative("limit", value))
            .transpose()?
            .unwrap_or(fallback)
            .min(maximum);
        let offset = params
            .get_raw("offset")
            .map(|value| parse_non_negative("offset", value))
            .transpose()?
            .unwrap_or(0);
        let requested: Vec<String> = params
            .get_all_raw("order_by")
            .into_iter()
            .map(str::to_string)
            .collect();
        let order_by = if requested.is_empty() {
            vec![ORDER_ATTRIBUTE.to_string()]
        } else {
            requested
        };
        if order_by.len() > MAX_SORT_PARAMS {
            return Err(ApiError::BadRequest(format!(
                "Ordering with more than {MAX_SORT_PARAMS} parameters is not allowed. Provided: {}",
                python_list(&order_by)
            )));
        }
        for value in &order_by {
            let name = value.trim_start_matches('-');
            if name != ORDER_ATTRIBUTE {
                return Err(ApiError::BadRequest(format!(
                    "Ordering with '{name}' is disallowed or the attribute does not exist on the model"
                )));
            }
        }
        Ok(Self {
            limit: Some(limit),
            offset,
            order_by,
        })
    }

    fn order_clause(&self) -> String {
        self.order_by
            .iter()
            .map(|value| {
                format!(
                    "name {}",
                    if value.starts_with('-') {
                        "desc"
                    } else {
                        "asc"
                    }
                )
            })
            .collect::<Vec<_>>()
            .join(", ")
    }
}

async fn pool() -> Result<&'static PgPool, ApiError> {
    airflow_db::pool()
        .await
        .ok_or_else(|| ApiError::Internal("database unavailable".to_string()))
}

/// `SimpleAuthManager._is_authorized` team scope: `Some(teams)` for a non-admin Simple caller
/// in a multi-team deployment, `None` otherwise. Shared by REST handlers and UI server functions.
pub fn team_scope(claims: Option<&Claims>) -> Option<Vec<String>> {
    if !airflow_config::multi_team() || !airflow_auth::simple::enabled() {
        return None;
    }
    let user = User::from_claims(claims?)?;
    (!user.is_admin()).then_some(user.teams)
}

/// The subset of `existing` the user may pick: an admin sees every team, anyone else only the
/// teams in the token that exist, sorted by name.
pub fn authorized_from(user: &User, existing: Vec<String>) -> Vec<String> {
    let mut authorized: Vec<String> = existing
        .into_iter()
        .filter(|team| user.is_admin() || user.teams.contains(team))
        .collect();
    authorized.sort();
    authorized
}

/// `get_authorized_teams` over the team table.
pub async fn authorized_teams(user: &User) -> Result<Vec<String>, ApiError> {
    let existing: Vec<String> = sqlx::query_scalar("select name from team")
        .fetch_all(pool().await?)
        .await?;
    Ok(authorized_from(user, existing))
}

/// `GET /ui/teams` for the caller's authorized team names (`authorized` is already filtered to
/// existing rows by `get_authorized_teams`).
pub async fn list(query: &str, authorized: &[String]) -> Result<TeamCollection, ApiError> {
    let params = TeamListParams::parse(query)?;
    let pool = pool().await?;
    let authorized: Vec<String> = authorized.to_vec();
    let total_entries: i64 = sqlx::query_scalar("select count(*) from team where name = any($1)")
        .bind(&authorized)
        .fetch_one(pool)
        .await?;
    let mut select: QueryBuilder<Postgres> =
        QueryBuilder::new("select name from team where name = any(");
    select.push_bind(&authorized);
    select
        .push(") order by ")
        .push(params.order_clause())
        .push(" limit ")
        .push_bind(params.limit.unwrap_or(100))
        .push(" offset ")
        .push_bind(params.offset);
    let names: Vec<String> = select.build_query_scalar().fetch_all(pool).await?;
    Ok(TeamCollection {
        teams: names
            .into_iter()
            .map(|name| TeamResponse { name })
            .collect(),
        total_entries,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_match_the_route() {
        let params = TeamListParams::parse("").unwrap();
        assert_eq!(params.limit, Some(50));
        assert_eq!(params.offset, 0);
        assert_eq!(params.order_by, ["name"]);
        assert_eq!(params.order_clause(), "name asc");
    }

    #[test]
    fn ordering_is_name_only_and_bounded() {
        let params = TeamListParams::parse("order_by=-name&limit=500").unwrap();
        assert_eq!(params.order_by, ["-name"]);
        assert_eq!(params.order_clause(), "name desc");
        assert_eq!(params.limit, Some(100));

        let too_many = (0..11)
            .map(|_| "order_by=name")
            .collect::<Vec<_>>()
            .join("&");
        let error = TeamListParams::parse(&too_many).unwrap_err();
        assert_eq!(error.status(), 400);
        assert!(
            error
                .body()
                .contains("Ordering with more than 10 parameters is not allowed")
        );

        let bad = TeamListParams::parse("order_by=id").unwrap_err();
        assert_eq!(bad.status(), 400);
        assert!(bad.body().contains("Ordering with 'id' is disallowed"));
    }

    #[test]
    fn pagination_answers_pydantic_shapes() {
        for (query, kind) in [
            ("limit=-1", "greater_than_equal"),
            ("limit=x", "int_parsing"),
            ("offset=-2", "greater_than_equal"),
            ("offset=x", "int_parsing"),
        ] {
            let error = TeamListParams::parse(query).unwrap_err();
            assert_eq!(error.status(), 422, "{query}");
            assert!(error.body().contains(kind), "{query}: {}", error.body());
        }
    }
}
