//! Team surfaces shared by the list pages when `core.multi_team` is on.
//!
//! Mirrors React 3.4.1's `components/TeamName.tsx`, the `teams` entry of
//! `constants/filterConfigs.tsx` and `useTeamsServiceListTeams({ orderBy: ["name"] })`.

use airflow_ui_api::{QueryKey, QueryParams};
use airflow_ui_kit::filters::{FilterConfig, FilterIcon, FilterOption, FilterValue, FilterValues};
use dioxus::prelude::*;
use serde::{Deserialize, Serialize};

use crate::data::QueryKey as CacheKey;
use crate::data::error::QueryError;
use crate::data::hooks::{QueryOptions, use_query};
use crate::shell::ShellContext;

const TEAM_LIST: &str = "TeamsServiceListTeams";
const TEAM_LINK_STYLE: &str = "display:inline-flex;align-items:center;gap:var(--chakra-spacing-1\\.5);border-radius:var(--chakra-radii-l1);color:var(--chakra-colors-fg-info);text-decoration:none;cursor:pointer;outline:none;";

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct TeamResponse {
    pub name: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct TeamCollection {
    pub teams: Vec<TeamResponse>,
    pub total_entries: i64,
}

/// `GET /ui/teams` for the caller's teams (the reference UI service behind the team filter).
#[get("/ui/api/teams?query")]
pub(crate) async fn teams(query: Option<String>) -> Result<TeamCollection, ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::auth;
        use crate::data::server_fns::api_error;

        if !airflow_auth::simple::enabled() || !airflow_config::multi_team() {
            return Err(auth::server_error(
                403,
                "Multi-team mode is not configured in the Airflow environment",
            ));
        }
        let claims = auth::claims().await?;
        let Some(user) = airflow_auth::simple::User::from_claims(&claims) else {
            return Err(auth::server_error(403, "Invalid JWT token"));
        };
        let authorized = airflow_api_core::teams::authorized_teams(&user)
            .await
            .map_err(api_error)?;
        let collection =
            airflow_api_core::teams::list(query.as_deref().unwrap_or_default(), &authorized)
                .await
                .map_err(api_error)?;
        Ok(TeamCollection {
            teams: collection
                .teams
                .into_iter()
                .map(|team| TeamResponse { name: team.name })
                .collect(),
            total_entries: collection.total_entries,
        })
    }
    #[cfg(not(feature = "server"))]
    {
        let _ = query;
        unreachable!("teams is a server function")
    }
}

/// The team filter options, fetched only when `multi_team` is on.
pub(crate) fn use_team_options(multi_team: bool) -> Result<Vec<FilterOption>, RenderError> {
    let query = use_query(
        CacheKey::new(TEAM_LIST),
        || async {
            teams(Some("order_by=name".to_string()))
                .await
                .map_err(QueryError::from_server_fn)
        },
        QueryOptions {
            enabled: multi_team,
            ..QueryOptions::default()
        },
    )?;
    Ok(query
        .data
        .map(|collection| {
            collection
                .teams
                .into_iter()
                .map(|team| FilterOption::new(team.name.clone(), team.name))
                .collect()
        })
        .unwrap_or_default())
}

/// `TeamName`: a link to the Dag list filtered by that team.
#[component]
pub(crate) fn TeamName(team_name: Option<String>) -> Element {
    let Some(team) = team_name else {
        return rsx! {};
    };
    let href = format!(
        "/dags?teams={}",
        crate::plugins::template::encode_uri_component(&team)
    );
    rsx! {
        a {
            class: "airflow-team-link",
            style: TEAM_LINK_STYLE,
            href: airflow_ui_api::with_base(&href),
            "{team}"
        }
    }
}

/// The `teams` multiselect filter config.
pub(crate) fn filter_config(shell: &ShellContext, options: &[FilterOption]) -> FilterConfig {
    FilterConfig::multi_select(
        QueryKey::Teams,
        shell.t("common", "dagDetails.team"),
        options.to_vec(),
    )
    .with_icon(FilterIcon::Users)
}

/// The selected team values, in URL order.
pub(crate) fn selected(values: &FilterValues) -> Vec<String> {
    values
        .get(QueryKey::Teams)
        .and_then(FilterValue::as_list)
        .map(|values| {
            values
                .iter()
                .filter(|value| !value.is_empty())
                .cloned()
                .collect()
        })
        .unwrap_or_default()
}

/// The repeated `teams` API query pairs for the selected values.
pub(crate) fn pairs(values: &FilterValues) -> Vec<(String, String)> {
    selected(values)
        .into_iter()
        .map(|team| ("teams".to_string(), team))
        .collect()
}

/// The repeated `teams` pairs read directly from URL parameters.
pub(crate) fn pairs_from_params(params: &QueryParams) -> Vec<(String, String)> {
    params
        .get_all(QueryKey::Teams)
        .into_iter()
        .filter(|value| !value.is_empty())
        .map(|team| ("teams".to_string(), team.to_string()))
        .collect()
}

/// Appends pairs to an already encoded API query string.
pub(crate) fn append_pairs(query: String, extra: &[(String, String)]) -> String {
    if extra.is_empty() {
        return query;
    }
    let mut pairs: Vec<(String, String)> = form_urlencoded::parse(query.as_bytes())
        .map(|(key, value)| (key.into_owned(), value.into_owned()))
        .collect();
    pairs.extend(extra.iter().cloned());
    form_urlencoded::Serializer::new(String::new())
        .extend_pairs(pairs)
        .finish()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn team_name_links_only_when_a_team_is_present() {
        let html = dioxus_ssr::render_element(rsx! {
            TeamName { team_name: Some("team a&b".to_string()) }
        });
        assert!(html.contains("href=\"/dags?teams=team%20a%26b\""), "{html}");
        assert!(html.contains("airflow-team-link"), "{html}");
        let empty = dioxus_ssr::render_element(rsx! { TeamName { team_name: None } });
        assert!(empty.is_empty(), "{empty}");
    }

    #[component]
    fn ShellProbe(options: Vec<FilterOption>) -> Element {
        let _ = crate::shell::provide_shell_with(
            crate::shell::preferences::Bootstrap::default(),
            crate::shell::model::ShellData::default(),
        );
        rsx! { FilterProbe { options } }
    }

    #[component]
    fn FilterProbe(options: Vec<FilterOption>) -> Element {
        let shell = crate::shell::use_shell();
        let config = filter_config(&shell, &options);
        assert_eq!(config.key, QueryKey::Teams);
        assert_eq!(config.filter_type, airflow_ui_kit::FilterType::MultiSelect);
        assert_eq!(config.icon, FilterIcon::Users);
        let values: Vec<String> = config
            .options
            .iter()
            .map(|option| option.value.clone())
            .collect();
        rsx! { "{config.label}|{values.join(\",\")}" }
    }

    #[test]
    fn the_team_filter_is_a_multiselect_with_team_options() {
        let options = vec![
            FilterOption::new("team_a", "team_a"),
            FilterOption::new("team_b", "team_b"),
        ];
        let html = dioxus_ssr::render_element(rsx! { ShellProbe { options } });
        assert!(html.contains("Team|team_a,team_b"), "{html}");
    }

    #[cfg(feature = "server")]
    #[test]
    fn the_team_endpoint_is_registered() {
        use crate::server::is_server_fn;
        use dioxus::server::axum::http::Method;
        assert!(is_server_fn(&Method::GET, "/ui/api/teams"));
        assert!(!is_server_fn(&Method::POST, "/ui/api/teams"));
    }

    #[test]
    fn selected_teams_round_trip_into_repeated_query_pairs() {
        let values = FilterValues::from_entries([(
            QueryKey::Teams,
            FilterValue::list(["team_a", "team_b"]),
        )]);
        assert_eq!(
            pairs(&values),
            vec![
                ("teams".to_string(), "team_a".to_string()),
                ("teams".to_string(), "team_b".to_string())
            ]
        );
        let query = append_pairs("limit=50".to_string(), &pairs(&values));
        assert_eq!(query, "limit=50&teams=team_a&teams=team_b");
        let params = QueryParams::parse("teams=team_a&teams=team_b");
        assert_eq!(pairs_from_params(&params), pairs(&values));
    }
}
