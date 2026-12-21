//! Team surfaces shared by the list and detail pages when `core.multi_team` is on.
//!
//! Mirrors React 3.4.1's `components/TeamName.tsx`, `DependencyPopover.tsx`'s `IconTeamName`,
//! the `teams` entry of `constants/filterConfigs.tsx` and
//! `useTeamsServiceListTeams({ orderBy: ["name"] })`.

use airflow_ui_api::{QueryKey, QueryParams};
use airflow_ui_kit::Tooltip;
use airflow_ui_kit::filters::{
    FilterConfig, FilterIcon, FilterOption, FilterValue, FilterValues, icons::icon,
};
use dioxus::prelude::*;
use serde::{Deserialize, Serialize};

use crate::data::QueryKey as CacheKey;
use crate::data::error::QueryError;
use crate::data::hooks::{QueryOptions, use_query};
use crate::shell::ShellContext;

pub(crate) const TEAM_LIST: &str = "TeamsServiceListTeams";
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

/// The initial form value of the team selector: the row's team only when `multi_team` is on.
/// Keeping it empty otherwise leaves the request body and update mask unchanged.
pub(crate) fn initial_team(team_name: Option<&str>, multi_team: bool) -> String {
    if multi_team {
        team_name.unwrap_or_default().to_string()
    } else {
        String::new()
    }
}

/// `TeamSelector` (`components/TeamSelector.tsx`): the optional team field of the pool, variable
/// and connection forms. A native select stands in for chakra-react-select, like the other form
/// selects; its placeholder option clears the team.
#[component]
pub(crate) fn TeamSelector(
    value: String,
    options: Vec<FilterOption>,
    on_change: EventHandler<String>,
) -> Element {
    let shell = crate::shell::use_shell();
    let label = shell.t("components", "team.selector.label");
    let placeholder = shell.t("components", "team.selector.placeHolder");
    let helper = shell.t("components", "team.selector.helperText");
    let selected_value = value.clone();
    rsx! {
        div {
            class: "airflow-field airflow-team-selector",
            style: "flex-direction:row;align-items:center;gap:var(--chakra-spacing-1\\.5);",
            div { class: "airflow-field-label-wrap",
                label { class: "airflow-field-label", r#for: "team-selector", "{label}" }
            }
            div { class: "airflow-field-control",
                // shortcut: a native select instead of chakra-react-select, like the kit's form
                // selects; upgrade when the kit owns an accessible combobox.
                select {
                    id: "team-selector",
                    class: "airflow-select",
                    "data-testid": "team-selector",
                    value: value.clone(),
                    onchange: move |event| on_change.call(event.value()),
                    option {
                        value: "",
                        selected: selected_value.is_empty(),
                        "{placeholder}"
                    }
                    for option in options {
                        {
                            let selected = option.value == selected_value;
                            rsx! {
                                option {
                                    value: option.value.clone(),
                                    selected,
                                    "{option.label}"
                                }
                            }
                        }
                    }
                }
                div { class: "airflow-field-helper", "{helper}" }
            }
        }
    }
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

/// `TeamName` with the users icon and screen-reader label of `DependencyPopover.tsx`'s
/// `IconTeamName`; only rendered with `core.multi_team` on and an owning team.
#[component]
pub(crate) fn TeamNameWithIcon(
    #[props(default)] team_name: Option<String>,
    #[props(default)] multi_team: bool,
) -> Element {
    let shell = crate::shell::use_shell();
    if !multi_team {
        return rsx! {};
    }
    let Some(team) = team_name else {
        return rsx! {};
    };
    let label = shell.t("common", "dagDetails.team");
    rsx! {
        Tooltip { content: rsx! { "{label}" },
            span {
                class: "airflow-team-with-icon",
                style: "display:inline-flex;align-items:center;gap:var(--chakra-spacing-1);",
                span {
                    style: "display:inline-flex;color:var(--chakra-colors-fg-muted);",
                    {icon(FilterIcon::Users, None)}
                }
                span { class: "airflow-visually-hidden", "{label}" }
                TeamName { team_name: Some(team) }
            }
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

#[cfg(all(test, feature = "server"))]
pub(crate) mod test_support {
    use super::{TEAM_LIST, TeamCollection, TeamResponse};
    use crate::data::QueryClient;
    use crate::data::QueryKey as CacheKey;
    use crate::shell::context::provide_shell_with;
    use crate::shell::model::ShellData;
    use crate::shell::preferences::Bootstrap;
    use dioxus::prelude::*;
    use dioxus::server::{DioxusRouterExt, ServeConfig, axum};
    use tower::ServiceExt;

    /// The shell and the seeded caller teams form probes expect.
    #[component]
    pub(crate) fn TeamFixture(children: Element) -> Element {
        let client = use_context_provider(QueryClient::new);
        client.seed(
            &CacheKey::new(TEAM_LIST),
            TeamCollection {
                teams: vec![
                    TeamResponse {
                        name: "team_a".to_string(),
                    },
                    TeamResponse {
                        name: "team_b".to_string(),
                    },
                ],
                total_entries: 2,
            },
        );
        let _ = provide_shell_with(
            Bootstrap {
                language: "en".to_string(),
                timezone: "UTC".to_string(),
                ..Default::default()
            },
            ShellData::default(),
        );
        rsx! { {children} }
    }

    pub(crate) async fn render<M: 'static>(
        app: impl dioxus::core::ComponentFunction<(), M> + Send + Sync + 'static,
    ) -> String {
        let response = axum::Router::new()
            .serve_api_application(ServeConfig::new(), app)
            .oneshot(
                axum::http::Request::builder()
                    .uri("/")
                    .body(axum::body::Body::empty())
                    .expect("request"),
            )
            .await
            .expect("render");
        assert_eq!(response.status(), axum::http::StatusCode::OK);
        let bytes = axum::body::to_bytes(response.into_body(), 2 << 20)
            .await
            .expect("body");
        strip_comments(&String::from_utf8_lossy(&bytes))
    }

    /// Drop Dioxus' SSR boundary comments so tests can match the rendered markup directly.
    fn strip_comments(html: &str) -> String {
        let mut out = String::with_capacity(html.len());
        let mut rest = html;
        while let Some(start) = rest.find("<!--") {
            out.push_str(&rest[..start]);
            match rest[start..].find("-->") {
                Some(end) => rest = &rest[start + end + 3..],
                None => return out,
            }
        }
        out.push_str(rest);
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn team_initial_value_is_only_read_in_multi_team() {
        assert_eq!(initial_team(Some("team_a"), true), "team_a");
        assert_eq!(initial_team(None, true), "");
        assert_eq!(initial_team(Some("team_a"), false), "");
    }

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
    fn TeamIconProbe(team_name: Option<String>, multi_team: bool) -> Element {
        let _ = crate::shell::provide_shell_with(
            crate::shell::preferences::Bootstrap::default(),
            crate::shell::model::ShellData::default(),
        );
        rsx! { TeamNameWithIcon { team_name, multi_team } }
    }

    #[test]
    fn team_name_with_icon_renders_the_marked_link_only_in_multi_team() {
        let html = dioxus_ssr::render_element(rsx! {
            TeamIconProbe { team_name: Some("team a&b".to_string()), multi_team: true }
        });
        assert!(html.contains("airflow-team-link"), "{html}");
        assert!(html.contains("href=\"/dags?teams=team%20a%26b\""), "{html}");
        assert!(html.contains("airflow-team-with-icon"), "{html}");
        assert!(html.contains("airflow-icon"), "{html}");
        assert!(html.contains("airflow-visually-hidden"), "{html}");
        assert!(html.contains(">Team<"), "{html}");
        for html in [
            dioxus_ssr::render_element(rsx! {
                TeamIconProbe { team_name: Some("team_a".to_string()), multi_team: false }
            }),
            dioxus_ssr::render_element(rsx! {
                TeamIconProbe { team_name: None, multi_team: true }
            }),
        ] {
            assert!(!html.contains("airflow-team-link"), "{html}");
            assert!(!html.contains("airflow-icon"), "{html}");
            assert!(!html.contains("airflow-visually-hidden"), "{html}");
        }
    }

    #[component]
    fn TeamSelectorProbe(value: String, options: Vec<FilterOption>) -> Element {
        let _ = crate::shell::provide_shell_with(
            crate::shell::preferences::Bootstrap {
                language: "en".to_string(),
                timezone: "UTC".to_string(),
                ..Default::default()
            },
            crate::shell::model::ShellData::default(),
        );
        rsx! {
            TeamSelector {
                value,
                options,
                on_change: move |_| {},
            }
        }
    }

    #[test]
    fn team_selector_renders_the_reference_label_options_and_selection() {
        let options = vec![
            FilterOption::new("team_a", "team_a"),
            FilterOption::new("team_b", "team_b"),
        ];
        let html = dioxus_ssr::render_element(rsx! {
            TeamSelectorProbe { value: String::new(), options: options.clone() }
        });
        assert!(
            html.contains(r#"<label class="airflow-field-label" for="team-selector">Team</label>"#),
            "{html}"
        );
        assert!(html.contains(r#"data-testid="team-selector""#), "{html}");
        assert!(html.contains(">Select a team</option>"), "{html}");
        assert!(
            html.contains("Optional. Restrict usage to a specific team."),
            "{html}"
        );
        assert!(html.contains(r#"<option value="team_a""#), "{html}");
        assert!(html.contains(r#"<option value="team_b""#), "{html}");
        assert!(
            !html.contains(r#"<option value="team_a" selected"#),
            "{html}"
        );

        let selected = dioxus_ssr::render_element(rsx! {
            TeamSelectorProbe { value: "team_b".to_string(), options }
        });
        assert!(
            selected.contains(r#"<option value="team_b" selected"#),
            "{selected}"
        );
        assert!(
            !selected.contains(r#"<option value="team_a" selected"#),
            "{selected}"
        );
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
