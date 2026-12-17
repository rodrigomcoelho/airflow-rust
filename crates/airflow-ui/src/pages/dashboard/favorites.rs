//! Favorite Dags cards (`pages/Dashboard/FavoriteDags/*`).
//!
//! The section always shows its heading; without favorites it renders the muted "No favorites
//! yet…" line (`FavoriteDags.tsx:45-50`). Each card is a bordered column with the recent-run bars
//! above the Dag link (`FavoriteDagCard.tsx`).

use dioxus::prelude::*;

use airflow_ui_api::dto::dags::{DagRunLight, UiDagCollection};
use airflow_ui_kit::components::StateIcon;
use airflow_ui_kit::datetime::render_duration;
use airflow_ui_kit::state::{Palette, TaskState};

use crate::shell::context::use_shell;

use super::icons::md_star_outline;

#[component]
pub(crate) fn FavoriteDags(favorites: Option<UiDagCollection>) -> Element {
    let shell = use_shell();
    let dags = favorites
        .map(|favorites| favorites.dags)
        .unwrap_or_default();
    rsx! {
        div { class: "dashboard-favorites",
            div { class: "dashboard-section-heading",
                {md_star_outline("1em")}
                h2 { class: "dashboard-section-title",
                    {shell.t_args(
                        "dashboard",
                        "favorite.favoriteDags",
                        &airflow_ui_i18n::TranslateArgs::new().count(10.0),
                    )}
                }
            }
            if dags.is_empty() {
                p { class: "dashboard-favorites-empty",
                    "{shell.t(\"dashboard\", \"favorite.noFavoriteDags\")}"
                }
            } else {
                div { class: "dashboard-favorite-cards",
                    for dag in dags {
                        FavoriteDagCard {
                            key: "{dag.dag_id}",
                            dag_id: dag.dag_id.clone(),
                            dag_name: dag.dag_display_name.clone(),
                            latest_runs: dag.latest_dag_runs.clone(),
                        }
                    }
                }
            }
        }
    }
}

#[component]
fn FavoriteDagCard(dag_id: String, dag_name: String, latest_runs: Vec<DagRunLight>) -> Element {
    let shell = use_shell();
    rsx! {
        div { class: "dashboard-favorite-card",
            if latest_runs.is_empty() {
                p { class: "dashboard-favorite-no-runs",
                    "{shell.t(\"dashboard\", \"favorite.noDagRuns\")}"
                }
            } else {
                RecentRuns { latest_runs }
            }
            a { class: "dashboard-favorite-link", href: airflow_ui_api::with_base(format!("/dags/{dag_id}")),
                p { "{dag_name}" }
            }
        }
    }
}

/// The `RecentRuns.tsx` bar strip: newest first (row-reverse), each bar scaled by duration with a
/// 12 px floor.
#[component]
fn RecentRuns(latest_runs: Vec<DagRunLight>) -> Element {
    let shell = use_shell();
    let max = latest_runs
        .iter()
        .map(|run| run.duration.unwrap_or(0.0))
        .fold(0.0_f64, f64::max);
    rsx! {
        div { class: "dashboard-recent-runs",
            for run in latest_runs {
                {
                    let height = run
                        .duration
                        .map(|duration| (duration / max.max(1.0)) * 65.0)
                        .unwrap_or(1.0)
                        .max(12.0);
                    let state = TaskState::from_api(&run.state);
                    let palette = state.map_or(Palette::None, TaskState::palette);
                    let title = format!(
                        "{}: {}\n{}: {}\n{}: {}",
                        shell.t("common", "state"),
                        shell.t("common", &format!("states.{}", run.state)),
                        shell.t("common", "dagRun.runAfter"),
                        run.run_after,
                        shell.t("common", "duration"),
                        render_duration(run.duration, &shell.language()).unwrap_or_default(),
                    );
                    rsx! {
                        a {
                            class: "dashboard-recent-run",
                            "data-testid": "recent-run",
                            href: airflow_ui_api::with_base(format!("/dags/{}/runs/{}/", run.dag_id, run.run_id)),
                            title: "{title}",
                            style: "height:{height}px;background:var(--chakra-colors-{palette.as_str()}-solid)",
                            StateIcon { state }
                        }
                    }
                }
            }
        }
    }
}
