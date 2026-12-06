//! Preset filters menu.
//!
//! Source: `src/components/PresetFiltersMenu.tsx`. A preset is a name plus the
//! page's non-pagination query; the menu saves, applies, pins (default) and
//! deletes them. Storage and the landing restore are pure functions in
//! [`super::presets`]; this component only renders and reports intent so the
//! page can write localStorage and the URL.

use dioxus::prelude::*;

use airflow_ui_api::QueryParams;

use crate::components::ConfirmationModal;

use super::icons;
use super::labels::PresetLabels;
use super::presets::{PresetFilter, duplicate_preset, has_preset_to_save, preset_search};

/// The preset filters popover.
#[component]
pub fn PresetFiltersMenu(
    #[props(default)] presets: Vec<PresetFilter>,
    #[props(default)] default_preset: Option<String>,
    /// The page's current URL query, used to build and validate a preset.
    #[props(default)]
    current: QueryParams,
    #[props(default)] labels: PresetLabels,
    #[props(default)] on_save: Option<EventHandler<PresetFilter>>,
    #[props(default)] on_apply: Option<EventHandler<PresetFilter>>,
    #[props(default)] on_delete: Option<EventHandler<String>>,
    #[props(default)] on_toggle_default: Option<EventHandler<String>>,
) -> Element {
    let mut open = use_signal(|| false);
    let mut name = use_signal(String::new);
    let mut pending_delete = use_signal(|| None::<String>);

    let search = preset_search(&current);
    let can_save = has_preset_to_save(&current);
    let duplicate = duplicate_preset(&presets, &current);
    let save_disabled = !can_save || name().trim().is_empty() || duplicate.is_some();
    let hint = if !can_save {
        Some(labels.nothing_to_save.clone())
    } else {
        duplicate
            .as_ref()
            .map(|preset| labels.duplicate_for(&preset.name))
    };

    rsx! {
        div { class: "airflow-filter-preset",
            details {
                open: open(),
                summary {
                    "data-testid": "preset-filters-button",
                    onclick: move |event| {
                        event.prevent_default();
                        open.set(!open());
                    },
                    {icons::bookmark(Some(16))}
                    "{labels.title}"
                }
                if open() {
                div { class: "airflow-filter-preset-menu",
                    div { class: "airflow-filter-preset-heading",
                        span { "{labels.title}" }
                        span {
                            title: format!("{}\n{}\n{}", labels.save_info, labels.default_info, labels.storage_info),
                            {icons::info(Some(14))}
                        }
                    }
                    div { class: "airflow-filter-preset-form",
                        input {
                            r#type: "text",
                            "data-testid": "preset-filter-name",
                            placeholder: labels.name_placeholder.clone(),
                            value: name(),
                            oninput: move |event| name.set(event.value()),
                            onkeydown: {
                                let search = search.clone();
                                move |event| {
                                    if event.key() == Key::Enter {
                                        save_preset_name(name(), &search, save_disabled, on_save);
                                        if !save_disabled {
                                            name.set(String::new());
                                        }
                                    }
                                }
                            },
                        }
                        button {
                            r#type: "button",
                            class: "airflow-filter-preset-save",
                            "data-testid": "preset-filter-save",
                            disabled: save_disabled,
                            title: hint.clone().unwrap_or_default(),
                            onclick: {
                                let search = search.clone();
                                move |_| {
                                    save_preset_name(name(), &search, save_disabled, on_save);
                                    if !save_disabled {
                                        name.set(String::new());
                                    }
                                }
                            },
                            "{labels.save}"
                        }
                    }
                    if let Some(hint) = hint.clone() {
                        div { class: "airflow-filter-preset-hint", "{hint}" }
                    }
                    if presets.is_empty() {
                        div { class: "airflow-filter-preset-hint", "{labels.empty}" }
                    } else {
                        for preset in presets {
                            {
                                let preset_name = preset.name.clone();
                                let apply_preset = preset.clone();
                                let is_default = default_preset.as_deref() == Some(preset.name.as_str());
                                let pin_label = if is_default { labels.unset_default.clone() } else { labels.set_default.clone() };
                                let name_for_toggle = preset.name.clone();
                                let name_for_delete = preset.name.clone();
                                rsx! {
                                    div { class: "airflow-filter-preset-row",
                                        button {
                                            r#type: "button",
                                            class: "airflow-filter-preset-apply",
                                            onclick: move |_| {
                                                if let Some(handler) = on_apply {
                                                    handler.call(apply_preset.clone());
                                                }
                                                open.set(false);
                                            },
                                            "{preset_name}"
                                        }
                                        button {
                                            r#type: "button",
                                            "data-icon-button": "",
                                            "aria-label": pin_label.clone(),
                                            "aria-pressed": if is_default { "true" } else { "false" },
                                            title: pin_label,
                                            onclick: move |_| {
                                                if let Some(handler) = on_toggle_default {
                                                    handler.call(name_for_toggle.clone());
                                                }
                                            },
                                            {icons::pin(Some(14), is_default)}
                                        }
                                        button {
                                            r#type: "button",
                                            "data-icon-button": "",
                                            "aria-label": "Delete preset filter",
                                            title: "Delete preset filter",
                                            onclick: move |_| pending_delete.set(Some(name_for_delete.clone())),
                                            {icons::trash(Some(14))}
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                }

            }
        }

        ConfirmationModal {
            open: pending_delete().is_some(),
            header: labels.delete_title.clone(),
            confirm_label: labels.delete.clone(),
            cancel_label: labels.cancel.clone(),
            on_open_change: move |is_open: bool| {
                if !is_open {
                    pending_delete.set(None);
                }
            },
            on_confirm: move |_: ()| {
                if let Some(name) = pending_delete()
                    && let Some(handler) = on_delete
                {
                    handler.call(name);
                }
                pending_delete.set(None);
            },
            p { "{labels.delete_warning}" }
        }
    }
}

fn save_preset_name(
    name: String,
    search: &str,
    save_disabled: bool,
    on_save: Option<EventHandler<PresetFilter>>,
) {
    if save_disabled {
        return;
    }
    if let Some(handler) = on_save {
        handler.call(PresetFilter::new(name.trim(), search.to_string()));
    }
}
