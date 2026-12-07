//! The page's preset-filter menu backed by `localStorage`.
//!
//! Source: `components/PresetFiltersMenu.tsx` and the kit's pure `filters::presets` helpers.
//! The menu renders in both list pages after the filter reset, matching the React layout.

use airflow_ui_api::QueryParams;
use airflow_ui_kit::filters::presets::{delete_preset, save_preset, toggle_default};
#[cfg(all(feature = "web", target_arch = "wasm32"))]
use airflow_ui_kit::filters::presets::{
    load_default_preset, load_presets, store_default_preset, store_presets,
};
use airflow_ui_kit::{PresetFilter, PresetFiltersMenu};
use dioxus::prelude::*;

use super::filters::preset_labels;
use crate::shell::use_shell;

#[component]
pub(crate) fn RunsPresetMenu(
    path: String,
    current: QueryParams,
    on_apply: EventHandler<PresetFilter>,
) -> Element {
    let shell = use_shell();
    let mut presets = use_signal(Vec::<PresetFilter>::new);
    let mut default = use_signal(|| None::<String>);

    #[cfg(all(feature = "web", target_arch = "wasm32"))]
    use_effect({
        let path = path.clone();
        move || {
            let mut storage = BrowserStorage;
            presets.set(load_presets(&storage, &path));
            default.set(load_default_preset(&storage, &path));
            let _ = &mut storage;
        }
    });

    let labels = preset_labels(&shell);
    #[cfg(all(feature = "web", target_arch = "wasm32"))]
    let save_path = path.clone();
    #[cfg(all(feature = "web", target_arch = "wasm32"))]
    let delete_path = path.clone();
    #[cfg(all(feature = "web", target_arch = "wasm32"))]
    let default_path = path.clone();
    rsx! {
        PresetFiltersMenu {
            presets: presets(),
            default_preset: default(),
            current,
            labels,
            on_save: move |preset: PresetFilter| {
                let mut next = presets();
                let saved = save_preset(&mut next, &preset.name, &preset.params());
                let _ = saved;
                presets.set(next.clone());
                #[cfg(all(feature = "web", target_arch = "wasm32"))]
                {
                    let mut storage = BrowserStorage;
                    store_presets(&mut storage, &save_path, &next);
                }
            },
            on_apply: move |preset: PresetFilter| on_apply.call(preset),
            on_delete: move |name: String| {
                let mut next = presets();
                let next_default = delete_preset(&mut next, default().as_deref(), &name);
                presets.set(next.clone());
                default.set(next_default.clone());
                #[cfg(all(feature = "web", target_arch = "wasm32"))]
                {
                    let mut storage = BrowserStorage;
                    store_presets(&mut storage, &delete_path, &next);
                    store_default_preset(&mut storage, &delete_path, next_default.as_deref());
                }
            },
            on_toggle_default: move |name: String| {
                let next = toggle_default(default().as_deref(), &name);
                default.set(next.clone());
                #[cfg(all(feature = "web", target_arch = "wasm32"))]
                {
                    let mut storage = BrowserStorage;
                    store_default_preset(&mut storage, &default_path, next.as_deref());
                }
            },
        }
    }
}

#[cfg(all(feature = "web", target_arch = "wasm32"))]
struct BrowserStorage;

#[cfg(all(feature = "web", target_arch = "wasm32"))]
impl airflow_ui_api::LocalStorage for BrowserStorage {
    fn get(&self, key: &str) -> Option<String> {
        web_sys::window()?
            .local_storage()
            .ok()
            .flatten()?
            .get_item(key)
            .ok()
            .flatten()
    }

    fn set(&mut self, key: &str, value: &str) {
        if let Some(storage) =
            web_sys::window().and_then(|window| window.local_storage().ok().flatten())
        {
            let _ = storage.set_item(key, value);
        }
    }

    fn remove(&mut self, key: &str) {
        if let Some(storage) =
            web_sys::window().and_then(|window| window.local_storage().ok().flatten())
        {
            let _ = storage.remove_item(key);
        }
    }
}
