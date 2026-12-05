//! Page-scoped preset filters stored in localStorage.
//!
//! Ported from `src/components/PresetFiltersMenu.tsx`: a preset is a name plus
//! the page's query string with pagination removed; the search is normalized
//! (sorted by key) for duplicate detection. Storage keys and their
//! `usehooks-ts` JSON encoding come from `airflow-ui-api::storage`.

use airflow_ui_api::storage::{LocalStorage, preset_filters_default_key, preset_filters_key};
use airflow_ui_api::{QueryKey, QueryParams};
use serde::{Deserialize, Serialize};

/// One saved filter set.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PresetFilter {
    pub name: String,
    pub search: String,
}

impl PresetFilter {
    pub fn new(name: impl Into<String>, search: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            search: search.into(),
        }
    }

    /// The preset's query string as URL params.
    pub fn params(&self) -> QueryParams {
        QueryParams::parse(&self.search)
    }
}

/// Why a save did not happen, or that it did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PresetSave {
    Saved,
    EmptyName,
    NothingToSave,
    /// The name is new but the search already exists under another name.
    Duplicate(String),
}

/// `normalizeSearch`: parse, sort by key with a stable sort (JS
/// `URLSearchParams.sort`), and serialize again.
pub fn normalize_search(search: &str) -> String {
    let params = QueryParams::parse(search);
    let mut pairs: Vec<(String, String)> = params
        .iter()
        .map(|(key, value)| (key.to_string(), value.to_string()))
        .collect();
    pairs.sort_by(|left, right| left.0.cmp(&right.0));
    let mut sorted = QueryParams::new();
    for (key, value) in pairs {
        sorted.append_raw(&key, value);
    }
    sorted.to_query_string()
}

/// The query a preset saves: everything except pagination.
pub fn preset_search(params: &QueryParams) -> String {
    let mut params = params.clone();
    params.remove(QueryKey::Offset);
    params.remove(QueryKey::Cursor);
    params.to_query_string()
}

/// True when any non-pagination param exists, which is what makes a preset
/// meaningful.
pub fn has_preset_to_save(params: &QueryParams) -> bool {
    params
        .iter()
        .any(|(key, _)| key != QueryKey::Offset.as_str() && key != QueryKey::Cursor.as_str())
}

/// The preset whose normalized search equals the current one.
pub fn duplicate_preset<'a>(
    presets: &'a [PresetFilter],
    params: &QueryParams,
) -> Option<&'a PresetFilter> {
    let current = normalize_search(&preset_search(params));
    presets
        .iter()
        .find(|preset| normalize_search(&preset.search) == current)
}

/// `handleSave`: trimmed names, no empty searches, no duplicates. Saving an
/// existing name replaces its search in place.
pub fn save_preset(
    presets: &mut Vec<PresetFilter>,
    name: &str,
    params: &QueryParams,
) -> PresetSave {
    let name = name.trim();
    if name.is_empty() {
        return PresetSave::EmptyName;
    }
    if !has_preset_to_save(params) {
        return PresetSave::NothingToSave;
    }
    if let Some(duplicate) = duplicate_preset(presets, params) {
        return PresetSave::Duplicate(duplicate.name.clone());
    }

    let search = preset_search(params);
    match presets.iter_mut().find(|preset| preset.name == name) {
        Some(preset) => preset.search = search,
        None => presets.push(PresetFilter::new(name, search)),
    }
    PresetSave::Saved
}

/// The preset applied by the "default preset" landing rule: the default must
/// exist and the current URL must carry nothing but pagination.
pub fn default_preset_on_landing<'a>(
    presets: &'a [PresetFilter],
    default_name: Option<&str>,
    current: &QueryParams,
) -> Option<&'a PresetFilter> {
    let name = default_name?;
    let preset = presets.iter().find(|preset| preset.name == name)?;
    if has_preset_to_save(current) {
        return None;
    }
    Some(preset)
}

/// Pinning toggles: pinning the pinned preset unpins it.
pub fn toggle_default(current: Option<&str>, name: &str) -> Option<String> {
    match current {
        Some(current) if current == name => None,
        _ => Some(name.to_string()),
    }
}

/// Delete a preset and unpin it when it was the default.
pub fn delete_preset(
    presets: &mut Vec<PresetFilter>,
    default_name: Option<&str>,
    name: &str,
) -> Option<String> {
    presets.retain(|preset| preset.name != name);
    default_name
        .filter(|default| *default != name)
        .map(str::to_string)
}

/// `useLocalStorage<Array<PresetFilter>>(presetFiltersKey(path), [])`.
pub fn load_presets(storage: &impl LocalStorage, pathname: &str) -> Vec<PresetFilter> {
    storage
        .get(&preset_filters_key(pathname))
        .and_then(|raw| serde_json::from_str(&raw).ok())
        .unwrap_or_default()
}

pub fn store_presets(storage: &mut impl LocalStorage, pathname: &str, presets: &[PresetFilter]) {
    if let Ok(encoded) = serde_json::to_string(presets) {
        storage.set(&preset_filters_key(pathname), &encoded);
    }
}

/// `useLocalStorage<string | null>(presetFiltersDefaultKey(path), null)`.
pub fn load_default_preset(storage: &impl LocalStorage, pathname: &str) -> Option<String> {
    storage
        .get(&preset_filters_default_key(pathname))
        .and_then(|raw| serde_json::from_str(&raw).ok())
        .flatten()
}

pub fn store_default_preset(storage: &mut impl LocalStorage, pathname: &str, name: Option<&str>) {
    if let Ok(encoded) = serde_json::to_string(&name) {
        storage.set(&preset_filters_default_key(pathname), &encoded);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use airflow_ui_api::storage::MemoryStorage;

    #[test]
    fn normalize_sorts_by_key_and_keeps_repeated_values() {
        assert_eq!(
            normalize_search("tags=b&dag_id=x&tags=a&offset=1"),
            "dag_id=x&offset=1&tags=b&tags=a"
        );
    }

    #[test]
    fn preset_search_drops_pagination_only() {
        let params = QueryParams::parse("dag_id=x&offset=2&cursor=c&tags=a");
        assert_eq!(preset_search(&params), "dag_id=x&tags=a");
        assert!(!has_preset_to_save(&QueryParams::parse(
            "offset=2&cursor=c"
        )));
        assert!(has_preset_to_save(&params));
    }

    #[test]
    fn save_rejects_empty_names_empty_searches_and_duplicates() {
        let mut presets = Vec::new();
        let params = QueryParams::parse("dag_id=x");
        assert_eq!(
            save_preset(&mut presets, "  ", &params),
            PresetSave::EmptyName
        );
        assert_eq!(
            save_preset(&mut presets, "x", &QueryParams::new()),
            PresetSave::NothingToSave
        );
        assert_eq!(
            save_preset(&mut presets, " mine ", &params),
            PresetSave::Saved
        );
        assert_eq!(presets, [PresetFilter::new("mine", "dag_id=x")]);
        assert_eq!(
            save_preset(&mut presets, "other", &QueryParams::parse("dag_id=x")),
            PresetSave::Duplicate("mine".to_string())
        );
    }

    #[test]
    fn saving_an_existing_name_replaces_its_search() {
        let mut presets = vec![PresetFilter::new("mine", "dag_id=old")];
        assert_eq!(
            save_preset(&mut presets, "mine", &QueryParams::parse("dag_id=new")),
            PresetSave::Saved
        );
        assert_eq!(presets, [PresetFilter::new("mine", "dag_id=new")]);
    }

    #[test]
    fn duplicate_detection_ignores_param_order() {
        let presets = vec![PresetFilter::new("mine", "tags=a&dag_id=x")];
        assert!(duplicate_preset(&presets, &QueryParams::parse("dag_id=x&tags=a")).is_some());
        assert!(duplicate_preset(&presets, &QueryParams::parse("tags=a")).is_none());
    }

    #[test]
    fn default_restore_waits_for_a_filterless_landing() {
        let presets = vec![PresetFilter::new("mine", "dag_id=x")];
        assert_eq!(
            default_preset_on_landing(&presets, Some("mine"), &QueryParams::parse("offset=2")),
            Some(&presets[0])
        );
        assert_eq!(
            default_preset_on_landing(&presets, Some("mine"), &QueryParams::parse("dag_id=y")),
            None
        );
        assert_eq!(
            default_preset_on_landing(&presets, Some("missing"), &QueryParams::new()),
            None
        );
    }

    #[test]
    fn pinning_and_deleting_keep_the_default_consistent() {
        assert_eq!(toggle_default(None, "mine"), Some("mine".to_string()));
        assert_eq!(toggle_default(Some("mine"), "mine"), None);
        assert_eq!(
            toggle_default(Some("other"), "mine"),
            Some("mine".to_string())
        );

        let mut presets = vec![PresetFilter::new("mine", "a=1")];
        assert_eq!(delete_preset(&mut presets, Some("mine"), "mine"), None);
        assert!(presets.is_empty());
    }

    #[test]
    fn storage_round_trips_json_and_ignores_broken_values() {
        let mut storage = MemoryStorage::new();
        assert_eq!(load_presets(&storage, "/dags"), Vec::new());
        assert_eq!(load_default_preset(&storage, "/dags"), None);

        let presets = vec![PresetFilter::new("mine", "dag_id=x")];
        store_presets(&mut storage, "/dags", &presets);
        store_default_preset(&mut storage, "/dags", Some("mine"));

        assert_eq!(
            storage.get("dags-preset-filters").as_deref(),
            Some(r#"[{"name":"mine","search":"dag_id=x"}]"#)
        );
        assert_eq!(
            storage.get("dags-preset-filters-default").as_deref(),
            Some("\"mine\"")
        );
        assert_eq!(load_presets(&storage, "/dags"), presets);
        assert_eq!(
            load_default_preset(&storage, "/dags"),
            Some("mine".to_string())
        );

        storage.insert("dags-preset-filters", "not json");
        storage.insert("dags-preset-filters-default", "null");
        assert_eq!(load_presets(&storage, "/dags"), Vec::new());
        assert_eq!(load_default_preset(&storage, "/dags"), None);
    }
}
