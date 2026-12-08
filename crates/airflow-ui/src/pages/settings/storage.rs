//! The browser store of the settings page.
//!
//! Upstream reads every preference with `useLocalStorage` after mount and JSON-encodes it
//! (`hooks/useUserSettings.ts`). [`airflow_ui_api::storage`] owns the keys, the defaults and the
//! encoding; this module only adds the browser surface and the no-op server twin, so SSR always
//! renders the documented defaults and the first client effect applies the saved values.

use airflow_ui_api::storage::DynamicDefaults;
use airflow_ui_api::{MemoryStorage, StorageKey, UserSettings};

/// The defaults the reference renders before `localStorage` is read.
pub(super) fn defaults() -> UserSettings {
    UserSettings::load(&MemoryStorage::new(), DynamicDefaults::new("UTC", false))
}

/// The browser's saved settings, or `None` where there is no browser.
#[cfg(all(feature = "web", target_arch = "wasm32"))]
pub(super) fn load() -> Option<UserSettings> {
    let storage = BrowserStorage;
    Some(UserSettings::load(
        &storage,
        DynamicDefaults::new("UTC", false),
    ))
}

/// Persists one key exactly like `useLocalStorage`'s setter; a no-op outside the browser.
pub(super) fn persist<T: serde::Serialize>(key: StorageKey, value: &T) {
    #[cfg(all(feature = "web", target_arch = "wasm32"))]
    {
        let mut storage = BrowserStorage;
        let _ = airflow_ui_api::storage::write(&mut storage, key, value);
    }
    #[cfg(not(all(feature = "web", target_arch = "wasm32")))]
    {
        let _ = (key, value);
    }
}

#[cfg(all(feature = "web", target_arch = "wasm32"))]
use airflow_ui_api::LocalStorage;

#[cfg(all(feature = "web", target_arch = "wasm32"))]
struct BrowserStorage;

#[cfg(all(feature = "web", target_arch = "wasm32"))]
impl LocalStorage for BrowserStorage {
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
