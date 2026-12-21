//! FND-05 `shell`: `BaseLayout`, the sidebar nav, `DagsLayout`, the error page and the nav modals.
//!
//! The app root calls [`provide_shell`] once; the router layout is [`BaseLayout`], which renders
//! [`Nav`] and the page outlet. Pages use [`DagsLayout`] for the shared Dag Runs / Task Instances
//! sub-nav, and [`ErrorPage`] is the catch-all surface.
//!
//! The upstream sources are `airflow-core/src/airflow/ui/src/layouts/BaseLayout.tsx`,
//! `layouts/Nav/**`, `layouts/DagsLayout.tsx`, `layouts/Details/NavTabs.tsx` and
//! `pages/Error.tsx` (Apache Airflow 3.4.0).

pub mod context;
pub mod dags_search;
pub mod error_page;
pub mod icons;
pub mod labels;
pub mod layout;
pub mod modals;
pub mod model;
pub mod nav;
pub mod preferences;
mod toaster;

pub use context::{ShellContext, provide_shell, provide_shell_with, use_shell};
pub use dags_search::{
    DagsListSearch, dags_href, dags_list_search_from_query, is_dags_list_path, persist_dags_search,
    provide_dags_list_search, remembered_dags_href, stored_dags_search, try_dags_list_search,
};
pub use error_page::{ErrorPage, RouteError};
pub use labels::{filter_bar_labels, table_labels};
pub use layout::{BaseLayout, BasePluginSlot, DagsLayout, DagsLayoutView, DagsNav};
pub use modals::{
    GeneratedToken, LanguageModal, LanguageSelector, LogoutModal, TimezoneModal, TimezoneSelector,
    TokenGenerationModal, TokenKind,
};
pub use model::{
    CurrentUser, ExtraMenuItem, NavItem, ShellData, admin_links, browse_links, docs_links,
    group_plugin_items, is_active, security_items,
};
pub use nav::Nav;
pub use preferences::{Bootstrap, ColorMode, ThemePreference, bootstrap};
pub(crate) use toaster::{ShellToaster, ShellToasterViewport, use_toaster};

#[cfg(test)]
mod tests;
