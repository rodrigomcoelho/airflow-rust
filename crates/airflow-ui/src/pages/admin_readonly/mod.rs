//! Read-only admin pages (RT-27): `/configs`, `/plugins`, `/providers` and `/jobs`.
//!
//! Ports `pages/Configs/Configs.tsx`, `pages/Plugins.tsx`, `pages/Providers.tsx` and
//! `pages/Jobs.tsx` of Apache Airflow 3.4.0. The pages share the DataTable configuration and the
//! URL-backed pagination helpers in [`query`]; plugin/provider/config metadata is Python-defined
//! and comes from the metadata child, while jobs are native SQL (`airflow_api_core::jobs`).

pub(crate) const ADMIN_CSS: &str = include_str!("admin_readonly.css");

mod configs;
mod jobs;
mod plugins;
mod providers;
mod query;
mod server;

pub(crate) use configs::ConfigsPage;
pub(crate) use jobs::JobsPage;
pub(crate) use plugins::PluginsPage;
pub(crate) use providers::ProvidersPage;
