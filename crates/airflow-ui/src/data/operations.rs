//! The operations the data layer keys by.
//!
//! Names match the generated TanStack key constants, so invalidation and cache keys read the same
//! as the upstream pages: `usePoolServiceGetPoolsKey` is `"PoolServiceGetPools"`
//! (`openapi-gen/queries/common.ts:368,910,1036`).

use crate::data::key::QueryKey;

pub const CONFIG: &str = "ConfigServiceGetConfigs";
pub const POOL_LIST: &str = "PoolServiceGetPools";
pub const VARIABLE_LIST: &str = "VariableServiceGetVariables";

/// `useConfigServiceGetConfigsKey` (`queries/useConfig.tsx:18-24`).
pub fn config_key() -> QueryKey {
    QueryKey::new(CONFIG)
}

/// `usePoolServiceGetPoolsKey` with no filters; pages add their table parameters once the native
/// BFF applies them (RT-26).
pub fn pool_list_key() -> QueryKey {
    QueryKey::new(POOL_LIST)
}

/// `useVariableServiceGetVariablesKey` with no filters; pages add their table parameters once the
/// native BFF applies them (RT-25).
pub fn variable_list_key() -> QueryKey {
    QueryKey::new(VARIABLE_LIST)
}
