//! Query keys keyed by operation plus parameters.
//!
//! The generated TanStack client names each query after its OpenAPI operation and passes the
//! parameters as the second element, e.g. `[usePoolServiceGetPoolsKey, { limit, offset, ... }]`
//! (`openapi-gen/queries/common.ts:910-917`). A key is therefore an operation name plus the
//! canonical form of its parameter list, so `(offset, limit)` and `(limit, offset)` are the same
//! cache entry and the whole page of an operation can be invalidated by its operation name
//! (`queryClient.invalidateQueries({ queryKey: [usePoolServiceGetPoolsKey] })` in
//! `queries/useAddPool.ts:31-35`).
//!
//! Parameter order is normalised at construction, like the object literal in the generated key:
//! two calls that pass the same values in a different order must hit the same entry.

use std::fmt;

use serde::{Deserialize, Serialize};

/// The identity of a query: an operation name and its parameters.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct QueryKey {
    endpoint: String,
    #[serde(default)]
    params: Vec<(String, String)>,
}

impl QueryKey {
    /// A key with no parameters.
    pub fn new(endpoint: impl Into<String>) -> Self {
        Self {
            endpoint: endpoint.into(),
            params: Vec::new(),
        }
    }

    /// Adds one parameter, keeping the list canonical.
    #[must_use]
    pub fn param(mut self, name: &str, value: impl ToString) -> Self {
        self.params.push((name.to_string(), value.to_string()));
        self.sort_params();
        self
    }

    /// Adds a parameter when it has a value; the generated client omits `undefined` params.
    #[must_use]
    pub fn param_opt(self, name: &str, value: Option<impl ToString>) -> Self {
        match value {
            Some(value) => self.param(name, value),
            None => self,
        }
    }

    /// Adds every pair, keeping repeated keys (`tags`, `teams`, `owners`) in the canonical list.
    #[must_use]
    pub fn params(mut self, params: impl IntoIterator<Item = (String, String)>) -> Self {
        self.params.extend(params);
        self.sort_params();
        self
    }

    fn sort_params(&mut self) {
        self.params.sort();
    }

    /// The operation name, used by [`crate::data::QueryClient::invalidate`].
    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }

    /// The canonical parameter list.
    pub fn param_pairs(&self) -> &[(String, String)] {
        &self.params
    }

    /// A stable URL-shaped identity for logs and the 403 blocklist.
    ///
    /// The upstream blocklist stores `error.config.url` (method excluded) in
    /// `src/main.tsx:57-70`, so method is deliberately not part of this identity either.
    pub fn url(&self) -> String {
        if self.params.is_empty() {
            return self.endpoint.clone();
        }
        let query = form_urlencoded::Serializer::new(String::new())
            .extend_pairs(self.params.iter().map(|(name, value)| (name, value)))
            .finish();
        format!("{}?{}", self.endpoint, query)
    }
}

impl fmt::Display for QueryKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.url())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parameter_order_does_not_split_the_cache() {
        let one = QueryKey::new("PoolServiceGetPools")
            .param("limit", 50)
            .param("offset", 0)
            .param("order_by", "name");
        let other = QueryKey::new("PoolServiceGetPools")
            .param("order_by", "name")
            .param("offset", 0)
            .param("limit", 50);
        assert_eq!(one, other);
    }

    #[test]
    fn repeated_parameters_are_kept() {
        let key = QueryKey::new("DagServiceGetDagsUi")
            .param("tag", "b")
            .param("tag", "a");
        assert_eq!(
            key.param_pairs(),
            [
                ("tag".to_string(), "a".to_string()),
                ("tag".to_string(), "b".to_string())
            ]
        );
        assert_eq!(key.url(), "DagServiceGetDagsUi?tag=a&tag=b");
    }

    #[test]
    fn optional_parameters_are_omitted() {
        let key = QueryKey::new("VariableServiceGetVariables")
            .param_opt("limit", Some(10))
            .param_opt("offset", None::<i32>);
        assert_eq!(key.param_pairs(), [("limit".to_string(), "10".to_string())]);
    }

    #[test]
    fn the_url_encodes_values() {
        let key = QueryKey::new("DagServiceGetDagsUi").param("dag_id_pattern", "a b&c");
        assert_eq!(key.url(), "DagServiceGetDagsUi?dag_id_pattern=a+b%26c");
    }

    #[test]
    fn keys_round_trip_through_serde() {
        let key = QueryKey::new("PoolServiceGetPools").param("limit", 50);
        let json = serde_json::to_string(&key).unwrap();
        assert_eq!(serde_json::from_str::<QueryKey>(&json).unwrap(), key);
    }
}
