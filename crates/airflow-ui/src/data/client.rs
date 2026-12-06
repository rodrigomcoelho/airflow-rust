//! The query cache: a TanStack-Query-shaped store keyed by [`QueryKey`].
//!
//! Sources:
//! - `airflow-core/src/airflow/ui/src/queryClient.ts:18-64`: 5 minute `staleTime`,
//!   `refetchOnMount: true`, `refetchOnWindowFocus: false`, the retry predicate, and 403 toasts
//!   on mutations.
//! - `airflow-core/src/airflow/ui/src/main.tsx:57-99`: the 401 redirect and the 403 URL blocklist.
//! - `airflow-core/src/airflow/ui/src/queries/useAddPool.ts:31-35`: invalidation by operation.
//!
//! The store is explicitly per app (and therefore per SSR request, because the app component is
//! rendered once per request): it contains user-scoped data, and a process-wide cache would leak
//! one user's rows into another's HTML. `App` provides one `QueryClient`; a test renders its own
//! probe with its own provider.
//!
//! Entries are type-erased so one cache can hold every DTO. The key names the operation; reading
//! a key as a different `T` is a programming error and panics instead of returning wrong data.
//!
//! `shortcut: two components that mount the same missing key at the same instant fetch twice;
//! in-flight request sharing, <add when a page mounts duplicate observers>`

use std::any::Any;
use std::cell::{Cell, RefCell};
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::rc::Rc;
use std::time::Duration;

use chrono::Utc;

use dioxus::prelude::*;
use serde::{Deserialize, Serialize};

use crate::data::error::QueryError;
#[cfg(all(feature = "web", target_arch = "wasm32"))]
use crate::data::error::login_redirect_url;
use crate::data::key::QueryKey;

/// `staleTime: 5 * 60 * 1000` (`queryClient.ts:55`).
pub const DEFAULT_STALE_TIME: Duration = Duration::from_secs(5 * 60);
/// `RETRY_COUNT` (`queryClient.ts:27`).
pub const DEFAULT_RETRY_ATTEMPTS: u32 = 3;

/// The three states TanStack exposes to renderers.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum QueryStatus {
    Pending,
    Error,
    Success,
}

/// What a component renders for one query.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct QueryResult<T> {
    /// The key this state belongs to; a key change can leave a resource holding the previous key.
    pub key: QueryKey,
    pub data: Option<T>,
    pub error: Option<QueryError>,
    /// A request for this key is running now (including a background poll or refetch).
    pub is_fetching: bool,
    /// `data` comes from the previous key (`placeholderData: (prev) => prev`).
    pub is_placeholder_data: bool,
}

impl<T> QueryResult<T> {
    pub fn idle(key: QueryKey) -> Self {
        Self {
            key,
            data: None,
            error: None,
            is_fetching: false,
            is_placeholder_data: false,
        }
    }

    pub fn success(key: QueryKey, data: T) -> Self {
        Self {
            key,
            data: Some(data),
            error: None,
            is_fetching: false,
            is_placeholder_data: false,
        }
    }

    pub fn failure(key: QueryKey, error: QueryError) -> Self {
        Self {
            key,
            data: None,
            error: Some(error),
            is_fetching: false,
            is_placeholder_data: false,
        }
    }

    /// `isLoading`: pending and fetching, with no data yet (`queryClient` semantics).
    pub fn is_loading(&self) -> bool {
        self.data.is_none() && self.error.is_none() && self.is_fetching
    }

    pub fn status(&self) -> QueryStatus {
        if self.error.is_some() {
            QueryStatus::Error
        } else if self.data.is_some() {
            QueryStatus::Success
        } else {
            QueryStatus::Pending
        }
    }

    pub fn data(&self) -> Option<&T> {
        self.data.as_ref()
    }

    pub fn error(&self) -> Option<&QueryError> {
        self.error.as_ref()
    }
}

/// The retry policy. The client matches TanStack's default (three attempts, exponential backoff
/// starting at 1 s); the server build does not retry so an SSR request fails fast.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RetryPolicy {
    pub attempts: u32,
    pub base_delay: Duration,
    pub max_delay: Duration,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            attempts: if cfg!(all(feature = "web", target_arch = "wasm32")) {
                DEFAULT_RETRY_ATTEMPTS
            } else {
                0
            },
            base_delay: Duration::from_secs(1),
            max_delay: Duration::from_secs(30),
        }
    }
}

impl RetryPolicy {
    /// TanStack's `Math.min(1000 * 2 ** attemptIndex, 30000)` (`queryClient.ts:34`).
    fn delay(&self, attempt: u32) -> Duration {
        let factor = 1u32 << attempt.min(16);
        (self.base_delay * factor).min(self.max_delay)
    }
}

/// Everything [`QueryClient::fetch`] needs beyond the key and the fetcher.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FetchOptions {
    pub stale_time: Duration,
    pub retry: RetryPolicy,
}

impl Default for FetchOptions {
    fn default() -> Self {
        Self {
            stale_time: DEFAULT_STALE_TIME,
            retry: RetryPolicy::default(),
        }
    }
}

struct CacheEntry {
    value: Rc<dyn Any>,
    updated_at: i64,
    /// Set by [`QueryClient::invalidate`]; a stale entry is served while it is refetched.
    stale: bool,
}

/// The non-reactive half of the cache. It has no Dioxus dependency, so its rules are unit tested
/// without a renderer.
///
/// shortcut: entries live for the tab (or one SSR request); TanStack's `gcTime` eviction is not
/// ported. Add a sweep when a filter-heavy page (Dags/Grid) makes the key count grow.
#[derive(Default)]
struct CacheStore {
    entries: HashMap<QueryKey, CacheEntry>,
    blocked: HashSet<QueryKey>,
    epochs: HashMap<String, u64>,
}

impl CacheStore {
    fn peek<T: Clone + 'static>(&self, key: &QueryKey) -> Option<T> {
        let entry = self.entries.get(key)?;
        let value = entry.value.downcast_ref::<T>().unwrap_or_else(|| {
            panic!("query cache type mismatch for {key}: expected a different T")
        });
        Some(value.clone())
    }

    fn is_fresh(&self, key: &QueryKey, stale_time: Duration) -> bool {
        // Milliseconds from chrono, not `Instant`: `Instant::now()` panics on wasm32.
        let Some(entry) = self.entries.get(key) else {
            return false;
        };
        let age = Utc::now().timestamp_millis() - entry.updated_at;
        !entry.stale && age < stale_time.as_millis() as i64
    }

    fn store<T: 'static>(&mut self, key: &QueryKey, value: T) {
        self.entries.insert(
            key.clone(),
            CacheEntry {
                value: Rc::new(value),
                updated_at: Utc::now().timestamp_millis(),
                stale: false,
            },
        );
    }

    /// Marks every entry of `endpoint` stale and advances its epoch. Returns how many entries
    /// existed; active queries refetch because they read [`CacheStore::epoch`] reactively.
    fn invalidate(&mut self, endpoint: &str) -> usize {
        let mut count = 0;
        for (key, entry) in &mut self.entries {
            if key.endpoint() == endpoint {
                entry.stale = true;
                count += 1;
            }
        }
        *self.epochs.entry(endpoint.to_string()).or_insert(0) += 1;
        count
    }

    #[cfg(test)]
    fn epoch(&self, endpoint: &str) -> u64 {
        self.epochs.get(endpoint).copied().unwrap_or_default()
    }

    fn block(&mut self, key: QueryKey) -> bool {
        self.blocked.insert(key)
    }

    fn is_blocked(&self, key: &QueryKey) -> bool {
        self.blocked.contains(key)
    }
}

/// The query client pages use. It is provided once per app (`App`) and once per test probe.
#[derive(Clone)]
pub struct QueryClient {
    store: Rc<RefCell<CacheStore>>,
    /// Bumped on every write so a component reading it re-renders with the new cache value.
    version: Signal<u64>,
    /// Reactive mirror of `CacheStore::epochs`; a `use_query` subscribes to its endpoint.
    epochs: Signal<HashMap<String, u64>>,
    /// Reactive mirror of the blocked set, for UI that wants to hide a blocked panel.
    blocked: Signal<HashSet<QueryKey>>,
    /// The single active 403 mutation toast, like `active403ToastId` (`queryClient.ts:41-64`).
    forbidden_notice: Signal<Option<QueryError>>,
    /// One redirect per session; the browser may execute several failing requests at once.
    redirecting: Rc<Cell<bool>>,
}

impl QueryClient {
    /// Creates a per-app cache. Must be called inside a component (it allocates signals).
    pub fn new() -> Self {
        Self {
            store: Rc::new(RefCell::new(CacheStore::default())),
            version: Signal::new(0),
            epochs: Signal::new(HashMap::new()),
            blocked: Signal::new(HashSet::new()),
            forbidden_notice: Signal::new(None),
            redirecting: Rc::new(Cell::new(false)),
        }
    }

    fn bump(&self) {
        let mut version = self.version;
        let next = *version.peek() + 1;
        version.set(next);
    }

    /// Reads the cache version reactively; a component using it re-renders after any write.
    pub fn version(&self) -> u64 {
        *self.version.read()
    }

    /// Seeds an entry without notifying subscribers. Used for the SSR bootstrap, which runs in
    /// the app's first render where a write would only schedule a redundant one.
    pub fn seed<T: 'static>(&self, key: &QueryKey, value: T) {
        self.store.borrow_mut().store(key, value);
    }

    /// Writes a fetched value and notifies every mounted query.
    pub fn store<T: 'static>(&self, key: &QueryKey, value: T) {
        self.store.borrow_mut().store(key, value);
        self.bump();
    }

    /// Reads an entry without subscribing. A stale entry is still returned; callers show it while
    /// the refetch runs.
    pub fn peek<T: Clone + 'static>(&self, key: &QueryKey) -> Option<T> {
        self.store.borrow().peek::<T>(key)
    }

    pub fn has_entry(&self, key: &QueryKey) -> bool {
        self.store.borrow().entries.contains_key(key)
    }

    pub fn is_fresh(&self, key: &QueryKey, stale_time: Duration) -> bool {
        self.store.borrow().is_fresh(key, stale_time)
    }

    /// Whether a 403 permission failure has already retired this request.
    pub fn is_blocked(&self, key: &QueryKey) -> bool {
        self.store.borrow().is_blocked(key)
    }

    /// Reactively reads the blocked set (for a panel that wants to say "403").
    pub fn blocked(&self) -> HashSet<QueryKey> {
        self.blocked.read().clone()
    }

    /// Adds a URL to the 403 blocklist (`src/main.tsx:57-70`).
    pub fn block(&self, key: &QueryKey) {
        let inserted = self.store.borrow_mut().block(key.clone());
        if !inserted {
            return;
        }
        let blocked = self.store.borrow().blocked.clone();
        let mut signal = self.blocked;
        signal.set(blocked);
        self.bump();
    }

    /// The invalidation epoch of an operation; reading it reactively makes a query refetch after
    /// [`Self::invalidate`] (`queryClient.invalidateQueries({ queryKey: [operationKey] })`).
    pub fn epoch(&self, endpoint: &str) -> u64 {
        self.epochs
            .read()
            .get(endpoint)
            .copied()
            .unwrap_or_default()
    }

    /// Marks every cached page of an operation stale and wakes its mounted queries.
    pub fn invalidate(&self, endpoint: &str) -> usize {
        let count = self.store.borrow_mut().invalidate(endpoint);
        let epochs = self.store.borrow().epochs.clone();
        let mut signal = self.epochs;
        signal.set(epochs);
        self.bump();
        count
    }

    /// The active 403 mutation toast, if any.
    pub fn forbidden_notice(&self) -> Option<QueryError> {
        self.forbidden_notice.read().clone()
    }

    /// Clears the 403 toast; the shell owns its dismissal timer (FND-05/FND-08).
    pub fn clear_forbidden_notice(&self) {
        let mut notice = self.forbidden_notice;
        notice.set(None);
    }

    /// The axios response interceptor for queries (`src/main.tsx:73-99`). The 403 permission
    /// failure blocks the URL, and the auth failures redirect; there is no toast for queries.
    pub fn observe_failure(&self, key: &QueryKey, error: &QueryError) {
        if error.blocks_url() {
            self.block(key);
        }
        if error.triggers_login() {
            self.redirect_to_login();
        }
    }

    /// The `MutationCache.onError` half of the interceptor (`queryClient.ts:41-64`): every 403 on
    /// a user-initiated action shows one toast, and bad credentials still redirect.
    pub fn observe_mutation_failure(&self, error: &QueryError) {
        if error.status == Some(403) && self.forbidden_notice.peek().is_none() {
            let mut notice = self.forbidden_notice;
            notice.set(Some(error.clone()));
        }
        if error.triggers_login() {
            self.redirect_to_login();
        }
        // shortcut: the upstream request interceptor also adds a mutation's 403 URL to the query
        // blocklist; this client tracks query keys, and a user-initiated action is not polled, so
        // there is nothing to spare. Restore when a page retries a mutation automatically.
    }

    fn redirect_to_login(&self) {
        #[cfg(all(feature = "web", target_arch = "wasm32"))]
        if !self.redirecting.replace(true)
            && let Some(window) = web_sys::window()
        {
            let location = window.location();
            let next = format!(
                "{}{}{}",
                location.pathname().unwrap_or_default(),
                location.search().unwrap_or_default(),
                location.hash().unwrap_or_default()
            );
            let _ = location.replace(&login_redirect_url(&next));
        }
        #[cfg(not(all(feature = "web", target_arch = "wasm32")))]
        let _ = self.redirecting.replace(true);
    }

    /// Fetches one key with the reference retry and blocklist rules.
    ///
    /// A fresh entry is returned without a request unless `force` is set (a poll tick). A blocked
    /// key returns [`QueryError::blocked`] without calling the fetcher (`src/main.tsx:60-69`).
    pub async fn fetch<T, F, Fut>(
        &self,
        key: QueryKey,
        fetcher: F,
        force: bool,
        options: FetchOptions,
    ) -> QueryResult<T>
    where
        T: Clone + 'static,
        F: Fn() -> Fut,
        Fut: Future<Output = Result<T, QueryError>>,
    {
        if self.is_blocked(&key) {
            return QueryResult::failure(key, QueryError::blocked());
        }
        if !force
            && self.is_fresh(&key, options.stale_time)
            && let Some(data) = self.peek::<T>(&key)
        {
            return QueryResult::success(key, data);
        }

        let mut attempt = 0;
        loop {
            match fetcher().await {
                Ok(value) => {
                    self.store(&key, value.clone());
                    return QueryResult::success(key, value);
                }
                Err(error) => {
                    if attempt < options.retry.attempts && error.should_retry() {
                        sleep(options.retry.delay(attempt)).await;
                        attempt += 1;
                        continue;
                    }
                    self.observe_failure(&key, &error);
                    return QueryResult::failure(key, error);
                }
            }
        }
    }
}

impl Default for QueryClient {
    fn default() -> Self {
        Self::new()
    }
}

async fn sleep(duration: Duration) {
    #[cfg(all(feature = "web", target_arch = "wasm32"))]
    {
        let millis = duration.as_millis().min(u32::MAX as u128) as u32;
        gloo_timers::future::TimeoutFuture::new(millis).await;
    }
    #[cfg(not(all(feature = "web", target_arch = "wasm32")))]
    {
        let _ = duration;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(offset: i32) -> QueryKey {
        QueryKey::new("PoolServiceGetPools").param("offset", offset)
    }

    #[test]
    fn entries_are_typed_and_replace_previous_values() {
        let mut cache = CacheStore::default();
        cache.store(&key(0), "first".to_string());
        assert_eq!(cache.peek::<String>(&key(0)).as_deref(), Some("first"));
        cache.store(&key(0), "second".to_string());
        assert_eq!(cache.peek::<String>(&key(0)).as_deref(), Some("second"));
        assert_eq!(cache.peek::<String>(&key(1)), None);
    }

    #[test]
    #[should_panic(expected = "query cache type mismatch")]
    fn reading_a_key_as_another_type_is_a_loud_programming_error() {
        let mut cache = CacheStore::default();
        cache.store(&key(0), 1u32);
        let _ = cache.peek::<String>(&key(0));
    }

    #[test]
    fn invalidation_marks_only_the_operation_and_advances_its_epoch() {
        let mut cache = CacheStore::default();
        cache.store(&key(0), 1u32);
        cache.store(&key(50), 2u32);
        cache.store(&QueryKey::new("VariableServiceGetVariables"), 3u32);

        assert_eq!(cache.epoch("PoolServiceGetPools"), 0);
        assert!(cache.is_fresh(&key(0), DEFAULT_STALE_TIME));

        assert_eq!(cache.invalidate("PoolServiceGetPools"), 2);
        assert_eq!(cache.epoch("PoolServiceGetPools"), 1);
        assert!(!cache.is_fresh(&key(0), DEFAULT_STALE_TIME));
        assert!(!cache.is_fresh(&key(50), DEFAULT_STALE_TIME));
        // Other operations are untouched.
        assert!(cache.is_fresh(
            &QueryKey::new("VariableServiceGetVariables"),
            DEFAULT_STALE_TIME
        ));
        // The old value is still served while the refetch runs.
        assert_eq!(cache.peek::<u32>(&key(0)), Some(1));
    }

    #[test]
    fn invalidation_without_entries_still_advances_the_epoch() {
        let mut cache = CacheStore::default();
        assert_eq!(cache.invalidate("ConfigServiceGetConfigs"), 0);
        assert_eq!(cache.epoch("ConfigServiceGetConfigs"), 1);
    }

    #[test]
    fn blocking_is_per_exact_key() {
        let mut cache = CacheStore::default();
        assert!(cache.block(key(0)));
        assert!(cache.is_blocked(&key(0)));
        assert!(!cache.is_blocked(&key(50)));
        // Adding the same URL twice is a no-op, like a HashSet in the upstream interceptor.
        assert!(!cache.block(key(0)));
    }

    #[test]
    fn the_retry_backoff_matches_tanstack() {
        let policy = RetryPolicy::default();
        assert_eq!(policy.delay(0), Duration::from_secs(1));
        assert_eq!(policy.delay(1), Duration::from_secs(2));
        assert_eq!(policy.delay(2), Duration::from_secs(4));
        assert_eq!(policy.delay(10), Duration::from_secs(30));
    }
}
