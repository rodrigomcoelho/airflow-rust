//! `use_query` and `use_mutation`: the typed API pages use.
//!
//! `use_query` keeps the three concerns the reference splits across TanStack Query and
//! `use_server_future`:
//! - the first key is fetched with `use_server_future`, so SSR waits for it and hydration gets
//!   the same value without a second request (`docs/research/ui-dioxus-fullstack.md` §1.4/§3.6);
//! - later keys, polls and invalidations run on the client through `use_resource`, which keeps
//!   the previous value visible while the next one loads;
//! - the cache is consulted before the network, so a mounted query with fresh data (including
//!   the hydrated bootstrap) does not refetch (`queryClient.ts:48-58`).
//!
//! TanStack's `placeholderData: (prev) => prev` is the `placeholder_data` option; without it a
//! key change renders the skeleton, exactly like the generated hooks that omit the option.

use std::cell::Cell;
use std::future::Future;
use std::rc::Rc;
use std::time::Duration;

use dioxus::prelude::*;
use serde::{Serialize, de::DeserializeOwned};

use crate::data::client::{
    DEFAULT_STALE_TIME, FetchOptions, QueryClient, QueryResult, RetryPolicy,
};
use crate::data::error::QueryError;
use crate::data::key::QueryKey;
use crate::data::refresh::RefetchInterval;

/// `true` only in the wasm build; the server renders the bootstrap and never starts a second task.
const CLIENT: bool = cfg!(all(feature = "web", target_arch = "wasm32"));

/// Options for one `use_query`, mirroring the generated `useQuery` options that the pages set.
pub struct QueryOptions<T> {
    /// `staleTime`, 5 minutes by default (`queryClient.ts:55`).
    pub stale_time: Duration,
    /// `refetchInterval`; `None` is TanStack's `false`.
    pub refetch_interval: Option<RefetchInterval<T>>,
    /// `placeholderData: (prev) => prev`; also keeps the page from flashing a skeleton when a
    /// filter changes the key (`queries/useDags.tsx:100-101`).
    pub placeholder_data: bool,
    /// The retry policy; the client matches the reference, the server fails fast.
    pub retry: RetryPolicy,
    /// `enabled`; a disabled query neither fetches nor polls.
    pub enabled: bool,
}

impl<T> Default for QueryOptions<T> {
    fn default() -> Self {
        Self {
            stale_time: DEFAULT_STALE_TIME,
            refetch_interval: None,
            placeholder_data: false,
            retry: RetryPolicy::default(),
            enabled: true,
        }
    }
}

impl<T> QueryOptions<T> {
    /// Options that keep the previous page visible while the next one loads.
    pub fn placeholder() -> Self {
        Self {
            placeholder_data: true,
            ..Self::default()
        }
    }
}

/// The cache provided by `App`. Panics with an actionable message when a component is rendered
/// without the provider (a test probe must add `use_context_provider(QueryClient::new)`).
pub fn use_query_client() -> QueryClient {
    try_consume_context::<QueryClient>().unwrap_or_else(|| {
        panic!(
            "QueryClient is not in the component tree: add \
             `use_context_provider(QueryClient::new)` above the component that calls use_query"
        )
    })
}

/// Fetches `key` and returns its state. The first fetch is awaited by SSR; the client reuses the
/// hydrated value and runs later keys itself.
///
/// The fetcher runs inside the resource's reactive scope, so it must capture plain values: read
/// page signals before building the closure and put them in `key`. A signal read inside the
/// fetcher would resubscribe the bootstrap slot to a key that is no longer mounted.
pub fn use_query<T, F, Fut>(
    key: QueryKey,
    fetcher: F,
    options: QueryOptions<T>,
) -> Result<QueryResult<T>, RenderError>
where
    T: Serialize + DeserializeOwned + Clone + 'static,
    F: Fn() -> Fut + Clone + 'static,
    Fut: Future<Output = Result<T, QueryError>> + 'static,
{
    let client = use_query_client();
    // Subscribe to cache writes so a query mounted next to this one can share a fetched page.
    let _cache_version = client.version();

    let enabled = options.enabled;
    let stale_time = options.stale_time;
    let retry = options.retry;
    let placeholder_data = options.placeholder_data;

    // The SSR slot is tied to the mount key: changing a filter must not suspend the page, so only
    // the first key goes through use_server_future.
    let mount_key = use_hook(|| key.clone());
    let bootstrap = use_server_future({
        let client = client.clone();
        let mount_key = mount_key.clone();
        let fetcher = fetcher.clone();
        move || {
            let client = client.clone();
            let key = mount_key.clone();
            let fetcher = fetcher.clone();
            async move {
                if !enabled {
                    return QueryResult::idle(key);
                }
                client
                    .fetch(key, fetcher, false, FetchOptions { stale_time, retry })
                    .await
            }
        }
    })?;

    // Seed before the live resource can look at the cache. Seeding does not bump the version:
    // this runs during the first client render and the component is already rendering.
    let bootstrap_value = bootstrap.read().clone();
    if let Some(result) = &bootstrap_value
        && result.error.is_none()
        && let Some(data) = &result.data
        && !client.has_entry(&result.key)
    {
        client.seed(&result.key, data.clone());
    }

    let tick = use_signal(|| 0u64);
    // The tick a fetch was last started for; the same tick must not force a second request when an
    // unrelated signal re-renders the hook.
    let fetched_tick = use_hook(|| Rc::new(Cell::new(0u64)));
    let mut previous = use_signal(|| None::<QueryResult<T>>);

    let live = use_resource(use_reactive((&key, &enabled), {
        let client = client.clone();
        let fetcher = fetcher.clone();
        let fetched_tick = fetched_tick.clone();
        move |(key, enabled)| {
            let tick_value = tick();
            // Reading the epoch subscribes this resource to invalidations of the operation.
            let _epoch = client.epoch(key.endpoint());
            let forced = tick_value != fetched_tick.get();
            let bootstrap_ready = bootstrap.read().is_some();
            let client = client.clone();
            let fetcher = fetcher.clone();
            let fetched_tick = fetched_tick.clone();
            async move {
                if !enabled || !CLIENT || !bootstrap_ready {
                    return QueryResult::idle(key);
                }
                let result = client
                    .fetch(key, fetcher, forced, FetchOptions { stale_time, retry })
                    .await;
                fetched_tick.set(tick_value);
                result
            }
        }
    }));

    // On hydration the first fetch is a cache hit. Poll it now so the first client render renders
    // the same `is_fetching` as the SSR HTML instead of a one-frame refresh indicator.
    use_hook(move || {
        let _ = live.task().poll_now();
    });

    // Keep the last successful page for placeholderData. Effects do not run during SSR; the
    // server has no previous key to preserve.
    use_effect(move || {
        if let Some(result) = live.read().clone()
            && result.error.is_none()
            && result.data.is_some()
        {
            previous.set(Some(result));
        }
    });

    let live_value = live.read().clone();
    let live_pending = live.pending();

    // Polling: recompute the interval from the query data (upstream passes the query state to the
    // refetchInterval function). The memo re-runs when the data, the error or the epoch changes.
    let interval = use_memo({
        let client = client.clone();
        let key = key.clone();
        let refetch = options.refetch_interval;
        move || {
            let live_value = live.read();
            let current = live_value.as_ref().filter(|result| result.key == key);
            if !enabled
                || current
                    .and_then(|result| result.error.as_ref())
                    .is_some_and(QueryError::stops_polling)
            {
                return None;
            }
            let cached = client.peek::<T>(&key);
            let data = current
                .and_then(|result| result.data.as_ref())
                .or(cached.as_ref());
            refetch.as_ref().and_then(|policy| policy.resolve(data))
        }
    });
    // On the server this future stays pending; the SSR renderer never waits for it. On the client
    // it sleeps for the current interval and bumps the tick, which forces a refetch.
    let _poll = use_resource(move || {
        let interval = interval();
        async move {
            #[cfg(all(feature = "web", target_arch = "wasm32"))]
            {
                let Some(interval) = interval else {
                    return;
                };
                loop {
                    sleep(interval).await;
                    // `refetchIntervalInBackground: false`: skip a beat while the tab is hidden.
                    if document_hidden() {
                        continue;
                    }
                    poll_beat(live, tick);
                }
            }
            #[cfg(not(all(feature = "web", target_arch = "wasm32")))]
            {
                let _ = interval;
                std::future::pending::<()>().await;
            }
        }
    });

    let cached = client.peek::<T>(&key);
    Ok(resolve(
        &key,
        live_value.as_ref(),
        bootstrap_value.as_ref(),
        previous.peek().as_ref(),
        cached,
        placeholder_data,
        enabled,
        live_pending,
    ))
}

/// One `refetchInterval` beat. TanStack's interval fetch reuses the request in flight
/// (`queryObserver.ts` passes no `cancelRefetch`), and a new tick would drop it here.
#[cfg(any(
    all(test, feature = "server"),
    all(feature = "web", target_arch = "wasm32")
))]
fn poll_beat<T>(live: Resource<T>, mut tick: Signal<u64>) {
    if live.pending() {
        return;
    }
    let next = *tick.peek() + 1;
    tick.set(next);
}

/// Chooses what the component renders. The order mirrors TanStack: the query's own result, then
/// cached data for this key, then the hydrated bootstrap, then the previous page as placeholder.
#[allow(clippy::too_many_arguments)]
fn resolve<T: Clone + 'static>(
    key: &QueryKey,
    live: Option<&QueryResult<T>>,
    bootstrap: Option<&QueryResult<T>>,
    previous: Option<&QueryResult<T>>,
    cached: Option<T>,
    placeholder_data: bool,
    enabled: bool,
    live_pending: bool,
) -> QueryResult<T> {
    if let Some(result) = live.filter(|result| {
        result.key == *key
            && (result.data.is_some() || result.error.is_some() || result.is_fetching)
    }) {
        // A background refetch keeps the stale page visible while reporting the error
        // (`isError` with `data` in TanStack).
        let data = result.data.clone().or(cached.clone());
        return QueryResult {
            key: key.clone(),
            data,
            error: result.error.clone(),
            is_fetching: live_pending,
            is_placeholder_data: false,
        };
    }

    if !enabled {
        return QueryResult {
            data: cached,
            ..QueryResult::idle(key.clone())
        };
    }

    if let Some(data) = cached {
        return QueryResult {
            key: key.clone(),
            data: Some(data),
            error: None,
            // The live resource still has to restart for the new key.
            is_fetching: CLIENT && (live_pending || live.is_some()),
            is_placeholder_data: false,
        };
    }

    if let Some(result) = bootstrap.filter(|result| result.key == *key) {
        return QueryResult {
            is_fetching: CLIENT && live_pending,
            ..result.clone()
        };
    }

    if placeholder_data && let Some(result) = previous.filter(|result| result.data.is_some()) {
        return QueryResult {
            key: key.clone(),
            data: result.data.clone(),
            error: None,
            is_fetching: CLIENT,
            is_placeholder_data: true,
        };
    }

    QueryResult {
        key: key.clone(),
        is_fetching: CLIENT && (live_pending || live.is_some()),
        ..QueryResult::idle(key.clone())
    }
}

#[cfg(all(feature = "web", target_arch = "wasm32"))]
fn document_hidden() -> bool {
    web_sys::window()
        .and_then(|window| window.document())
        .is_some_and(|document| document.hidden())
}

#[cfg(all(feature = "web", target_arch = "wasm32"))]
async fn sleep(duration: Duration) {
    let millis = duration.as_millis().min(u32::MAX as u128) as u32;
    gloo_timers::future::TimeoutFuture::new(millis).await;
}

/// The state of one `use_mutation` call.
#[derive(Clone, Debug, PartialEq)]
pub enum MutationState<T> {
    Idle,
    Pending,
    Success(T),
    Error(QueryError),
}

/// What happens after a mutation succeeds or fails.
#[derive(Clone)]
pub struct MutationOptions<T> {
    /// Operations to invalidate on success (`queryClient.invalidateQueries`, e.g.
    /// `queries/useAddPool.ts:31-35`).
    pub invalidate: Vec<&'static str>,
    pub on_success: Option<EventHandler<T>>,
    pub on_error: Option<EventHandler<QueryError>>,
}

impl<T> Default for MutationOptions<T> {
    fn default() -> Self {
        Self {
            invalidate: Vec::new(),
            on_success: None,
            on_error: None,
        }
    }
}

/// The handle returned by [`use_mutation`].
pub struct UseMutation<V, T> {
    state: Signal<MutationState<T>>,
    mutate: Callback<V>,
}

impl<V, T> Clone for UseMutation<V, T> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<V, T> Copy for UseMutation<V, T> {}

impl<V: 'static, T: 'static> UseMutation<V, T> {
    pub fn mutate(&self) -> Callback<V> {
        self.mutate
    }

    pub fn state(&self) -> MutationState<T>
    where
        T: Clone,
    {
        self.state.read().clone()
    }

    pub fn is_pending(&self) -> bool {
        matches!(*self.state.read(), MutationState::Pending)
    }

    pub fn data(&self) -> Option<T>
    where
        T: Clone,
    {
        match &*self.state.read() {
            MutationState::Success(data) => Some(data.clone()),
            _ => None,
        }
    }

    pub fn error(&self) -> Option<QueryError> {
        match &*self.state.read() {
            MutationState::Error(error) => Some(error.clone()),
            _ => None,
        }
    }

    pub fn reset(&self) {
        let mut state = self.state;
        state.set(MutationState::Idle);
    }
}

/// Runs `mutate` as a user-initiated action: pending while it runs, invalidation and callbacks on
/// success, and the reference 403 toast / 401 redirect on failure.
///
/// shortcut: TanStack's `mutations.retry` is not ported; a retried create can duplicate a row,
/// and the page's form is the right place to decide idempotency. Add a retry option when a
/// mutation is safe to replay.
pub fn use_mutation<V, T, F, Fut>(mutate: F, options: MutationOptions<T>) -> UseMutation<V, T>
where
    V: Clone + 'static,
    T: Clone + 'static,
    F: Fn(V) -> Fut + Clone + 'static,
    Fut: Future<Output = Result<T, QueryError>> + 'static,
{
    let client = use_query_client();
    let state = use_signal(|| MutationState::Idle);
    let run = use_callback(move |vars: V| {
        let client = client.clone();
        let options = options.clone();
        let fetcher = mutate.clone();
        let mut state = state;
        spawn(async move {
            state.set(MutationState::Pending);
            match fetcher(vars).await {
                Ok(data) => {
                    for endpoint in &options.invalidate {
                        client.invalidate(endpoint);
                    }
                    if let Some(on_success) = &options.on_success {
                        on_success.call(data.clone());
                    }
                    state.set(MutationState::Success(data));
                }
                Err(error) => {
                    client.observe_mutation_failure(&error);
                    if let Some(on_error) = &options.on_error {
                        on_error.call(error.clone());
                    }
                    state.set(MutationState::Error(error));
                }
            }
        });
    });
    UseMutation { state, mutate: run }
}

#[cfg(all(test, feature = "server"))]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use airflow_ui_api::dto::admin::{PoolCollection, PoolResponse};
    use dioxus::core::ComponentFunction;
    use dioxus::server::{DioxusRouterExt, ServeConfig, axum};
    use tower::ServiceExt;

    fn pools() -> PoolCollection {
        PoolCollection {
            pools: vec![PoolResponse {
                name: "default_pool".into(),
                slots: 128,
                description: None,
                include_deferred: false,
                occupied_slots: 0,
                running_slots: 0,
                queued_slots: 0,
                scheduled_slots: 0,
                open_slots: 128,
                deferred_slots: 0,
                team_name: None,
            }],
            total_entries: 1,
        }
    }

    static SUCCESS_CALLS: AtomicUsize = AtomicUsize::new(0);
    static PER_REQUEST_CALLS: AtomicUsize = AtomicUsize::new(0);
    static SEEDED_CALLS: AtomicUsize = AtomicUsize::new(0);
    static ERROR_CALLS: AtomicUsize = AtomicUsize::new(0);
    static RETRY_CALLS: AtomicUsize = AtomicUsize::new(0);
    static BLOCKED_CALLS: AtomicUsize = AtomicUsize::new(0);

    #[component]
    fn SuccessProbe() -> Element {
        use_context_provider(QueryClient::new);
        let result = use_query(
            QueryKey::new("TestSuccess"),
            || async {
                SUCCESS_CALLS.fetch_add(1, Ordering::SeqCst);
                Ok(pools())
            },
            QueryOptions::default(),
        )?;
        rsx! {
            div {
                "entries={result.data.as_ref().map(|pools| pools.total_entries).unwrap_or(0)}"
            }
        }
    }

    #[component]
    fn PerRequestProbe() -> Element {
        use_context_provider(QueryClient::new);
        let result = use_query(
            QueryKey::new("TestPerRequest"),
            || async {
                PER_REQUEST_CALLS.fetch_add(1, Ordering::SeqCst);
                Ok(pools())
            },
            QueryOptions::default(),
        )?;
        rsx! {
            div {
                "entries={result.data.as_ref().map(|pools| pools.total_entries).unwrap_or(0)}"
            }
        }
    }

    #[component]
    fn SeededProbe() -> Element {
        let client = use_context_provider(QueryClient::new);
        let key = QueryKey::new("TestSeeded");
        client.seed(&key, pools());
        let result = use_query(
            key,
            || async {
                SEEDED_CALLS.fetch_add(1, Ordering::SeqCst);
                Ok(pools())
            },
            QueryOptions::default(),
        )?;
        rsx! {
            div {
                "entries={result.data.as_ref().map(|pools| pools.total_entries).unwrap_or(0)}"
            }
        }
    }

    #[component]
    fn ErrorProbe() -> Element {
        use_context_provider(QueryClient::new);
        let result = use_query(
            QueryKey::new("TestError"),
            || async {
                ERROR_CALLS.fetch_add(1, Ordering::SeqCst);
                Err::<PoolCollection, _>(QueryError::from_status(500, "database unavailable"))
            },
            QueryOptions::default(),
        )?;
        rsx! {
            div { "{result.error.as_ref().map(|error| error.message.clone()).unwrap_or_default()}" }
        }
    }

    #[component]
    fn RetryProbe() -> Element {
        use_context_provider(QueryClient::new);
        let result = use_query(
            QueryKey::new("TestRetry"),
            || async {
                RETRY_CALLS.fetch_add(1, Ordering::SeqCst);
                Err::<PoolCollection, _>(QueryError::from_status(500, "still down"))
            },
            QueryOptions {
                retry: RetryPolicy {
                    attempts: 2,
                    base_delay: Duration::ZERO,
                    max_delay: Duration::ZERO,
                },
                ..QueryOptions::default()
            },
        )?;
        rsx! { div { "{result.error.is_some()}" } }
    }

    #[component]
    fn ForbiddenMutationProbe() -> Element {
        let client = use_context_provider(QueryClient::new);
        if client.forbidden_notice().is_none() {
            client.observe_mutation_failure(&QueryError::from_status(403, "Forbidden"));
        }
        rsx! { div { "notice={client.forbidden_notice().is_some()}" } }
    }

    #[component]
    fn BlockedProbe() -> Element {
        let client = use_context_provider(QueryClient::new);
        let key = QueryKey::new("TestBlocked");
        client.block(&key);
        let result = use_query(
            key,
            || async {
                BLOCKED_CALLS.fetch_add(1, Ordering::SeqCst);
                Ok(pools())
            },
            QueryOptions::default(),
        )?;
        rsx! { div { "{result.error.as_ref().map(|error| error.message.clone()).unwrap_or_default()}" } }
    }

    async fn render(router: axum::Router) -> String {
        let response = router
            .oneshot(
                axum::http::Request::builder()
                    .uri("/")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .expect("render");
        assert_eq!(response.status(), axum::http::StatusCode::OK);
        let bytes = axum::body::to_bytes(response.into_body(), 2 << 20)
            .await
            .expect("body");
        String::from_utf8_lossy(&bytes).into_owned()
    }

    async fn render_probe<M: 'static>(
        app: impl ComponentFunction<(), M> + Send + Sync + 'static,
    ) -> String {
        render(axum::Router::new().serve_api_application(ServeConfig::new(), app)).await
    }

    #[tokio::test]
    async fn ssr_bootstraps_the_query_into_the_html() {
        let before = SUCCESS_CALLS.load(Ordering::SeqCst);
        let body = render_probe(SuccessProbe).await;
        assert!(body.contains("entries=1"), "{body}");
        assert!(
            body.contains("initial_dioxus_hydration_data"),
            "the server future must be serialized for hydration: {body}"
        );
        assert_eq!(
            SUCCESS_CALLS.load(Ordering::SeqCst),
            before + 1,
            "one bootstrap fetch"
        );
    }

    #[tokio::test]
    async fn the_cache_is_per_request_not_process_wide() {
        // User-scoped rows must never leak through a static cache: every SSR request gets its own
        // QueryClient and fetches again.
        let before = PER_REQUEST_CALLS.load(Ordering::SeqCst);
        let first = render_probe(PerRequestProbe).await;
        let second = render_probe(PerRequestProbe).await;
        assert!(first.contains("entries=1"));
        assert!(second.contains("entries=1"));
        assert_eq!(PER_REQUEST_CALLS.load(Ordering::SeqCst), before + 2);
    }

    #[tokio::test]
    async fn a_seeded_cache_skips_the_bootstrap_request() {
        let before = SEEDED_CALLS.load(Ordering::SeqCst);
        let body = render_probe(SeededProbe).await;
        assert!(body.contains("entries=1"), "{body}");
        assert_eq!(SEEDED_CALLS.load(Ordering::SeqCst), before);
    }

    #[tokio::test]
    async fn errors_render_their_message_without_retrying_on_the_server() {
        let before = ERROR_CALLS.load(Ordering::SeqCst);
        let body = render_probe(ErrorProbe).await;
        assert!(body.contains("database unavailable"), "{body}");
        assert_eq!(ERROR_CALLS.load(Ordering::SeqCst), before + 1);
    }

    #[tokio::test]
    async fn the_explicit_retry_policy_runs_until_it_is_exhausted() {
        let before = RETRY_CALLS.load(Ordering::SeqCst);
        let body = render_probe(RetryProbe).await;
        assert!(body.contains("true"), "{body}");
        assert_eq!(RETRY_CALLS.load(Ordering::SeqCst), before + 3);
    }

    #[tokio::test]
    async fn a_mutation_403_raises_the_single_forbidden_notice() {
        let body = render_probe(ForbiddenMutationProbe).await;
        assert!(body.contains("notice=true"), "{body}");
    }

    #[tokio::test]
    async fn a_blocked_key_never_calls_its_fetcher() {
        let before = BLOCKED_CALLS.load(Ordering::SeqCst);
        let body = render_probe(BlockedProbe).await;
        assert!(body.contains("blocked"), "{body}");
        assert_eq!(BLOCKED_CALLS.load(Ordering::SeqCst), before);
    }

    thread_local! {
        static POLLED: Cell<Option<(Resource<()>, Signal<u64>)>> = const { Cell::new(None) };
    }

    #[component]
    fn PollProbe(answered: bool) -> Element {
        let tick = use_signal(|| 0u64);
        let live = use_resource(move || async move {
            if !answered {
                std::future::pending::<()>().await;
            }
        });
        POLLED.set(Some((live, tick)));
        rsx! {}
    }

    /// Runs one poll beat against a request that has or has not been answered and returns the tick.
    fn tick_after_a_beat(answered: bool) -> u64 {
        let mut dom = VirtualDom::new_with_props(PollProbe, PollProbeProps { answered });
        dom.rebuild_in_place();
        dom.render_immediate(&mut dioxus::core::NoOpMutations);
        let (live, tick) = POLLED.get().expect("the probe ran");
        dom.in_scope(ScopeId::APP, || {
            poll_beat(live, tick);
            *tick.peek()
        })
    }

    #[test]
    fn a_poll_beat_leaves_the_request_in_flight_alone() {
        // A new tick restarts the resource, which drops the request it is still waiting for.
        assert_eq!(tick_after_a_beat(false), 0);
        assert_eq!(tick_after_a_beat(true), 1);
    }

    #[test]
    fn a_placeholder_keeps_the_previous_page_while_the_new_key_loads() {
        let key = QueryKey::new("PoolServiceGetPools").param("offset", 50);
        let previous = QueryResult::success(
            QueryKey::new("PoolServiceGetPools").param("offset", 0),
            pools(),
        );
        let resolved = resolve(&key, None, None, Some(&previous), None, true, true, true);
        assert_eq!(resolved.data, Some(pools()));
        assert!(resolved.is_placeholder_data);
    }

    #[test]
    fn without_placeholder_data_a_new_key_has_no_data() {
        let key = QueryKey::new("PoolServiceGetPools").param("offset", 50);
        let previous = QueryResult::success(
            QueryKey::new("PoolServiceGetPools").param("offset", 0),
            pools(),
        );
        let resolved = resolve(&key, None, None, Some(&previous), None, false, true, true);
        assert!(resolved.data.is_none());
        assert!(!resolved.is_placeholder_data);
    }

    #[test]
    fn a_background_error_keeps_the_cached_page() {
        let key = QueryKey::new("TestBackgroundError");
        let live = QueryResult {
            key: key.clone(),
            data: None,
            error: Some(QueryError::from_status(500, "boom")),
            is_fetching: false,
            is_placeholder_data: false,
        };
        let resolved = resolve(
            &key,
            Some(&live),
            None,
            None,
            Some(pools()),
            false,
            true,
            false,
        );
        assert!(resolved.data.is_some());
        assert_eq!(resolved.error.unwrap().message, "boom");
    }

    #[test]
    fn a_failed_bootstrap_still_surfaces_with_an_idle_live_resource() {
        let key = QueryKey::new("TestBootstrapError");
        let idle = QueryResult::<PoolCollection>::idle(key.clone());
        let bootstrap = QueryResult::failure(key.clone(), QueryError::from_status(401, "no auth"));
        let resolved = resolve(
            &key,
            Some(&idle),
            Some(&bootstrap),
            None,
            None,
            false,
            true,
            false,
        );
        assert_eq!(resolved.error.unwrap().status, Some(401));
    }

    #[test]
    fn disabled_queries_render_cached_data_without_fetching() {
        let key = QueryKey::new("TestDisabled");
        let resolved = resolve(&key, None, None, None, Some(pools()), false, false, false);
        assert!(resolved.data.is_some());
        assert!(!resolved.is_fetching);
        assert!(!resolved.is_loading());
    }
}
