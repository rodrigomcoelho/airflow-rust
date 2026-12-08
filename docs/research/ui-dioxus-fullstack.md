# Dioxus fullstack inside the airflow-rust axum front door

Research note for the Dioxus UI rewrite. **No code changes were made.**
Date: 2026-12-04.

**Versions checked (latest stable at the time of writing):**

| Thing | Version | Source |
|---|---:|---|
| Dioxus libraries (`dioxus`, `dioxus-fullstack`, `dioxus-server`, `dioxus-router`, `dioxus-ssr`, `dioxus-web`) | **0.7.10** (2026-07-30) | [crates.io/dioxus](https://crates.io/crates/dioxus/0.7.10), [fullstack](https://crates.io/crates/dioxus-fullstack/0.7.10) |
| Dioxus CLI (`dx`) | **0.7.11** (2026-11-27) | [crates.io/dioxus-cli](https://crates.io/crates/dioxus-cli/0.7.11) and the [0.7.11 release note](https://github.com/DioxusLabs/dioxus/releases/tag/v0.7.11) (“CLI-only patch release; the rest of Dioxus stays at 0.7.10”) |
| Pre-release (do not use) | 0.8.0-alpha.4 (2026-11-27) | [crates.io versions](https://crates.io/crates/dioxus/versions) |
| Airflow UI source | 3.4.0, commit `619a787ac81e8b7c8a9102fc78e3f0b00625d04e` | `airflow-core/pyproject.toml:66` in the local checkout; [GitHub tree](https://github.com/apache/airflow/tree/619a787ac81e8b7c8a9102fc78e3f0b00625d04e/airflow-core/src/airflow/ui) |

Everything below is based on the upstream source, docs.rs, crates.io and the official Dioxus/Airflow docs. Section 8 lists the semantic traps; section 9 is the short recommendation; section 10 has the open questions.

---

## 0. The finding that changes the plan: the React UI is not routed under `/ui`

The task brief says the Rust UI must keep URLs such as `/ui/dags/:dag_id/runs/:run_id/...`. The 3.4.0 source does **not** do that.

The UI shell is served at `/ui`, but the React Router is built with the **basename of `<base href>`**, which is `request.base_url.path` — the deployment root, not `/ui`:

- `ui/index.html:5` declares `<base href="{{ backend_server_base_url }}" />` ([source](https://github.com/apache/airflow/blob/619a787ac81e8b7c8a9102fc78e3f0b00625d04e/airflow-core/src/airflow/ui/index.html#L5)).
- `core_api/app.py:227-234` fills `backend_server_base_url` from `request.base_url.path` ([source](https://github.com/apache/airflow/blob/619a787ac81e8b7c8a9102fc78e3f0b00625d04e/airflow-core/src/airflow/api_fastapi/core_api/app.py#L227-L234)).
- `ui/src/router.tsx:333-336` derives the React Router `basename` from that `<base>` ([source](https://github.com/apache/airflow/blob/619a787ac81e8b7c8a9102fc78e3f0b00625d04e/airflow-core/src/airflow/ui/src/router.tsx#L333-L336)). With the default `[api] base_url`, the basename is `/`.
- The UI E2E tests navigate to `/dags/<id>/runs/<id>`, not `/ui/dags/...` ([source](https://github.com/apache/airflow/blob/619a787ac81e8b7c8a9102fc78e3f0b00625d04e/airflow-core/src/airflow/ui/tests/e2e/specs/dags-list.spec.ts#L47)).

`/ui` is the **shell entry** and the namespace of the UI BFF (`/ui/dags`, `/ui/config`, `/ui/grid/...`); it is not the router base. Opening `/ui` directly is not a normal page: the SPA catch-all serves the shell there, but the React router has no `/ui` route and its `path: "*"` error route catches it ([`router.tsx:308-310`](https://github.com/apache/airflow/blob/619a787ac81e8b7c8a9102fc78e3f0b00625d04e/airflow-core/src/airflow/ui/src/router.tsx#L308-L310)). The UI BFF routes live under `/ui/*`, while the page URLs live at the deployment root (`/dags`, `/home`, `/pools`, ...).

Consequences:

1. A Dioxus app built with `base_path = "ui"` will serve its pages at `/ui/dags/...`, which is **not** URL parity with React.
2. Mounting the Dioxus router at the root is the correct way to keep the same URLs. It also side-steps the 0.7.10 base-path/server-function panic (trap T4) and the compile-time base-path problem (T5).
3. `/ui` can remain a redirect to `/` in Rust-UI mode (or keep serving the React shell), and `/ui/api/*` can be the Rust server-function namespace.

This is the most important correction in this note. The rest of the design below assumes **root-relative UI routes**.

---

## 1. Dioxus 0.7 fullstack: the primary-source model

### 1.1 Client/server split and features

A fullstack Dioxus app is two builds of one package: a WASM client and a native server. DX detects this from the `dioxus` dependency’s `fullstack` feature and from package features named `web`/`server`; it enables `dioxus/web` for the client and `dioxus/server` for the server ([project setup docs](https://dioxuslabs.com/learn/0.7/essentials/fullstack/project_setup), [Cargo features](https://github.com/DioxusLabs/dioxus/blob/v0.7.10/packages/dioxus/Cargo.toml#L50-L108)).

Practical shape for this repo:

```toml
[dependencies]
dioxus = { version = "=0.7.10", features = ["fullstack", "router"] }
dioxus-web = { version = "=0.7.10", optional = true }
airflow-ui-types = { path = "../airflow-ui-types" }
airflow-api-core = { path = "../airflow-api-core", optional = true } # server only

[features]
web = ["dioxus/web", "dep:dioxus-web"]
server = ["dioxus/server", "dep:airflow-api-core"]
```

`fullstack` does **not** include `router`; add it explicitly ([features list](https://github.com/DioxusLabs/dioxus/blob/v0.7.10/packages/dioxus/Cargo.toml#L83-L101)).

### 1.2 Server entrypoints and router assembly

The primary server APIs in 0.7 are:

- `dioxus::server::router(app) -> axum::Router` — creates a router that automatically registers server functions, serves the `public` directory, and installs the SSR render handler as a **fallback**; it then applies the base path from the build configuration ([`launch.rs:96-104`](https://github.com/DioxusLabs/dioxus/blob/v0.7.10/packages/fullstack-server/src/launch.rs#L96-L104), [`server.rs:164-173`](https://github.com/DioxusLabs/dioxus/blob/v0.7.10/packages/fullstack-server/src/server.rs#L164-L173)).
- `DioxusRouterExt::serve_dioxus_application(cfg, app)` — the same pieces, but you compose the router yourself; `serve_api_application` is the variant without static assets ([`server.rs:154-173`](https://github.com/DioxusLabs/dioxus/blob/v0.7.10/packages/fullstack-server/src/server.rs#L154-L173)).
- `dioxus::serve(|| async { Ok(router) })` — runs its own axum server and supports hot-patching of the router ([axum docs](https://dioxuslabs.com/learn/0.7/essentials/fullstack/axum)).

The extension pieces are public and can be used separately:

```rust
axum::Router::new()
    .register_server_functions()
    .serve_static_assets()
    .fallback(get(render_handler))
    .with_state(FullstackState::new(cfg, app))
```

This is exactly what `serve_dioxus_application` expands to ([`server.rs:22-174`](https://github.com/DioxusLabs/dioxus/blob/v0.7.10/packages/fullstack-server/src/server.rs#L22-L174)).

### 1.3 Server functions: routing, extractors, errors

Server functions are ordinary async Rust functions with an explicit route in the macro:

```rust
#[get("/ui/api/dags?limit&offset")]
async fn dags(limit: Option<i32>, offset: Option<i32>) -> Result<DagCollection> { ... }
```

- The route literal is the **exact axum path**; the macro generates the client call and the server handler from it. The old `#[server]` form defaults to POST and the `/api` prefix; the `#[get]`/`#[post]`/... form uses the literal path ([macro code](https://github.com/DioxusLabs/dioxus/blob/v0.7.10/packages/fullstack-macro/src/lib.rs#L358-L410), [server functions docs](https://dioxuslabs.com/learn/0.7/essentials/fullstack/server_functions)).
- Path and query parameters use Axum syntax (`{dag_id}`, `?limit&offset`); the macro generates `Path`/`Query` extractors. Bodies default to JSON in 0.7; the 0.6→0.7 migration changed the default codec from URL-encoded to JSON ([migration guide](https://dioxuslabs.com/learn/0.7/migration/to_07)).
- Server-only extractors are “hoisted” into the macro: arguments whose types implement Axum’s `FromRequestParts` are extracted from the request, not sent by the client (`#[post("/api/login", auth: Session)]`). This is how cookies, headers and extensions are read ([server functions docs](https://dioxuslabs.com/learn/0.7/essentials/fullstack/server_functions), [macro code](https://github.com/DioxusLabs/dioxus/blob/v0.7.10/packages/fullstack-macro/src/lib.rs#L530-L575)).
- All server functions are registered through `inventory`; `ServerFunction::collect()` yields `(method, path)` and `register_server_functions()` mounts each one ([`serverfn.rs:44-56`](https://github.com/DioxusLabs/dioxus/blob/v0.7.10/packages/fullstack-server/src/serverfn.rs#L44-L56)).
- Errors: `ServerFnError` has `ServerError { message, code, details }` and `Request(...)`; returning `HttpError` / `StatusCode` / a custom `AsStatusCode` error lets the client see a status code. `OrHttpError` provides `or_unauthorized`, `or_http_error`, etc. ([server functions docs](https://dioxuslabs.com/learn/0.7/essentials/fullstack/server_functions)).
- Per-function middleware is available as `#[middleware(MyLayer::new())]`; the macro attaches it to the function’s method router ([macro code](https://github.com/DioxusLabs/dioxus/blob/v0.7.10/packages/fullstack-macro/src/lib.rs#L198-L215)).

Not every UI endpoint fits a normal server function: the Grid summary is NDJSON (`/ui/grid/ti_summaries/{dag_id}`), read line-by-line by the React client ([`useGridTISummaries.ts`](https://github.com/apache/airflow/blob/619a787ac81e8b7c8a9102fc78e3f0b00625d04e/airflow-core/src/airflow/ui/src/queries/useGridTISummaries.ts)). A plain `#[get] -> Result<Json<T>>` buffers the whole body; use Dioxus 0.7’s `Streaming<T>`/SSE support, or keep that endpoint as a raw axum route and call it from the UI.

**Important for our URL model:** the client call uses the path exactly as written. With no Dioxus `base_path`, the client’s server URL is empty, so it builds a synthetic absolute URL and sends the request to the path on the current origin ([`client.rs:34-52`](https://github.com/DioxusLabs/dioxus/blob/v0.7.10/packages/fullstack/src/client.rs#L34-L52), [`client.rs:153-164`](https://github.com/DioxusLabs/dioxus/blob/v0.7.10/packages/fullstack/src/client.rs#L153-L164)). Therefore `#[get("/ui/api/...")]` works under our front door without any base-path machinery.

### 1.4 SSR, hydration, suspense and streaming

- The server render handler builds a **new `VirtualDom` per request**, runs the component tree, waits for `use_server_future` work, serializes the resolved data into the HTML, and streams the result ([`server.rs:323-383`](https://github.com/DioxusLabs/dioxus/blob/v0.7.10/packages/fullstack-server/src/server.rs#L323-L383), [SSR docs](https://dioxuslabs.com/learn/0.7/essentials/fullstack/ssr)).
- Hydration reruns each component and loads the serialized data instead of refetching. Therefore:
  - Use `use_server_future` for data that must appear in the SSR HTML and be identical on the client.
  - Use `use_loader` for isomorphic loading that should not re-suspend the page (new in 0.7).
  - Do **not** use `use_resource` for data that the server renders; the server future may be pending while the client has data, or vice versa, which produces hydration errors.
  - Use `use_server_cached` for non-deterministic values (random, current time) that must match across the boundary ([SSR docs](https://dioxuslabs.com/learn/0.7/essentials/fullstack/ssr)).
- Streaming is opt-in via `ServeConfig::builder().enable_out_of_order_streaming()`; it commits the initial chunk once the router suspense is resolved, then streams suspense boundaries as they resolve. After the initial chunk, HTTP status and headers cannot change, and head elements rendered later become client-only ([streaming docs](https://dioxuslabs.com/learn/0.7/essentials/fullstack/streaming), [`config.rs:274-305`](https://github.com/DioxusLabs/dioxus/blob/v0.7.10/packages/fullstack-server/src/config.rs#L274-L305), [`streaming.rs:82-135`](https://github.com/DioxusLabs/dioxus/blob/v0.7.10/packages/fullstack-core/src/streaming.rs#L82-L135)).
- `FullstackContext` gives server functions and components access to the request parts, including extensions inserted by middleware, plus `set_current_http_status`, `commit_http_status`, and `add_response_header` ([`streaming.rs:60-226`](https://github.com/DioxusLabs/dioxus/blob/v0.7.10/packages/fullstack-core/src/streaming.rs#L60-L226)).
- The renderer pool starts with **4** renderers (`SsrRendererPool::new(4, ...)`) and per-request rendering; plan a load test before making every Airflow page SSR-by-default ([`server.rs:257`](https://github.com/DioxusLabs/dioxus/blob/v0.7.10/packages/fullstack-server/src/server.rs#L257)).

### 1.5 Static assets, `public/`, and index.html

- `serve_static_assets()` reads the `public` directory **at router construction time** and registers one route per file; in release it walks directories recursively. It skips `public/index.html` because SSR generates it ([`server.rs:145-151`](https://github.com/DioxusLabs/dioxus/blob/v0.7.10/packages/fullstack-server/src/server.rs#L145-L151), [`server.rs:402-456`](https://github.com/DioxusLabs/dioxus/blob/v0.7.10/packages/fullstack-server/src/server.rs#L402-L456)).
- If the directory cannot be read, it **panics** (`unwrap_or_else(|| panic!(...))`). `DIOXUS_PUBLIC_PATH` overrides the location; otherwise it is `current_exe().parent()/public` ([`server.rs:386-400`](https://github.com/DioxusLabs/dioxus/blob/v0.7.10/packages/fullstack-server/src/server.rs#L386-L400), [`server.rs:402-409`](https://github.com/DioxusLabs/dioxus/blob/v0.7.10/packages/fullstack-server/src/server.rs#L402-L409)).
- `ServeConfig::new()` looks for `public/index.html`; if missing it falls back to `IndexHtml::ssr_only()`, which has **no JavaScript bootstrap** — the page is static HTML and not interactive ([`config.rs:55-75`](https://github.com/DioxusLabs/dioxus/blob/v0.7.10/packages/fullstack-server/src/config.rs#L55-L75)).
- The index parser requires a `id="main"` root element and a `</head>`/`</body>` structure ([`index_html.rs:46-101`](https://github.com/DioxusLabs/dioxus/blob/v0.7.10/packages/fullstack-server/src/index_html.rs#L46-L101)). The React index uses `id="root"`, so the two index templates must be separate.
- DX reads a custom `index.html` from the **crate root** (not `public/index.html`) and writes the generated file into `public/index.html`; placeholders include `{base_path}`, `{app_title}`, `{wasm_path}`, `{js_path}` ([`web.rs:362-410`](https://github.com/DioxusLabs/dioxus/blob/v0.7.10/packages/cli/src/build/web.rs#L362-L410), [`web.rs:537-554`](https://github.com/DioxusLabs/dioxus/blob/v0.7.10/packages/cli/src/build/web.rs#L537-L554)). Include `<base href="/">` in the Dioxus index so any relative asset URL resolves at the origin root on nested pages (the React index already has a `<base>`).
- Hashed asset filenames containing `-dxh` get `Cache-Control: public, max-age=31536000, immutable` ([`server.rs:443-483`](https://github.com/DioxusLabs/dioxus/blob/v0.7.10/packages/fullstack-server/src/server.rs#L443-L483)).

---

## 2. Mounting the Dioxus app into the existing axum front door

### 2.1 Why not `merge` or `nest` the Dioxus router

The front door already has a global fallback:

```rust
// crates/airflow-api-server/src/units/mod.rs:292
.fallback(original::proxy)
```

The Dioxus router also has a fallback — the SSR render handler. Axum’s `Router::merge` explicitly panics when both routers have a fallback:

> “When combining `Router`s with this method, the fallback is also merged. However only one of the routers can have a fallback. … **Panics** if two routers that each have a fallback are merged.” — [axum 0.8 `Router::merge`](https://docs.rs/axum/0.8.4/axum/routing/struct.Router.html#method.merge)

Nesting is also wrong for our case: `nest("/ui", dioxus_router)` would make the Dioxus SSR fallback the handler for every unmatched `/ui/*` path, including React pages that are not ported. We need a per-path decision, not a subtree capture.

### 2.2 Recommended topology: separate service + dispatcher

Keep the Dioxus router as an independent `axum::Router` and call it only for paths that are actually ported (or are Dioxus assets/server functions):

```text
browser
  |
  v
axum front door (crates/airflow-api-server)  <-- one listener, one origin, one cookie jar
  |-- /api/v2/*        native Rust handlers / proxy to Python
  |-- /static/*        React dist
  |-- /ui, /ui/*       React shell + UI BFF proxy; /ui/api/* -> Dioxus server fns
  |-- /assets/*        Dioxus public assets (only in rust-ui mode)
  |-- /dags, /home, ... ported -> Dioxus router (SSR/hydration)
  |-- fallback         unported UI route -> React index; backend path -> original proxy
  |
  +--> Dioxus inner Router<()> (SSR + server fns + static assets), called via tower::ServiceExt::oneshot
```

Sketch:

```rust
// crates/airflow-ui/src/server.rs (conceptual)
pub fn dioxus_router() -> axum::Router {
    // No base_path: routes are /dags, /home, ... exactly like React.
    axum::Router::<FullstackState>::new()
        .serve_dioxus_application(ServeConfig::new(), App)
}

// crates/airflow-api-server/src/units/airflow_ui.rs (conceptual)
async fn ui_dispatch(State(app): State<AppState>, req: Request) -> Response {
    if req.method() != Method::GET && req.method() != Method::HEAD {
        return original::proxy(State(app.original), req).await;
    }
    if let Some(dioxus) = &app.dioxus {
        let path = req.uri().path();
        let is_asset = airflow_ui::is_dioxus_asset(path); // known file in the Dioxus manifest
        if is_asset || airflow_ui::is_ported(path) {
            return dioxus.clone().oneshot(req).await.unwrap_or_else(|_| {
                (StatusCode::INTERNAL_SERVER_ERROR, "UI render failed").into_response()
            });
        }
    }
    // Not ported: serve the React index if this is a UI page, otherwise keep the original proxy.
    if airflow_ui::is_ui_page(req.uri().path()) {
        return airflow_ui::react_index_or_proxy(app.original.clone(), req).await;
    }
    original::proxy(State(app.original), req).await
}
```

`is_ported` should be derived from the Dioxus `Route` enum, not maintained as a second list. `is_ui_page` should be a small allowlist of the React top-level route prefixes (`/`, `/home`, `/required_actions`, `/dags`, `/dag_runs`, `/task_instances`, `/assets`, `/configs`, `/settings`, `/dag_bundles`, `/deadlines`, `/events`, `/xcoms`, `/variables`, `/pools`, `/providers`, `/plugins`, `/security`, `/connections`, `/jobs`, `/plugin`) minus the backend prefixes that must keep proxying (`/pluginsv2`, `/auth/`, `/health`, `/api/`, `/static/`, `/ui/`). This mirrors the order in the Python app: routers first, SPA catch-all last ([`app.py:167-234`](https://github.com/apache/airflow/blob/619a787ac81e8b7c8a9102fc78e3f0b00625d04e/airflow-core/src/airflow/api_fastapi/core_api/app.py#L167-L234)). In the root fallback itself, only handle `GET`/`HEAD`; let every other method fall through to `original::proxy`.

```rust
pub fn is_ported(path: &str) -> bool {
    Route::from_str(path).is_ok() // Route is the single source of truth; no catch-all variant
}
```

`Routable` requires `FromStr` and provides `SITE_MAP` ([`routable.rs:730-842`](https://github.com/DioxusLabs/dioxus/blob/v0.7.10/packages/router/src/routable.rs#L730-L842)). A catch-all variant (`:..segments`) would make every path “ported”; do not add one until the end.

The outer router needs two additions and one change:

- A route for `/assets/{*path}` (GET) that delegates to the Dioxus router (or returns 404 when Rust UI is off).
- Change the existing `/ui/{*path}` route from `get(route_60)` to `any(route_60)` (`crates/airflow-api-server/src/units/mod.rs:947-958`) and dispatch inside it: `/ui/api/*` → Dioxus for every method; any other non-GET → `original::proxy`; GET → the existing React UI-API/proxy logic. This avoids adding a second catch-all route and makes `#[post]` server functions work. `/ui/api/*` has no upstream route, so it is a safe Rust namespace.
- `/ui` itself can 302 to `/` in rust-ui mode; the Dioxus app is mounted at the root.

Note the prefix overlap: the React **Assets page** is `/assets` (no trailing segment), while Dioxus static files are `/assets/<file>`. Keep the dispatcher checks segment-based (`/assets/` with a non-empty rest) so a request for the page does not get treated as a static file, and vice versa. Also remember that the Dioxus SSR handler is a **fallback**: a missing `/assets/<file>` or `/ui/api/<unknown>` would otherwise render the app shell with a 200. Gate those prefixes to known static files / `ServerFunction::collect()` paths, or add a 404 fallback for them.

`/ui` itself can 302 to `/` in rust-ui mode; the Dioxus app is mounted at the root.

### 2.3 URL map and the ported-route allowlist

The React pages are at the root; the Dioxus `Route` enum should mirror them:

| React (router.tsx) | Dioxus route |
|---|---|
| `/` (LandingPage) | `#[route("/")]` |
| `/home` | `#[route("/home")]` |
| `/dags` | `#[route("/dags")]` |
| `/dags/:dagId` | `#[route("/dags/:dag_id")]` |
| `/dags/:dagId/runs/:runId` | `#[route("/dags/:dag_id/runs/:run_id")]` |
| `/dags/:dagId/runs/:runId/tasks/:taskId` | same with `:task_id` |
| `/pools`, `/variables`, `/connections` | same |
| `/plugin/:page/*` | `#[route("/plugin/:page/:..rest")]` |
| … | … |

Source for the React tree: [`router.tsx:104-310`](https://github.com/apache/airflow/blob/619a787ac81e8b7c8a9102fc78e3f0b00625d04e/airflow-core/src/airflow/ui/src/router.tsx#L104-L310). Nested layouts map to Dioxus `#[layout(...)]`; nested index tabs map to nested routes ([routing docs](https://dioxuslabs.com/learn/0.7/essentials/router/routes)).

### 2.4 Auth: cookie/JWT in SSR and server functions

The React UI uses the `_token` cookie, not a localStorage token: the generated client sets `CREDENTIALS: 'include'` and leaves `TOKEN` undefined ([`OpenAPI.ts`](https://github.com/apache/airflow/blob/619a787ac81e8b7c8a9102fc78e3f0b00625d04e/airflow-core/src/airflow/ui/openapi-gen/requests/core/OpenAPI.ts)), and the UI redirects to `/api/v2/auth/login?next=...` on 401 ([`main.tsx:74-90`](https://github.com/apache/airflow/blob/619a787ac81e8b7c8a9102fc78e3f0b00625d04e/airflow-core/src/airflow/ui/src/main.tsx#L74-L90)). The native front door accepts the same cookie or a Bearer token (`crates/airflow-api-server/src/auth.rs:15-35`); the logout path clears an HttpOnly `SameSite=lax` `_token` cookie (`crates/airflow-api-server/src/units/airflow_fab.rs:149-154`).

Recommended pipeline:

1. In the dispatcher, for `/ui/*` (page or server-fn request), read `_token` (or `Authorization: Bearer`), verify with `airflow_auth::verify`, check revocation once, and insert a `CurrentUser` into the request extensions. This is the only token verification per HTTP request.
2. For a page request with no valid user, return a 307 to `/api/v2/auth/login?next=<path-and-query>` before SSR. Validate `next` with the existing `safe_next` logic (or a shared helper) — the upstream login route enforces it too ([`routes/public/auth.py`](https://github.com/apache/airflow/blob/619a787ac81e8b7c8a9102fc78e3f0b00625d04e/airflow-core/src/airflow/api_fastapi/core_api/routes/public/auth.py)).
3. Server functions read the principal from `FullstackContext::extension::<CurrentUser>()`, which works during SSR (the render handler puts the request `Parts` into the context) and during a normal HTTP call (the server-fn handler creates the context from the request) ([`streaming.rs:60-125`](https://github.com/DioxusLabs/dioxus/blob/v0.7.10/packages/fullstack-core/src/streaming.rs#L60-L125), [`serverfn.rs:76-104`](https://github.com/DioxusLabs/dioxus/blob/v0.7.10/packages/fullstack-server/src/serverfn.rs#L76-L104)).
4. On the client, a 401 from a server function should trigger the same full-page redirect as the React axios interceptor. Implement one helper around server-fn calls rather than repeating the check in every component.

Server fns are same-origin `fetch` calls. The Fetch standard’s default credentials mode is `same-origin`, so the `_token` cookie is sent ([Fetch standard §5.4](https://fetch.spec.whatwg.org/#request-class), [MDN](https://developer.mozilla.org/en-US/docs/Web/API/Request/credentials)); gloo-net does not override it ([gloo-net `RequestBuilder`](https://docs.rs/gloo-net/latest/gloo_net/http/struct.RequestBuilder.html)).

**CSRF.** Cookie-authenticated POSTs need explicit checks:

- Keep `SameSite=Lax`; this blocks cross-site POSTs from sending the cookie ([MDN SameSite](https://developer.mozilla.org/en-US/docs/Web/HTTP/Headers/Set-Cookie#samesitesamesite-value)).
- For every mutating server fn (`POST`/`PUT`/`PATCH`/`DELETE`), require `Sec-Fetch-Site: same-origin` **or** a same-origin `Origin`. Reject otherwise, even if the content type is JSON.
- Never perform mutations from `#[get]` server fns: `SameSite=Lax` still sends the cookie on top-level GET navigations.
- A `#[middleware(CsrfLayer::new(...))]` on mutating functions, or a layer on the `/ui/api` service, keeps this in one place ([middleware syntax](https://github.com/DioxusLabs/dioxus/blob/v0.7.10/packages/fullstack-macro/src/lib.rs#L198-L215)).

**Token refresh.** Airflow installs a `JWTRefreshMiddleware` app-wide (except `/static/`) that refreshes the cookie and re-issues it when the auth manager returns a new user ([`app.py:307-309`](https://github.com/apache/airflow/blob/619a787ac81e8b7c8a9102fc78e3f0b00625d04e/airflow-core/src/airflow/api_fastapi/core_api/app.py#L307-L309), [`refresh_token.py`](https://github.com/apache/airflow/blob/619a787ac81e8b7c8a9102fc78e3f0b00625d04e/airflow-core/src/airflow/api_fastapi/auth/middlewares/refresh_token.py)). The Rust front door does not implement it. For the Rust UI, either port the refresh behavior or accept that sessions end at the token TTL; this is a parity item, not just a Dioxus item.

### 2.5 Base path and `[api] base_url` deployments

This is a **blocker to discuss** before committing:

- Airflow’s Web Stack documents that `[api] base_url = http://host/prefix` must work “without rebuilding the frontend”; XHR and static queries are redirected to the prefixed URL ([Web Stack docs](https://airflow.apache.org/docs/apache-airflow/stable/administration-and-deployment/web-stack.html)).
- Dioxus 0.7 gets its base path from `DIOXUS_ASSET_ROOT`; in release, `dioxus-cli-config` reads it with `option_env!`, i.e. **at compile time** ([`cli-config/src/lib.rs:78-96`](https://github.com/DioxusLabs/dioxus/blob/v0.7.10/packages/cli-config/src/lib.rs#L78-L96), [`base_path`](https://github.com/DioxusLabs/dioxus/blob/v0.7.10/packages/cli-config/src/lib.rs#L226-L236)). A single image cannot serve `/` and `/prefix` with different compile-time bases.
- There is an open request for a runtime base path, with no merged fix in 0.7.10 or 0.8.0-alpha.4 ([issue #5136](https://github.com/DioxusLabs/dioxus/issues/5136); the [0.8 alpha `apply_base_path`](https://github.com/DioxusLabs/dioxus/blob/v0.8.0-alpha.4/packages/fullstack-server/src/launch.rs) still has the same shape).

Therefore: **do not set a Dioxus `base_path` for v1**. Mount at the root (no prefix). If `[api] base_url` has a path prefix, either (a) keep that deployment on the React UI, or (b) build a per-prefix Rust asset set, or (c) invest in a runtime-prefix fork. This should be a setup-time capability gate; see §4.4.

---

## 3. Data layering: the React UI is not only a `/api/v2` client

### 3.1 The missing half of the API surface

Our front door implements 94 `/api/v2` routes natively or by proxy (`crates/airflow-api-server/src/api_routes.rs`), and the task’s data-layer plan points at `crates/airflow-dags`. But the 3.4.0 React UI also has a **UI BFF** under `/ui/*`:

- The generated client contains **34 paths under `/ui/`** and **94 under `/api/`** (`openapi-gen/requests/types.gen.ts`).
- Our front door proxies 34 `/ui/*` patterns to the Python original (`UI_API_PATTERNS` in `crates/airflow-api-server/src/units/airflow_ui.rs:143-192`); they are not native Rust yet.
- The Dags list page calls `GET /ui/dags`, which returns `DAGWithLatestDagRunsCollectionResponse` — a different shape from `/api/v2/dags` ([types.gen.ts `'/ui/dags'`](https://github.com/apache/airflow/blob/619a787ac81e8b7c8a9102fc78e3f0b00625d04e/airflow-core/src/airflow/ui/openapi-gen/requests/types.gen.ts#L7569-L7585)).
- Other pages use `/ui/grid/*`, `/ui/calendar/*`, `/ui/dashboard/*`, `/ui/structure/*`, `/ui/dependencies`, `/ui/gantt/*`, `/ui/config`, `/ui/auth/me`, `/ui/auth/menus`, `/ui/teams`, etc. (`UI_API_PATTERNS`, and the generated services).

So a server function that calls `airflow_dags::list_dags` for the Dags page does **not** reproduce what the React page displays. It reproduces `/api/v2/dags`, which lacks the latest-run data the page needs. This is the largest hidden scope item in the rewrite.

### 3.2 Proposed crates and call graph

```text
airflow-ui-types        (serde DTOs; client + server; no SQL, no axum)
        ^          ^
        |          |
airflow-ui (Dioxus)   airflow-api-core (lib: application layer)
  server fns  ---------->  handlers/queries, authz, error mapping
        |                         ^
        |                         |
        +---- client only         +--> airflow-dags / airflow-conn / airflow-fab / airflow-db
                                  |
airflow-api-server (bin) ---------+  (axum routes, proxy, dispatcher)
```

- `airflow-api-core` is the new shared application layer. It owns request→query orchestration, the FAB permission decision, the `/ui/*` BFF shapes, and error mapping. It returns typed `Result<Dto, UiError>`, not HTTP `Response`s.
- `airflow-api-server` keeps the axum glue: parse the path/query, call `airflow-api-core`, render JSON exactly as the reference (including the 422/404 shapes), and proxy when the native path is not eligible.
- `airflow-ui` server functions call the same `airflow-api-core` functions. The data is identical by construction because it is literally the same function and the same serializer.
- `airflow-ui-types` holds the DTOs used by both. Many `airflow-dags` response structs currently derive only `Serialize`; add `Deserialize` (or map to `airflow-ui-types`) so server fns can return them and the client can hydrate them.

This is a refactor of the current `airflow-api-server/src/units/*.rs` glue. The current handlers mix auth (`crate::auth::require` + `authorize`), parameter validation, service calls, and response shaping (`crates/airflow-api-server/src/units/airflow_dags.rs:294-360`). Splitting those three concerns is the work; the SQL stays in `airflow-dags`. Concretely, turn `airflow-api-server` into a lib+bin (or move the units into `airflow-api-core`): the binary keeps `main.rs`, `original.rs` and the axum router; the library keeps the unit handlers, `auth`, `permissions` and the future `/ui` BFF functions.

For the in-process bridge in §3.3, `airflow-api-core` would expose a `dispatch(route, params, req) -> Response` (or a typed wrapper) over the existing unit handlers; that is enough to start the first page without splitting every handler at once.

### 3.3 A pragmatic first step: reuse the existing handler in-process

For the first vertical slice, the fastest way to guarantee identical data is to call the existing unit handler from the server fn, in-process, with a synthetic request:

```rust
// In airflow-api-core, after moving the unit glue to a lib:
let req = Request::builder()
    .method(Method::GET)
    .uri("/api/v2/pools")
    .header(COOKIE, cookie)
    .body(Body::empty())?;
let response = airflow_conn::handle("GET /api/v2/pools", HashMap::new(), req).await;
let bytes = axum::body::to_bytes(response.into_body(), LIMIT).await?;
let dto: PoolCollection = serde_json::from_slice(&bytes)?;
```

This reuses the exact auth, visibility, parameter validation, SQL, and JSON shaping of the REST route. It costs one extra serialize/parse and couples the UI to the HTTP shape, so treat it as a migration bridge, not the steady state. Check the route’s native-eligibility predicate first (e.g. `reads_all_dags`); if it fails, return `UiError::FallbackToReact` **before** calling the handler, rather than trying to parse a proxied response. The bridge also needs the front door’s `Original` client for proxies; initialize it once in `main` and expose it through a `Lazy`/`OnceLock` or the Dioxus server context (Dioxus documents `Lazy<T>` for global server state in [its axum guide](https://dioxuslabs.com/learn/0.7/essentials/fullstack/axum)).

### 3.4 Error mapping and the “JSON string” trap

Several service functions return a pre-serialized JSON **string**:

- `airflow_dags::dag_details(...) -> Result<Option<String>, String>` builds a `Value` and returns `to_string()` (`crates/airflow-dags/src/dag_details.rs:271-280`).
- The axum handler writes that string as the body.

A server function declared as `-> Result<String>` would serialize that string **again** (the client receives a JSON string, not an object). The UI data layer must parse it into `serde_json::Value` or a typed DTO before returning. The same applies to `metadata::fetch` and any other `Result<String, _>` helper. Add a test that the server-fn output and the REST body parse to equal `serde_json::Value`s.

### 3.5 Permissions and data visibility are part of the data

The REST units do more than SQL: for many DAG routes they call `require_all_dags`, which proxies to the Python original unless the user has the global `DAGs` read (and, for some views, the extra resource read) (`crates/airflow-api-server/src/units/mod.rs:389-399`, `crates/airflow-api-server/src/auth.rs:174-205`).

A naive server fn that calls `airflow_dags::list_dags` directly would **bypass that visibility decision** and could show DAGs the user may not read. This is a security issue, not a formatting difference.

Mitigations, in order:

1. Implement the same readable-DAG filtering in `airflow-api-core` before porting such a page.
2. Until then, make the dispatcher capability-aware: if `!auth::reads_all_dags(user)` (or the route’s eligibility predicate fails), serve the **React** version of that page even if the path is ported. This keeps correctness and still lets the Rust UI ship for users where the native semantics are exact.
3. Never let a server fn call a service function that skips the authorization/visibility layer.

The capability fallback is a recurring pattern: per-Dag grants, plugin-bearing pages, non-root `base_url`, and unsupported locales can all send the user to React while the Rust UI matures.

### 3.6 SSR data strategy: shell first, tables later

SSR on every page is optional in Dioxus. For Airflow:

- SSR the shell (nav, breadcrumbs, page title, primary header) with small `use_server_future` calls. This is cheap and makes the page immediately useful.
- Let heavy tables/graphs/gantt/grid load on the client with `use_resource` and a skeleton, or use `use_server_future` only for the first screen of rows. The React UI is client-rendered today; users are used to a spinner.
- Avoid serializing a 50-row DAG list plus latest runs into every HTML response unless it demonstrably improves the experience. SSR is per-request CPU and DB work; the renderer pool starts at 4 and the DB queries are already the expensive part.
- If a page’s data is user-specific and permission-filtered, do not cache its SSR HTML in a shared cache.

This keeps hydration simple (skeletons on both sides) and keeps the server cost bounded.

### 3.7 Contract tests

For every ported route, add a test that:

1. Calls the axum handler with a fixture request (cookie or Bearer) and parses the body as `serde_json::Value`.
2. Calls the `airflow-api-core` function with the same principal/params and serializes it.
3. Asserts `Value` equality (not string equality; object order and float formatting may differ).
4. Covers a no-permission and a per-Dag-grant principal to prove the fallback.

This is the only way to keep “identical by construction” true after the first refactor.

---

## 4. Router, fallback and shared auth

### 4.1 Route table

Mirror the React tree exactly; the Dioxus `Route` enum is the ported-route allowlist. Start with pages whose backing API is already native:

| Page | React route | Backing data | Native today? |
|---|---|---|---|
| Pools | `/pools` | `GET /api/v2/pools` + writes | **Yes** (`airflow-conn`) |
| Variables | `/variables` | `GET /api/v2/variables` + writes | **Yes** (`airflow-conn`) |
| Connections | `/connections` | `GET /api/v2/connections` | **Yes** (`airflow-conn`) |
| Dags list | `/dags` | `GET /ui/dags` (+ `/ui/config`, state counts) | No — `/ui` BFF is proxied |
| Dag detail | `/dags/:dagId` | `/api/v2/dags/{id}/details` (native), `/ui/dags/{id}/latest_run`, `/ui/grid/*`, tabs | Partial |
| Dashboard | `/home` | `/ui/dashboard/*`, `/ui/dags` | No |
| Grid/Graph/Gantt/Calendar | nested tabs | `/ui/grid/*`, `/ui/gantt/*`, `/ui/calendar/*` | No |

Start with **Pools** or **Variables**, not Dags. They exercise the full stack (SSR, hydration, server fns, auth, CSRF, build, Playwright) without requiring the `/ui` BFF or the graph/grid widgets. Use them to prove the architecture before taking on `/ui/dags`.

### 4.2 Query strings are part of the URL contract

The React UI keeps filters, sorting, pagination and tab state in the URL (e.g. the Dags list reads tags/filters from `useSearchParams` in [`DagTags.tsx`](https://github.com/apache/airflow/blob/619a787ac81e8b7c8a9102fc78e3f0b00625d04e/airflow-core/src/airflow/ui/src/pages/DagsList/DagTags.tsx)). Dioxus 0.7 routes support typed query segments (`?limit&offset`), but a `Link` to a `Route` variant renders only the **declared** query fields; unknown parameters are not preserved automatically ([routing docs](https://dioxuslabs.com/learn/0.7/essentials/router/routes), [`routable.rs`](https://github.com/DioxusLabs/dioxus/blob/v0.7.10/packages/router/src/routable.rs)).

For parity, either:

- declare every page’s query contract in its `Route` variant (verbose but explicit, and keeps back/forward/bookmarks working), or
- build a small `Link`/navigator wrapper that appends the current query string, or
- keep filter-heavy pages on React until Dioxus has a first-class search-params hook.

Do not assume the router preserves “extra” query parameters. Test `?filter=x&page=2&order=-next_dagrun` round-trips.

Other URL semantics to test:

- trailing slash (`/dags/` vs `/dags`);
- percent-encoded path segments (`%2F`, spaces, non-ASCII DAG IDs, variable keys that contain `/`);
- route precedence (static > dynamic > catch-all);
- browser back/forward with nested layouts.

### 4.3 Full-page navigation between the two apps

- Rust → React: use a plain `<a href>` (or `document::eval("window.location.assign(...)")`). A Dioxus `Link` can only target a `Route` variant; unported paths are not variants. A full page load preserves the `_token` cookie, so auth is shared.
- React → Rust: React Router’s `<Link>` does client-side navigation and will render the React page even if the same URL is ported. To force the Rust page, replace the ported route’s React element with a tiny full-page redirect, or use a plain `<a>` for that nav item. Do this per ported route; don’t leave two implementations silently serving the same URL.
- Both apps are on the same origin and both use the `_token` cookie; there is no token handoff. Do not introduce localStorage tokens.

### 4.4 Setup-time choice and capability fallback

Add a deployment-level choice (config or env, read at startup). A dedicated, upstream-inert section is safer than reusing an existing one:

```toml
[rust_ui]
mode = "react"   # react | rust; default react during migration
```

or `AIRFLOW__RUST_UI__MODE=rust`. `react` is today’s behavior; `rust` uses Dioxus for ported routes and React for the rest. `/ui` redirects to `/` in rust-ui mode.

Then add a per-request capability check:

```text
if route is ported
   and user has global visibility required by the native implementation
   and no unsupported plugin/react_app is mounted on this page
   and [api] base_url has no path prefix
then Dioxus
else React
```

This is how the migration stays correct while the native surface is incomplete. It also answers the “end user chooses at setup time” requirement: the operator chooses the mode, and the dispatcher preserves correctness for users/situations the Rust page does not support yet.

### 4.5 Plugins

The three plugin extension points behave differently:

- **External views** (`external_views`): the React UI renders an `<iframe>` with `sandbox="allow-scripts allow-same-origin allow-forms allow-downloads"` ([`ExternalView.tsx:70-78`](https://github.com/apache/airflow/blob/619a787ac81e8b7c8a9102fc78e3f0b00625d04e/airflow-core/src/airflow/ui/src/pages/ExternalView.tsx#L70-L78)). A Dioxus `iframe` with the same attributes is straightforward. The URL comes from `/api/v2/plugins`.
- **UI actions** (`ui_actions`): link actions are plain hrefs; render them natively from the plugin JSON. React actions (`action_type: "react"`, `bundle_url`) need a React component host ([types](https://github.com/apache/airflow/blob/619a787ac81e8b7c8a9102fc78e3f0b00625d04e/airflow-core/src/airflow/ui/openapi-gen/requests/types.gen.ts#L1935-L1980)).
- **React apps** (`react_apps`): the React UI dynamically imports the plugin bundle and reads the component from `globalThis.AirflowPlugin` (or `globalThis[reactApp.name]`) ([`ReactPlugin.tsx:54-73`](https://github.com/apache/airflow/blob/619a787ac81e8b7c8a9102fc78e3f0b00625d04e/airflow-core/src/airflow/ui/src/pages/ReactPlugin.tsx#L54-L73)). Before loading, the host publishes its own React, ReactDOM, JSX runtime, ReactRouterDOM, ChakraUI and Emotion on `globalThis` so plugin bundles use the host copies ([`main.tsx:46-56`](https://github.com/apache/airflow/blob/619a787ac81e8b7c8a9102fc78e3f0b00625d04e/airflow-core/src/airflow/ui/src/main.tsx#L46-L56)). A Rust component cannot render it; a React island would need to reproduce that global host contract and the Chakra provider tree. `react_apps` also has inline page slots (`dashboard`, `dag_overview`, `task_overview`) in addition to `nav`/entity destinations; those slots need the island (or the page stays React).
- **Plugin routes are nested**, not just `/plugin/:page/*`: `pluginRoute` is mounted under the Dag, Run, Task, TaskInstance and Asset layouts, e.g. `/dags/<dagId>/plugin/<urlRoute>` ([`router.tsx:83-86, 154, 207, 239, 255, 286, 302`](https://github.com/apache/airflow/blob/619a787ac81e8b7c8a9102fc78e3f0b00625d04e/airflow-core/src/airflow/ui/src/router.tsx#L83-L302)). If a Rust page doesn’t model those nested plugin routes, the dispatcher must send the whole path to React rather than rendering a Rust tab shell.

Recommended split for v1:

- Port external views and link actions natively.
- Keep `react_apps`-bearing pages on React (capability fallback), or build a single React island for plugin mounting later. Do not claim plugin parity until the island exists.
- Base-level `react_apps` are preloaded into the React index by the server (`preload_bundle_urls` in `app.py`); the Dioxus index does not preload them. Treat their presence as a “keep this page React” signal.

This is compatible with “keep compatibility with Airflow UI plugins” if the fallback is explicit and tested; it is not compatible with “all plugin pages are Rust on day one”.

---

## 5. Build and ship

### 5.1 `dx` output and what to copy

`dx build --release --platform web` (or `dx bundle --web --release`) produces a `web` directory with a `server` binary and a `public` directory containing `index.html`, the wasm-bindgen glue, the hashed `.wasm`, JS/CSS assets and any `public` assets ([bundling tutorial](https://dioxuslabs.com/learn/0.7/tutorial/bundle), [`web.rs:1-20`](https://github.com/DioxusLabs/dioxus/blob/v0.7.10/packages/cli/src/build/web.rs#L1-L20)). For our architecture, copy only `public` to the runtime image and point `DIOXUS_PUBLIC_PATH` at it; the production server is our existing api-server, not the Dioxus-generated server.

DX detects the `fullstack` feature and builds a server target even with `@client`; `BuildArgs::into_targets` adds a server build when `fullstack_feature_enabled()` is true ([`cli/build.rs:110-143`](https://github.com/DioxusLabs/dioxus/blob/v0.7.10/packages/cli/src/cli/build.rs#L110-L143), [`fullstack_feature_enabled`](https://github.com/DioxusLabs/dioxus/blob/v0.7.10/packages/cli/src/build/request.rs#L2755-L2785)). Plan for a small server bin in the UI crate (or `@server --bin ...`) so the client build completes; discard the binary in Docker.

Put a `Dioxus.toml` in the UI crate root with `[application] asset_dir = "public"` and `[web.app] title = "Airflow"`; do **not** set `base_path` (T4/T5). For a workspace build, either run `dx build` with `crates/airflow-ui` as the working directory or add a workspace-root `Dioxus.toml` with `[application] sub_package = "airflow-ui"` (the CLI documents `sub_package` in the configure reference).

### 5.2 WASM size and optimization

At 0.7.10, `dx` release builds:

- set the web profile `opt-level = "s"` unless you define `[profile.web-release]`;
- run wasm-bindgen, then wasm-opt at `-Oz` by default (`WasmOptLevel::Z`), with `--strip-debug`;
- optionally pre-compress with brotli via `[web] pre_compress = true` (`wasm_opt.rs` defaults; [`config/web.rs:86-95`](https://github.com/DioxusLabs/dioxus/blob/v0.7.10/packages/cli/src/config/web.rs#L86-L95), [`wasm_opt.rs:78-126`](https://github.com/DioxusLabs/dioxus/blob/v0.7.10/packages/cli/src/wasm_opt.rs#L78-L126), [`web.rs` profile args](https://github.com/DioxusLabs/dioxus/blob/v0.7.10/packages/cli/src/build/request.rs#L3063-L3066)).

Two concrete traps:

- The docs say pre-compression is “enabled by default”, but the code default is `false` ([`config/web.rs:24,34`](https://github.com/DioxusLabs/dioxus/blob/v0.7.10/packages/cli/src/config/web.rs#L24-L34)). Set it explicitly.
- `BINARYEN_VERSION` is `129`, but the platform URLs hardcode `version_127` ([`wasm_opt.rs:10,141-151`](https://github.com/DioxusLabs/dioxus/blob/v0.7.10/packages/cli/src/wasm_opt.rs#L10-L151)); the downloaded binary is 127. Pin the binary in the image (or accept the download) and don’t assume the constant names the actual binary.

Dioxus’s own size guide is old but useful as a baseline: a TodoMVC wasm was 2.36 MB unoptimized and 234 KB after the size profile + wasm-opt ([optimizing docs](https://dioxuslabs.com/learn/0.7/guides/tips/optimizing)). Our app will be larger; measure after the first route. For route-level splitting, 0.7 has `#[component(lazy)]` backed by `wasm-split` ([wasm-split README](https://github.com/DioxusLabs/dioxus/blob/v0.7.10/packages/wasm-split/README.md)); enable it once the shell exceeds the budget, and test that hydration still works on a lazy route.

Suggested `[profile.web-release]` (verify with the first build):

```toml
[profile.web-release]
inherits = "release"
opt-level = "z"
lto = true
codegen-units = 1
panic = "abort"
strip = true
```

`dx` forces `profile.<name>.strip=false` during the asset build and lets wasm-opt strip; don’t fight that.

### 5.3 Docker, multi-arch, no Node

The final image still needs the React `dist` for fallback; only the Rust client build is new. A multi-stage build:

```dockerfile
# syntax=docker/dockerfile:1

# 1) WASM client: architecture-independent, build once on the build host.
FROM --platform=$BUILDPLATFORM rust:1.99-bookworm AS ui
WORKDIR /build
ENV DX_HOME=/root/.dx
RUN rustup target add wasm32-unknown-unknown
# Pin dx; binstall is much faster than compiling the CLI.
RUN curl -LsSf https://raw.githubusercontent.com/cargo-bins/cargo-binstall/main/install-from-binstall-release.sh | sh
RUN cargo binstall -y dioxus-cli@0.7.10
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
COPY scripts ./scripts
RUN --mount=type=cache,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,target=/build/target,id=dx-target-$TARGETARCH,sharing=locked \
    --mount=type=cache,target=/root/.dx,sharing=locked \
    sh -c 'cd crates/airflow-ui && dx build --release --platform web'

# 2) Native server: one per target arch.
FROM rust:1.99-bookworm AS build
WORKDIR /build
COPY Cargo.toml Cargo.lock ./
COPY crates/ ./crates/
COPY scripts/ ./scripts/
RUN --mount=type=cache,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,target=/build/target,id=server-target-$TARGETARCH,sharing=locked \
    cargo build --release --locked --bin run-original-stack # + the other binaries

# 3) Runtime.
FROM apache/airflow:3.4.0
USER root
COPY --from=build /build/target/release/run-original-stack /usr/local/bin/
# ... other binaries ...
COPY --from=ui /build/target/dx/airflow-ui/release/web/public /opt/airflow/ui-rust
ENV DIOXUS_PUBLIC_PATH=/opt/airflow/ui-rust
ENV RUST_UI_DIST=/opt/airflow/ui-dist
# No DIOXUS_ASSET_ROOT: the Dioxus app is mounted at the root.
USER airflow
```

Notes:

- `FROM --platform=$BUILDPLATFORM` for the wasm stage is the key to avoiding QEMU for wasm-opt/wasm-bindgen/esbuild; the WASM output is architecture-independent. Use a per-target `id=` on the server cache.
- `dx` downloads wasm-bindgen (matching the lockfile), wasm-opt (binaryen) and esbuild; no Node is needed ([`verify_web_tooling`](https://github.com/DioxusLabs/dioxus/blob/v0.7.10/packages/cli/src/build/web.rs#L46-L67), [`wasm_bindgen.rs`](https://github.com/DioxusLabs/dioxus/blob/v0.7.10/packages/cli/src/wasm_bindgen.rs), [`wasm_opt.rs:212-231`](https://github.com/DioxusLabs/dioxus/blob/v0.7.10/packages/cli/src/wasm_opt.rs#L212-L231)). For a hermetic build, pre-install these tools and set DX’s no-download mode; otherwise cache `$DX_HOME`. The default is platform-specific (`~/.dx` on macOS/Windows, `dirs::data_dir()/.dx` on Linux — `~/.local/share/.dx` for root), so set `DX_HOME=/root/.dx` explicitly in the image ([`workspace.rs:596-621`](https://github.com/DioxusLabs/dioxus/blob/v0.7.10/packages/cli/src/workspace.rs#L596-L621)).
- The server build must not enable the UI crate’s `web` feature; keep `web-sys`, `wasm-bindgen` and the WASM renderer under `web`. `crates/airflow-api-server/Cargo.toml` should depend on `airflow-ui` with `features = ["server"]` (and the UI crate’s `server` feature must enable `dioxus/server` and the server-only data crates).
- `DIOXUS_PUBLIC_PATH` is runtime; no compile-time base path is needed because the app is at `/`. If you ever set a Dioxus base path, the server build must also bake `DIOXUS_ASSET_ROOT` (release uses `option_env!`) and the client must call server functions with the same prefix; the 0.7.10 base-path/server-fn bug then applies (T4). Conversely, for the no-base-path design, make sure `DIOXUS_ASSET_ROOT` is **unset** at runtime: in debug builds `base_path()` reads it from the environment, and a stray value would make SSR trim/prefix routes that the client does not.
- Cargo-chef is good for the native server, but it does not model `dx`’s ad-hoc profiles and wasm toolchain; use BuildKit cache mounts plus sccache for the native build.

### 5.4 Hot reload

- `dx serve` builds client+server, provides RSX/asset hot reload, and can hot-patch Rust with `--hotpatch` (Subsecond) ([Dioxus 0.7 release](https://github.com/DioxusLabs/dioxus/releases/tag/v0.7.0), [0.7 docs](https://dioxuslabs.com/learn/0.7/)).
- For this repo, two loops are useful:
  1. **UI-only:** `dx serve --package airflow-ui` with mock data or a dev `airflow-api-core` implementation. Fast; no Python.
  2. **Integrated:** run `cargo run -p airflow-api-server` with `DIOXUS_PUBLIC_PATH` pointing at the `dx build` output, or point `dx serve @server --package airflow-api-server --bin run-original-stack`. The integrated loop is heavier because the front door starts the Python original.
- Rust changes restart the server unless `--hotpatch` works for the component; React Fast Refresh preserves state, Dioxus may not. Budget for this DX difference.

---

## 6. Testing

### 6.1 Rust-level SSR and routing tests

- **Component tests:** `dioxus_ssr::render_element(rsx! { ... })` for pure components; `dioxus_ssr::render(&vdom)` for a `VirtualDom`; `Renderer::pre_render = true` for hydration-marked output ([dioxus-ssr docs](https://docs.rs/dioxus-ssr/0.7.10/dioxus_ssr/)).
- **Router/handler tests:** build the inner Dioxus router with a test `ServeConfig`, call `tower::ServiceExt::oneshot` with a `Request` (with/without the `_token` cookie), and assert status, content type, HTML fragments, and hydration payload. This exercises SSR, i18n, auth and the route table without a browser.
- **Dispatcher tests:** table-test `is_ported` for every React route and every backend prefix (`/api/v2`, `/static`, `/ui`, `/pluginsv2`, `/auth`, `/health`), plus trailing slash and percent-encoded cases.
- **Contract tests:** REST JSON vs server-fn JSON for the same fixture; `serde_json::Value` equality, plus no-permission and per-Dag-grant principals.

### 6.2 Playwright

The upstream 3.4.0 suite is largely reusable because it uses roles/accessible names and stable `data-testid`s, not React internals (`tests/e2e/specs/*`, `tests/e2e/pages/*`). It logs in once and reuses the storage state (cookies + localStorage) ([`playwright.config.ts`](https://github.com/apache/airflow/blob/619a787ac81e8b7c8a9102fc78e3f0b00625d04e/airflow-core/src/airflow/ui/playwright.config.ts), [`global-setup.ts`](https://github.com/apache/airflow/blob/619a787ac81e8b7c8a9102fc78e3f0b00625d04e/airflow-core/src/airflow/ui/tests/e2e/global-setup.ts)).

Plan:

- Run the same suite against the mixed deployment (ported routes = Rust, unported = React). This is the strongest parity test: it exercises the fallback and the shared auth in one run.
- Keep the `data-testid` names and ARIA roles exactly; the tests depend on `[data-testid="dag-pause"]`, `[data-testid="table-list"]`, `[data-scope="dialog"]`, etc.
- Add a fixture that fails on `console` messages containing `hydration`, `deserialize`, `panic`, or `Uncaught`, and a check that the page has no `dio_el` hydration errors.
- Add screenshot comparisons (React-only vs mixed) per ported route; allow a small pixel threshold.
- For SSR correctness, use `request.get('/dags/...')` (or `curl`) with the cookie and assert the HTML contains the expected title/header and not just the spinner.

### 6.3 What “SSR output testing” should assert

- `200` with `text/html` for a ported page and a valid cookie.
- `307` to `/api/v2/auth/login?next=...` without a cookie.
- `403`/redirect for a user without permission (match the React behavior).
- The `<title>`/`<h1>` and at least one data field rendered by `use_server_future`.
- The hydration data script is present and the page hydrates without console errors.
- With streaming enabled: the first chunk is valid HTML, the final DOM contains the suspended content, and the status/headers were correct before the first chunk.

---

## 7. i18n at SSR time

### 7.1 The upstream data model

- **21 locales** (`ar ca de el en es fr he hi hu it ja ko nl pl pt ru th tr zh-CN zh-TW`) and **10 namespaces** (`common dashboard dags admin browse assets components hitl tasks dag`), 1.7 MB of JSON ([`i18n/config.ts:32-68`](https://github.com/apache/airflow/blob/619a787ac81e8b7c8a9102fc78e3f0b00625d04e/airflow-core/src/airflow/ui/src/i18n/config.ts#L32-L68), `ui/public/i18n/locales`).
- Files are i18next JSON: nested objects, `{{var}}` interpolation, `{{count, number}}` number formatting, plural suffixes `_zero/_one/_two/_few/_many/_other`, and `$t(namespace:key)` cross-references ([sample `dags.json`](https://github.com/apache/airflow/blob/619a787ac81e8b7c8a9102fc78e3f0b00625d04e/airflow-core/src/airflow/ui/public/i18n/locales/en/dags.json)).
- i18next selects the plural form with `Intl.PluralRules`; a `_zero` form wins for `count: 0` where it exists; a missing form inherits the plain key and then `_other` ([i18next plurals](https://www.i18next.com/translation-function/plurals)).
- The React client loads translations over HTTP from `${basePath}/static/i18n/locales/{{lng}}/{{ns}}.json?v=<version>` and detects the language from `localStorage → navigator → htmlTag` ([`config.ts:118-168`](https://github.com/apache/airflow/blob/619a787ac81e8b7c8a9102fc78e3f0b00625d04e/airflow-core/src/airflow/ui/src/i18n/config.ts#L118-L168)).
- Plugin-contributed languages are dynamic: `/static/i18n/languages.json` and `/static/i18n/locales/*` are served by the Python original, not the static dist ([`app.py:60-130`](https://github.com/apache/airflow/blob/619a787ac81e8b7c8a9102fc78e3f0b00625d04e/airflow-core/src/airflow/api_fastapi/core_api/app.py#L60-L130), and `crates/airflow-api-server/src/units/airflow_ui.rs:201-213` proxies them).

### 7.2 Do not use Fluent / `dioxus-i18n`

`dioxus-i18n` 0.6.0 is based on Project Fluent (`$name` syntax, `.ftl` files, Fluent plural rules) and would require converting the upstream JSON. That violates “keep all 21 upstream locales using the upstream translation JSON files” ([dioxus-i18n README](https://github.com/dioxus-community/dioxus-i18n)).

Implement a small i18next-compatible runtime instead:

- Lookup: split on `.` and `:` (namespace), support nested objects, then `$t(ns:key)` resolution with a recursion/cycle guard.
- Interpolation: `{{name}}`; `{{count, number}}` with locale-aware grouping; the upstream `missingInterpolationHandler` treats an explicitly undefined `count` as blank but prints `{{count, number}}` when the variable is absent ([`config.ts:129-136`](https://github.com/apache/airflow/blob/619a787ac81e8b7c8a9102fc78e3f0b00625d04e/airflow-core/src/airflow/ui/src/i18n/config.ts#L129-L136)). Match it or document the difference.
- Plurals: use CLDR plural categories for the 21 locales. `icu_plurals` + `icu_decimal` match CLDR, but add data size to the WASM; a generated table for 21 locales is smaller. Use the same Rust implementation on server and client so hydration is consistent even if it differs from the browser’s ICU version.
- Language normalization: port `convertDetectedLanguage` (`en-GB→en`, `pt-BR→pt`, `zh-HK→zh-TW`, `zh/SG→zh-CN`) rather than using a naive split ([`config.ts:80-115`](https://github.com/apache/airflow/blob/619a787ac81e8b7c8a9102fc78e3f0b00625d04e/airflow-core/src/airflow/ui/src/i18n/config.ts#L80-L115)).
- Dayjs locale data is separate; `chrono` alone does not localize month names. This is a UI-wide issue, not only SSR.

### 7.3 SSR locale negotiation

The server cannot read `localStorage`, so it must decide the locale from the request:

1. A new cookie `airflow_ui_locale` (set when the user changes language) — mirrors the localStorage choice.
2. `Accept-Language`, normalized with the upstream algorithm.
3. `en`.

Render the page with that locale and set the cookie on the response if it was inferred, so the client uses the same locale for hydration. On the client, read the cookie first, then localStorage, then `navigator`. The SSR and client must agree before the first render.

**Do not** fetch translations asynchronously after hydration without ensuring the initial render used the same locale; that produces a visible language flash and possible hydration text mismatches. Two safe options:

- inline the active locale’s JSON in the SSR HTML and initialize synchronously before hydration, or
- fetch the active locale JSON in `main` **before** `dioxus_web::launch`, rendering the SSR HTML in the meantime, then initialize and hydrate.

Plugin-contributed locales are not in the bundled set; either fetch them from `/static/i18n/locales/...` (the front door proxies them) or keep that language on React until the Rust loader can load plugin locales.

### 7.4 Other localStorage-driven hydration hazards

The React UI stores timezone, color mode, filters, table sorting, group expansion and graph direction in localStorage. None of these are available at SSR:

- **Timezone** affects rendered timestamps; SSR in UTC and client in `America/New_York` produces different text. Use a cookie for the timezone, or render dates client-only after hydration.
- **Color mode** can be handled without VDOM mismatch by an inline pre-hydration script that sets `data-theme`/`class` on `<html>` (outside the Dioxus root); the SSR HTML uses the default mode.
- **Filters/sorting/group state** should be applied in a `use_effect` after hydration (defaults on both sides), or moved to the URL/cookie. Expect a brief default-state flash if you keep localStorage only.
- **Locale** is covered above; it is the most visible.

The React UI has the same localStorage sources, but it is client-rendered, so it does not face an SSR mismatch.

---

## 8. Semantic traps (ranked)

| # | Trap | Evidence | Effect | Mitigation |
|---|---|---|---|---|
| T1 | **URL model is root-based, not `/ui`-based** | `router.tsx:333-336`; `index.html:5`; e2e `/dags/...` | A Dioxus `base_path="ui"` serves `/ui/dags`, breaking links/bookmarks and the React fallback | Mount Dioxus at the root; `/ui` redirects to `/` |
| T2 | **React UI uses a 34-endpoint `/ui/*` BFF, not only `/api/v2`** | `UI_API_PATTERNS`; `types.gen.ts` 34 `/ui` vs 94 `/api` | Calling `airflow-dags` for `/dags` returns a different shape (no latest runs) | Port the BFF per page, or bridge to Python; add contract tests |
| T3 | `Router::merge` panics with two fallbacks; nesting captures the whole subtree | [axum merge docs](https://docs.rs/axum/0.8.4/axum/routing/struct.Router.html#method.merge); `units/mod.rs:292`; Dioxus SSR fallback | Cannot compose the routers directly | Separate `Router` + `oneshot` dispatcher |
| T4 | **Base path + server functions panic in 0.7.10** | [`client.rs:34-52`](https://github.com/DioxusLabs/dioxus/blob/v0.7.10/packages/fullstack/src/client.rs#L34-L52); `dioxus/launch.rs:322-327`; [issue #5032](https://github.com/DioxusLabs/dioxus/issues/5032) | First server-fn call panics (`RelativeUrlWithoutBase`) when `base_path` is set | Avoid `base_path`; or bypass `dioxus::launch` on web and set an absolute server URL; or patch |
| T5 | **Dioxus base path is compile-time in release** | [`cli-config/src/lib.rs:78-96`](https://github.com/DioxusLabs/dioxus/blob/v0.7.10/packages/cli-config/src/lib.rs#L78-L96) | One image cannot serve multiple prefixes; runtime env is ignored in release | No base path for v1; gate prefix deployments to React |
| T6 | `[api] base_url` path prefixes must work without a rebuild | [Web Stack docs](https://airflow.apache.org/docs/apache-airflow/stable/administration-and-deployment/web-stack.html) | Rust UI under `/prefix` breaks absolute asset/router URLs | Capability fallback to React when `base_url` has a path |
| T7 | `public` missing → static router panic; missing `index.html` → SSR-only, no JS | [`server.rs:386-409`](https://github.com/DioxusLabs/dioxus/blob/v0.7.10/packages/fullstack-server/src/server.rs#L386-L409); [`config.rs:55-75`](https://github.com/DioxusLabs/dioxus/blob/v0.7.10/packages/fullstack-server/src/config.rs#L55-L75) | Server crash or non-interactive page | Copy `public`; set `DIOXUS_PUBLIC_PATH`; fail fast at startup |
| T8 | `dx build` still builds a server binary when `fullstack` is on | [`cli/build.rs:110-143`](https://github.com/DioxusLabs/dioxus/blob/v0.7.10/packages/cli/src/cli/build.rs#L110-L143) | Docker client build fails without a server bin | Add a small server bin or `@server --bin`; discard it |
| T9 | CLI 0.7.11 vs libs 0.7.10; `dioxus-server` 0.7.10 docs.rs build failed | [0.7.11 release](https://github.com/DioxusLabs/dioxus/releases/tag/v0.7.11); [docs.rs](https://docs.rs/dioxus-server/0.7.10/dioxus_server/) | Version drift; missing API docs; surprises | Pin both libs and CLI to `=0.7.10` (0.7.11 is CLI-only and trips the dx version guard); read source |
| T10 | `pre_compress` docs say default true; code default false | [`config/web.rs:24,34`](https://github.com/DioxusLabs/dioxus/blob/v0.7.10/packages/cli/src/config/web.rs#L24-L34) | Larger downloads | Set `[web] pre_compress = true` |
| T11 | Binaryen constant 129 but URL downloads 127; tools download at build time | [`wasm_opt.rs:10,141-151`](https://github.com/DioxusLabs/dioxus/blob/v0.7.10/packages/cli/src/wasm_opt.rs#L10-L151) | Non-hermetic, version confusion | Pin/install tools; cache `DX_HOME` |
| T12 | SSR renderer pool starts at 4; per-request VirtualDom | [`server.rs:257`](https://github.com/DioxusLabs/dioxus/blob/v0.7.10/packages/fullstack-server/src/server.rs#L257) | CPU/latency under load | SSR the shell; benchmark; keep tables client-side |
| T13 | `use_resource` during SSR vs `use_server_future` | [SSR docs](https://dioxuslabs.com/learn/0.7/essentials/fullstack/ssr) | Hydration mismatches | Use `use_server_future` / `use_loader`; `use_resource` only client-only |
| T14 | localStorage locale/timezone/theme/filters differ from SSR | [`TimezoneProvider.tsx:44`](https://github.com/apache/airflow/blob/619a787ac81e8b7c8a9102fc78e3f0b00625d04e/airflow-core/src/airflow/ui/src/context/timezone/TimezoneProvider.tsx#L44); i18n detection | Text/date mismatch, flashes | Cookie for locale/timezone; inline theme script; effects for filters |
| T15 | Streaming freezes status/headers; late head elements are client-only | [streaming docs](https://dioxuslabs.com/learn/0.7/essentials/fullstack/streaming) | Auth/404/title issues | Auth/status before first chunk; blocking head data |
| T16 | i18next JSON ≠ Fluent; `$t`, plurals, `count, number` | i18n JSON; [i18next plurals](https://www.i18next.com/translation-function/plurals) | Wrong strings/plurals or a conversion project | Custom i18next-compatible loader; test against upstream files |
| T17 | Query params are not automatically preserved by Dioxus `Link` | [routing docs](https://dioxuslabs.com/learn/0.7/essentials/router/routes) | Lost filters/sorting, broken shareable links | Model query fields or wrap navigation |
| T18 | Cookie auth + POST server fns need CSRF checks | Fetch default same-origin; `_token` HttpOnly/SameSite=Lax | CSRF on mutating server fns | Origin/Sec-Fetch-Site check; GET read-only |
| T19 | `require_all_dags` visibility is part of the data | `crates/airflow-api-server/src/units/mod.rs:389-399` | Direct service calls can leak DAGs to per-Dag-grant users | Port filtering or capability-fallback to React |
| T20 | Service helpers returning JSON strings double-encode in server fns | `crates/airflow-dags/src/dag_details.rs:271-280` | Client receives a string, not an object | Parse to `Value`/DTO in the data layer |
| T21 | `react_apps` need a React host; external views are iframes | [`ReactPlugin.tsx:54-73`](https://github.com/apache/airflow/blob/619a787ac81e8b7c8a9102fc78e3f0b00625d04e/airflow-core/src/airflow/ui/src/pages/ReactPlugin.tsx#L54-L73) | Rust cannot render plugin React components | Keep those pages React or build a React island |
| T22 | `IndexHtml` root id is `main`, not `root`; the type is not public | [`index_html.rs:46-101`](https://github.com/DioxusLabs/dioxus/blob/v0.7.10/packages/fullstack-server/src/index_html.rs#L46-L101); `lib.rs:49-50` | Custom index must use `id="main"`; limited customization | Separate index templates |
| T23 | Dioxus 0.8 is pre-release; 0.7→0.8 may break again | [crates.io versions](https://crates.io/crates/dioxus/versions) | Migration churn | Pin 0.7.10; isolate Dioxus behind `airflow-ui` |
| T24 | `set_server_url` is a `OnceLock`; calling twice panics | [`client.rs:497-510`](https://github.com/DioxusLabs/dioxus/blob/v0.7.10/packages/fullstack/src/client.rs#L497-L510) | Order-dependent startup crash | Set once; avoid competing launchers |
| T25 | JWT refresh is a Python middleware; Rust routes do not refresh | [`app.py:307-309`](https://github.com/apache/airflow/blob/619a787ac81e8b7c8a9102fc78e3f0b00625d04e/airflow-core/src/airflow/api_fastapi/core_api/app.py#L307-L309) | Rust UI sessions expire earlier than React | Port refresh or document the TTL |

---

## 9. Recommendation

1. **Correct the URL assumption before code.** The React UI routes at the deployment root (`/dags`, `/home`, …); `/ui` is the shell entry and BFF namespace. Mount the Dioxus app at the root with **no Dioxus `base_path`**. This preserves links/bookmarks and avoids the 0.7.10 base-path server-fn panic.
2. **Keep the Dioxus router separate** and dispatch via `tower::ServiceExt::oneshot` from the front door. Do not `merge`/`nest` (fallback conflict / subtree capture). Use the Dioxus `Route` enum (`Route::from_str`) as the ported-route allowlist.
3. **Use `/ui/api/*` for server fns and `/assets/*` for Dioxus assets.** Both are safe: `/ui/api` has no upstream route, and React uses `/static`, not root `/assets`. Change the existing `/ui/{*path}` route from `get` to `any` so `#[post]` server functions are not 405'd, and `/ui` redirects to `/` in rust-ui mode.
4. **Treat the `/ui/*` BFF as first-class work.** The React UI has 34 `/ui/*` endpoints; a server fn that calls only `airflow-dags` for the Dags page will produce different data. Create `airflow-api-core` as the shared application layer, port the BFF per page, and use the in-process-handler bridge as a temporary shortcut.
5. **Make the dispatcher capability-aware.** Fall back to React for per-Dag-grant users, plugin-bearing pages, non-root `base_url`, or unsupported locales. This keeps correctness while the Rust surface grows and is the practical answer to “route by route”.
6. **Start with `/pools` or `/variables`, not `/dags`.** They use already-native `/api/v2` endpoints and exercise SSR, hydration, auth, CSRF, build, Docker and Playwright. Then port `/ui/dags` and the Dags page.
7. **Auth/CSRF:** verify `_token` once in the dispatcher, insert a `CurrentUser` extension, read it in server fns, redirect to `/api/v2/auth/login?next=…` on 401, and enforce `Origin`/`Sec-Fetch-Site` on mutating server fns. Plan to port JWT refresh.
8. **i18n:** keep the upstream JSON, write an i18next-compatible loader (nested keys, `$t`, plural suffixes, `{{count, number}}`), do not adopt Fluent. SSR locale from a cookie + `Accept-Language`; initialize the client with the same locale before hydration.
9. **Build/ship:** `dx build --release --platform web` on `$BUILDPLATFORM`, native server per arch, copy `public` and set `DIOXUS_PUBLIC_PATH`; no Node; pin `dx` 0.7.10 and libs 0.7.10; cache `DX_HOME`/target/registry; set `pre_compress = true` and a size profile.
10. **Testing:** reuse the upstream Playwright suite (roles + `data-testid` parity) against the mixed deployment, add `oneshot` SSR tests, REST-vs-server-fn contract tests, and hydration-console checks. This is the acceptance bar that keeps “functional parity” real.
11. **Plugins:** external views (iframe) and link actions native; `react_apps`/React actions stay React (capability fallback) or get a dedicated React island later. Do not claim plugin parity before that.
12. **Pin and isolate.** Dioxus 0.8 is an alpha; 0.7.10 has open fullstack issues and a docs.rs build failure. Keep Dioxus-specific code inside `airflow-ui` so a future migration is contained.

Overall: the direction is viable, but the plan must change from “mount under `/ui`” to “mount at the root with a dispatcher” and must budget for the 34-endpoint `/ui/*` BFF. With those two corrections, a route-by-route migration is realistic; without them, the first ported page will be either URL-incompatible or data-incompatible.

---

## 10. Open questions for the maintainer

1. **URL contract:** confirm that the Rust UI must use the React URLs at the deployment root (`/dags/...`), not `/ui/dags/...`. If `/ui/dags/...` is a hard requirement, it conflicts with the 3.4.0 source and the `<base href>`/`base_url` contract.
2. **`/ui` BFF scope:** are the 34 `/ui/*` endpoints in scope for the Rust rewrite, and in what order? Is a temporary Python bridge acceptable for a ported page whose BFF is not yet native?
3. **First slice:** is `/pools` (or `/variables`) acceptable as the first end-to-end route, or must the first demo be `/dags` (which requires `/ui/dags`)?
4. **SSR depth:** is SSR of the shell enough, or must the first screen of table/graph data be in the initial HTML? This drives `use_server_future` vs client-only loading and the server cost.
5. **Per-Dag grants:** may the Rust UI fall back to React for users without global `DAGs` read, or must the native pages implement per-Dag filtering before they are enabled?
6. **Plugins:** for v1, may `react_apps`/React `ui_actions` pages stay on React? If not, is a React island (which React/Chakra version) acceptable JS interop?
7. **`[api] base_url` prefixes:** is a non-root deployment a hard requirement for the Rust UI? 0.7.10 cannot change the Dioxus base path at runtime; this needs a fork or a React fallback.
8. **Locale/timezone cookies:** may we add cookies for the UI language and timezone to make SSR deterministic, or must we preserve localStorage-only behavior?
9. **Auth refresh:** do we port `JWTRefreshMiddleware`, or accept that Rust UI sessions end at the token TTL?
10. **Build hermeticity:** is `dx` allowed to download wasm-bindgen/wasm-opt/esbuild during CI/Docker builds, or must the image be offline-reproducible with pinned tools?
11. **Base-path bug:** if a future `base_path` is needed, is a local vendored patch of `dioxus-fullstack` acceptable until #5032 is fixed?
12. **Acceptance bar:** is “upstream Playwright suite green against the mixed deployment + visual diff” the bar for each ported route, or is there a stricter parity checklist?
