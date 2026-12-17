//! The `dx` entrypoint. Production serves the app through `airflow-api-server`; this binary is
//! what the Dioxus CLI builds for `dx build`/`dx serve`.

/// Print Rust panics to the browser console. Without a hook a release wasm build only reports
/// `RuntimeError: unreachable`, which hides the panic message and location.
#[cfg(all(feature = "web", target_arch = "wasm32"))]
fn install_panic_hook() {
    std::panic::set_hook(Box::new(|info| {
        web_sys::console::error_1(&format!("airflow-ui panic: {info}").into());
    }));
}

fn main() {
    #[cfg(feature = "server")]
    dioxus::launch(airflow_ui::App);

    #[cfg(all(feature = "web", not(feature = "server")))]
    {
        install_panic_hook();
        #[cfg(target_arch = "wasm32")]
        airflow_ui::base_path::init_client();
        dioxus::launch(airflow_ui::App);
    }

    #[cfg(not(any(feature = "web", feature = "server")))]
    eprintln!("airflow-ui: build with the `web` or `server` feature");
}
