//! The `dx` entrypoint. Production serves the app through `airflow-api-server`; this binary is
//! what the Dioxus CLI builds for `dx build`/`dx serve`.

fn main() {
    #[cfg(feature = "server")]
    dioxus::launch(airflow_ui::App);

    #[cfg(all(feature = "web", not(feature = "server")))]
    dioxus::launch(airflow_ui::App);

    #[cfg(not(any(feature = "web", feature = "server")))]
    eprintln!("airflow-ui: build with the `web` or `server` feature");
}
