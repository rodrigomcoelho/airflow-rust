//! The body of a `500`: the reference's Starlette handler answers `Internal Server Error` and keeps
//! the cause in the server log, so database and internal error text never reaches a client.

/// Logs `err` and returns the generic 500 JSON body.
pub fn body(err: impl std::fmt::Display) -> String {
    eprintln!("airflow: internal error: {err}");
    r#"{"detail":"Internal Server Error"}"#.to_string()
}

#[cfg(test)]
mod tests {
    #[test]
    fn internal_error_text_stays_out_of_the_response() {
        let body = super::body("password authentication failed for user \"airflow\"");
        assert_eq!(body, r#"{"detail":"Internal Server Error"}"#);
        assert!(!body.contains("password"));
    }
}
