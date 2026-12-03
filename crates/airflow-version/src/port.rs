//! Behaviour of the Airflow 3.4.0 version surface.
//!
//! Sources: `airflow-core/src/airflow/api_fastapi/core_api/routes/public/version.py:31-33`,
//! `airflow-core/src/airflow/utils/platform.py:55-63` (git_version comes from the packaged
//! `airflow/git_version` file, i.e. build metadata), and `airflow version` printing
//! `3.4.0\n` (measured in the reference container).

use serde::Serialize;

pub const VERSION: &str = "3.4.0";
pub const GIT_VERSION: &str = ".release:619a787ac81e8b7c8a9102fc78e3f0b00625d04e";

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct VersionInfo {
    pub version: &'static str,
    pub git_version: &'static str,
}

pub fn version_info() -> VersionInfo {
    VersionInfo {
        version: VERSION,
        git_version: GIT_VERSION,
    }
}

/// Body of `GET /api/v2/version`: serde_json keeps declaration order, as pydantic does.
pub fn json() -> String {
    serde_json::to_string(&version_info()).expect("VersionInfo always serialises")
}

/// `airflow version` prints the version and a newline, nothing else.
pub fn cli_line() -> String {
    format!("{VERSION}\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn json_key_order_matches_the_api() {
        let json = serde_json::to_string(&version_info()).expect("serialises");
        assert_eq!(
            json,
            r#"{"version":"3.4.0","git_version":".release:619a787ac81e8b7c8a9102fc78e3f0b00625d04e"}"#
        );
    }

    #[test]
    fn json_has_no_trailing_newline() {
        assert!(!json().ends_with('\n'));
    }

    #[test]
    fn cli_prints_version_and_newline() {
        assert_eq!(cli_line(), "3.4.0\n");
    }
}
