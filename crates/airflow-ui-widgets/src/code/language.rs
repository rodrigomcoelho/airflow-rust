//! Languages accepted by the code viewer.
//!
//! Upstream registers exactly five Prism grammars
//! (`airflow-core/src/airflow/ui/src/utils/syntaxHighlighter.ts:31-35`): Python,
//! JSON, YAML, SQL and Bash. A fence with any other info string is rendered
//! without highlighting, as `react-syntax-highlighter` does for an unregistered
//! language.

/// A language the server-side highlighter understands.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum Language {
    /// No grammar; text is rendered verbatim.
    #[default]
    PlainText,
    /// Python, the DAG source language.
    Python,
    /// JSON payloads (XCom, variables, rendered templates).
    Json,
    /// YAML configuration.
    Yaml,
    /// SQL.
    Sql,
    /// Shell scripts.
    Bash,
}

impl Language {
    /// Maps a fence info string, file extension or API `language` value.
    ///
    /// Aliases follow Prism's language names; unknown values are
    /// [`Language::PlainText`] rather than an error, matching the React
    /// markdown block that falls back to the `text` label.
    pub fn from_token(token: &str) -> Self {
        match token.trim().to_ascii_lowercase().as_str() {
            "python" | "py" | "python3" | "py3" => Self::Python,
            "json" | "jsonc" | "json5" => Self::Json,
            "yaml" | "yml" => Self::Yaml,
            "sql" | "postgres" | "postgresql" | "mysql" | "sqlite" => Self::Sql,
            "bash" | "sh" | "shell" | "zsh" | "console" => Self::Bash,
            _ => Self::PlainText,
        }
    }

    /// The syntect syntax name, or `None` for plain text.
    pub const fn syntax_name(self) -> Option<&'static str> {
        match self {
            Self::PlainText => None,
            Self::Python => Some("Python"),
            Self::Json => Some("JSON"),
            Self::Yaml => Some("YAML"),
            Self::Sql => Some("SQL"),
            Self::Bash => Some("Bourne Again Shell (bash)"),
        }
    }

    /// The canonical lowercase name shown in a fence header.
    pub const fn label(self) -> &'static str {
        match self {
            Self::PlainText => "text",
            Self::Python => "python",
            Self::Json => "json",
            Self::Yaml => "yaml",
            Self::Sql => "sql",
            Self::Bash => "bash",
        }
    }
}
