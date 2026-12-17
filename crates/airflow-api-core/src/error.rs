//! FastAPI-compatible error bodies.
//!
//! `HTTPException` answers `{"detail": "..."}`; a pydantic query validation failure answers
//! `{"detail": [{"type", "loc", "msg", "input", ...}]}` (see the shared factory in
//! `airflow-core/src/airflow/api_fastapi/core_api/openapi/exceptions.py`).

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ApiError {
    /// A route-specific 400 with a `detail` string.
    BadRequest(String),
    /// A query key the native implementation does not apply. It is rejected loudly, never
    /// dropped silently.
    Unsupported(String),
    /// The pydantic shape for a single query parameter.
    Invalid {
        field: String,
        input: String,
        message: String,
        kind: &'static str,
    },
    /// Database or configuration failure.
    Internal(String),
    /// A domain write already shaped its FastAPI error: keep its status and message.
    Response { status: u16, message: String },
}

fn quoted(value: &str) -> String {
    serde_json::to_string(value).expect("a string always serialises")
}

impl ApiError {
    pub fn status(&self) -> u16 {
        match self {
            ApiError::BadRequest(_) | ApiError::Unsupported(_) => 400,
            ApiError::Invalid { .. } => 422,
            ApiError::Internal(_) => 500,
            ApiError::Response { status, .. } => *status,
        }
    }

    pub fn body(&self) -> String {
        match self {
            ApiError::BadRequest(message) => format!(r#"{{"detail":{}}}"#, quoted(message)),
            ApiError::Unsupported(key) => format!(
                r#"{{"detail":{}}}"#,
                quoted(&format!(
                    "the native BFF does not apply the query parameter '{key}'"
                ))
            ),
            ApiError::Invalid {
                field,
                input,
                message,
                kind,
            } => {
                // FastAPI's field order: type, loc, msg, input, ctx.
                let context = match *kind {
                    "greater_than_equal" => r#","ctx":{"ge":0}"#.to_string(),
                    "greater_than" => r#","ctx":{"gt":0}"#.to_string(),
                    "less_than_equal" => message
                        .rsplit_once(' ')
                        .and_then(|(_, bound)| bound.parse::<i64>().ok())
                        .map(|bound| format!(r#","ctx":{{"le":{bound}}}"#))
                        .unwrap_or_default(),
                    _ => String::new(),
                };
                format!(
                    r#"{{"detail":[{{"type":{},"loc":["query",{}],"msg":{},"input":{}{}}}]}}"#,
                    quoted(kind),
                    quoted(field),
                    quoted(message),
                    quoted(input),
                    context
                )
            }
            ApiError::Internal(message) => {
                // The reference masks internal errors behind a generic 500 body.
                let _ = message;
                r#"{"detail":"Internal Server Error"}"#.to_string()
            }
            ApiError::Response { message, .. } => {
                format!(r#"{{"detail":{}}}"#, quoted(message))
            }
        }
    }
}

impl std::fmt::Display for ApiError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ApiError::BadRequest(message) | ApiError::Unsupported(message) => {
                formatter.write_str(message)
            }
            ApiError::Invalid { field, input, .. } => {
                write!(formatter, "invalid query parameter {field}={input}")
            }
            ApiError::Internal(message) => formatter.write_str(message),
            ApiError::Response { message, .. } => formatter.write_str(message),
        }
    }
}

impl std::error::Error for ApiError {}

impl From<airflow_dags::ApiError> for ApiError {
    /// Keep the domain layer's FastAPI status and `detail` instead of flattening it into a 500.
    fn from(error: airflow_dags::ApiError) -> Self {
        if let airflow_dags::ApiError::Internal(message) = error {
            return Self::Internal(message);
        }
        let status = error.status();
        let body: serde_json::Value = serde_json::from_str(&error.body())
            .unwrap_or_else(|_| serde_json::json!({ "detail": error.body() }));
        let message = match body.get("detail") {
            Some(serde_json::Value::String(message)) => message.clone(),
            Some(detail) => detail.to_string(),
            None => error.body(),
        };
        Self::Response { status, message }
    }
}

impl From<sqlx::Error> for ApiError {
    fn from(err: sqlx::Error) -> Self {
        ApiError::Internal(err.to_string())
    }
}

pub(crate) fn first_query_error(errors: Vec<airflow_dags::query::QueryParamError>) -> ApiError {
    let Some(first) = errors.into_iter().next() else {
        return ApiError::Internal("empty query validation errors".to_string());
    };
    ApiError::Invalid {
        field: first.field().to_string(),
        input: first.input,
        message: first.message,
        kind: first.kind,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn http_exception_shape() {
        let error = ApiError::BadRequest("`~` was supplied as dag_id".into());
        assert_eq!(error.status(), 400);
        assert_eq!(error.body(), r#"{"detail":"`~` was supplied as dag_id"}"#);
    }

    #[test]
    fn validation_error_shape() {
        let error = ApiError::Invalid {
            field: "limit".into(),
            input: "-1".into(),
            message: "Input should be greater than or equal to 0".into(),
            kind: "greater_than_equal",
        };
        assert_eq!(error.status(), 422);
        assert_eq!(
            error.body(),
            r#"{"detail":[{"type":"greater_than_equal","loc":["query","limit"],"msg":"Input should be greater than or equal to 0","input":"-1","ctx":{"ge":0}}]}"#
        );
    }

    #[test]
    fn unsupported_is_a_loud_400() {
        let error = ApiError::Unsupported("teams".into());
        assert_eq!(error.status(), 400);
        assert!(
            error
                .body()
                .contains("does not apply the query parameter 'teams'")
        );
    }

    #[test]
    fn internal_errors_are_masked() {
        assert_eq!(
            ApiError::Internal("connection refused: secret".into()).body(),
            r#"{"detail":"Internal Server Error"}"#
        );
    }
}
