//! `POST /api/v2/dags/{dag_id}/favorite` and `/unfavorite`.
//!
//! Source: `core_api/routes/public/dags.py:461-521`: 404 for an unknown Dag, 409 for the same
//! transition twice, and one `dag_favorite` row keyed by `(user_id, dag_id)`.

use sqlx::PgPool;

#[derive(Debug, PartialEq, Eq)]
pub enum FavoriteError {
    NotFound,
    AlreadyFavorite,
    NotFavorite,
    Database,
}

fn database(err: sqlx::Error) -> FavoriteError {
    eprintln!("airflow: dag favorite: {err}");
    FavoriteError::Database
}

/// Adds or removes the caller's favorite row; `favorite=false` is the unfavorite route.
pub async fn set_favorite(
    dag_id: &str,
    user_id: &str,
    favorite: bool,
) -> Result<(), FavoriteError> {
    let pool = airflow_db::pool().await.ok_or(FavoriteError::Database)?;
    set_favorite_in(pool, dag_id, user_id, favorite).await
}

async fn set_favorite_in(
    pool: &PgPool,
    dag_id: &str,
    user_id: &str,
    favorite: bool,
) -> Result<(), FavoriteError> {
    let exists: bool = sqlx::query_scalar("select exists(select 1 from dag where dag_id = $1)")
        .bind(dag_id)
        .fetch_one(pool)
        .await
        .map_err(database)?;
    if !exists {
        return Err(FavoriteError::NotFound);
    }
    let marked: bool = sqlx::query_scalar(
        "select exists(select 1 from dag_favorite where dag_id = $1 and user_id = $2)",
    )
    .bind(dag_id)
    .bind(user_id)
    .fetch_one(pool)
    .await
    .map_err(database)?;
    match (favorite, marked) {
        (true, true) => Err(FavoriteError::AlreadyFavorite),
        (false, false) => Err(FavoriteError::NotFavorite),
        (true, false) => {
            sqlx::query("insert into dag_favorite (user_id, dag_id) values ($1, $2)")
                .bind(user_id)
                .bind(dag_id)
                .execute(pool)
                .await
                .map_err(database)?;
            Ok(())
        }
        (false, true) => {
            sqlx::query("delete from dag_favorite where dag_id = $1 and user_id = $2")
                .bind(dag_id)
                .bind(user_id)
                .execute(pool)
                .await
                .map_err(database)?;
            Ok(())
        }
    }
}

impl FavoriteError {
    pub fn status(&self) -> u16 {
        match self {
            FavoriteError::NotFound => 404,
            FavoriteError::AlreadyFavorite | FavoriteError::NotFavorite => 409,
            FavoriteError::Database => 500,
        }
    }

    pub fn body(&self, dag_id: &str) -> String {
        let message = match self {
            FavoriteError::NotFound => format!("Dag with id '{dag_id}' not found"),
            FavoriteError::AlreadyFavorite => "Dag is already marked as favorite".to_string(),
            FavoriteError::NotFavorite => "Dag is not marked as favorite".to_string(),
            FavoriteError::Database => "Internal Server Error".to_string(),
        };
        format!(
            r#"{{"detail":{}}}"#,
            serde_json::to_string(&message).unwrap_or_default()
        )
    }
}
