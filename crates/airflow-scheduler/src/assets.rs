//! Asset scheduling for the native scheduler.
//!
//! Sources: `models/dag.py:720-863` (`dags_needing_dagruns`), `jobs/scheduler_job_runner.py:3012-3158`
//! (`_create_dag_runs_asset_triggered` and its helpers), `:2887-3010` (the asset-gated scheduled
//! run), `:4284-4430` (`_update_asset_orphanage`), `assets/evaluation.py` and `models/asset.py`
//! (`AssetDagRunQueue`, `AssetActive`, `build_consumed_by_dag_clause`).
//!
//! The condition tree and its evaluation are pure and unit-tested here; the queries live next to
//! them because they all read the same tables.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::{PgPool, Postgres, Row, Transaction};

use crate::port::{
    Scheduler, SchedulerError, dag_version_document, latest_dag_versions, resolved_bundle_version,
};

/// `DagRun.generate_run_id` for an asset-triggered run: no logical date, so the random suffix
/// (`asset_triggered__<run_after>_<random>`) keeps two runs of the same instant apart.
fn asset_run_id(run_after: DateTime<Utc>) -> String {
    format!(
        "asset_triggered__{}_{}",
        airflow_dags::dags_write::python_isoformat(run_after),
        random_suffix()
    )
}

/// `get_random_string()` (`utils/strings.py`): 8 characters from letters and digits.
fn random_suffix() -> String {
    const CHOICES: &[u8] = b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
    uuid::Uuid::new_v4()
        .as_bytes()
        .iter()
        .take(8)
        .map(|byte| CHOICES[usize::from(*byte) % CHOICES.len()] as char)
        .collect()
}

/// `DagRun.active_runs_of_dags(exclude_backfill=True)`: queued or running runs per Dag, backfill
/// runs excluded.
async fn active_runs_of_dags(
    tx: &mut Transaction<'_, Postgres>,
    dag_ids: &[String],
) -> Result<HashMap<String, i64>, sqlx::Error> {
    let rows = sqlx::query(
        r#"
        select dag_id, count(*) as active
          from dag_run
         where dag_id = any($1) and state in ('queued', 'running') and run_type != 'backfill'
         group by dag_id
        "#,
    )
    .bind(dag_ids)
    .fetch_all(&mut **tx)
    .await?;
    Ok(rows
        .iter()
        .map(|row| (row.get("dag_id"), row.get("active")))
        .collect())
}

/// Readiness of one scheduler pass (`dags_needing_dagruns`).
#[derive(Default)]
pub(crate) struct AssetReadiness {
    /// Dag id -> latest queued-event creation time; only satisfied asset-triggered Dags.
    pub(crate) triggered: HashMap<String, DateTime<Utc>>,
    /// Asset-gated Dags whose condition the queued events satisfy.
    pub(crate) gated_ready: HashSet<String>,
    /// Facts of the latest serialized version of the Dags that own queued rows.
    facts: HashMap<String, Arc<crate::state::DagFacts>>,
    /// The Dag version each fact set came from, so run creation reads the same version.
    versions: HashMap<String, String>,
    /// Active assets and alias expansions for the conditions of those Dags.
    pub(crate) resolution: AssetResolution,
}

/// One node of a Dag's serialized `asset_condition` (`SerializedAssetBase`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AssetCondition {
    Asset {
        name: String,
        uri: String,
    },
    Alias {
        name: String,
    },
    Ref {
        name: Option<String>,
        uri: Option<String>,
    },
    All(Vec<AssetCondition>),
    Any(Vec<AssetCondition>),
}

/// The asset scheduling facts of one Dag version, parsed from its serialized timetable.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AssetSchedule {
    pub condition: Option<AssetCondition>,
    /// `Timetable.asset_triggered`: the Dag creates runs from asset events.
    pub triggered: bool,
    /// `Timetable.asset_gated`: the time-based run waits for the asset condition.
    pub gated: bool,
    /// `Timetable.partitioned`: the partitioned path (a later change owns it).
    pub partitioned: bool,
    /// `Timetable.batch_asset_events`: one run consumes every queued event.
    pub batch_asset_events: bool,
}

impl AssetSchedule {
    /// Parse the timetable of a serialized Dag payload (`data["dag"]`).
    pub fn from_dag(dag: &Value) -> Self {
        let Some(timetable) = dag.get("timetable") else {
            return Self::default();
        };
        let Some(kind) = timetable.get("__type").and_then(Value::as_str) else {
            return Self::default();
        };
        let var = timetable.get("__var");
        let batch = |var: Option<&Value>| {
            var.and_then(|var| var.get("batch_asset_events"))
                .and_then(Value::as_bool)
                .unwrap_or(true)
        };
        let (triggered, gated, partitioned, batch_asset_events) = match kind {
            "airflow.timetables.simple.AssetTriggeredTimetable" => (true, false, false, batch(var)),
            "airflow.timetables.simple.PartitionedAssetTimetable" => {
                (true, false, true, batch(var))
            }
            "airflow.timetables.assets.AssetOrTimeSchedule" => (true, false, false, batch(var)),
            "airflow.timetables.assets.AssetAndTimeSchedule" => (false, true, false, false),
            _ => return Self::default(),
        };
        Self {
            condition: var
                .and_then(|var| var.get("asset_condition"))
                .and_then(|condition| parse_condition(condition).ok()),
            triggered,
            gated,
            partitioned,
            batch_asset_events,
        }
    }

    /// `AssetEvaluator.run`: whether the condition is satisfied by the true asset keys.
    pub fn ready(
        &self,
        statuses: &HashSet<(String, String)>,
        resolution: &AssetResolution,
    ) -> bool {
        self.condition
            .as_ref()
            .is_some_and(|condition| condition.evaluate(statuses, resolution))
    }

    /// Every alias the condition names, for one expansion query per pass.
    pub fn aliases(&self, into: &mut HashSet<String>) {
        if let Some(condition) = &self.condition {
            condition.aliases(into);
        }
    }

    /// Every ref and alias of the condition, for one resolution query per pass.
    pub fn collect_assets(
        &self,
        refs: &mut Vec<(Option<String>, Option<String>)>,
        aliases: &mut HashSet<String>,
    ) {
        if let Some(condition) = &self.condition {
            condition.collect_assets(refs, aliases);
        }
    }
}

impl AssetCondition {
    pub fn evaluate(
        &self,
        statuses: &HashSet<(String, String)>,
        resolution: &AssetResolution,
    ) -> bool {
        let has = |key: &(String, String)| {
            statuses
                .iter()
                .any(|(name, uri)| name == &key.0 && uri == &key.1)
        };
        match self {
            Self::Asset { name, uri } => has(&(name.clone(), uri.clone())),
            Self::Alias { name } => resolution
                .aliases
                .get(name)
                .is_some_and(|assets| assets.iter().any(has)),
            Self::Ref { name, uri } => resolution
                .resolve_ref(name.as_deref(), uri.as_deref())
                .is_some_and(|key| has(&key)),
            Self::All(objects) => objects
                .iter()
                .all(|object| object.evaluate(statuses, resolution)),
            Self::Any(objects) => objects
                .iter()
                .any(|object| object.evaluate(statuses, resolution)),
        }
    }

    fn aliases(&self, into: &mut HashSet<String>) {
        match self {
            Self::Alias { name } => {
                into.insert(name.clone());
            }
            Self::All(objects) | Self::Any(objects) => {
                for object in objects {
                    object.aliases(into);
                }
            }
            _ => {}
        }
    }

    fn collect_assets(
        &self,
        refs: &mut Vec<(Option<String>, Option<String>)>,
        aliases: &mut HashSet<String>,
    ) {
        match self {
            Self::Asset { .. } => {}
            Self::Alias { name } => {
                aliases.insert(name.clone());
            }
            Self::Ref { name, uri } => refs.push((name.clone(), uri.clone())),
            Self::All(objects) | Self::Any(objects) => {
                for object in objects {
                    object.collect_assets(refs, aliases);
                }
            }
        }
    }
}

/// What the database resolves for the refs and aliases of one pass: active assets by name and
/// by URI (`resolve_ref_to_asset`) and the assets associated with each alias
/// (`expand_alias_to_assets`).
#[derive(Debug, Clone, Default)]
pub struct AssetResolution {
    pub by_name: HashMap<String, String>,
    pub by_uri: HashMap<String, String>,
    pub aliases: HashMap<String, Vec<(String, String)>>,
}

impl AssetResolution {
    /// `resolve_ref_to_asset`: only active assets resolve, and both fields must match when given.
    fn resolve_ref(&self, name: Option<&str>, uri: Option<&str>) -> Option<(String, String)> {
        match (name, uri) {
            (Some(name), uri) => {
                let active_uri = self.by_name.get(name)?;
                if uri.is_some_and(|uri| uri != active_uri) {
                    return None;
                }
                Some((name.to_string(), active_uri.clone()))
            }
            (None, Some(uri)) => {
                let active_name = self.by_uri.get(uri)?;
                Some((active_name.clone(), uri.to_string()))
            }
            (None, None) => None,
        }
    }
}

/// The `__var` body of a serialized object, or the object itself when flattened.
fn body(value: &Value) -> Option<&serde_json::Map<String, Value>> {
    match value.get("__var") {
        Some(Value::Object(map)) => Some(map),
        Some(_) => None,
        None => value.as_object(),
    }
}

fn text(map: &serde_json::Map<String, Value>, key: &str) -> Option<String> {
    map.get(key).and_then(Value::as_str).map(str::to_string)
}

/// Decode `encode_asset_like` (assets, aliases, refs and boolean conditions).
fn parse_condition(value: &Value) -> Result<AssetCondition, ()> {
    let kind = value.get("__type").and_then(Value::as_str).ok_or(())?;
    match kind {
        "asset" => {
            let map = body(value).ok_or(())?;
            Ok(AssetCondition::Asset {
                name: text(map, "name").ok_or(())?,
                uri: text(map, "uri").ok_or(())?,
            })
        }
        "asset_alias" => Ok(AssetCondition::Alias {
            name: text(body(value).ok_or(())?, "name").ok_or(())?,
        }),
        "asset_ref" => {
            let map = body(value).ok_or(())?;
            let name = text(map, "name");
            let uri = text(map, "uri");
            if name.is_none() && uri.is_none() {
                return Err(());
            }
            Ok(AssetCondition::Ref { name, uri })
        }
        "asset_all" | "asset_any" => {
            let objects = value
                .get("objects")
                .or_else(|| body(value).and_then(|map| map.get("objects")))
                .and_then(Value::as_array)
                .ok_or(())?;
            let objects = objects
                .iter()
                .map(parse_condition)
                .collect::<Result<Vec<_>, _>>()?;
            Ok(if kind == "asset_all" {
                AssetCondition::All(objects)
            } else {
                AssetCondition::Any(objects)
            })
        }
        _ => Err(()),
    }
}

/// A serialized document that cannot be decoded or has an unexpected shape, as opposed to a
/// real SQL error: the Dag is skipped and the pass goes on.
fn unreadable_dag(err: &sqlx::Error) -> bool {
    !matches!(
        err,
        sqlx::Error::Database(_)
            | sqlx::Error::Io(_)
            | sqlx::Error::Tls(_)
            | sqlx::Error::PoolTimedOut
            | sqlx::Error::PoolClosed
            | sqlx::Error::WorkerCrashed
    )
}

/// One `asset_dag_run_queue` row joined to its asset, with the 3.4.1 consumed-by-Dag check.
#[derive(Debug, Clone)]
pub struct QueuedRow {
    pub target_dag_id: String,
    pub asset_event_id: i32,
    pub created_at: DateTime<Utc>,
    pub asset_name: String,
    pub asset_uri: String,
    pub consumed: bool,
}

/// All queued asset rows, like the reference's single `select(AssetDagRunQueue, consumed)`.
pub async fn queued_rows(
    tx: &mut Transaction<'_, Postgres>,
) -> Result<Vec<QueuedRow>, sqlx::Error> {
    let rows = sqlx::query(
        r#"
        select q.target_dag_id, q.asset_event_id, q.created_at,
               a.name as asset_name, a.uri as asset_uri,
               exists (
                   select 1 from dagrun_asset_event dae
                     join dag_run dr on dr.id = dae.dag_run_id
                    where dr.dag_id = q.target_dag_id and dae.event_id = q.asset_event_id
               ) as consumed
          from asset_dag_run_queue q
          join asset a on a.id = q.asset_id
        "#,
    )
    .fetch_all(&mut **tx)
    .await?;
    rows.iter()
        .map(|row| {
            Ok(QueuedRow {
                target_dag_id: row.try_get("target_dag_id")?,
                asset_event_id: row.try_get("asset_event_id")?,
                created_at: row.try_get("created_at")?,
                asset_name: row.try_get("asset_name")?,
                asset_uri: row.try_get("asset_uri")?,
                consumed: row.try_get("consumed")?,
            })
        })
        .collect()
}

/// The reference deletes, row by row, every queued row of a Dag that no longer depends on an
/// asset (`dag_model.asset_expression is None`); one statement deletes the same rows.
pub async fn delete_stale_queue_rows(
    tx: &mut Transaction<'_, Postgres>,
) -> Result<u64, sqlx::Error> {
    let deleted = sqlx::query(
        r#"
        delete from asset_dag_run_queue q
         using dag d
         where d.dag_id = q.target_dag_id
           and (d.asset_expression is null or d.asset_expression::text = 'null')
        "#,
    )
    .execute(&mut **tx)
    .await?;
    Ok(deleted.rows_affected())
}

/// Resolve the refs and aliases of the pass's conditions: one query for the active assets they
/// name and one for the assets associated with their aliases.
pub async fn resolve_assets(
    tx: &mut Transaction<'_, Postgres>,
    refs: &[(Option<String>, Option<String>)],
    aliases: &[String],
) -> Result<AssetResolution, sqlx::Error> {
    let mut resolution = AssetResolution::default();
    let names: Vec<String> = refs.iter().filter_map(|(name, _)| name.clone()).collect();
    let uris: Vec<String> = refs.iter().filter_map(|(_, uri)| uri.clone()).collect();
    if !names.is_empty() || !uris.is_empty() {
        let rows =
            sqlx::query("select name, uri from asset_active where name = any($1) or uri = any($2)")
                .bind(&names)
                .bind(&uris)
                .fetch_all(&mut **tx)
                .await?;
        for row in &rows {
            let name: String = row.try_get("name")?;
            let uri: String = row.try_get("uri")?;
            resolution.by_name.insert(name.clone(), uri.clone());
            resolution.by_uri.insert(uri, name);
        }
    }
    if !aliases.is_empty() {
        let rows = sqlx::query(
            r#"
            select al.name as alias_name, a.name, a.uri
              from asset_alias al
              join asset_alias_asset aa on aa.alias_id = al.id
              join asset a on a.id = aa.asset_id
             where al.name = any($1)
            "#,
        )
        .bind(aliases)
        .fetch_all(&mut **tx)
        .await?;
        for row in &rows {
            resolution
                .aliases
                .entry(row.try_get("alias_name")?)
                .or_default()
                .push((row.try_get("name")?, row.try_get("uri")?));
        }
    }
    Ok(resolution)
}

/// Dags already at `max_active_runs` with queued or running runs, excluded from the
/// asset-triggered bucket (`dags_needing_dagruns`'s `exclusion_list`).
pub async fn dags_at_max_active_runs(
    tx: &mut Transaction<'_, Postgres>,
    dag_ids: &[String],
) -> Result<HashSet<String>, sqlx::Error> {
    let rows = sqlx::query(
        r#"
        select d.dag_id
          from dag d
          join dag_run dr on dr.dag_id = d.dag_id
         where d.dag_id = any($1)
           and dr.state in ('queued', 'running')
         group by d.dag_id
        having count(*) >= max(d.max_active_runs)
        "#,
    )
    .bind(dag_ids)
    .fetch_all(&mut **tx)
    .await?;
    Ok(rows
        .iter()
        .map(|row| row.get::<String, _>("dag_id"))
        .collect())
}

/// One Dag row locked by the selection query.
#[derive(Debug, Clone)]
pub struct DueDag {
    pub dag_id: String,
    pub max_active_runs: Option<i32>,
    pub bundle_version: Option<String>,
    pub timetable_asset_gated: bool,
    pub next_dagrun: Option<DateTime<Utc>>,
    pub next_dagrun_data_interval_start: Option<DateTime<Utc>>,
    pub next_dagrun_data_interval_end: Option<DateTime<Utc>>,
    pub next_dagrun_create_after: Option<DateTime<Utc>>,
}

/// `dags_needing_dagruns`'s locked selection: asset-triggered Dags, gated Dags whose condition
/// and time are both due, and plain time-based Dags, under the same filters and ordering.
pub async fn select_due_dags(
    tx: &mut Transaction<'_, Postgres>,
    asset_triggered: &[String],
    gated_ready: &[String],
    limit: i64,
) -> Result<Vec<DueDag>, sqlx::Error> {
    let rows = sqlx::query(
        r#"
        select d.dag_id, d.max_active_runs, d.bundle_version, d.timetable_asset_gated,
               d.next_dagrun, d.next_dagrun_data_interval_start,
               d.next_dagrun_data_interval_end, d.next_dagrun_create_after
          from dag d
         where not d.is_paused and not d.is_draining and not d.is_stale
           and not d.has_import_errors and not d.exceeds_max_non_backfill
           and (
                d.dag_id = any($1)
                or (d.dag_id = any($2) and d.next_dagrun_create_after <= now())
                or (not d.timetable_asset_gated and d.next_dagrun_create_after <= now())
           )
         order by d.next_dagrun_create_after
         limit $3
         for no key update of d skip locked
        "#,
    )
    .bind(asset_triggered)
    .bind(gated_ready)
    .bind(limit)
    .fetch_all(&mut **tx)
    .await?;
    rows.iter()
        .map(|row| {
            Ok(DueDag {
                dag_id: row.try_get("dag_id")?,
                max_active_runs: row.try_get("max_active_runs")?,
                bundle_version: row.try_get("bundle_version")?,
                timetable_asset_gated: row.try_get("timetable_asset_gated")?,
                next_dagrun: row.try_get("next_dagrun")?,
                next_dagrun_data_interval_start: row.try_get("next_dagrun_data_interval_start")?,
                next_dagrun_data_interval_end: row.try_get("next_dagrun_data_interval_end")?,
                next_dagrun_create_after: row.try_get("next_dagrun_create_after")?,
            })
        })
        .collect()
}

/// One queued row locked by the asset-triggered run creation (`_lock_queued_asset_records`).
#[derive(Debug, Clone)]
pub struct LockedRow {
    pub asset_event_id: i32,
    pub asset_name: String,
    pub asset_uri: String,
}

/// `_lock_queued_asset_records`: the Dag's queued rows, `FOR UPDATE SKIP LOCKED`, so two
/// schedulers never consume the same event.
pub async fn lock_queued_rows(
    tx: &mut Transaction<'_, Postgres>,
    dag_id: &str,
) -> Result<Vec<LockedRow>, sqlx::Error> {
    let rows = sqlx::query(
        r#"
        select q.asset_event_id, a.name as asset_name, a.uri as asset_uri
          from asset_dag_run_queue q
          join asset a on a.id = q.asset_id
         where q.target_dag_id = $1
         order by q.asset_event_id
         for update of q skip locked
        "#,
    )
    .bind(dag_id)
    .fetch_all(&mut **tx)
    .await?;
    rows.iter()
        .map(|row| {
            Ok(LockedRow {
                asset_event_id: row.try_get("asset_event_id")?,
                asset_name: row.try_get("asset_name")?,
                asset_uri: row.try_get("asset_uri")?,
            })
        })
        .collect()
}

/// The event ids of the rows this scheduler locked.
pub fn locked_event_ids(locked: &[LockedRow]) -> Vec<i32> {
    locked.iter().map(|row| row.asset_event_id).collect()
}

/// The queued event ids of a Dag that one of its runs already consumed.
pub async fn consumed_event_ids(
    tx: &mut Transaction<'_, Postgres>,
    dag_id: &str,
) -> Result<HashSet<i32>, sqlx::Error> {
    let ids: Vec<i32> = sqlx::query_scalar(
        r#"
        select q.asset_event_id
          from asset_dag_run_queue q
         where q.target_dag_id = $1
           and exists (
               select 1 from dagrun_asset_event dae
                 join dag_run dr on dr.id = dae.dag_run_id
                where dr.dag_id = q.target_dag_id and dae.event_id = q.asset_event_id
           )
        "#,
    )
    .bind(dag_id)
    .fetch_all(&mut **tx)
    .await?;
    Ok(ids.into_iter().collect())
}

/// The statuses the evaluator sees: the locked rows' assets, consumed events excluded.
pub fn statuses(locked: &[LockedRow], consumed: &HashSet<i32>) -> HashSet<(String, String)> {
    locked
        .iter()
        .filter(|row| !consumed.contains(&row.asset_event_id))
        .map(|row| (row.asset_name.clone(), row.asset_uri.clone()))
        .collect()
}

/// One asset event the new run would consume.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventRow {
    pub id: i32,
    pub timestamp: DateTime<Utc>,
}

/// `_select_consumed_asset_events`: unconsumed events referenced by the Dag's locked queue rows
/// (up to the largest locked id), plus the catchup backlog of the assets it schedules on.
pub async fn select_events(
    tx: &mut Transaction<'_, Postgres>,
    dag_id: &str,
    max_event_id: i32,
    catchup: bool,
    limit: Option<i64>,
) -> Result<Vec<EventRow>, sqlx::Error> {
    let rows = sqlx::query(
        r#"
        select e.id, e."timestamp"
          from asset_event e
         where (
               exists (select 1 from asset_dag_run_queue q
                        where q.target_dag_id = $1 and q.asset_event_id = e.id
                          and q.asset_event_id <= $2)
               or ($3 and (
                   e.asset_id in (select asset_id from dag_schedule_asset_reference where dag_id = $1)
                   or exists (
                       select 1 from asset_alias_asset_event ae
                         join dag_schedule_asset_alias_reference r on r.alias_id = ae.alias_id
                        where ae.event_id = e.id and r.dag_id = $1)
               ))
           )
           and not exists (
               select 1 from dagrun_asset_event dae
                 join dag_run dr on dr.id = dae.dag_run_id
                where dr.dag_id = $1 and dae.event_id = e.id
           )
         order by e."timestamp" asc, e.id asc
         limit $4
        "#,
    )
    .bind(dag_id)
    .bind(max_event_id)
    .bind(catchup)
    .bind(limit)
    .fetch_all(&mut **tx)
    .await?;
    rows.iter()
        .map(|row| {
            Ok(EventRow {
                id: row.try_get("id")?,
                timestamp: row.try_get("timestamp")?,
            })
        })
        .collect()
}

/// `dag_run.consumed_asset_events.extend(events)`: the association rows of a new run.
pub async fn insert_consumed_events(
    tx: &mut Transaction<'_, Postgres>,
    dag_run_id: i32,
    event_ids: &[i32],
) -> Result<(), sqlx::Error> {
    sqlx::query(
        r#"
        insert into dagrun_asset_event (dag_run_id, event_id)
        select $1, unnest($2::int[])
        "#,
    )
    .bind(dag_run_id)
    .bind(event_ids)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// `_delete_consumed_asset_records`: only the locked rows whose events a run consumed are
/// deleted (in the reference's 500-id chunks), so an event queued meanwhile is never lost.
pub async fn delete_consumed_queue_rows(
    tx: &mut Transaction<'_, Postgres>,
    dag_id: &str,
    event_ids: &[i32],
) -> Result<u64, sqlx::Error> {
    let mut deleted = 0;
    for chunk in event_ids.chunks(500) {
        let result = sqlx::query(
            r#"
            delete from asset_dag_run_queue q
             where q.target_dag_id = $1
               and q.asset_event_id = any($2)
               and exists (
                   select 1 from dagrun_asset_event dae
                     join dag_run dr on dr.id = dae.dag_run_id
                    where dr.dag_id = q.target_dag_id and dae.event_id = q.asset_event_id
               )
            "#,
        )
        .bind(dag_id)
        .bind(chunk)
        .execute(&mut **tx)
        .await?;
        deleted += result.rows_affected();
    }
    Ok(deleted)
}

/// `_queue_next_backlog_events`: queue the earliest unconsumed event of each asset the Dag
/// schedules on, so a catchup backlog keeps the Dag selected until it drains.
pub async fn queue_backlog_events(
    tx: &mut Transaction<'_, Postgres>,
    dag_id: &str,
) -> Result<u64, sqlx::Error> {
    let inserted = sqlx::query(
        r#"
        insert into asset_dag_run_queue (target_dag_id, asset_event_id, asset_id, created_at)
        select $1, earliest.event_id, earliest.asset_id, clock_timestamp()
          from (
              select distinct on (e.asset_id) e.id as event_id, e.asset_id
                from asset_event e
               where (
                     e.asset_id in (select asset_id from dag_schedule_asset_reference
                                     where dag_id = $1)
                     or exists (
                         select 1 from asset_alias_asset_event ae
                           join dag_schedule_asset_alias_reference r on r.alias_id = ae.alias_id
                          where ae.event_id = e.id and r.dag_id = $1)
                 )
                 and not exists (
                     select 1 from dagrun_asset_event dae
                       join dag_run dr on dr.id = dae.dag_run_id
                      where dr.dag_id = $1 and dae.event_id = e.id
                 )
               order by e.asset_id, e."timestamp" asc, e.id asc
          ) earliest
         where not exists (
             select 1 from asset_dag_run_queue q
              where q.target_dag_id = $1 and q.asset_event_id = earliest.event_id
         )
        on conflict (target_dag_id, asset_event_id) do nothing
        "#,
    )
    .bind(dag_id)
    .execute(&mut **tx)
    .await?;
    Ok(inserted.rows_affected())
}

/// `_update_asset_orphanage` in one transaction: deactivate unreferenced assets, activate
/// referenced ones (a name/URI conflict keeps the first and writes a Dag warning), and clean the
/// state store of assets that are no longer active.
pub async fn update_asset_orphanage(pool: &PgPool) -> Result<usize, sqlx::Error> {
    let mut tx = pool.begin().await?;
    let assets = sqlx::query(
        r#"
        select a.id, a.name, a.uri, a."group",
               (exists (select 1 from dag_schedule_asset_reference r where r.asset_id = a.id)
                or exists (select 1 from task_outlet_asset_reference r where r.asset_id = a.id)
                or exists (select 1 from task_inlet_asset_reference r where r.asset_id = a.id)
                or exists (select 1 from asset_alias_asset aa where aa.asset_id = a.id))
                   as referenced
          from asset a
         order by a.id
        "#,
    )
    .fetch_all(&mut *tx)
    .await?;
    #[derive(Clone)]
    struct AssetRow {
        id: i32,
        name: String,
        uri: String,
        group: String,
        referenced: bool,
    }
    let assets: Vec<AssetRow> = assets
        .iter()
        .map(|row| {
            Ok(AssetRow {
                id: row.try_get("id")?,
                name: row.try_get("name")?,
                uri: row.try_get("uri")?,
                group: row.try_get("group")?,
                referenced: row.try_get("referenced")?,
            })
        })
        .collect::<Result<_, sqlx::Error>>()?;
    let active: Vec<(String, String)> = sqlx::query_as("select name, uri from asset_active")
        .fetch_all(&mut *tx)
        .await?;
    let active_set: HashSet<(String, String)> = active.iter().cloned().collect();
    let referenced: HashSet<(String, String)> = assets
        .iter()
        .filter(|asset| asset.referenced)
        .map(|asset| (asset.name.clone(), asset.uri.clone()))
        .collect();

    // `_orphan_unreferenced_assets`: one delete for every active entry whose asset is no longer
    // referenced.
    let mut changed = 0;
    let orphans: Vec<&(String, String)> = active
        .iter()
        .filter(|key| !referenced.contains(*key))
        .collect();
    if !orphans.is_empty() {
        let result = sqlx::query(
            r#"
            delete from asset_active aa
             using unnest($1::varchar[], $2::varchar[]) as o(name, uri)
             where aa.name = o.name and aa.uri = o.uri
            "#,
        )
        .bind(
            orphans
                .iter()
                .map(|(name, _)| name.clone())
                .collect::<Vec<_>>(),
        )
        .bind(
            orphans
                .iter()
                .map(|(_, uri)| uri.clone())
                .collect::<Vec<_>>(),
        )
        .execute(&mut *tx)
        .await?;
        changed += result.rows_affected() as usize;
    }

    // The reference joins asset_active with the referenced set before activating, so an active
    // entry that is being orphaned never creates a conflict.
    let name_to_uri: HashMap<String, String> = active
        .iter()
        .filter(|key| referenced.contains(*key))
        .cloned()
        .collect();
    let uri_to_name: HashMap<String, String> = name_to_uri
        .iter()
        .map(|(name, uri)| (uri.clone(), name.clone()))
        .collect();
    let mut incoming_name_to_uri: HashMap<String, String> = HashMap::new();
    let mut incoming_uri_to_name: HashMap<String, String> = HashMap::new();
    let mut warnings: HashMap<String, Vec<String>> = HashMap::new();
    let mut conflicts: Vec<(i32, String)> = Vec::new();
    let mut to_activate: Vec<(String, String)> = Vec::new();
    for asset in assets.iter().filter(|asset| asset.referenced) {
        if active_set.contains(&(asset.name.clone(), asset.uri.clone())) {
            continue;
        }
        if let Some(existing) = name_to_uri
            .get(&asset.name)
            .or_else(|| incoming_name_to_uri.get(&asset.name))
            && existing != &asset.uri
        {
            conflicts.push((
                asset.id,
                conflict_message(&asset.name, &asset.uri, &asset.group, "name", existing),
            ));
            continue;
        }
        if let Some(existing) = uri_to_name
            .get(&asset.uri)
            .or_else(|| incoming_uri_to_name.get(&asset.uri))
            && existing != &asset.name
        {
            conflicts.push((
                asset.id,
                conflict_message(&asset.name, &asset.uri, &asset.group, "uri", existing),
            ));
            continue;
        }
        incoming_name_to_uri.insert(asset.name.clone(), asset.uri.clone());
        incoming_uri_to_name.insert(asset.uri.clone(), asset.name.clone());
        to_activate.push((asset.name.clone(), asset.uri.clone()));
    }
    if !conflicts.is_empty() {
        // One query for the Dags that reference every conflicting asset, like the reference's
        // scheduled_dags / producing_tasks / consuming_tasks relationships.
        let ids: Vec<i32> = conflicts.iter().map(|(asset_id, _)| *asset_id).collect();
        let rows = sqlx::query(
            r#"
            select asset_id, dag_id from dag_schedule_asset_reference where asset_id = any($1)
            union all
            select asset_id, dag_id from task_outlet_asset_reference where asset_id = any($1)
            union all
            select asset_id, dag_id from task_inlet_asset_reference where asset_id = any($1)
            order by 1, 2
            "#,
        )
        .bind(&ids)
        .fetch_all(&mut *tx)
        .await?;
        let mut by_asset: HashMap<i32, Vec<String>> = HashMap::new();
        for row in &rows {
            by_asset
                .entry(row.try_get("asset_id")?)
                .or_default()
                .push(row.try_get("dag_id")?);
        }
        for (asset_id, message) in conflicts {
            for dag_id in by_asset.get(&asset_id).into_iter().flatten() {
                warnings
                    .entry(dag_id.clone())
                    .or_default()
                    .push(message.clone());
            }
        }
    }
    if !to_activate.is_empty() {
        sqlx::query(
            r#"
            insert into asset_active (name, uri)
            select * from unnest($1::varchar[], $2::varchar[])
            on conflict do nothing
            "#,
        )
        .bind(
            to_activate
                .iter()
                .map(|(name, _)| name.clone())
                .collect::<Vec<_>>(),
        )
        .bind(
            to_activate
                .iter()
                .map(|(_, uri)| uri.clone())
                .collect::<Vec<_>>(),
        )
        .execute(&mut *tx)
        .await?;
        changed += to_activate.len();
    }

    let dag_ids: Vec<String> = warnings.keys().cloned().collect();
    sqlx::query(
        "delete from dag_warning where warning_type = 'asset conflict' and dag_id <> all($1)",
    )
    .bind(&dag_ids)
    .execute(&mut *tx)
    .await?;
    for (dag_id, messages) in &warnings {
        let mut messages = messages.clone();
        messages.sort();
        sqlx::query(
            r#"
            insert into dag_warning (dag_id, warning_type, message, "timestamp")
            values ($1, 'asset conflict', $2, now())
            on conflict (dag_id, warning_type) do update
               set message = excluded.message, "timestamp" = excluded."timestamp"
            "#,
        )
        .bind(dag_id)
        .bind(messages.join("\n"))
        .execute(&mut *tx)
        .await?;
        changed += 1;
    }

    let cleaned = sqlx::query(
        r#"
        delete from asset_state_store s
         where s.asset_id not in (
             select a.id from asset a
               join asset_active aa on aa.name = a.name and aa.uri = a.uri
         )
        "#,
    )
    .execute(&mut *tx)
    .await?;
    changed += cleaned.rows_affected() as usize;
    tx.commit().await?;
    Ok(changed)
}

/// `AssetConflict` warning text: the reference's f-string with `{value!r}`.
fn conflict_message(name: &str, uri: &str, group: &str, attr: &str, value: &str) -> String {
    format!(
        "Cannot activate asset Asset(name=\"{name}\", uri=\"{uri}\", group=\"{group}\"); \
         {attr} is already associated to {}",
        python_repr(value)
    )
}

/// Python's `repr()` of a string: single quotes unless that needs escaping and double quotes
/// do not.
fn python_repr(value: &str) -> String {
    let quote = if value.contains('\'') && !value.contains('"') {
        '"'
    } else {
        '\''
    };
    let mut out = String::with_capacity(value.len() + 2);
    out.push(quote);
    for ch in value.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            ch if ch == quote => {
                out.push('\\');
                out.push(ch);
            }
            ch => out.push(ch),
        }
    }
    out.push(quote);
    out
}

impl Scheduler {
    /// `DagModel.dags_needing_dagruns` (`models/dag.py:720-863`): the asset condition of every
    /// Dag with queued events is evaluated once, on the unconsumed rows.
    pub(crate) async fn asset_readiness(
        &self,
        tx: &mut Transaction<'_, Postgres>,
    ) -> Result<AssetReadiness, SchedulerError> {
        let mut readiness = AssetReadiness::default();
        crate::assets::delete_stale_queue_rows(tx).await?;
        let mut latest: HashMap<String, DateTime<Utc>> = HashMap::new();
        let mut statuses: HashMap<String, HashSet<(String, String)>> = HashMap::new();
        for row in crate::assets::queued_rows(tx).await? {
            if row.consumed {
                // A row whose event the Dag already consumed is cleaned up when the Dag is
                // next processed; it does not count towards readiness.
                continue;
            }
            statuses
                .entry(row.target_dag_id.clone())
                .or_default()
                .insert((row.asset_name, row.asset_uri));
            let entry = latest.entry(row.target_dag_id).or_insert(row.created_at);
            if row.created_at > *entry {
                *entry = row.created_at;
            }
        }
        if statuses.is_empty() {
            return Ok(readiness);
        }

        let dag_ids: Vec<String> = statuses.keys().cloned().collect();
        let versions = latest_dag_versions(&mut **tx, &dag_ids).await?;
        let mut refs = Vec::new();
        let mut aliases = HashSet::new();
        for (dag_id, version, hash) in versions {
            let facts = match self.dag_facts_for(tx, &dag_id, &version, &hash).await {
                Ok(facts) => facts,
                Err(SchedulerError::Database(err)) if unreadable_dag(&err) => {
                    // One unreadable Dag does not stop the pass; its queued rows stay.
                    eprintln!(
                        "airflow-scheduler: {dag_id}: unreadable serialized Dag ({err}); queued rows are kept"
                    );
                    continue;
                }
                Err(err) => return Err(err),
            };
            let Some(facts) = facts else {
                continue;
            };
            facts.assets.collect_assets(&mut refs, &mut aliases);
            readiness.versions.insert(dag_id.clone(), version);
            readiness.facts.insert(dag_id, facts);
        }
        let mut aliases: Vec<String> = aliases.into_iter().collect();
        aliases.sort();
        readiness.resolution = crate::assets::resolve_assets(tx, &refs, &aliases).await?;

        for (dag_id, keys) in &statuses {
            let Some(facts) = readiness.facts.get(dag_id) else {
                // No serialized row: the Dag waits and its queued rows stay.
                continue;
            };
            if facts.assets.condition.is_none() {
                // A custom timetable that overrides the asset protocol is user code: keep its
                // queued rows instead of guessing a condition, and say it once per Dag version.
                let version = readiness.versions.get(dag_id).cloned().unwrap_or_default();
                let first = self
                    .warned_asset_timetables
                    .lock()
                    .expect("warned asset timetables")
                    .insert(format!("{dag_id}@{version}"));
                if first {
                    println!(
                        "airflow-scheduler: {dag_id}: asset-aware timetable not ported; queued rows are kept"
                    );
                }
                continue;
            }
            let ready = facts.assets.ready(keys, &readiness.resolution);
            if facts.assets.gated && ready {
                readiness.gated_ready.insert(dag_id.clone());
            }
            // Partitioned asset Dags are owned by the partitioned path; until it exists their
            // rows stay queued.
            if facts.assets.triggered
                && !facts.assets.partitioned
                && ready
                && let Some(created) = latest.get(dag_id)
            {
                readiness.triggered.insert(dag_id.clone(), *created);
            }
        }

        let ids: Vec<String> = readiness.triggered.keys().cloned().collect();
        if !ids.is_empty() {
            let excluded = crate::assets::dags_at_max_active_runs(tx, &ids).await?;
            readiness
                .triggered
                .retain(|dag_id, _| !excluded.contains(dag_id));
        }
        Ok(readiness)
    }

    /// `_create_dag_runs_asset_triggered` (`SJR:3012-3116`) for one locked Dag row.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn create_asset_triggered_runs(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        row: &crate::assets::DueDag,
        readiness: &AssetReadiness,
        triggered_ids: &[String],
        per_dag_limit: i64,
        remaining: &mut i64,
        active_runs_by_dag: &mut Option<HashMap<String, i64>>,
    ) -> Result<usize, SchedulerError> {
        if *remaining <= 0 {
            return Ok(0);
        }
        let dag_id = row.dag_id.as_str();
        let Some(facts) = readiness.facts.get(dag_id) else {
            return Ok(0);
        };
        if !facts.assets.triggered {
            eprintln!(
                "airflow-scheduler: {dag_id} was routed to asset-triggered run creation, \
                 but its timetable is not asset-triggered"
            );
            return Ok(0);
        }

        // Lock the queued rows: a second scheduler skips them and never consumes the same event.
        let locked = crate::assets::lock_queued_rows(tx, dag_id).await?;
        if locked.is_empty() {
            return Ok(0);
        }
        let consumed = crate::assets::consumed_event_ids(tx, dag_id).await?;
        let statuses = crate::assets::statuses(&locked, &consumed);
        if statuses.is_empty() || !facts.assets.ready(&statuses, &readiness.resolution) {
            crate::assets::delete_consumed_queue_rows(
                tx,
                dag_id,
                &crate::assets::locked_event_ids(&locked),
            )
            .await?;
            return Ok(0);
        }

        let mut run_limit = per_dag_limit;
        if !facts.assets.batch_asset_events {
            if active_runs_by_dag.is_none() {
                *active_runs_by_dag = Some(active_runs_of_dags(tx, triggered_ids).await?);
            }
            let active = active_runs_by_dag
                .as_ref()
                .and_then(|runs| runs.get(dag_id))
                .copied()
                .unwrap_or(0);
            run_limit = run_limit
                .min(*remaining)
                .min(i64::from(row.max_active_runs.unwrap_or(0)) - active);
            if run_limit <= 0 {
                return Ok(0);
            }
        }

        let max_locked = locked
            .iter()
            .map(|row| row.asset_event_id)
            .max()
            .unwrap_or_default();
        let mut events = crate::assets::select_events(
            tx,
            dag_id,
            max_locked,
            facts.catchup,
            if facts.assets.batch_asset_events {
                None
            } else {
                Some(run_limit + 1)
            },
        )
        .await?;
        let has_more_events = !facts.assets.batch_asset_events && events.len() as i64 > run_limit;
        if has_more_events {
            events.truncate(run_limit as usize);
        }
        let Some(triggered_date) = events.iter().map(|event| event.timestamp).max() else {
            return Ok(0);
        };
        // `group_asset_events`: one run for the whole batch, otherwise one run per event.
        let groups: Vec<(DateTime<Utc>, Vec<i32>)> = if facts.assets.batch_asset_events {
            vec![(
                triggered_date,
                events.iter().map(|event| event.id).collect(),
            )]
        } else {
            events
                .iter()
                .map(|event| (event.timestamp, vec![event.id]))
                .collect()
        };

        // The Dag document is read once per Dag, from the version the facts came from, never
        // once per queued event.
        let Some(version) = readiness.versions.get(dag_id).cloned() else {
            return Ok(0);
        };
        let Some(data) = dag_version_document(&mut **tx, &version).await? else {
            return Ok(0);
        };
        let mut created = 0;
        for (run_after, event_ids) in groups {
            let run_id = asset_run_id(run_after);
            let Some(dag_run_id) = self
                .insert_asset_run(
                    tx,
                    dag_id,
                    &version,
                    &data,
                    &run_id,
                    run_after,
                    row.bundle_version.as_deref(),
                )
                .await?
            else {
                continue;
            };
            crate::assets::insert_consumed_events(tx, dag_run_id, &event_ids).await?;
            *remaining -= 1;
            created += 1;
        }

        // Only the locked rows whose events a run consumed are deleted; a row queued meanwhile
        // was never locked and survives.
        crate::assets::delete_consumed_queue_rows(
            tx,
            dag_id,
            &crate::assets::locked_event_ids(&locked),
        )
        .await?;
        if has_more_events && facts.catchup {
            // Historical events may have no queued row: queue the next ones so the Dag is
            // selected again until the backlog drains.
            crate::assets::queue_backlog_events(tx, dag_id).await?;
        }
        Ok(created)
    }

    /// `dag.create_dagrun` for an asset-triggered run (`SJR:3088-3100`): no logical date, no
    /// data interval, one run per grouped event, consuming the events that triggered it.
    #[allow(clippy::too_many_arguments)]
    async fn insert_asset_run(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        dag_id: &str,
        version: &str,
        data: &Value,
        run_id: &str,
        run_after: DateTime<Utc>,
        bundle_version: Option<&str>,
    ) -> Result<Option<i32>, SchedulerError> {
        let serialized = data.get("dag").cloned().unwrap_or(Value::Null);
        if serialized.is_null() {
            return Ok(None);
        }
        crate::port::create_queued_run(
            self,
            tx,
            &crate::port::NewRun {
                dag_id,
                run_id,
                logical_date: None,
                data_interval: None,
                run_after,
                run_type: "asset_triggered",
                triggered_by: "ASSET",
                bundle_version: resolved_bundle_version(&serialized, bundle_version).as_deref(),
                dag_version_id: version,
            },
            data,
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn dag(timetable: Value) -> Value {
        json!({"timetable": timetable})
    }

    fn asset(name: &str, uri: &str) -> Value {
        json!({"__type": "asset", "name": name, "uri": uri, "group": "asset", "extra": {}})
    }

    #[test]
    fn plain_asset_timetable_is_triggered_and_batched_by_its_document() {
        let schedule = AssetSchedule::from_dag(&dag(json!({
            "__type": "airflow.timetables.simple.AssetTriggeredTimetable",
            "__var": {"asset_condition": {"__type": "asset_all", "objects": [asset("a", "s3://a")]},
                      "batch_asset_events": false}
        })));
        assert!(schedule.triggered);
        assert!(!schedule.gated);
        assert!(!schedule.batch_asset_events);
        assert_eq!(
            schedule.condition,
            Some(AssetCondition::All(vec![AssetCondition::Asset {
                name: "a".into(),
                uri: "s3://a".into()
            }]))
        );
    }

    #[test]
    fn asset_and_time_is_gated_and_asset_or_time_is_triggered() {
        let inner = json!({"__type": "airflow.timetables.trigger.CronTriggerTimetable",
                           "__var": {"expression": "@daily"}});
        let and_time = AssetSchedule::from_dag(&dag(json!({
            "__type": "airflow.timetables.assets.AssetAndTimeSchedule",
            "__var": {"asset_condition": asset("a", "s3://a"), "timetable": inner}
        })));
        assert!(and_time.gated);
        assert!(!and_time.triggered);
        let or_time = AssetSchedule::from_dag(&dag(json!({
            "__type": "airflow.timetables.assets.AssetOrTimeSchedule",
            "__var": {"asset_condition": asset("a", "s3://a"), "timetable": inner,
                      "batch_asset_events": true}
        })));
        assert!(or_time.triggered);
        assert!(!or_time.gated);
        assert!(or_time.batch_asset_events);
    }

    #[test]
    fn other_timetables_have_no_asset_schedule() {
        let schedule = AssetSchedule::from_dag(&dag(json!({
            "__type": "airflow.timetables.trigger.CronTriggerTimetable",
            "__var": {"expression": "@daily"}
        })));
        assert_eq!(schedule, AssetSchedule::default());
        assert_eq!(
            AssetSchedule::from_dag(&json!({})),
            AssetSchedule::default()
        );
    }

    #[test]
    fn conditions_evaluate_assets_refs_aliases_and_boolean_nodes() {
        let condition = parse_condition(&json!({"__type": "asset_any", "objects": [
            {"__type": "asset_ref", "name": "by-name"},
            {"__type": "asset_ref", "uri": "s3://by-uri"},
            {"__type": "asset_alias", "name": "alias"},
            {"__type": "asset_all", "objects": [asset("a", "s3://a"), asset("b", "s3://b")]}
        ]}))
        .unwrap();
        let mut resolution = AssetResolution::default();
        resolution
            .by_name
            .insert("by-name".into(), "s3://name".into());
        resolution.by_uri.insert("s3://by-uri".into(), "uri".into());
        resolution.aliases.insert(
            "alias".into(),
            vec![("aliased".into(), "s3://aliased".into())],
        );

        let statuses = |keys: &[(&str, &str)]| {
            keys.iter()
                .map(|(name, uri)| (name.to_string(), uri.to_string()))
                .collect::<HashSet<_>>()
        };
        assert!(condition.evaluate(&statuses(&[("by-name", "s3://name")]), &resolution));
        assert!(condition.evaluate(&statuses(&[("uri", "s3://by-uri")]), &resolution));
        assert!(condition.evaluate(&statuses(&[("aliased", "s3://aliased")]), &resolution));
        assert!(condition.evaluate(&statuses(&[("a", "s3://a"), ("b", "s3://b")]), &resolution));
        assert!(!condition.evaluate(&statuses(&[("a", "s3://a")]), &resolution));
        // A name ref with another URI does not resolve (both fields must match).
        assert!(!condition.evaluate(&statuses(&[("by-name", "s3://other")]), &resolution));
    }

    #[test]
    fn statuses_exclude_consumed_rows() {
        let locked = vec![
            LockedRow {
                asset_event_id: 1,
                asset_name: "a".into(),
                asset_uri: "s3://a".into(),
            },
            LockedRow {
                asset_event_id: 2,
                asset_name: "b".into(),
                asset_uri: "s3://b".into(),
            },
        ];
        let consumed: HashSet<i32> = [2].into_iter().collect();
        assert_eq!(
            statuses(&locked, &consumed),
            [("a".to_string(), "s3://a".to_string())]
                .into_iter()
                .collect()
        );
    }

    #[test]
    fn repr_of_a_string_matches_python() {
        assert_eq!(python_repr("s3://a"), "'s3://a'");
        assert_eq!(python_repr("it's"), "\"it's\"");
        assert_eq!(python_repr("both ' and \""), "'both \\' and \"'");
    }
}
