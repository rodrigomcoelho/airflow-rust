//! Pins the hand-transcribed DTOs and the ported REST operations to the Airflow 3.4.1 OpenAPI.
//!
//! The specs under `tests/fixtures/openapi/` are `v2-rest-api-generated.yaml` and
//! `_private_ui.yaml` from `apache/airflow@d598b0d` (tag `3.4.1`), converted to JSON with a
//! README that records the commit and file hashes. Nothing is downloaded at test time.
//!
//! Rust has no reflection, so the test parses `src/dto/*.rs` with `syn` (a dev-dependency) and
//! applies the serde wire names (`rename`, `rename_all`) when looking fields up in a schema.
//!
//! The checks are one-way: a Rust field the spec does not have, or whose kind the spec does not
//! accept, fails; a spec property the UI does not consume is allowed. Nullability is not
//! enforced: these DTOs also describe the native BFF response, whose JSON is built here.
//!
//! `DTO_SCHEMAS` is the mapping of record: when a DTO is added, map it or add it to `SKIPPED`
//! with a reason; when an operation is ported, add it to `OPERATIONS`.

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsStr;
use std::fs;
use std::path::Path;

use serde_json::Value;
use syn::punctuated::Punctuated;
use syn::{Attribute, Expr, Fields, Item, Lit, Meta, Token, Type, Visibility};

/// Schema each DTO transcribes; a slice because a union response (`clearDagRuns`) has two arms.
const DTO_SCHEMAS: &[(&str, &[&str])] = &[
    ("AssetAliasResponse", &["AssetAliasResponse"]),
    ("AssetCollection", &["AssetCollectionResponse"]),
    ("AssetEvent", &["AssetEventResponse"]),
    ("AssetEventCollection", &["AssetEventCollectionResponse"]),
    ("AssetEventResponse", &["AssetEventResponse"]),
    (
        "AssetPartitionCollection",
        &["AssetPartitionCollectionResponse"],
    ),
    (
        "AssetPartitionProducerRunResponse",
        &["AssetPartitionProducerRunResponse"],
    ),
    ("AssetPartitionResponse", &["AssetPartitionResponse"]),
    (
        "AssetPartitionStatusCounts",
        &["AssetPartitionStatusCounts"],
    ),
    ("AssetResponse", &["AssetResponse"]),
    ("AssetWatcherResponse", &["AssetWatcherResponse"]),
    ("BackfillCollection", &["BackfillCollectionResponse"]),
    (
        "BackfillDagRunCollection",
        &["BackfillDagRunCollectionResponse"],
    ),
    ("BackfillDagRunResponse", &["BackfillDagRunResponse"]),
    ("BackfillPostBody", &["BackfillPostBody"]),
    ("BackfillResponse", &["BackfillResponse"]),
    ("BulkActionResponse", &["BulkActionResponse"]),
    ("BulkResponse", &["BulkResponse"]),
    ("CalendarDeadline", &["CalendarDeadlineResponse"]),
    (
        "CalendarDeadlineCollection",
        &["CalendarDeadlineCollectionResponse"],
    ),
    ("CalendarRun", &["CalendarTimeRangeResponse"]),
    (
        "CalendarRunCollection",
        &["CalendarTimeRangeCollectionResponse"],
    ),
    ("Config", &["Config"]),
    ("ConfigOption", &["ConfigOption"]),
    ("ConfigSection", &["ConfigSection"]),
    ("ConnectionCollection", &["ConnectionCollectionResponse"]),
    ("ConnectionResponse", &["ConnectionResponse"]),
    ("ConnectionTestBody", &["ConnectionTestBody"]),
    ("ConnectionTestResponse", &["ConnectionTestResponse"]),
    ("CreateAssetEventBody", &["CreateAssetEventsBody"]),
    ("DagBundleCollection", &["DagBundleCollectionResponse"]),
    ("DagBundleCountResponse", &["DagBundleCountResponse"]),
    ("DagBundleDetail", &["DagBundleDetailResponse"]),
    (
        "DagBundleFileCollection",
        &["DagBundleFileCollectionResponse"],
    ),
    ("DagBundleFileResponse", &["DagBundleFileResponse"]),
    ("DagBundleResponse", &["DagBundleResponse"]),
    ("DagCollection", &["DAGCollectionResponse"]),
    ("DagFolder", &["DagFolderResponse"]),
    ("DagFolderCollection", &["DagFolderCollectionResponse"]),
    ("DagProcessorHealth", &["DagProcessorInfoResponse"]),
    (
        "DagProcessorInstance",
        &["DagProcessorInstanceInfoResponse"],
    ),
    (
        "DagRecentTaskStateCounts",
        &["DAGRecentTaskInstanceStateCountsResponse"],
    ),
    (
        "DagRecentTaskStateCountsCollection",
        &["DAGsRecentTaskInstanceStateCountsCollectionResponse"],
    ),
    ("DagResponse", &["DAGResponse"]),
    ("DagRunAssetReference", &["DagRunAssetReference"]),
    ("DagRunBulkRequest", &["BulkUpdateAction_BulkDAGRunBody_"]),
    ("DagRunClearRequest", &["BulkDAGRunClearBody"]),
    (
        "DagRunClearResponse",
        &[
            "ClearTaskInstanceCollectionResponse",
            "DAGRunCollectionResponse",
        ],
    ),
    ("DagRunCollection", &["DAGRunCollectionResponse"]),
    ("DagRunEntity", &["BulkDAGRunBody"]),
    ("DagRunLight", &["DAGRunLightResponse"]),
    ("DagRunPatchRequest", &["DAGRunPatchBody"]),
    ("DagRunRef", &["BulkDAGRunBody"]),
    ("DagRunResponse", &["DAGRunResponse"]),
    ("DagRunStateCounts", &["DAGRunStates"]),
    (
        "DagRunStateCountsCollection",
        &["DAGsRunStateCountsCollectionResponse"],
    ),
    ("DagRunStateCountsResponse", &["DAGRunStateCountsResponse"]),
    ("DagScheduleAssetReference", &["DagScheduleAssetReference"]),
    ("DagTag", &["DagTagResponse"]),
    (
        "DagTimetableTypeCollection",
        &["DagTimetableTypeCollectionResponse"],
    ),
    ("DagVersionResponse", &["DagVersionResponse"]),
    ("DashboardDagStats", &["DashboardDagStatsResponse"]),
    ("Deadline", &["DeadlineResponse"]),
    ("DeadlineCollection", &["DeadlineCollectionResponse"]),
    ("DeadlineResponse", &["DeadlineResponse"]),
    ("DependencyEdge", &["BaseEdgeResponse"]),
    ("DependencyGraph", &["BaseGraphResponse"]),
    ("DependencyNode", &["BaseNodeResponse"]),
    (
        "DryRunBackfillCollection",
        &["DryRunBackfillCollectionResponse"],
    ),
    ("DryRunBackfillResponse", &["DryRunBackfillResponse"]),
    ("EventLogCollection", &["EventLogCollectionResponse"]),
    ("EventLogResponse", &["EventLogResponse"]),
    ("GraphEdge", &["EdgeResponse"]),
    ("GraphNode", &["NodeResponse"]),
    ("GraphStructure", &["StructureDataResponse"]),
    ("GridNode", &["GridNodeResponse"]),
    ("GridRun", &["GridRunsResponse"]),
    ("GridRunVersion", &["DagVersionResponse"]),
    ("GridTISummaries", &["GridTISummaries"]),
    ("GridTaskInstanceSummary", &["LightGridTaskInstanceSummary"]),
    ("HealthResponse", &["HealthInfoResponse"]),
    ("HistoricalMetricData", &["HistoricalMetricDataResponse"]),
    ("HitlDetail", &["HITLDetail"]),
    ("HitlDetailCollection", &["HITLDetailCollection"]),
    ("HitlResponse", &["HITLDetailResponse"]),
    ("HitlResponseRequest", &["UpdateHITLDetailPayload"]),
    ("HitlUser", &["HITLUser"]),
    ("ImportError", &["ImportErrorResponse"]),
    ("ImportErrorCollection", &["ImportErrorCollectionResponse"]),
    ("JobCollection", &["JobCollectionResponse"]),
    ("JobResponse", &["JobResponse"]),
    ("LastAssetEventResponse", &["LastAssetEventResponse"]),
    ("LoopIterationResponse", &["LoopIterationResponse"]),
    ("MetaDatabaseHealth", &["BaseInfoResponse"]),
    ("PluginImportError", &["PluginImportErrorResponse"]),
    (
        "PluginImportErrorCollection",
        &["PluginImportErrorCollectionResponse"],
    ),
    ("PoolCollection", &["PoolCollectionResponse"]),
    ("PoolResponse", &["PoolResponse"]),
    ("ProviderCollection", &["ProviderCollectionResponse"]),
    ("ProviderResponse", &["ProviderResponse"]),
    ("SchedulerHealth", &["SchedulerInfoResponse"]),
    ("SchedulerInstance", &["SchedulerInstanceInfoResponse"]),
    ("TaskInletAssetReference", &["TaskInletAssetReference"]),
    (
        "TaskInstanceBulkRequest",
        &["BulkUpdateAction_BulkTaskInstanceBody_"],
    ),
    ("TaskInstanceClearRequest", &["ClearTaskInstancesBody"]),
    (
        "TaskInstanceClearResponse",
        &["ClearTaskInstanceCollectionResponse"],
    ),
    ("TaskInstanceClearTarget", &["BulkTaskInstanceBody"]),
    (
        "TaskInstanceCollection",
        &["TaskInstanceCollectionResponse"],
    ),
    ("TaskInstanceEntity", &["BulkTaskInstanceBody"]),
    ("TaskInstancePatchRequest", &["PatchTaskInstanceBody"]),
    ("TaskInstanceResponse", &["TaskInstanceResponse"]),
    ("TaskOutletAssetReference", &["TaskOutletAssetReference"]),
    ("TriggererHealth", &["TriggererInfoResponse"]),
    ("TriggererInstance", &["TriggererInstanceInfoResponse"]),
    ("UiDag", &["DAGWithLatestDagRunsResponse"]),
    (
        "UiDagCollection",
        &["DAGWithLatestDagRunsCollectionResponse"],
    ),
    ("VariableCollection", &["VariableCollectionResponse"]),
    ("VariableResponse", &["VariableResponse"]),
];

/// BFF-only shapes with no schema to pin.
const SKIPPED: &[(&str, &str)] = &[
    (
        "BulkEntityError",
        "the entries of BulkActionResponse.errors are open objects; no schema to pin",
    ),
    (
        "HitlPending",
        "BFF projection of the pending HITL collection: only `total_entries`",
    ),
];

/// Fields the BFF adds around a spec body (URL coordinates, grouped requests) or that belong to
/// the asset dependency graph instead of the structure response.
const EXTRA_FIELDS: &[(&str, &str, &str)] = &[
    (
        "DagRunPatchRequest",
        "dag_id",
        "URL coordinate; the REST body is DAGRunPatchBody",
    ),
    (
        "DagRunPatchRequest",
        "dag_run_id",
        "URL coordinate; the REST body is DAGRunPatchBody",
    ),
    (
        "GraphEdge",
        "edgeType",
        "asset dependency graph only; structure_data does not emit it",
    ),
    (
        "HitlResponseRequest",
        "dag_id",
        "URL coordinate; the REST body is UpdateHITLDetailPayload",
    ),
    (
        "HitlResponseRequest",
        "dag_run_id",
        "URL coordinate; the REST body is UpdateHITLDetailPayload",
    ),
    (
        "HitlResponseRequest",
        "map_index",
        "URL coordinate; the REST body is UpdateHITLDetailPayload",
    ),
    (
        "HitlResponseRequest",
        "region_id",
        "URL coordinate; the REST body is UpdateHITLDetailPayload",
    ),
    (
        "HitlResponseRequest",
        "region_index",
        "URL coordinate; the REST body is UpdateHITLDetailPayload",
    ),
    (
        "HitlResponseRequest",
        "task_id",
        "URL coordinate; the REST body is UpdateHITLDetailPayload",
    ),
    (
        "TaskInstanceClearRequest",
        "task_instances",
        "the BFF groups the clear request per run; the REST body takes task ids",
    ),
    (
        "TaskInstanceEntity",
        "id",
        "BFF row id; the REST bulk body keys by dag/run/task",
    ),
    (
        "TaskInstancePatchRequest",
        "dag_id",
        "URL coordinate; the REST body is PatchTaskInstanceBody",
    ),
    (
        "TaskInstancePatchRequest",
        "dag_run_id",
        "URL coordinate; the REST body is PatchTaskInstanceBody",
    ),
    (
        "TaskInstancePatchRequest",
        "map_index",
        "URL coordinate; the REST body is PatchTaskInstanceBody",
    ),
    (
        "TaskInstancePatchRequest",
        "state",
        "the BFF maps `state` to the REST body's `new_state`",
    ),
    (
        "TaskInstancePatchRequest",
        "task_id",
        "URL coordinate; the REST body is PatchTaskInstanceBody",
    ),
];

/// REST operations the port consumes, one per BFF server function. The `/ui/backfills` writes are
/// pinned to their real `/api/v2/backfills` routes (`server_fns/backfills.rs` implements the
/// React BFF path over the public operation).
const OPERATIONS: &[(&str, &str)] = &[
    ("DELETE", "/api/v2/assets/{asset_id}/state-store/{key}"),
    ("DELETE", "/api/v2/connections/{connection_id}"),
    ("DELETE", "/api/v2/pools/{pool_name}"),
    ("DELETE", "/api/v2/variables/{variable_key}"),
    ("GET", "/api/v2/assets/events"),
    ("GET", "/api/v2/assets/{asset_id}"),
    ("GET", "/api/v2/assets/{asset_id}/state-store"),
    ("GET", "/api/v2/backfills/{backfill_id}"),
    ("GET", "/api/v2/backfills/{backfill_id}/dag_runs"),
    ("GET", "/api/v2/connections"),
    ("GET", "/api/v2/dagBundles"),
    ("GET", "/api/v2/dagBundles/{bundle_name}"),
    ("GET", "/api/v2/dagBundles/{bundle_name}/files"),
    ("GET", "/ui/dagBundles/count"),
    ("GET", "/api/v2/dagSources/{dag_id}"),
    ("GET", "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}"),
    (
        "GET",
        "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/hitlDetails",
    ),
    (
        "GET",
        "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances",
    ),
    (
        "GET",
        "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/dependencies",
    ),
    (
        "GET",
        "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/links",
    ),
    (
        "GET",
        "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/logs/{try_number}",
    ),
    (
        "GET",
        "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/tries",
    ),
    (
        "GET",
        "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/tries/{try_number}",
    ),
    (
        "GET",
        "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}",
    ),
    (
        "GET",
        "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/upstreamAssetEvents",
    ),
    ("GET", "/api/v2/dags/{dag_id}/dagVersions"),
    ("GET", "/api/v2/dags/{dag_id}/dagVersions/diff"),
    ("GET", "/api/v2/dags/{dag_id}/tasks"),
    ("GET", "/api/v2/eventLogs"),
    ("GET", "/api/v2/pools"),
    ("GET", "/api/v2/variables"),
    ("GET", "/ui/assets"),
    ("GET", "/ui/assets/{asset_id}/partitions"),
    ("GET", "/ui/backfills"),
    ("GET", "/ui/calendar/{dag_id}"),
    ("GET", "/ui/calendar/{dag_id}/deadlines"),
    ("GET", "/ui/config"),
    ("GET", "/ui/connections/hook_meta"),
    (
        "GET",
        "/ui/dags/{dag_id}/dagRuns/{dag_run_id}/callbacks/{callback_id}/logs",
    ),
    ("GET", "/ui/dags/{dag_id}/dagRuns/{dag_run_id}/deadlines"),
    ("GET", "/ui/dags/{dag_id}/dagRuns/{dag_run_id}/stats"),
    ("GET", "/ui/dependencies"),
    ("PATCH", "/api/v2/connections"),
    ("PATCH", "/api/v2/connections/{connection_id}"),
    (
        "PATCH",
        "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/hitlDetails",
    ),
    ("PATCH", "/api/v2/pools/{pool_name}"),
    ("PATCH", "/api/v2/variables"),
    ("PATCH", "/api/v2/variables/{variable_key}"),
    ("POST", "/api/v2/assets/events"),
    ("POST", "/api/v2/assets/{asset_id}/materialize"),
    ("POST", "/api/v2/backfills"),
    ("POST", "/api/v2/backfills/dry_run"),
    ("POST", "/api/v2/connections"),
    ("POST", "/api/v2/connections/test"),
    ("POST", "/api/v2/pools"),
    ("POST", "/api/v2/variables"),
    ("POST", "/ui/auth/token"),
    ("PUT", "/api/v2/assets/{asset_id}/state-store/{key}"),
    ("PUT", "/api/v2/backfills/{backfill_id}/cancel"),
    ("PUT", "/api/v2/backfills/{backfill_id}/pause"),
    ("PUT", "/api/v2/backfills/{backfill_id}/unpause"),
];

const SPECS: &[(&str, &str)] = &[
    (
        "v2-rest-api.json",
        include_str!("fixtures/openapi/v2-rest-api.json"),
    ),
    (
        "private-ui.json",
        include_str!("fixtures/openapi/private-ui.json"),
    ),
];

#[test]
fn every_public_dto_is_classified() {
    let parsed = parse_dtos();
    let names: BTreeSet<&str> = parsed.structs.iter().map(|dto| dto.name.as_str()).collect();
    let mapped: BTreeSet<&str> = DTO_SCHEMAS.iter().map(|(name, _)| *name).collect();
    let skipped: BTreeSet<&str> = SKIPPED.iter().map(|(name, _)| *name).collect();

    for name in &names {
        assert!(
            mapped.contains(name) || skipped.contains(name),
            "new public DTO `{name}`: add it to DTO_SCHEMAS or SKIPPED"
        );
    }
    for name in mapped.union(&skipped) {
        assert!(
            names.contains(name),
            "`{name}` is listed but no public struct has that name"
        );
    }
    let mut seen = BTreeSet::new();
    for (name, _) in DTO_SCHEMAS {
        assert!(seen.insert(*name), "`{name}` is mapped twice");
    }
}

#[test]
fn fields_exist_with_a_compatible_kind() {
    let spec = load_specs();
    let parsed = parse_dtos();
    let mut failures = Vec::new();
    for dto in &parsed.structs {
        let Some(schemas) = schemas_for(&dto.name) else {
            continue;
        };
        let mut props = BTreeMap::new();
        for schema in schemas {
            collect_props(schema, &spec, &mut props, &mut BTreeSet::new(), 0);
        }
        for field in &dto.fields {
            if is_extra(&dto.name, &field.wire) {
                continue;
            }
            let Some(property) = props.get(&field.wire) else {
                failures.push(format!(
                    "{}.{} ({}) is not in {}",
                    dto.name,
                    field.wire,
                    kind_name(&field.kind),
                    schemas.join(" | ")
                ));
                continue;
            };
            let kinds = spec_kinds(property, &spec);
            if !kinds
                .iter()
                .any(|kind| matches(&field.kind, kind, &parsed.enums))
            {
                failures.push(format!(
                    "{}.{} ({}) is incompatible with {}",
                    dto.name,
                    field.wire,
                    kind_name(&field.kind),
                    schemas.join(" | ")
                ));
            }
        }
    }
    assert!(
        failures.is_empty(),
        "DTO fields drifted from 3.4.1:\n  {}",
        failures.join("\n  ")
    );
}

#[test]
fn required_spec_properties_are_present() {
    let spec = load_specs();
    let parsed = parse_dtos();
    let mut failures = Vec::new();
    for dto in &parsed.structs {
        let Some(schemas) = schemas_for(&dto.name) else {
            continue;
        };
        if schemas.len() > 1 {
            continue; // a union response carries the required fields of one arm only
        }
        let mut props = BTreeMap::new();
        let mut required = BTreeSet::new();
        collect_props(schemas[0], &spec, &mut props, &mut required, 0);
        for name in &required {
            if !dto.fields.iter().any(|field| field.wire == *name) {
                failures.push(format!(
                    "{}.{name} is required by the spec but missing",
                    dto.name
                ));
            }
        }
    }
    assert!(
        failures.is_empty(),
        "DTOs miss required 3.4.1 properties:\n  {}",
        failures.join("\n  ")
    );
}

#[test]
fn enum_values_match_the_spec() {
    let spec = load_specs();
    let parsed = parse_dtos();
    let dto_schemas = DTO_SCHEMAS
        .iter()
        .map(|(name, schemas)| (*name, *schemas))
        .collect::<BTreeMap<_, _>>();
    let mut failures = Vec::new();
    for dto in &parsed.structs {
        let Some(schemas) = dto_schemas.get(dto.name.as_str()) else {
            continue;
        };
        let mut props = BTreeMap::new();
        for schema in *schemas {
            collect_props(schema, &spec, &mut props, &mut BTreeSet::new(), 0);
        }
        for field in &dto.fields {
            let Kind::Named(name) = &field.kind else {
                continue;
            };
            let Some(definition) = parsed.enums.get(name) else {
                continue;
            };
            let Some(property) = props.get(&field.wire) else {
                continue;
            };
            let Some(values) = spec_enum_values(property, &spec) else {
                continue;
            };
            for value in definition.values.difference(&values) {
                failures.push(format!(
                    "{}.{}: `{value}` is not a spec value of {name}",
                    dto.name, field.wire
                ));
            }
            if !definition.has_other {
                for value in values.difference(&definition.values) {
                    failures.push(format!(
                        "{}.{}: spec value `{value}` has no variant in {name}",
                        dto.name, field.wire
                    ));
                }
            }
        }
    }
    assert!(
        failures.is_empty(),
        "enum values drifted from 3.4.1:\n  {}",
        failures.join("\n  ")
    );
}

#[test]
fn ported_operations_exist() {
    let spec = load_specs();
    let mut seen = BTreeSet::new();
    let mut failures = Vec::new();
    for (method, path) in OPERATIONS {
        let key = (method.to_uppercase(), normalize_path(path));
        assert!(
            seen.insert(key.clone()),
            "duplicate operation {method} {path}"
        );
        if !spec.operations.contains(&key) {
            failures.push(format!("{method} {path}"));
        }
    }
    assert!(
        failures.is_empty(),
        "ported operations left 3.4.1:\n  {}",
        failures.join("\n  ")
    );
}

#[test]
fn extra_fields_are_real_and_not_in_the_spec() {
    let spec = load_specs();
    let parsed = parse_dtos();
    for (dto_name, wire, _) in EXTRA_FIELDS {
        let dto = parsed
            .structs
            .iter()
            .find(|dto| dto.name == *dto_name)
            .unwrap_or_else(|| panic!("{dto_name} is not a public DTO"));
        assert!(
            dto.fields.iter().any(|field| field.wire == *wire),
            "{dto_name} has no `{wire}`"
        );
        let schemas = schemas_for(dto_name).unwrap_or_else(|| panic!("{dto_name} is not mapped"));
        for schema in schemas {
            let mut props = BTreeMap::new();
            collect_props(schema, &spec, &mut props, &mut BTreeSet::new(), 0);
            assert!(
                !props.contains_key(*wire),
                "{dto_name}.{wire} is in {schema}; remove the extra-field entry"
            );
        }
    }
}

#[test]
fn vendored_documents_are_the_3_4_1_contract() {
    let spec = load_specs();
    assert_eq!(
        spec.schemas.len(),
        274,
        "the vendored specs changed; update the fixture and counts"
    );
    assert_eq!(
        spec.operations.len(),
        170,
        "the vendored specs changed; update the fixture and counts"
    );
    for name in ["DAGResponse", "HITLDetail", "GridTISummaries"] {
        assert!(spec.schemas.contains_key(name), "missing schema {name}");
    }
    for (method, path) in [
        ("GET", "/api/v2/dags"),
        ("GET", "/ui/dags"),
        ("POST", "/api/v2/backfills"),
    ] {
        assert!(
            spec.operations
                .contains(&(method.to_string(), normalize_path(path))),
            "missing operation {method} {path}"
        );
    }
    for (_, schemas) in DTO_SCHEMAS {
        for schema in *schemas {
            assert!(
                spec.schemas.contains_key(*schema),
                "mapped schema not in the spec: {schema}"
            );
        }
    }
}

fn schemas_for(name: &str) -> Option<&'static [&'static str]> {
    DTO_SCHEMAS
        .iter()
        .find(|(dto, _)| *dto == name)
        .map(|(_, schemas)| *schemas)
}

fn is_extra(dto: &str, wire: &str) -> bool {
    EXTRA_FIELDS
        .iter()
        .any(|(name, field, _)| *name == dto && *field == wire)
}

fn kind_name(kind: &Kind) -> String {
    match kind {
        Kind::String => "String".into(),
        Kind::Integer => "integer".into(),
        Kind::Number => "number".into(),
        Kind::Boolean => "bool".into(),
        Kind::Any => "Value".into(),
        Kind::Array(inner) => format!("Vec<{}>", kind_name(inner)),
        Kind::Map(inner) => format!("Map<_, {}>", kind_name(inner)),
        Kind::Named(name) => name.clone(),
    }
}

#[derive(Debug)]
enum Kind {
    String,
    Integer,
    Number,
    Boolean,
    Any,
    Array(Box<Kind>),
    Map(Box<Kind>),
    Named(String),
}

#[derive(Debug)]
enum SpecKind {
    String,
    Integer,
    Number,
    Boolean,
    Object(Option<String>),
    Array(Vec<SpecKind>),
    Any,
}

fn matches(rust: &Kind, spec: &SpecKind, enums: &BTreeMap<String, DtoEnum>) -> bool {
    match (rust, spec) {
        (Kind::Any, _) => true,
        (_, SpecKind::Any) => true,
        (Kind::String, SpecKind::String) => true,
        (Kind::Integer, SpecKind::Integer) => true,
        (Kind::Number, SpecKind::Number | SpecKind::Integer) => true,
        (Kind::Boolean, SpecKind::Boolean) => true,
        (Kind::Array(inner), SpecKind::Array(items)) => {
            items.is_empty() || items.iter().any(|item| matches(inner, item, enums))
        }
        (Kind::Map(_), SpecKind::Object(_)) => true,
        (Kind::Named(name), SpecKind::String) => enums.contains_key(name),
        (Kind::Named(name), SpecKind::Object(Some(expected))) => {
            schemas_for(name).is_some_and(|schemas| schemas.contains(&expected.as_str()))
        }
        (Kind::Named(_), SpecKind::Object(None)) => true,
        _ => false,
    }
}

struct Parsed {
    structs: Vec<Dto>,
    enums: BTreeMap<String, DtoEnum>,
}

struct Dto {
    name: String,
    fields: Vec<Field>,
}

struct Field {
    wire: String,
    kind: Kind,
}

struct DtoEnum {
    values: BTreeSet<String>,
    has_other: bool,
}

fn parse_dtos() -> Parsed {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("src/dto");
    let mut files: Vec<_> = fs::read_dir(&dir)
        .unwrap_or_else(|err| panic!("{}: {err}", dir.display()))
        .map(|entry| entry.expect("readable dto dir entry").path())
        .filter(|path| path.extension() == Some(OsStr::new("rs")))
        .collect();
    files.sort();

    let mut structs = Vec::new();
    let mut enums = BTreeMap::new();
    for path in files {
        let source =
            fs::read_to_string(&path).unwrap_or_else(|err| panic!("{}: {err}", path.display()));
        let file =
            syn::parse_file(&source).unwrap_or_else(|err| panic!("{}: {err}", path.display()));
        for item in file.items {
            match item {
                Item::Struct(item) if matches!(item.vis, Visibility::Public(_)) => {
                    let name = item.ident.to_string();
                    let rename_all = serde_value(&item.attrs, "rename_all");
                    let Fields::Named(named) = item.fields else {
                        continue;
                    };
                    let mut fields = Vec::new();
                    for field in named.named {
                        let Some(ident) = field.ident else { continue };
                        assert!(
                            !serde_flag(&field.attrs, "flatten"),
                            "{name}: flattened fields are not supported by the drift test"
                        );
                        if serde_flag(&field.attrs, "skip") {
                            continue;
                        }
                        let ident = ident.to_string();
                        let wire = serde_value(&field.attrs, "rename")
                            .unwrap_or_else(|| rename_case(&ident, rename_all.as_deref()));
                        fields.push(Field {
                            wire,
                            kind: rust_kind(&field.ty, &name),
                        });
                    }
                    structs.push(Dto { name, fields });
                }
                Item::Enum(item) if matches!(item.vis, Visibility::Public(_)) => {
                    let name = item.ident.to_string();
                    let rename_all = serde_value(&item.attrs, "rename_all");
                    let mut values = BTreeSet::new();
                    let mut has_other = false;
                    for variant in item.variants {
                        if serde_flag(&variant.attrs, "other") {
                            has_other = true;
                            continue;
                        }
                        let ident = variant.ident.to_string();
                        let wire = serde_value(&variant.attrs, "rename")
                            .unwrap_or_else(|| rename_case(&ident, rename_all.as_deref()));
                        values.insert(wire);
                    }
                    enums.insert(name, DtoEnum { values, has_other });
                }
                _ => {}
            }
        }
    }
    Parsed { structs, enums }
}

fn rust_kind(ty: &Type, context: &str) -> Kind {
    let Type::Path(path) = ty else {
        panic!("{context}: unsupported field type");
    };
    let segment = path.path.segments.last().expect("path segment");
    let ident = segment.ident.to_string();
    let generic = |index: usize| -> &Type {
        let syn::PathArguments::AngleBracketed(args) = &segment.arguments else {
            panic!("{context}.{ident}: expected generic arguments");
        };
        args.args
            .iter()
            .filter_map(|arg| match arg {
                syn::GenericArgument::Type(ty) => Some(ty),
                _ => None,
            })
            .nth(index)
            .unwrap_or_else(|| panic!("{context}.{ident}: missing generic argument {index}"))
    };
    match ident.as_str() {
        "Option" => rust_kind(generic(0), context),
        "Vec" => Kind::Array(Box::new(rust_kind(generic(0), context))),
        "BTreeMap" | "HashMap" | "Map" => Kind::Map(Box::new(rust_kind(generic(1), context))),
        "String" | "str" => Kind::String,
        "i8" | "i16" | "i32" | "i64" | "u8" | "u16" | "u32" | "u64" | "usize" => Kind::Integer,
        "f32" | "f64" => Kind::Number,
        "bool" => Kind::Boolean,
        "Value" => Kind::Any,
        other => Kind::Named(other.to_string()),
    }
}

fn serde_meta(attrs: &[Attribute]) -> Vec<Meta> {
    attrs
        .iter()
        .filter(|attr| attr.path().is_ident("serde"))
        .filter_map(|attr| {
            attr.parse_args_with(Punctuated::<Meta, Token![,]>::parse_terminated)
                .ok()
        })
        .flatten()
        .collect()
}

fn serde_value(attrs: &[Attribute], key: &str) -> Option<String> {
    serde_meta(attrs).into_iter().find_map(|meta| {
        let Meta::NameValue(pair) = meta else {
            return None;
        };
        if !pair.path.is_ident(key) {
            return None;
        }
        let Expr::Lit(lit) = pair.value else {
            return None;
        };
        let Lit::Str(text) = lit.lit else { return None };
        Some(text.value())
    })
}

fn serde_flag(attrs: &[Attribute], key: &str) -> bool {
    serde_meta(attrs)
        .iter()
        .any(|meta| meta.path().is_ident(key))
}

fn rename_case(ident: &str, rule: Option<&str>) -> String {
    match rule {
        None => ident.to_string(),
        Some("lowercase") => ident.to_lowercase(),
        Some("snake_case") => snake_case(ident).join("_"),
        Some("kebab-case") => snake_case(ident).join("-"),
        Some("SCREAMING_SNAKE_CASE") => snake_case(ident).join("_").to_uppercase(),
        Some("camelCase") => {
            let words = snake_case(ident);
            let mut out = String::new();
            for (index, word) in words.iter().enumerate() {
                let mut chars = word.chars();
                if index == 0 {
                    out.push_str(word);
                } else if let Some(first) = chars.next() {
                    out.push(first.to_ascii_uppercase());
                    out.push_str(chars.as_str());
                }
            }
            out
        }
        Some("PascalCase") => ident.to_string(),
        Some(other) => panic!("unsupported serde rename_all rule: {other}"),
    }
}

// `AssetCondition` -> ["asset", "condition"], keeping acronym runs together for the DTO enums.
fn snake_case(ident: &str) -> Vec<String> {
    let chars: Vec<char> = ident.chars().collect();
    let mut words = Vec::new();
    let mut current = String::new();
    for (index, ch) in chars.iter().enumerate() {
        let boundary = ch.is_uppercase()
            && index > 0
            && (chars[index - 1].is_lowercase()
                || chars[index - 1].is_ascii_digit()
                || (chars[index - 1].is_uppercase()
                    && chars.get(index + 1).is_some_and(|next| next.is_lowercase())));
        if boundary {
            words.push(std::mem::take(&mut current));
        }
        current.push(ch.to_ascii_lowercase());
    }
    if !current.is_empty() {
        words.push(current);
    }
    words
}

struct Spec {
    schemas: BTreeMap<String, Value>,
    operations: BTreeSet<(String, String)>,
}

fn load_specs() -> Spec {
    let mut spec = Spec {
        schemas: BTreeMap::new(),
        operations: BTreeSet::new(),
    };
    for (file, source) in SPECS {
        let doc: Value = serde_json::from_str(source).unwrap_or_else(|err| panic!("{file}: {err}"));
        assert_eq!(
            doc["openapi"].as_str(),
            Some("3.1.0"),
            "{file}: not OpenAPI 3.1"
        );
        for (path, item) in doc["paths"]
            .as_object()
            .unwrap_or_else(|| panic!("{file}: no paths"))
        {
            for method in item
                .as_object()
                .unwrap_or_else(|| panic!("{file}: {path}: no methods"))
                .keys()
            {
                if matches!(method.as_str(), "get" | "post" | "put" | "patch" | "delete") {
                    spec.operations
                        .insert((method.to_uppercase(), normalize_path(path)));
                }
            }
        }
        for (schema, body) in doc["components"]["schemas"]
            .as_object()
            .unwrap_or_else(|| panic!("{file}: no components.schemas"))
        {
            spec.schemas.insert(schema.clone(), body.clone());
        }
    }
    spec
}

fn collect_props(
    name: &str,
    spec: &Spec,
    props: &mut BTreeMap<String, Value>,
    required: &mut BTreeSet<String>,
    depth: usize,
) {
    assert!(depth < 8, "allOf cycle at {name}");
    let schema = spec
        .schemas
        .get(name)
        .unwrap_or_else(|| panic!("schema not in the pinned spec: {name}"));
    if let Some(list) = schema.get("allOf").and_then(Value::as_array) {
        for sub in list {
            if let Some(reference) = sub.get("$ref").and_then(Value::as_str) {
                collect_props(
                    reference.rsplit('/').next().unwrap_or_default(),
                    spec,
                    props,
                    required,
                    depth + 1,
                );
            } else {
                add_props(sub, props, required);
            }
        }
    }
    add_props(schema, props, required);
}

fn add_props(schema: &Value, props: &mut BTreeMap<String, Value>, required: &mut BTreeSet<String>) {
    if let Some(list) = schema.get("required").and_then(Value::as_array) {
        required.extend(list.iter().filter_map(Value::as_str).map(str::to_string));
    }
    if let Some(map) = schema.get("properties").and_then(Value::as_object) {
        props.extend(map.clone());
    }
}

fn spec_kinds(schema: &Value, spec: &Spec) -> Vec<SpecKind> {
    if let Some(reference) = schema.get("$ref").and_then(Value::as_str) {
        let name = reference.rsplit('/').next().unwrap_or_default();
        let target = spec
            .schemas
            .get(name)
            .unwrap_or_else(|| panic!("unresolved $ref: {reference}"));
        if target.get("enum").is_some() {
            return vec![SpecKind::String];
        }
        if target.get("type").and_then(Value::as_str) == Some("object")
            || target.get("properties").is_some()
            || target.get("allOf").is_some()
        {
            return vec![SpecKind::Object(Some(name.to_string()))];
        }
        return spec_kinds(target, spec);
    }
    for key in ["anyOf", "oneOf"] {
        if let Some(list) = schema.get(key).and_then(Value::as_array) {
            let mut kinds = Vec::new();
            for sub in list {
                if sub.get("type").and_then(Value::as_str) == Some("null") {
                    continue;
                }
                kinds.extend(spec_kinds(sub, spec));
            }
            return if kinds.is_empty() {
                vec![SpecKind::Any]
            } else {
                kinds
            };
        }
    }
    let types: Vec<&str> = match schema.get("type") {
        Some(Value::String(name)) => vec![name],
        Some(Value::Array(names)) => names.iter().filter_map(Value::as_str).collect(),
        _ => Vec::new(),
    };
    let Some(kind) = types.iter().find(|name| **name != "null") else {
        if schema.get("enum").is_some() || schema.get("const").is_some() {
            return vec![SpecKind::String];
        }
        if schema.get("properties").is_some() || schema.get("additionalProperties").is_some() {
            return vec![SpecKind::Object(None)];
        }
        return vec![SpecKind::Any];
    };
    match *kind {
        "string" => vec![SpecKind::String],
        "integer" => vec![SpecKind::Integer],
        "number" => vec![SpecKind::Number],
        "boolean" => vec![SpecKind::Boolean],
        "array" => vec![SpecKind::Array(
            schema
                .get("items")
                .map(|items| spec_kinds(items, spec))
                .unwrap_or_default(),
        )],
        "object" => vec![SpecKind::Object(None)],
        _ => vec![SpecKind::Any],
    }
}

fn spec_enum_values(schema: &Value, spec: &Spec) -> Option<BTreeSet<String>> {
    if let Some(reference) = schema.get("$ref").and_then(Value::as_str) {
        let name = reference.rsplit('/').next().unwrap_or_default();
        let target = spec.schemas.get(name)?;
        return spec_enum_values(target, spec);
    }
    for key in ["anyOf", "oneOf"] {
        if let Some(list) = schema.get(key).and_then(Value::as_array) {
            let mut found = None;
            for sub in list {
                if sub.get("type").and_then(Value::as_str) == Some("null") {
                    continue;
                }
                if let Some(values) = spec_enum_values(sub, spec) {
                    found = Some(values);
                }
            }
            return found;
        }
    }
    schema.get("enum").and_then(Value::as_array).map(|values| {
        values
            .iter()
            .filter_map(Value::as_str)
            .map(str::to_string)
            .collect()
    })
}

fn normalize_path(path: &str) -> String {
    path.split('/')
        .map(|segment| {
            if (segment.starts_with('{') && segment.ends_with('}')) || segment == "~" {
                "{}"
            } else {
                segment
            }
        })
        .collect::<Vec<_>>()
        .join("/")
}
