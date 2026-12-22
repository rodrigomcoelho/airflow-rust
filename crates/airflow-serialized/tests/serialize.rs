//! Unit checks for the 3.4.1 serialized document built from neutral IR.

use airflow_serialized::serialize_dag;
use serde_json::{Value, json};

fn null_timetable() -> Value {
    json!({
        "k": "object",
        "cls": "airflow.sdk.definitions.timetables.simple.NullTimetable",
        "attrs": {}
    })
}

fn minimal_task() -> Value {
    json!({
        "k": "operator",
        "cls": "test.operators.TestOperator",
        "mro": ["test.operators.TestOperator"],
        "attrs": {
            "task_id": "task",
            "task_type": "TestOperator",
            "operator_name": "TestOperator",
            "template_fields": {"k": "tuple", "v": []},
            "retry_delay": {"k": "timedelta", "v": 300.0},
            "trigger_rule": {"k": "enum", "v": "all_success", "primitive": true, "s": "TriggerRule.ALL_SUCCESS"},
            "owner": "airflow",
            "ui_color": "#ffefeb",
            "ui_fgcolor": "#000",
            "downstream_task_ids": {"k": "set", "v": []},
            "params": {"k": "params", "v": []},
            "email": null,
            "is_mapped": false,
            "_needs_expansion_resolved": false,
            "inherits_from_empty_operator": false,
            "inherits_from_skipmixin": false,
            "is_stub": false,
            "operator_extra_links": {"k": "oplinks", "v": []}
        },
        "template_rendered": {}
    })
}

fn minimal_dag() -> Value {
    json!({
        "k": "dag",
        "cls": "airflow.sdk.definitions.dag.DAG",
        "attrs": {
            "dag_id": "example",
            "dag_display_name": "example",
            "fileloc": "/dags/example.py",
            "catchup": false,
            "timezone": {"k": "timezone", "v": "UTC"},
            "timetable": null_timetable(),
            "params": {"k": "params", "v": []},
            "deadline": null,
            "edge_info": {"k": "dict", "v": {}},
            "allowed_run_types": null,
            "default_args": {"k": "dict", "v": {}},
            "tags": {"k": "set", "v": []},
            "owner_links": {"k": "dict", "v": {}},
            "max_active_runs": 16,
            "max_active_tasks": 16,
            "max_consecutive_failed_dag_runs": 0,
            "disable_bundle_versioning": false,
            "fail_fast": false,
            "render_template_as_native_obj": false,
            "rerun_with_latest_version": null,
            "is_paused_upon_creation": null
        },
        "tasks": [minimal_task()],
        "task_group": {
            "k": "taskgroup",
            "cls": "airflow.sdk.definitions.taskgroup.TaskGroup",
            "mro": ["airflow.sdk.definitions.taskgroup.TaskGroup"],
            "attrs": {
                "_group_id": null,
                "group_display_name": "",
                "prefix_group_id": true,
                "tooltip": "",
                "ui_color": "CornflowerBlue",
                "ui_fgcolor": "#000",
                "doc_md": null,
                "upstream_group_ids": {"k": "set", "v": []},
                "downstream_group_ids": {"k": "set", "v": []},
                "upstream_task_ids": {"k": "set", "v": []},
                "downstream_task_ids": {"k": "set", "v": []}
            },
            "children": [[
                "task",
                {"k": "node", "v": {"k": "tuple", "v": [
                    {"k": "enum", "v": "operator", "primitive": true, "s": "DagAttributeTypes.OP"},
                    "task"
                ]}}
            ]]
        },
        "dags_folder": "/opt/airflow/dags"
    })
}

#[test]
fn serializes_the_341_document_shape_and_exclusions() {
    let document = serialize_dag(&minimal_dag()).expect("serialize");
    assert_eq!(document["__version"], 3);
    let dag = document["dag"].as_object().expect("dag");
    assert_eq!(dag["dag_id"], "example");
    assert_eq!(dag["timezone"], "UTC");
    assert_eq!(dag["_processor_dags_folder"], "/opt/airflow/dags");
    assert_eq!(dag["params"], json!([]));
    assert_eq!(dag["dag_dependencies"], json!([]));
    assert_eq!(dag["deadline"], Value::Null);
    assert_eq!(dag["allowed_run_types"], Value::Null);
    assert_eq!(dag["edge_info"], json!({}));
    assert_eq!(dag["disable_bundle_versioning"], false);
    for excluded in [
        "dag_display_name",
        "default_args",
        "tags",
        "owner_links",
        "fail_fast",
        "render_template_as_native_obj",
        "rerun_with_latest_version",
        "is_paused_upon_creation",
    ] {
        assert!(!dag.contains_key(excluded), "{excluded} must be excluded");
    }
    assert_eq!(
        dag["timetable"],
        json!({"__type": "airflow.timetables.simple.NullTimetable", "__var": {}})
    );
    let task = &dag["tasks"][0];
    assert_eq!(task["__type"], "operator");
    let task = task["__var"].as_object().expect("task");
    assert_eq!(task["retry_delay"], 300.0);
    assert_eq!(task["ui_color"], "#ffefeb");
    assert_eq!(task["template_fields"], json!([]));
    assert_eq!(task["_needs_expansion"], false);
    assert_eq!(task["_task_module"], "test.operators");
    for excluded in [
        "trigger_rule",
        "owner",
        "ui_fgcolor",
        "downstream_task_ids",
        "params",
    ] {
        assert!(!task.contains_key(excluded), "{excluded} must be excluded");
    }
    let group = dag["task_group"].as_object().expect("task group");
    assert_eq!(group["_group_id"], Value::Null);
    assert_eq!(group["children"]["task"], json!(["operator", "task"]));
}

#[test]
fn encodes_values_and_asset_dependencies() {
    let mut dag = minimal_dag();
    dag["attrs"]["edge_info"] = json!({
        "k": "dict",
        "v": {"a": {"k": "dict", "v": {"b": {"k": "dict", "v": {"label": "ok"}}}}}
    });
    dag["attrs"]["timetable"] = json!({
        "k": "object",
        "cls": "airflow.sdk.definitions.timetables.assets.AssetTriggeredTimetable",
        "attrs": {
            "asset_condition": {
                "k": "object",
                "cls": "airflow.sdk.definitions.asset.Asset",
                "mro": ["airflow.sdk.definitions.asset.Asset"],
                "attrs": {
                    "name": "my_asset",
                    "uri": "s3://bucket/my_asset",
                    "group": "asset",
                    "extra": {"k": "dict", "v": {}},
                    "watchers": {"k": "list", "v": []},
                    "access_control": {"k": "dict", "v": {}}
                }
            },
            "batch_asset_events": false
        }
    });
    dag["tasks"][0]["template_rendered"]["op_args"] = json!(["literal", {"b": 1, "a": 2}]);
    dag["tasks"][0]["attrs"]["template_fields"] = json!({"k": "tuple", "v": ["op_args"]});
    dag["tasks"][0]["attrs"]["op_args"] = json!({"k": "list", "v": []});

    let document = serialize_dag(&dag).expect("serialize");
    let out = &document["dag"];
    assert_eq!(out["edge_info"], json!({"a": {"b": {"label": "ok"}}}));
    assert_eq!(
        out["timetable"],
        json!({
            "__type": "airflow.timetables.simple.AssetTriggeredTimetable",
            "__var": {
                "asset_condition": {
                    "__type": "asset",
                    "name": "my_asset",
                    "uri": "s3://bucket/my_asset",
                    "group": "asset",
                    "extra": {}
                },
                "batch_asset_events": false
            }
        })
    );
    assert_eq!(
        out["dag_dependencies"],
        json!([{
            "source": "asset",
            "target": "example",
            "label": "my_asset",
            "dependency_type": "asset",
            "dependency_id": "{\"name\": \"my_asset\", \"uri\": \"s3://bucket/my_asset\"}"
        }])
    );
    assert_eq!(
        out["tasks"][0]["__var"]["op_args"],
        json!(["literal", {"b": 1, "a": 2}])
    );
}

#[test]
fn unknown_ir_is_an_error_for_the_per_dag_fallback() {
    let mut dag = minimal_dag();
    dag["tasks"][0]["attrs"]["start_trigger_args"] = json!({"k": "unknown", "cls": "x"});
    assert!(serialize_dag(&dag).is_err());
}

#[test]
fn deadline_serde_uses_the_sdk_envelope() {
    let mut dag = minimal_dag();
    dag["attrs"]["deadline"] = json!({
        "k": "list",
        "v": [{
            "k": "object",
            "cls": "airflow.sdk.definitions.deadline.DeadlineAlert",
            "attrs": {
                "name": "alert",
                "reference": {
                    "k": "object",
                    "cls": "airflow.sdk.definitions.deadline.DagRunQueuedAtDeadline",
                    "attrs": {}
                },
                "interval": {"k": "timedelta", "v": 30.0},
                "callback": {
                    "k": "object",
                    "cls": "airflow.sdk.definitions.callback.AsyncCallback",
                    "version": 0,
                    "attrs": {
                        "path": "mod.callback",
                        "kwargs": {"k": "dict", "v": {}},
                        "queue": null
                    }
                }
            }
        }]
    });
    let document = serialize_dag(&dag).expect("serialize");
    assert_eq!(
        document["dag"]["deadline"],
        json!([{
            "name": "alert",
            "reference": {"reference_type": "DagRunQueuedAtDeadline"},
            "interval": {"__classname__": "datetime.timedelta", "__version__": 2, "__data__": 30.0},
            "callback": {
                "__classname__": "airflow.sdk.definitions.callback.AsyncCallback",
                "__version__": 0,
                "__data__": {"path": "mod.callback", "kwargs": {}, "queue": null}
            }
        }])
    );
}
