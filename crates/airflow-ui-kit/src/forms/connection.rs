//! Connection type metadata from `GET /ui/connections/hook_meta`.
//!
//! The endpoint returns one entry per provider hook with the extra fields of the
//! connection form and per-field behavior overrides for the standard fields.
//! Ports the formatting in
//! `airflow-core/src/airflow/ui/src/queries/useConnectionTypeMeta.ts` and the
//! standard-field form in `pages/Connections/ConnectionStandardFields.tsx`.

use dioxus::prelude::*;
use serde::{Deserialize, Serialize};

use super::types::ParamsSpec;
use super::validation::FormLabels;
use crate::icons_gen::{fi_eye, fi_eye_off};

/// Behavior override of one standard connection field.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct ConnectionHookFieldBehavior {
    /// Hide the field for this connection type.
    pub hidden: bool,
    /// Replacement label.
    pub title: Option<String>,
    /// Placeholder text.
    pub placeholder: Option<String>,
}

/// Standard-field behavior of one hook.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct StandardHookFields {
    /// Description override.
    pub description: Option<ConnectionHookFieldBehavior>,
    /// Schema (URL `schema`) override.
    pub url_schema: Option<ConnectionHookFieldBehavior>,
    /// Host override.
    pub host: Option<ConnectionHookFieldBehavior>,
    /// Port override.
    pub port: Option<ConnectionHookFieldBehavior>,
    /// Login override.
    pub login: Option<ConnectionHookFieldBehavior>,
    /// Password override.
    pub password: Option<ConnectionHookFieldBehavior>,
}

/// One entry of `GET /ui/connections/hook_meta`.
///
/// Source: `ConnectionHookMetaData` in
/// `airflow-core/src/airflow/api_fastapi/core_api/datamodels/connections.py`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct ConnectionHookMetaData {
    /// Connection type key; null entries are filtered out by upstream.
    pub connection_type: Option<String>,
    /// Hook class name.
    pub hook_class_name: Option<String>,
    /// Default connection id for the type.
    pub default_conn_name: Option<String>,
    /// Human-readable hook name.
    pub hook_name: String,
    /// Per-field behavior of the standard fields.
    pub standard_fields: Option<StandardHookFields>,
    /// JSON-schema parameters of the connection's extra fields.
    pub extra_fields: Option<ParamsSpec>,
}

/// A standard connection field.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ConnectionField {
    /// Description.
    Description,
    /// Schema (called `url_schema` in the API).
    Schema,
    /// Host.
    Host,
    /// Port.
    Port,
    /// Login.
    Login,
    /// Password.
    Password,
}

impl ConnectionField {
    /// The request/form key (`schema`, not `url_schema`, is the body field).
    pub const fn key(self) -> &'static str {
        match self {
            Self::Description => "description",
            Self::Schema => "schema",
            Self::Host => "host",
            Self::Port => "port",
            Self::Login => "login",
            Self::Password => "password",
        }
    }

    /// The English default label (`admin.connections.typeMeta.standardFields`).
    pub const fn default_title(self) -> &'static str {
        match self {
            Self::Description => "Description",
            Self::Schema => "Schema",
            Self::Host => "Host",
            Self::Port => "Port",
            Self::Login => "Login",
            Self::Password => "Password",
        }
    }
}

/// One visible/overridable standard field of a connection type.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StandardFieldSpec {
    /// Which connection body field this is.
    pub field: ConnectionField,
    /// Whether the field is hidden for the type.
    pub hidden: bool,
    /// Label.
    pub title: String,
    /// Placeholder.
    pub placeholder: Option<String>,
}

/// A formatted connection type and its dynamic fields.
#[derive(Clone, Debug, PartialEq)]
pub struct ConnectionTypeMeta {
    /// Connection type key.
    pub connection_type: String,
    /// Default connection id.
    pub default_conn_name: Option<String>,
    /// Dynamic extra fields, ready for [`crate::forms::FlexibleForm`].
    pub extra_fields: ParamsSpec,
    /// Hook class name.
    pub hook_class_name: String,
    /// Human-readable hook name.
    pub hook_name: String,
    /// Standard fields in upstream render order: description, host, login,
    /// password, port, schema.
    pub standard_fields: Vec<StandardFieldSpec>,
}

/// The formatted response of `GET /ui/connections/hook_meta`.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ConnectionTypes {
    entries: Vec<ConnectionTypeMeta>,
    keys: Vec<String>,
    hook_names: std::collections::BTreeMap<String, String>,
}

impl ConnectionTypes {
    /// Filters null connection types, formats the fields and sorts the type keys
    /// by hook name, like `useConnectionTypeMeta`.
    pub fn from_hook_meta(items: Vec<ConnectionHookMetaData>) -> Self {
        let mut entries = Vec::with_capacity(items.len());
        let mut hook_names = std::collections::BTreeMap::new();
        for item in items {
            let Some(connection_type) = item.connection_type else {
                continue;
            };
            hook_names.insert(connection_type.clone(), item.hook_name.clone());
            entries.push(ConnectionTypeMeta {
                connection_type,
                default_conn_name: item.default_conn_name,
                extra_fields: item.extra_fields.unwrap_or_default(),
                hook_class_name: item.hook_class_name.unwrap_or_default(),
                hook_name: item.hook_name,
                standard_fields: standard_field_specs(item.standard_fields.as_ref()),
            });
        }
        let mut keys: Vec<String> = hook_names.keys().cloned().collect();
        keys.sort_by(|left, right| {
            let left_name = hook_names.get(left).map_or(left.as_str(), String::as_str);
            let right_name = hook_names.get(right).map_or(right.as_str(), String::as_str);
            left_name.to_lowercase().cmp(&right_name.to_lowercase())
        });
        Self {
            entries,
            keys,
            hook_names,
        }
    }

    /// Every formatted type, in API order.
    pub fn entries(&self) -> &[ConnectionTypeMeta] {
        &self.entries
    }

    /// Connection type keys sorted by hook name, for the type select.
    pub fn keys(&self) -> &[String] {
        &self.keys
    }

    /// Hook name of a type, or the type itself when unknown.
    pub fn hook_name<'a>(&'a self, connection_type: &'a str) -> &'a str {
        self.hook_names
            .get(connection_type)
            .map_or(connection_type, String::as_str)
    }

    /// Metadata of a connection type.
    pub fn get(&self, connection_type: &str) -> Option<&ConnectionTypeMeta> {
        self.entries
            .iter()
            .find(|entry| entry.connection_type == connection_type)
    }

    /// `(value, label)` options for the connection type select, sorted by name.
    pub fn select_options(&self) -> Vec<(String, String)> {
        self.keys
            .iter()
            .map(|key| (key.clone(), self.hook_name(key).to_string()))
            .collect()
    }
}

fn standard_field_specs(api: Option<&StandardHookFields>) -> Vec<StandardFieldSpec> {
    [
        ConnectionField::Description,
        ConnectionField::Host,
        ConnectionField::Login,
        ConnectionField::Password,
        ConnectionField::Port,
        ConnectionField::Schema,
    ]
    .into_iter()
    .map(|field| {
        let behavior = api.and_then(|fields| match field {
            ConnectionField::Description => fields.description.as_ref(),
            ConnectionField::Schema => fields.url_schema.as_ref(),
            ConnectionField::Host => fields.host.as_ref(),
            ConnectionField::Login => fields.login.as_ref(),
            ConnectionField::Password => fields.password.as_ref(),
            ConnectionField::Port => fields.port.as_ref(),
        });
        StandardFieldSpec {
            field,
            hidden: behavior.is_some_and(|behavior| behavior.hidden),
            title: behavior
                .and_then(|behavior| behavior.title.clone())
                .unwrap_or_else(|| field.default_title().to_string()),
            placeholder: behavior.and_then(|behavior| behavior.placeholder.clone()),
        }
    })
    .collect()
}

/// Current values of the standard connection fields.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ConnectionStandardValues {
    /// Description.
    pub description: String,
    /// Schema.
    pub schema: String,
    /// Host.
    pub host: String,
    /// Port as text (the input allows an empty value).
    pub port: String,
    /// Login.
    pub login: String,
    /// Password.
    pub password: String,
}

impl ConnectionStandardValues {
    /// Reads a field.
    pub fn get(&self, field: ConnectionField) -> &str {
        match field {
            ConnectionField::Description => &self.description,
            ConnectionField::Schema => &self.schema,
            ConnectionField::Host => &self.host,
            ConnectionField::Port => &self.port,
            ConnectionField::Login => &self.login,
            ConnectionField::Password => &self.password,
        }
    }

    /// Writes a field.
    pub fn set(&mut self, field: ConnectionField, value: impl Into<String>) {
        let slot = match field {
            ConnectionField::Description => &mut self.description,
            ConnectionField::Schema => &mut self.schema,
            ConnectionField::Host => &mut self.host,
            ConnectionField::Port => &mut self.port,
            ConnectionField::Login => &mut self.login,
            ConnectionField::Password => &mut self.password,
        };
        *slot = value.into();
    }
}

/// A change of one standard connection field.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StandardFieldChange {
    /// Field that changed.
    pub field: ConnectionField,
    /// New text.
    pub value: String,
}

/// Renders the standard connection fields with their hook_meta overrides.
#[component]
pub fn ConnectionStandardFields(
    fields: Vec<StandardFieldSpec>,
    values: ConnectionStandardValues,
    #[props(default)] disabled: bool,
    #[props(default)] labels: FormLabels,
    on_change: EventHandler<StandardFieldChange>,
) -> Element {
    let mut show_password = use_signal(|| false);
    rsx! {
        for spec in fields {
            if !spec.hidden {
                div {
                    class: "airflow-field",
                    "data-testid": "connection-standard-field",
                    "data-field": spec.field.key(),
                    div { class: "airflow-field-label-wrap",
                        label {
                            class: "airflow-field-label",
                            r#for: format!("element_{}", spec.field.key()),
                            "{spec.title}"
                        }
                    }
                    div { class: "airflow-field-control",
                        match spec.field {
                            ConnectionField::Description => rsx! {
                                textarea {
                                    class: "airflow-textarea",
                                    id: format!("element_{}", spec.field.key()),
                                    name: spec.field.key(),
                                    rows: 3,
                                    disabled,
                                    placeholder: spec.placeholder.clone().unwrap_or_default(),
                                    value: values.get(spec.field).to_string(),
                                    oninput: move |event| on_change.call(StandardFieldChange {
                                        field: spec.field,
                                        value: event.value(),
                                    }),
                                }
                            },
                            ConnectionField::Password => rsx! {
                                div { class: "airflow-input-group",
                                    input {
                                        class: "airflow-input airflow-input--with-end",
                                        r#type: if (show_password)() { "text" } else { "password" },
                                        id: format!("element_{}", spec.field.key()),
                                        name: spec.field.key(),
                                        disabled,
                                        autocomplete: "new-password",
                                        placeholder: spec.placeholder.clone().unwrap_or_default(),
                                        value: values.get(spec.field).to_string(),
                                        oninput: move |event| on_change.call(StandardFieldChange {
                                            field: spec.field,
                                            value: event.value(),
                                        }),
                                    }
                                    button {
                                        class: "airflow-input-toggle",
                                        r#type: "button",
                                        disabled,
                                        aria_label: if (show_password)() {
                                            labels.hide_password.clone()
                                        } else {
                                            labels.show_password.clone()
                                        },
                                        onclick: move |_| show_password.toggle(),
                                        if (show_password)() {
                                            {fi_eye_off(Some(15))}
                                        } else {
                                            {fi_eye(Some(15))}
                                        }
                                    }
                                }
                            },
                            _ => rsx! {
                                input {
                                    class: "airflow-input",
                                    r#type: if spec.field == ConnectionField::Port { "number" } else { "text" },
                                    id: format!("element_{}", spec.field.key()),
                                    name: spec.field.key(),
                                    disabled,
                                    placeholder: spec.placeholder.clone().unwrap_or_default(),
                                    value: values.get(spec.field).to_string(),
                                    oninput: move |event| on_change.call(StandardFieldChange {
                                        field: spec.field,
                                        value: event.value(),
                                    }),
                                }
                            },
                        }
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn hook_meta_is_filtered_formatted_and_sorted() {
        let wire = json!([
            {
                "connection_type": null,
                "hook_class_name": null,
                "default_conn_name": null,
                "hook_name": "Ignored",
                "standard_fields": null,
                "extra_fields": null
            },
            {
                "connection_type": "http",
                "hook_class_name": "HttpHook",
                "default_conn_name": "http_default",
                "hook_name": "HTTP",
                "standard_fields": {
                    "description": null,
                    "url_schema": {"hidden": true, "title": null, "placeholder": null},
                    "host": {"hidden": false, "title": "Hostname", "placeholder": "example.com"},
                    "port": null,
                    "login": null,
                    "password": null
                },
                "extra_fields": {
                    "timeout": {
                        "description": null,
                        "schema": {"type": ["integer", "null"], "title": "Timeout"},
                        "value": 30
                    }
                }
            },
            {
                "connection_type": "aws",
                "hook_class_name": "AwsHook",
                "default_conn_name": "aws_default",
                "hook_name": "Amazon Web Services",
                "standard_fields": null,
                "extra_fields": {}
            }
        ]);
        let items: Vec<ConnectionHookMetaData> = serde_json::from_value(wire).unwrap();
        let types = ConnectionTypes::from_hook_meta(items);
        assert_eq!(types.keys(), ["aws", "http"]);
        assert_eq!(types.hook_name("http"), "HTTP");
        assert_eq!(
            types.select_options(),
            vec![
                ("aws".to_string(), "Amazon Web Services".to_string()),
                ("http".to_string(), "HTTP".to_string()),
            ]
        );
        let http = types.get("http").unwrap();
        assert_eq!(http.default_conn_name.as_deref(), Some("http_default"));
        assert_eq!(http.extra_fields.len(), 1);
        assert_eq!(http.standard_fields[0].field, ConnectionField::Description);
        assert_eq!(http.standard_fields[1].field, ConnectionField::Host);
        assert_eq!(http.standard_fields[1].title, "Hostname");
        assert_eq!(
            http.standard_fields[1].placeholder.as_deref(),
            Some("example.com")
        );
        assert_eq!(http.standard_fields[4].field, ConnectionField::Port);
        assert_eq!(http.standard_fields[5].field, ConnectionField::Schema);
        assert!(http.standard_fields[5].hidden);
        let aws = types.get("aws").unwrap();
        assert_eq!(aws.standard_fields[1].title, "Host");
        assert_eq!(aws.standard_fields[5].title, "Schema");
    }

    #[test]
    fn standard_values_round_trip_by_field() {
        let mut values = ConnectionStandardValues::default();
        values.set(ConnectionField::Schema, "db");
        values.set(ConnectionField::Port, "5432");
        assert_eq!(values.get(ConnectionField::Schema), "db");
        assert_eq!(values.get(ConnectionField::Port), "5432");
        assert_eq!(values.get(ConnectionField::Host), "");
    }
}
