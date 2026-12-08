//! Flexible forms driven by the AIP-68 JSON-schema parameters.
//!
//! Ports the React UI's `src/components/FlexibleForm/**`:
//!
//! - [`ParamSpec`]/[`ParamsSpec`] mirror the generated `useDagParams` types and
//!   keep the API object order so sections stay stable.
//! - [`FormState`] owns values, generated validation messages, sections and
//!   dirty tracking (`useParamStore` behavior without a global store).
//! - [`FormField`] picks and renders the control: text, password, number,
//!   bool, select, multi-select, date/date-time/time, duration, JSON object,
//!   JSON array, string array and multi-type.
//! - [`FlexibleForm`] groups fields by `schema.section`.
//! - [`ConfigForm`] pairs the fields with the collapsible JSON textarea used by
//!   the connection `extra` and the trigger `conf` (`ConfigForm.tsx`).
//! - [`FormModal`] is the create/edit dialog shell with the upstream
//!   `!dirty || invalid || pending` save rule.
//! - [`ConnectionTypes`]/[`ConnectionStandardFields`] format the
//!   `GET /ui/connections/hook_meta` response and render a connection form's
//!   standard fields; the dynamic part is a [`FlexibleForm`] over
//!   [`ConnectionTypeMeta::extra_fields`].
//!
//! Editable JSON is a textarea plus validation, per ADR-111.

mod config;
mod connection;
mod field;
mod flexible;
mod modal;
mod state;
mod types;
mod validation;

pub use config::ConfigForm;
pub use connection::{
    ConnectionField, ConnectionHookFieldBehavior, ConnectionHookMetaData, ConnectionStandardFields,
    ConnectionStandardValues, ConnectionTypeMeta, ConnectionTypes, StandardFieldChange,
    StandardFieldSpec, StandardHookFields,
};
pub use field::FormField;
pub use flexible::{DEFAULT_SECTION, FlexibleForm};
pub use modal::{FormModal, FormModalPreview};
pub use state::{FormFieldState, FormSection, FormState, choice_key, sections_for};
pub use types::{
    FieldKind, ParamSchema, ParamSpec, ParamsSpec, SchemaType, field_kind, hidden_input_value,
    is_hidden, is_required,
};
pub use validation::{FieldInput, FormLabels, is_iso8601_duration};
