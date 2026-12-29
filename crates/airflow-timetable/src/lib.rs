//! Airflow 3.4.1 built-in timetables.
//!
//! Sources, under `reference/airflow/`: `airflow-core/src/airflow/timetables/{base,interval,trigger,
//! simple,assets,events,_cron,_delta}.py`,
//! `airflow-core/src/airflow/serialization/{encoders,decoders}.py` and
//! `shared/timezones/src/airflow_shared/timezones/timezone.py`.
//!
//! The serialized form is exactly `{"__type": <import path>, "__var": <serialize() output>}` as
//! stored in `serialized_dag.data`; `from_serialized` accepts that inner value (`the timetable
//! object`) and returns [`TimetableError::Unsupported`] for custom/plugin classpaths and
//! unrecognized future types.

#![deny(unsafe_code)]

mod dag;
pub mod port;
pub mod strptime;

pub use dag::{dag_time_restriction, parse_datetime};
pub use port::{
    RunInfo, TimeRestriction, Timetable, TimetableError, expand_preset, from_serialized,
    manual_data_interval,
};
