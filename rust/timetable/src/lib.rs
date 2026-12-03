//! Airflow 3.4.0 core timetables.
//!
//! Sources, under `reference/airflow/`: `airflow-core/src/airflow/timetables/{base,interval,trigger,
//! simple,_cron,_delta}.py`, `airflow-core/src/airflow/serialization/{encoders,decoders}.py` and
//! `shared/timezones/src/airflow_shared/timezones/timezone.py`.
//!
//! The serialized form is exactly `{"__type": <import path>, "__var": <serialize() output>}` as
//! stored in `serialized_dag.data`; `from_serialized` accepts that inner value (`the timetable
//! object`) and returns [`TimetableError::Unsupported`] for everything outside the seven core
//! types (asset/partition timetables and custom plugins).

#![deny(unsafe_code)]

pub mod port;

pub use port::{RunInfo, TimeRestriction, Timetable, TimetableError, from_serialized};
