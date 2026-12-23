//! Native executor unit: mint the workload JWT, publish Celery `execute_workload`
//! messages and poll the `celery_taskmeta` result backend.

#![deny(unsafe_code)]

pub mod port;
pub mod result_backend;

pub use port::{
    BundleInfo, CeleryStatus, PublishError, TiRef, TokenError, Workload, WorkloadType, frame, poll,
    publish, token,
};
