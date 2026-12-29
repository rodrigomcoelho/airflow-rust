//! Native executor unit: mint the workload JWT, publish Celery `execute_workload`
//! messages and poll the `celery_taskmeta` result backend.

#![deny(unsafe_code)]

pub mod keys;
pub mod port;
pub mod result_backend;
pub mod tls;

pub use port::{
    BundleInfo, CeleryStatus, PublishError, Publisher, TerminalStatus, TiRef, TokenError, Workload,
    WorkloadType, frame, poll, poll_many, publish, revoke, token,
};
pub use tls::RedisTls;
