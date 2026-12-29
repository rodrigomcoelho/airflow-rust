//! Celery worker: the wire side (W1), the warm per-slot Python bridge pool and the native pidbox.

#![deny(unsafe_code)]

pub mod api;
pub mod bridge;
pub mod broker;
pub mod cleanup;
pub mod local;
pub mod log;
pub mod mask;
pub mod msgpack;
pub mod pidbox;
pub mod port;
pub mod protocol;
pub mod queues;
pub mod results;
pub mod supervisor;
pub mod sys;
pub mod zygote;

pub use port::{DecodeError, decode_envelope};
