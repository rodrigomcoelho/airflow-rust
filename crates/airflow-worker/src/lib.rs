//! Celery worker: the wire side (W1), the warm per-slot Python bridge pool and the native pidbox.

#![deny(unsafe_code)]

pub mod bridge;
pub mod pidbox;
pub mod port;
pub mod queues;

pub use port::{DecodeError, decode_envelope};
