//! Celery worker: the wire side (W1) and the warm per-slot Python bridge pool.

#![deny(unsafe_code)]

pub mod bridge;
pub mod port;

pub use port::{DecodeError, decode_envelope};
