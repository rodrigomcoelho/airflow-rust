//! Celery worker: the wire side (W1).

#![deny(unsafe_code)]

pub mod pidbox;
pub mod port;

pub use port::{DecodeError, decode_envelope};
