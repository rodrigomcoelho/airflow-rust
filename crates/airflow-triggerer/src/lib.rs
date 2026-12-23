//! Native triggerer: the TriggererJob row, trigger assignment and one Python child per trigger.

#![deny(unsafe_code)]

pub mod event;
pub mod port;
pub mod requests;

pub use port::{Triggerer, TriggererConfig, TriggererError};
