//! FAB login: Werkzeug password verification and `POST /auth/token`.

#![deny(unsafe_code)]

pub mod authorize;
pub mod port;

pub use port::{
    CreateUserOutcome, authenticate, create_user, csrf_token, hash_password, verify_csrf,
    username, verify_password,
};
