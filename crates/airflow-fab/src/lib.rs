//! FAB login: Werkzeug password verification and `POST /auth/token`.

#![deny(unsafe_code)]

pub mod authorize;
pub mod port;

pub use port::{
    CreateUserOutcome, accept, authenticate, create_user, csrf_token, hash_password, profile,
    token_generation, username, verify_csrf, verify_password,
};
