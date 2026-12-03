//! Fernet: the token format `cryptography.fernet.Fernet` writes, used by Airflow for connections
//! and variables at rest.

pub mod port;

pub use port::{DecryptError, decrypt, encrypt, encrypt_new};
