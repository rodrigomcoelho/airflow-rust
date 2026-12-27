//! The API server takes `lazy_pool` when the database is down at startup; the handlers take
//! `pool` later. Both must be one pool. Alone in this file: it sets a process variable.

use std::io::{Read, Write};
use std::net::TcpListener;

/// Enough of a PostgreSQL server to connect: every statement fails with "undefined table".
fn serve(listener: TcpListener) {
    const READY: &[u8] = b"Z\0\0\0\x05I";
    for stream in listener.incoming() {
        let stream = stream.expect("accept");
        std::thread::spawn(move || -> Option<()> {
            let mut read = |head: usize| {
                let mut header = vec![0; head];
                let mut reader = &stream;
                reader.read_exact(&mut header).ok()?;
                let length = u32::from_be_bytes(header[head - 4..].try_into().ok()?);
                let mut body = vec![0; length as usize - 4];
                reader.read_exact(&mut body).ok()?;
                Some(header[0])
            };
            // The startup packet has no type byte.
            read(4)?;
            (&stream)
                .write_all(&[b"R\0\0\0\x08\0\0\0\0", READY].concat())
                .ok()?;
            loop {
                let reply = match read(5)? {
                    b'Q' | b'S' => READY.to_vec(),
                    b'P' => b"E\0\0\0\x19SERROR\0C42P01\0Mnone\0\0".to_vec(),
                    _ => continue,
                };
                (&stream).write_all(&reply).ok()?;
            }
        });
    }
}

#[tokio::test]
async fn the_startup_fallback_and_the_shared_pool_are_one() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let port = listener.local_addr().expect("address").port();
    let dsn = format!("postgresql://airflow@127.0.0.1:{port}/airflow?sslmode=disable");
    // SAFETY: the only test of this process, before any other thread reads the environment.
    unsafe { std::env::set_var("AIRFLOW__DATABASE__SQL_ALCHEMY_CONN", dsn) };
    std::thread::spawn(move || serve(listener));

    let fallback = airflow_db::lazy_pool().expect("lazy pool");
    let shared = airflow_db::pool().await.expect("shared pool");
    assert!(std::ptr::eq(fallback, shared), "two pools were created");
}
