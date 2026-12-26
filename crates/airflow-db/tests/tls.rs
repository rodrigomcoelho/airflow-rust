//! The client can start TLS with PostgreSQL. A fake server accepts the `SSLRequest` and looks at
//! what comes next; no database is needed.

use std::io::{Read, Write};

use sqlx::Connection;

#[tokio::test]
async fn an_accepted_ssl_request_is_followed_by_a_tls_handshake() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = std::thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        let mut request = [0u8; 8];
        socket.read_exact(&mut request).unwrap();
        socket.write_all(b"S").unwrap();
        let mut record_type = [0u8; 1];
        socket.read_exact(&mut record_type).unwrap();
        (request, record_type[0])
    });
    // The default mode, `prefer`: without TLS support the client sends its startup in clear text.
    let dsn = format!("postgres://airflow@127.0.0.1:{port}/airflow");
    let _ = sqlx::PgConnection::connect(&dsn).await;
    let (request, record_type) = server.join().unwrap();
    assert_eq!(request, [0, 0, 0, 8, 4, 210, 22, 47], "not an SSLRequest");
    assert_eq!(record_type, 0x16, "not a TLS handshake record");
}
