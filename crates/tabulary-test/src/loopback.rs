//! An in-process HTTP server on an ephemeral loopback port, for a fake AWS
//! peer that speaks the real wire protocol.

use axum::Router;
use tokio::{net::TcpListener, task::JoinHandle};

/// A running fake. The server stops when this is dropped, so a test cannot
/// leak a listener into the next one.
pub struct Loopback {
    endpoint: String,
    server: JoinHandle<()>,
}

impl Loopback {
    /// `http://127.0.0.1:{port}`.
    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }
}

impl Drop for Loopback {
    fn drop(&mut self) {
        self.server.abort();
    }
}

/// Serves `app` until the returned value is dropped.
pub async fn serve(app: Router) -> Loopback {
    let (listener, endpoint) = bind().await;
    let server = tokio::spawn(async move {
        axum::serve(listener, app)
            .await
            .expect("the loopback fake serves until it is aborted");
    });
    Loopback { endpoint, server }
}

async fn bind() -> (TcpListener, String) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind a loopback port");
    let endpoint = format!(
        "http://{}",
        listener
            .local_addr()
            .expect("a bound listener has an address")
    );
    (listener, endpoint)
}
