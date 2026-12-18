//! One in-memory dynoxide HTTP server per test process, independent of test runtimes.

use std::sync::{OnceLock, mpsc};
use std::time::Duration;

static ENDPOINT: OnceLock<String> = OnceLock::new();

// A failed startup must not hang every test waiting for the shared endpoint.
const START_TIMEOUT: Duration = Duration::from_secs(30);

pub(crate) fn endpoint() -> String {
    ENDPOINT.get_or_init(start).clone()
}

fn start() -> String {
    let (ready, started) = mpsc::sync_channel(1);
    // Each Tokio test drops its runtime. A separate thread also keeps serving
    // while a Tables guard blocks that test's runtime during teardown.
    std::thread::Builder::new()
        .name("tabulary-test-dynoxide".into())
        .spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("a dynoxide server runtime");
            runtime.block_on(async {
                let database =
                    dynoxide::Database::memory().expect("an in-memory DynamoDB database");
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                    .await
                    .expect("bind dynoxide to an OS-assigned loopback port");
                let endpoint = format!(
                    "http://{}",
                    listener.local_addr().expect("a bound dynoxide listener")
                );
                ready.send(endpoint).expect("the test waits for dynoxide");
                dynoxide::server::serve_on(listener, database).await;
            });
        })
        .expect("start the process-wide dynoxide thread");
    started
        .recv_timeout(START_TIMEOUT)
        .expect("dynoxide must start within 30 seconds")
}
