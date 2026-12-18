//! A DynamoDB in front of the shared fixture that answers chosen calls with a
//! failure of its own, so a test can fail one request of a real exchange. Its
//! client does not retry: each call the code under test makes is one call
//! here.

use std::collections::HashMap;
use std::ops::Range;
use std::sync::{Arc, Mutex};

use crate::Local;
use crate::loopback::{self, Loopback};
use aws_sdk_dynamodb::Client;
use aws_sdk_dynamodb::config::retry::RetryConfig;
use axum::Router;
use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::any;
use serde_json::{Value, json};

/// What a chosen call is answered with.
#[derive(Clone, Copy, Debug)]
pub enum Answer {
    /// The service's own fault; the database is not asked.
    ServerError,
    /// The database applies the call, and its answer is replaced by a fault.
    Lost,
    /// A transaction cancelled for these reason codes, in item order.
    Cancelled(&'static [&'static str]),
    /// A write's success whose returned row holds nothing.
    EmptyRow,
    /// A batch read that leaves every requested key unprocessed.
    UnprocessedBatch,
}

#[derive(Default)]
struct Script {
    /// The calls of each operation, numbered from 0, that are not the
    /// database's to answer.
    faults: Vec<(&'static str, Range<usize>, Answer)>,
    calls: HashMap<String, usize>,
}

#[derive(Clone)]
struct Peer {
    script: Arc<Mutex<Script>>,
    database: String,
    relay: reqwest::Client,
}

/// A loopback proxy that scripts DynamoDB responses by operation and call number.
pub struct FaultyDdb {
    client: Client,
    script: Arc<Mutex<Script>>,
    _server: Loopback,
}

impl FaultyDdb {
    /// Starts a proxy in front of the selected local emulator.
    pub async fn new() -> Self {
        Self::for_local(&Local::new()).await
    }

    /// Starts a proxy for an existing emulator fixture.
    pub async fn for_local(local: &Local) -> Self {
        let script = Arc::<Mutex<Script>>::default();
        let peer = Peer {
            script: script.clone(),
            database: local.endpoint().to_owned(),
            relay: reqwest::Client::builder()
                .no_proxy()
                .timeout(std::time::Duration::from_secs(30))
                .build()
                .expect("a loopback relay client"),
        };
        let server = loopback::serve(Router::new().fallback(any(serve)).with_state(peer)).await;
        let config = local
            .config()
            .endpoint_url(server.endpoint())
            .retry_config(RetryConfig::disabled())
            .build();
        Self {
            client: Client::from_conf(config),
            script,
            _server: server,
        }
    }

    pub fn client(&self) -> Client {
        self.client.clone()
    }

    /// Answers the calls of `operation` numbered `calls` with `answer`.
    pub fn answer(&self, operation: &'static str, calls: Range<usize>, answer: Answer) {
        let mut script = self.script.lock().unwrap();
        script.faults.push((operation, calls, answer));
    }

    /// Every later call is the database's again.
    pub fn heal(&self) {
        self.script.lock().unwrap().faults.clear();
    }

    /// How many calls of `operation` have arrived.
    pub fn calls(&self, operation: &str) -> usize {
        let script = self.script.lock().unwrap();
        script.calls.get(operation).copied().unwrap_or(0)
    }
}

async fn serve(State(peer): State<Peer>, headers: HeaderMap, body: Bytes) -> Response {
    let operation = headers
        .get("x-amz-target")
        .and_then(|target| target.to_str().ok())
        .and_then(|target| target.rsplit('.').next())
        .expect("a DynamoDB call names its operation")
        .to_owned();
    let fault = {
        let mut script = peer.script.lock().unwrap();
        let count = script.calls.entry(operation.clone()).or_default();
        let number = *count;
        *count += 1;
        script
            .faults
            .iter()
            .find(|(name, calls, _)| *name == operation && calls.contains(&number))
            .map(|(_, _, answer)| *answer)
    };
    match fault {
        None => forward(&peer, headers, body).await,
        Some(Answer::ServerError) => server_error(),
        Some(Answer::Lost) => {
            let applied = forward(&peer, headers, body).await;
            assert_eq!(applied.status(), StatusCode::OK, "the lost call applied");
            server_error()
        }
        Some(Answer::Cancelled(codes)) => {
            let reasons: Vec<Value> = codes.iter().map(|code| json!({ "Code": code })).collect();
            reply(
                StatusCode::BAD_REQUEST,
                json!({
                    "__type": "com.amazonaws.dynamodb.v20120810#TransactionCanceledException",
                    "message": "injected",
                    "CancellationReasons": reasons,
                }),
            )
        }
        Some(Answer::UnprocessedBatch) => {
            let request: Value = serde_json::from_slice(&body).expect("a DynamoDB JSON request");
            let items = request
                .get("RequestItems")
                .expect("a batch read names its keys");
            reply(StatusCode::OK, json!({ "UnprocessedKeys": items }))
        }
        Some(Answer::EmptyRow) => reply(StatusCode::OK, json!({ "Attributes": {} })),
    }
}

fn server_error() -> Response {
    reply(
        StatusCode::INTERNAL_SERVER_ERROR,
        json!({
            "__type": "com.amazonaws.dynamodb.v20120810#InternalServerError",
            "message": "injected",
        }),
    )
}

fn reply(status: StatusCode, body: Value) -> Response {
    let json = [(header::CONTENT_TYPE, "application/x-amz-json-1.0")];
    (status, json, body.to_string()).into_response()
}

async fn forward(peer: &Peer, mut headers: HeaderMap, body: Bytes) -> Response {
    headers.remove(header::HOST);
    let answer = peer
        .relay
        .post(&peer.database)
        .headers(headers)
        .body(body)
        .send()
        .await
        .expect("the database answers");
    let status = answer.status();
    let body = answer.bytes().await.expect("the database's answer");
    let json = [(header::CONTENT_TYPE, "application/x-amz-json-1.0")];
    (status, json, body).into_response()
}
