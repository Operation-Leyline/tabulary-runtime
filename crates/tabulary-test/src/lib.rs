//! DynamoDB fixtures: one client builder and tables that clean up after themselves.
//!
//! The default server is in-process dynoxide; an endpoint override can select
//! DynamoDB Local or another loopback implementation. Use this crate only as
//! a development dependency.
//! [`Tables`] deletes what it created when it is dropped, whether the test
//! passed, failed or panicked.

use std::collections::BTreeSet;
use std::ops::Index;

use aws_sdk_dynamodb::{
    Client,
    config::{Builder, Credentials, Region},
    error::ProvideErrorMetadata,
    types::{
        AttributeDefinition, BillingMode, GlobalSecondaryIndex, KeySchemaElement, KeyType,
        Projection, ProjectionType, ScalarAttributeType,
    },
};

mod capacity;
mod embedded_ddb;
mod faulty_ddb;
mod loopback;

pub use capacity::{Capacity, CapacityRecorder};
pub use faulty_ddb::{Answer, FaultyDdb};

/// Longest teardown waits on one delete before it reports the table as leaked:
/// an emulator that stopped answering must not hang every test's drop.
const TEARDOWN_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// Optional loopback endpoint override for the in-process emulator.
pub const ENDPOINT_VAR: &str = "TABULARY_TEST_ENDPOINT";

/// The in-process emulator's endpoint, unless [`ENDPOINT_VAR`] selects another
/// loopback server. An invalid override panics before any request is sent.
pub fn endpoint() -> String {
    if std::env::var_os(ENDPOINT_VAR).is_some() {
        external_endpoint()
    } else {
        embedded_ddb::endpoint()
    }
}

fn external_endpoint() -> String {
    let endpoint = std::env::var(ENDPOINT_VAR)
        .unwrap_or_else(|error| panic!("{ENDPOINT_VAR} must name a loopback emulator: {error}"));
    assert!(
        is_loopback_http(&endpoint),
        "{ENDPOINT_VAR} must be an HTTP loopback address"
    );
    endpoint.trim_end_matches('/').to_owned()
}

fn is_loopback_http(endpoint: &str) -> bool {
    let Ok(uri) = endpoint.trim_end_matches('/').parse::<axum::http::Uri>() else {
        return false;
    };
    let Some(authority) = uri.authority() else {
        return false;
    };
    if uri.scheme_str() != Some("http")
        || uri.path() != "/"
        || uri.query().is_some()
        || authority.as_str().contains('@')
    {
        return false;
    }
    let host = authority.host();
    host == "localhost"
        || host
            .trim_matches(['[', ']'])
            .parse::<std::net::IpAddr>()
            .is_ok_and(|address| address.is_loopback())
}

/// A config builder for any DynamoDB-speaking endpoint (the emulator, a
/// proxy in front of it, or a loopback fake) with static local credentials.
/// Callers that need more, such as an interceptor, add it before `build()`.
pub fn config_at(endpoint: &str, region: &str) -> Builder {
    aws_sdk_dynamodb::Config::builder()
        .behavior_version_latest()
        .region(Region::new(region.to_owned()))
        .credentials_provider(Credentials::new("local", "local", None, None, "test"))
        .endpoint_url(endpoint)
}

/// A client for any DynamoDB-speaking endpoint.
pub fn client_at(endpoint: &str, region: &str) -> Client {
    Client::from_conf(config_at(endpoint, region).build())
}

/// A client for the emulator, signed for us-east-1.
pub fn client() -> Client {
    Local::new().client()
}

/// A unique, table-name-safe suffix.
pub fn unique_suffix() -> String {
    uuid::Uuid::new_v4().simple().to_string()
}

/// The emulator, as one region's endpoint. Cheap to copy; owns no
/// connection, so [`Tables`] can reach it again from its teardown thread.
#[derive(Clone, Debug)]
pub struct Local {
    endpoint: String,
    region: String,
}

impl Local {
    /// The emulator, with an optional [`ENDPOINT_VAR`] override, signed for us-east-1.
    pub fn new() -> Self {
        Self::in_region("us-east-1")
    }

    /// The emulator, with an optional [`ENDPOINT_VAR`] override, signed for `region`.
    pub fn in_region(region: &str) -> Self {
        Self {
            endpoint: endpoint(),
            region: region.to_owned(),
        }
    }

    /// The external emulator signed for us-east-1. Requires [`ENDPOINT_VAR`].
    pub fn external() -> Self {
        Self {
            endpoint: external_endpoint(),
            region: "us-east-1".to_owned(),
        }
    }

    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }

    pub fn region(&self) -> &str {
        &self.region
    }

    pub fn config(&self) -> Builder {
        config_at(&self.endpoint, &self.region)
    }

    pub fn client(&self) -> Client {
        client_at(&self.endpoint, &self.region)
    }

    /// A client for `proxy`, a loopback server that forwards to this
    /// emulator, in the same region. The tables stay on the emulator, so a
    /// [`Tables`] made from `self` still deletes them directly.
    pub fn client_via(&self, proxy: &str) -> Client {
        client_at(proxy, &self.region)
    }

    /// An empty set that deletes whatever is added to it, for a fixture that
    /// names its own tables or creates them as it goes.
    pub fn table_set(&self, prefix: &str) -> Tables {
        Tables {
            local: self.clone(),
            suffix: unique_suffix(),
            prefix: prefix.to_owned(),
            names: Vec::new(),
        }
    }

    /// Creates one pay-per-request table per spec, named
    /// `{prefix}-{index}-{suffix}`, and returns the set that deletes them.
    pub async fn tables(&self, prefix: &str, specs: &[TableSpec]) -> Tables {
        let mut tables = self.table_set(prefix);
        for spec in specs {
            tables.add(spec).await;
        }
        tables
    }
}

impl Default for Local {
    fn default() -> Self {
        Self::new()
    }
}

/// The keys of a table and its global secondary indexes; every key
/// attribute is a string unless [`TableSpec::hash_number_range`] says the sort key is a number
/// or the spec names a numeric index sort key.
#[derive(Clone, Debug)]
pub struct TableSpec {
    hash: String,
    range: Option<String>,
    /// Whether the sort key uses the DynamoDB number type.
    numeric_range: bool,
    indexes: Vec<IndexSpec>,
}

#[derive(Clone, Debug)]
struct IndexSpec {
    name: String,
    hash: String,
    range: Option<String>,
    projection: ProjectionType,
    /// The attributes an `INCLUDE` projection copies.
    included: Vec<String>,
    /// Whether the sort key uses the DynamoDB number type.
    numeric_range: bool,
}

impl TableSpec {
    /// A table keyed by a partition key alone.
    pub fn hash(hash: &str) -> Self {
        Self {
            hash: hash.to_owned(),
            range: None,
            numeric_range: false,
            indexes: Vec::new(),
        }
    }

    /// A table keyed by a string partition key and a number sort key.
    pub fn hash_number_range(hash: &str, range: &str) -> Self {
        Self {
            numeric_range: true,
            ..Self::hash_range(hash, range)
        }
    }

    /// A table keyed by a partition key and a sort key, both strings.
    pub fn hash_range(hash: &str, range: &str) -> Self {
        Self {
            range: Some(range.to_owned()),
            ..Self::hash(hash)
        }
    }

    /// A partition key and an optional sort key; an empty `range` is none.
    pub fn keyed(hash: &str, range: &str) -> Self {
        if range.is_empty() {
            Self::hash(hash)
        } else {
            Self::hash_range(hash, range)
        }
    }

    /// A partition key, then an optional sort key, from a key list as
    /// the fixtures spell them: `&["id"]` or `&["pk", "sk"]`.
    pub fn keys(keys: &[&str]) -> Self {
        match keys {
            [hash] => Self::hash(hash),
            [hash, range] => Self::hash_range(hash, range),
            _ => panic!("a table has one or two key attributes, got {keys:?}"),
        }
    }

    /// Adds a global secondary index.
    pub fn index(
        mut self,
        name: &str,
        hash: &str,
        range: Option<&str>,
        projection: ProjectionType,
    ) -> Self {
        self.indexes.push(IndexSpec {
            name: name.to_owned(),
            hash: hash.to_owned(),
            range: range.map(str::to_owned),
            projection,
            included: Vec::new(),
            numeric_range: false,
        });
        self
    }

    /// Adds a global secondary index with a numeric sort key.
    pub fn index_number_range(
        mut self,
        name: &str,
        hash: &str,
        range: &str,
        projection: ProjectionType,
    ) -> Self {
        self = self.index(name, hash, Some(range), projection);
        self.indexes
            .last_mut()
            .expect("the index was just added")
            .numeric_range = true;
        self
    }

    /// Sets the projected attributes of the most recently added INCLUDE index.
    pub fn include(mut self, attributes: &[&str]) -> Self {
        let index = self.indexes.last_mut().expect("an index was added");
        assert_eq!(index.projection, ProjectionType::Include);
        index.included = attributes
            .iter()
            .map(|attribute| (*attribute).to_owned())
            .collect();
        self
    }
}

fn key(name: &str, kind: KeyType) -> KeySchemaElement {
    KeySchemaElement::builder()
        .attribute_name(name)
        .key_type(kind)
        .build()
        .expect("a key schema element has a name and a type")
}

fn index_of(spec: &IndexSpec) -> GlobalSecondaryIndex {
    let mut index = GlobalSecondaryIndex::builder()
        .index_name(&spec.name)
        .key_schema(key(&spec.hash, KeyType::Hash))
        .projection(
            Projection::builder()
                .projection_type(spec.projection.clone())
                .set_non_key_attributes((!spec.included.is_empty()).then(|| spec.included.clone()))
                .build(),
        );
    if let Some(range) = &spec.range {
        index = index.key_schema(key(range, KeyType::Range));
    }
    index
        .build()
        .expect("an index has a name, a key schema and a projection")
}

/// Tables created for one test, deleted when this value is dropped. Index
/// it by position to get a table's name.
///
/// Drop runs the deletes on a thread of its own with a fresh client and
/// waits for them: the test's runtime is blocked inside `drop` and cannot
/// drive its own connections, and the table count is back to its baseline by
/// the time the test returns.
pub struct Tables {
    local: Local,
    prefix: String,
    suffix: String,
    names: Vec<String>,
}

impl Tables {
    /// Creates one more table in this set and returns its name.
    pub async fn add(&mut self, spec: &TableSpec) -> String {
        let name = format!("{}-{}-{}", self.prefix, self.names.len(), self.suffix);
        self.add_named(&name, spec).await;
        name
    }

    /// Creates a table under a name the test chose, which must be unique to
    /// it (build it from [`unique_suffix`]), and returns the name.
    pub async fn add_named(&mut self, name: &str, spec: &TableSpec) -> String {
        let mut attributes = BTreeSet::from([spec.hash.as_str()]);
        attributes.extend(spec.range.as_deref());
        for index in &spec.indexes {
            attributes.insert(&index.hash);
            attributes.extend(index.range.as_deref());
        }
        let mut request = self
            .local
            .client()
            .create_table()
            .table_name(name)
            .billing_mode(BillingMode::PayPerRequest)
            .key_schema(key(&spec.hash, KeyType::Hash))
            .set_global_secondary_indexes(
                (!spec.indexes.is_empty()).then(|| spec.indexes.iter().map(index_of).collect()),
            );
        if let Some(range) = &spec.range {
            request = request.key_schema(key(range, KeyType::Range));
        }
        for attribute in attributes {
            let numeric = (spec.numeric_range && spec.range.as_deref() == Some(attribute))
                || spec
                    .indexes
                    .iter()
                    .any(|index| index.numeric_range && index.range.as_deref() == Some(attribute));
            request = request.attribute_definitions(
                AttributeDefinition::builder()
                    .attribute_name(attribute)
                    .attribute_type(if numeric {
                        ScalarAttributeType::N
                    } else {
                        ScalarAttributeType::S
                    })
                    .build()
                    .expect("an attribute definition has a name and a type"),
            );
        }
        request
            .send()
            .await
            .unwrap_or_else(|error| panic!("create table {name}: {error:?}"));
        self.names.push(name.to_owned());
        name.to_owned()
    }

    pub fn names(&self) -> &[String] {
        &self.names
    }

    pub fn local(&self) -> &Local {
        &self.local
    }
}

impl Index<usize> for Tables {
    type Output = String;

    fn index(&self, index: usize) -> &String {
        &self.names[index]
    }
}

impl Drop for Tables {
    fn drop(&mut self) {
        let names = std::mem::take(&mut self.names);
        if names.is_empty() {
            return;
        }
        let local = self.local.clone();
        let teardown = std::thread::Builder::new()
            .name("tabulary-test-teardown".into())
            .spawn(move || delete_all(&local, names));
        match teardown.map(|thread| thread.join()) {
            Ok(Ok(())) => {}
            // Teardown must not turn a passing test into a failure, but a
            // silent leak is how the emulator filled up before this existed.
            Ok(Err(_)) | Err(_) => eprintln!("tabulary-test: could not delete the test tables"),
        }
    }
}

fn delete_all(local: &Local, names: Vec<String>) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a teardown runtime");
    runtime.block_on(async {
        let client = local.client();
        let mut deletes = tokio::task::JoinSet::new();
        for name in names {
            let client = client.clone();
            deletes.spawn(async move {
                let request = client.delete_table().table_name(&name).send();
                match tokio::time::timeout(TEARDOWN_TIMEOUT, request).await {
                    Ok(Ok(_)) => {}
                    // A test that deleted its own table has nothing left to do.
                    Ok(Err(error)) if error.code() == Some("ResourceNotFoundException") => {}
                    Ok(Err(error)) => eprintln!("tabulary-test: delete {name}: {error:?}"),
                    Err(_) => eprintln!("tabulary-test: delete {name} timed out; table leaked"),
                }
            });
        }
        while deletes.join_next().await.is_some() {}
    });
}
