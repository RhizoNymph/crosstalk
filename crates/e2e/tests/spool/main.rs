//! The publish spool end to end, through the gateway's proxy: the wiki
//! relay sent as HTTP through `serve --role all` in Postgres mode
//! (`gateway::start_on` with `store` and `spool` sections), the database
//! reached through a cuttable `DbLink` so an outage can be cut and
//! restored without touching the server.
//!
//! - `full_spool_refuses_and_proxy_still_forwards` (`transport.spool.bounded`,
//!   INV-1210; no database needed): a spool with room for two captures
//!   holds two, refuses the rest at once (counted `spool_full`), never
//!   holds more than its bound, and the proxy forwards every exchange
//!   unchanged while `/readyz` turns 503.
//! - `database_cut_mid_stream_spools_then_drains_to_the_uninterrupted_answers`:
//!   the link cut mid-stream; the proxy keeps forwarding byte for byte,
//!   captures spool, `/readyz` stays 200 degraded (`capture: spooling`);
//!   restored, the spool drains and `/readyz` is `ok` again; the final
//!   answers equal an uninterrupted gateway run's.
//! - `gateway_killed_while_spooling_drains_once_after_restart`: the link
//!   cut, the gateway killed while its spool holds a capture, restarted
//!   with the link still cut (the spool is recovered from disk and keeps
//!   spooling), the link restored: every capture reaches the bus log
//!   exactly once and the answers equal the uninterrupted run's.
//!
//! Every gateway runs on a manual clock set to each exchange's end before
//! it is sent, with the flow consumer's periodic tick out of reach (a day),
//! so what a run decides depends on its traffic alone. A gateway mints its
//! ids from OS entropy (`SERVE_IDS`); runs are compared once renamed
//! (`crosstalk_e2e::answers`). The answers are read by a Postgres-mode
//! `Live` process started over the database and the gateway's blob store
//! after the gateway stopped, settled on the same passes in every run.
//!
//! Evidence paths: `crosstalk_e2e::spool::*`.

#[path = "../common/mod.rs"]
mod common;

use std::path::{Path, PathBuf};
use std::time::Duration;

use bytes::Bytes;
use crosstalk_api::PgIds;
use crosstalk_e2e::answers::Answers;
use crosstalk_e2e::options;
use crosstalk_e2e::scenario::{DEFAULT_START, Scenario, WireExchange};
use crosstalk_gateway::config::GatewayConfig;
use crosstalk_gateway::gateway::{self, Running, StartError};
use crosstalk_gateway::live::LiveClock;
use crosstalk_gateway::live::Slot;
use crosstalk_gateway::live::pg::diagnose::{DiagnoseFrom, diagnose};
use crosstalk_gateway::role::Role;
use crosstalk_memory::support::ManualClock;
use crosstalk_spec::events::Subject;
use crosstalk_store::TestDb;
use crosstalk_store::sqlx;
use crosstalk_testkit::client::{BodyEnd, CollectedResponse, HarnessClient};
use crosstalk_testkit::corpus::{
    CorpusRequest, CorpusResponse, EventStream, Headers, ResponseBody,
};
use crosstalk_testkit::db_link::DbLink;
use crosstalk_testkit::upstream::{FakeUpstream, Reply, Script};
use crosstalk_transport::SpoolError;
use hyper::header::{HeaderName, HeaderValue};
use hyper::http::uri::PathAndQuery;
use hyper::{Method, StatusCode};
use serde_json::Value;
use tokio::time::Instant;

use common::{
    PENDING_DELIVERIES, POLL, Volume, WAIT, migrated, passes, read, settle, start_pg, stop_pg,
};

const PREFIX: &str = "/anthropic";
const SECRET_ENV: &str = "CROSSTALK_SPOOL_TEST_SECRET_V1";
/// Nothing listens on port 1: every connection is refused at once.
const UNREACHABLE: &str = "postgres://crosstalk@127.0.0.1:1/crosstalk";

fn scenario() -> Scenario {
    Scenario::wiki_relay(DEFAULT_START)
}

/// The Postgres-mode gateway config: the scenario's correlator timing, one
/// shard, the periodic tick a day apart (never, in a test), a spool probing
/// every 50 ms with `spool` merged over it.
fn config(upstream: &str, data: &Path, spool: Value) -> GatewayConfig {
    let ms = |window: Duration| u64::try_from(window.as_millis()).expect("fits");
    let mut spool_section = serde_json::json!({"probe_ms": 50});
    if let (Some(base), Value::Object(extra)) = (spool_section.as_object_mut(), spool) {
        base.extend(extra);
    }
    let text = serde_json::json!({
        "ingress": {
            "listen": "127.0.0.1:0",
            "routes": [{
                "name": "anthropic",
                "prefix": PREFIX,
                "upstream": {
                    "id": "anthropic",
                    "kind": {"type": "vendor_api", "data": {"type": "anthropic"}},
                    "base_url": upstream,
                },
            }],
            "secrets": {"current": {"version": 1, "env": SECRET_ENV}},
            "capture": {"channel_capacity": 64},
        },
        "ops": {"listen": "127.0.0.1:0"},
        "store": {
            "pool": {"max_connections": 12, "acquire_timeout_ms": 2_000},
            "bus": {"poll_micros": 20_000, "publish_timeout_micros": 2_000_000},
        },
        "spool": spool_section,
        "blobs": {"root": data.join("blobs")},
        "flow": {
            "correlation_window_ms": ms(options::CORRELATION_WINDOW),
            "evidence_window_ms": ms(options::EVIDENCE_WINDOW),
            "suspected_ttl_ms": ms(options::SUSPECTED_TTL),
            "shards": 1,
            "tick_ms": 86_400_000,
        },
        "shutdown": {"drain_timeout_ms": 5_000, "flush_timeout_ms": 60_000},
    })
    .to_string();
    GatewayConfig::from_json(&text).expect("the test config parses")
}

/// The variables the gateway reads: the deployment secret and
/// `DATABASE_URL` (never printed).
fn lookup(database: String) -> impl Fn(&str) -> Option<String> {
    move |name| match name {
        SECRET_ENV => Some(common::SECRET_HEX.to_owned()),
        "DATABASE_URL" => Some(database.clone()),
        _ => None,
    }
}

/// The test server's URL as `TestDb` finds it: the environment, else the
/// nearest `.env.test` above the working directory.
fn admin_url() -> String {
    const VAR: &str = "TEST_DATABASE_URL";
    if let Ok(url) = std::env::var(VAR) {
        return url;
    }
    let cwd = std::env::current_dir().expect("a working directory");
    cwd.ancestors()
        .find_map(|dir| {
            let text = std::fs::read_to_string(dir.join(".env.test")).ok()?;
            text.lines().rev().map(str::trim).find_map(|line| {
                let line = line.strip_prefix("export ").map_or(line, str::trim_start);
                let (key, value) = line.split_once('=')?;
                (key.trim() == VAR).then(|| {
                    let value = value.trim();
                    ['"', '\'']
                        .iter()
                        .find_map(|q| value.strip_prefix(*q)?.strip_suffix(*q))
                        .unwrap_or(value)
                        .to_owned()
                })
            })
        })
        .expect("TestDb found the test server, so its URL is set")
}

/// `db`'s URL with the server's host and port replaced by `link`'s: the
/// gateway reaches the database only through the link. Never printed.
fn linked_url(db: &TestDb, link: &DbLink) -> String {
    let admin = admin_url();
    let (scheme, rest) = admin.split_once("://").expect("a scheme");
    let authority_end = rest.find(['/', '?']).unwrap_or(rest.len());
    let (authority, tail) = rest.split_at(authority_end);
    let userinfo = authority.rfind('@').map_or("", |at| &authority[..=at]);
    let query = tail.find('?').map_or("", |at| &tail[at..]);
    let database = db
        .url()
        .connect_options()
        .get_database()
        .expect("a test database name");
    format!(
        "{scheme}://{userinfo}{}:{}/{database}{query}",
        link.host(),
        link.port()
    )
}

async fn link_to(db: &TestDb) -> DbLink {
    let options = db.url().connect_options();
    DbLink::start(options.get_host(), options.get_port())
        .await
        .expect("the db link")
}

fn headers(pairs: &[(String, String)]) -> Headers {
    let mut headers = Headers::new();
    for (name, value) in pairs {
        headers.push(
            HeaderName::from_bytes(name.as_bytes()).expect("a header name"),
            HeaderValue::from_str(value).expect("a header value"),
        );
    }
    headers
}

/// The request the harness sends (the route prefix is the client's).
fn request(exchange: &WireExchange) -> CorpusRequest {
    let path = exchange
        .request
        .path
        .strip_prefix(PREFIX)
        .expect("under the route");
    let target = match &exchange.request.query {
        Some(query) => format!("{path}?{query}"),
        None => path.to_owned(),
    };
    CorpusRequest {
        method: Method::from_bytes(exchange.request.method.as_bytes()).expect("a method"),
        target: PathAndQuery::try_from(target.as_str()).expect("a target"),
        headers: headers(&exchange.request.headers),
        body: Bytes::from(exchange.request.body.clone()),
    }
}

/// The response the upstream sends back.
fn response(exchange: &WireExchange) -> CorpusResponse {
    CorpusResponse {
        status: StatusCode::from_u16(exchange.response.status).expect("a status"),
        headers: headers(&exchange.response.headers),
        body: ResponseBody::EventStream(
            EventStream::parse(Bytes::from(exchange.response.body.clone())).expect("events"),
        ),
    }
}

/// A gateway under test, and what it was started with.
struct Gateway {
    running: Running,
    clock: ManualClock,
}

async fn start(config: &GatewayConfig, database: String, clock: &ManualClock) -> Running {
    let deadline = Instant::now() + WAIT;
    loop {
        let started = tokio::time::timeout(
            WAIT,
            gateway::start_on(
                config,
                Role::All,
                lookup(database.clone()),
                LiveClock::Manual(clock.clone()),
            ),
        )
        .await
        .unwrap_or_else(|_| panic!("the gateway did not start within {WAIT:?}"));
        match started {
            Ok(running) => return running,
            // A killed gateway's spool lock goes with its last handle.
            Err(StartError::Spool(SpoolError::Locked { .. })) if Instant::now() < deadline => {
                tokio::time::sleep(POLL).await;
            }
            Err(error) => panic!("the gateway starts: {error}"),
        }
    }
}

/// What the gateway's ops and Postgres side show now, for a failed wait.
async fn state(running: &Running) -> String {
    let readiness = running.readiness().await;
    let health = running.health();
    let diagnosis = match running.postgres() {
        Some(pg) => {
            let groups: Vec<_> = [
                Slot::L3Reconstruct,
                Slot::L4Provenance,
                Slot::L5Flow,
                Slot::L6Classify,
                Slot::L7Topology,
            ]
            .iter()
            .map(|slot| slot.group())
            .collect();
            let status = pg.status.reader();
            let diagnosis = diagnose(DiagnoseFrom {
                pool: &pg.pool,
                bus: &pg.bus,
                spool: pg.spool.as_ref(),
                groups: &groups,
                shards: std::num::NonZeroU16::MIN,
                status: Some(&status),
                watermark: None,
            });
            match tokio::time::timeout(Duration::from_secs(30), diagnosis).await {
                Ok(diagnosis) => diagnosis.to_string(),
                Err(_) => "(the diagnosis did not answer within 30 s)".to_owned(),
            }
        }
        None => "(not in postgres mode)".to_owned(),
    };
    format!("readiness: {readiness:?}\nhealth: {health:?}\n{diagnosis}")
}

/// `work` within [`WAIT`], or a panic with the gateway's state.
async fn within<T>(running: &Running, what: &str, work: impl std::future::Future<Output = T>) -> T {
    match tokio::time::timeout(WAIT, work).await {
        Ok(done) => done,
        Err(_) => panic!(
            "{what} did not finish within {WAIT:?}\n{}",
            state(running).await
        ),
    }
}

async fn ops_get(running: &Running, target: &str) -> CollectedResponse {
    let request = CorpusRequest {
        method: Method::GET,
        target: PathAndQuery::try_from(target).expect("a target"),
        headers: Headers::new(),
        body: Bytes::new(),
    };
    HarnessClient::new(running.ops_addr())
        .send(&request)
        .await
        .expect("the ops listener answers")
}

async fn json(running: &Running, target: &str) -> (StatusCode, Value) {
    let response = ops_get(running, target).await;
    let value = serde_json::from_slice(&response.body).expect("JSON");
    (response.status, value)
}

async fn metrics(running: &Running) -> String {
    String::from_utf8(ops_get(running, "/metrics").await.body.to_vec()).expect("text")
}

fn has_line(text: &str, line: &str) {
    assert!(
        text.lines().any(|candidate| candidate == line),
        "missing {line}\n{text}"
    );
}

impl Gateway {
    /// Send `exchanges` through the proxy, the clock at each one's end
    /// first: each request reaches the upstream unchanged and its response
    /// reaches the client unchanged. Then wait until capture handled
    /// `captured` exchanges in all (published, spooled or refused).
    async fn send(&self, upstream: &FakeUpstream, exchanges: &[WireExchange], captured: u64) {
        let running = &self.running;
        let client =
            HarnessClient::new(running.proxy_addr().expect("role all proxies")).prefix(PREFIX);
        within(running, "forwarding through the proxy", async {
            for exchange in exchanges {
                self.clock.set(exchange.ended_at);
                let sent = request(exchange);
                let expected = response(exchange);
                upstream
                    .reply_next(Reply::from_response(&expected))
                    .await
                    .expect("scripted");
                let answered = client.send(&sent).await.expect("the gateway answers");
                assert_eq!(answered.end, BodyEnd::Complete, "{}", exchange.label);
                assert_eq!(
                    answered.differences_from(&expected),
                    Vec::new(),
                    "{}: the client's response changed",
                    exchange.label
                );
                let received = upstream.received().await.expect("the upstream log");
                let last = received.last().expect("the upstream got the request");
                assert_eq!(
                    last.differences_from(&sent),
                    Vec::new(),
                    "{}: the upstream's request changed",
                    exchange.label
                );
            }
            loop {
                let health = running.health();
                let refused = health
                    .spool
                    .as_ref()
                    .map_or(0, |spool| spool.capture_spool_full);
                let pipeline = health.pipeline;
                if pipeline.published
                    + pipeline.normalize_failed
                    + pipeline.store_failed
                    + pipeline.publish_failed
                    + refused
                    >= captured
                {
                    return;
                }
                tokio::time::sleep(POLL).await;
            }
        })
        .await;
    }

    /// Poll `/readyz` until `ready` holds. A pipeline that stopped (its
    /// lock lost) fails at once: it would never recover.
    async fn readyz_until(&self, what: &str, ready: impl Fn(StatusCode, &Value) -> bool) -> Value {
        let running = &self.running;
        within(running, what, async {
            loop {
                let (status, body) = json(running, "/readyz").await;
                if ready(status, &body) {
                    return body;
                }
                let pipeline = body["pipeline"].as_str().unwrap_or_default();
                if pipeline.starts_with("stopped") || body["pipeline_lock"] == "lost" {
                    panic!(
                        "{what}: the pipeline stopped and will not recover: {body}\n{}",
                        state(running).await
                    );
                }
                tokio::time::sleep(POLL).await;
            }
        })
        .await
    }

    /// Wait until the pipeline runs on a reachable database with a direct
    /// spool, and nothing is pending: `/readyz` `ok`, the spool empty, no
    /// delivery held by any group.
    async fn settled(&self, db: &TestDb, what: &str) {
        self.readyz_until(what, |status, body| {
            status == StatusCode::OK && body["status"] == "ok" && body["capture"] == "durable"
        })
        .await;
        let running = &self.running;
        within(running, what, async {
            let mut quiet = 0;
            while quiet < 2 {
                let (pending,): (i64,) = sqlx::query_as(PENDING_DELIVERIES)
                    .fetch_one(db.pool())
                    .await
                    .expect("reads");
                let spooled = running.health().spool.map_or(0, |spool| spool.records);
                quiet = match pending == 0 && spooled == 0 {
                    true => quiet + 1,
                    false => 0,
                };
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        })
        .await;
    }

    async fn shutdown(self) {
        let before = state(&self.running).await;
        if tokio::time::timeout(WAIT, self.running.shutdown())
            .await
            .is_err()
        {
            panic!("the gateway's shutdown did not finish within {WAIT:?}; before it:\n{before}");
        }
    }
}

/// The answers of what the gateways stored in `db` with their bodies in
/// `blobs`: a `Live` process started over them after the last gateway
/// stopped, settled through both passes.
async fn read_back(db: &TestDb, blobs: PathBuf, scenario: &Scenario) -> [Answers; 2] {
    let dir = tempfile::tempdir().expect("a temp dir");
    let volume = Volume::at(
        dir.path().to_path_buf(),
        blobs,
        ManualClock::at(scenario.ends_at()),
    );
    let live = start_pg(db, &volume, PgIds::Seeded(common::SEED)).await;
    let mut out = Vec::new();
    for until in passes(scenario) {
        settle(&live, until).await;
        out.push(read(&live, scenario).await);
    }
    stop_pg(live).await;
    out.try_into().expect("two passes")
}

/// The uninterrupted gateway run over its own database: every exchange
/// through the proxy, the link never cut.
async fn uninterrupted(test: &str, scenario: &Scenario) -> Option<[Answers; 2]> {
    let db = migrated(test).await?;
    let link = link_to(&db).await;
    let upstream = FakeUpstream::start(Script::new()).await.expect("upstream");
    let dir = tempfile::tempdir().expect("a temp dir");
    let data = dir.path().join("data");
    let clock = ManualClock::at(scenario.start);
    let gateway = Gateway {
        running: start(
            &config(&upstream.base_url(), &data, serde_json::json!({})),
            linked_url(&db, &link),
            &clock,
        )
        .await,
        clock,
    };
    gateway
        .settled(&db, "the uninterrupted gateway's start")
        .await;
    let all = u64::try_from(scenario.exchanges.len()).expect("fits");
    gateway.send(&upstream, &scenario.exchanges, all).await;
    gateway
        .settled(&db, "the uninterrupted gateway's pipeline")
        .await;
    gateway.shutdown().await;
    let answers = read_back(&db, data.join("blobs"), scenario).await;
    db.close().await.expect("drops");
    Some(answers)
}

/// `transport.spool.bounded` (INV-1210): with the database down and a
/// spool bounded at what two of the scenario's captures take, two are
/// spooled and the other two are refused at once and counted
/// `spool_full`; the spool never holds more than its bound; the proxy
/// forwards and answers every exchange unchanged; `/readyz` is 503
/// `dropping: spool full`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn full_spool_refuses_and_proxy_still_forwards() {
    let scenario = scenario();
    let upstream = FakeUpstream::start(Script::new()).await.expect("upstream");

    // How many bytes the first two captures take: a roomy spool, measured.
    let measured = {
        let dir = tempfile::tempdir().expect("a temp dir");
        let clock = ManualClock::at(scenario.start);
        let gateway = Gateway {
            running: start(
                &config(
                    &upstream.base_url(),
                    &dir.path().join("data"),
                    serde_json::json!({}),
                ),
                UNREACHABLE.to_owned(),
                &clock,
            )
            .await,
            clock,
        };
        gateway.send(&upstream, &scenario.exchanges[..2], 2).await;
        let spool = gateway.running.health().spool.expect("a spool");
        assert_eq!(spool.records, 2, "{spool:?}");
        let bytes = spool.bytes;
        gateway.shutdown().await;
        bytes
    };

    let dir = tempfile::tempdir().expect("a temp dir");
    let clock = ManualClock::at(scenario.start);
    let gateway = Gateway {
        running: start(
            &config(
                &upstream.base_url(),
                &dir.path().join("data"),
                serde_json::json!({"max_bytes": measured, "segment_bytes": measured}),
            ),
            UNREACHABLE.to_owned(),
            &clock,
        )
        .await,
        clock,
    };
    let all = u64::try_from(scenario.exchanges.len()).expect("fits");
    let sent = Instant::now();
    gateway.send(&upstream, &scenario.exchanges, all).await;
    let elapsed = sent.elapsed();
    let running = &gateway.running;
    let health = running.health();
    let spool = health.spool.clone().expect("a spool section");
    assert_eq!(spool.records, 2, "{spool:?}");
    assert!(spool.bytes <= measured, "over its bound: {spool:?}");
    assert_eq!(spool.capture_spool_full, all - 2, "{spool:?}");
    assert_eq!(spool.rejected_full, all - 2, "{spool:?}");
    assert_eq!(health.pipeline.published, 2);
    assert_eq!(health.capture.captured, all);
    assert!(
        elapsed < Duration::from_secs(60),
        "a refusal waits on nothing: {elapsed:?} for {all} exchanges"
    );

    let (status, ready) = json(running, "/readyz").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{ready}");
    assert_eq!(ready["ready"], false);
    assert_eq!(ready["capture"], "dropping: spool full");

    let text = metrics(running).await;
    has_line(&text, "crosstalk_spool_records 2");
    has_line(&text, &format!("crosstalk_spool_bytes {}", spool.bytes));
    has_line(
        &text,
        &format!(
            "crosstalk_spool_rejected_total{{reason=\"spool_full\"}} {}",
            all - 2
        ),
    );
    has_line(
        &text,
        &format!(
            "crosstalk_capture_uncaptured_total{{reason=\"spool_full\"}} {}",
            all - 2
        ),
    );
    gateway.shutdown().await;
}

/// The database cut mid-stream and restored: forwarding never changes,
/// captures spool and then drain, readiness stays 200 throughout and is
/// `ok` again once drained, and the run ends as an uninterrupted one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn database_cut_mid_stream_spools_then_drains_to_the_uninterrupted_answers() {
    const TEST: &str = "database_cut_mid_stream_spools_then_drains_to_the_uninterrupted_answers";
    let scenario = scenario();
    let Some(expected) = uninterrupted(TEST, &scenario).await else {
        return;
    };
    let Some(db) = migrated(TEST).await else {
        return;
    };
    let link = link_to(&db).await;
    let upstream = FakeUpstream::start(Script::new()).await.expect("upstream");
    let dir = tempfile::tempdir().expect("a temp dir");
    let data = dir.path().join("data");
    let clock = ManualClock::at(scenario.start);
    let gateway = Gateway {
        running: start(
            &config(&upstream.base_url(), &data, serde_json::json!({})),
            linked_url(&db, &link),
            &clock,
        )
        .await,
        clock,
    };
    gateway.settled(&db, "the gateway's start").await;
    gateway.send(&upstream, &scenario.exchanges[..1], 1).await;
    gateway.settled(&db, "the first exchange's pipeline").await;

    // The outage: A's acknowledgement and B's read are forwarded unchanged
    // and spooled.
    link.cut();
    gateway.send(&upstream, &scenario.exchanges[1..3], 3).await;
    let spooling = gateway
        .readyz_until("the outage seen", |status, body| {
            status == StatusCode::OK && body["capture"] == "spooling"
        })
        .await;
    assert_eq!(spooling["ready"], true, "{spooling}");
    assert_eq!(spooling["status"], "degraded", "{spooling}");
    let spool = gateway.running.health().spool.expect("a spool");
    assert_eq!(spool.records, 2, "{spool:?}");
    assert_eq!(spool.state, "spooling");
    let text = metrics(&gateway.running).await;
    has_line(&text, "crosstalk_spool_state{state=\"spooling\"} 1");
    has_line(&text, "crosstalk_spool_records 2");

    // Restored: the spool drains, readiness is ok again, B answers.
    link.restore();
    gateway.settled(&db, "the drain after the outage").await;
    let spool = gateway.running.health().spool.expect("a spool");
    assert_eq!(spool.state, "direct");
    assert_eq!(spool.drained, 2, "{spool:?}");
    gateway.send(&upstream, &scenario.exchanges[3..], 4).await;
    gateway.settled(&db, "the last exchange's pipeline").await;
    gateway.shutdown().await;

    let observed = read_back(&db, data.join("blobs"), &scenario).await;
    for (pass, (observed, expected)) in observed.iter().zip(&expected).enumerate() {
        common::assert_same(
            observed,
            expected,
            &format!("pass {pass}: the run with an outage differs from the uninterrupted one"),
        );
    }
    db.close().await.expect("drops");
}

/// Count the `ExchangeCaptured` envelopes in the bus log.
async fn captured_in_log(db: &TestDb) -> (i64, i64) {
    let subject = match serde_json::to_value(Subject::ExchangeCaptured).expect("a subject") {
        Value::String(name) => name,
        other => panic!("a subject's wire name is a string: {other}"),
    };
    sqlx::query_as("SELECT count(*), count(DISTINCT id) FROM transport.events WHERE subject = $1")
        .bind(subject)
        .fetch_one(db.pool())
        .await
        .expect("reads the log")
}

/// The gateway killed while its spool holds a capture, restarted with the
/// database still cut (the spool recovered from disk, spooling the next
/// capture behind it), then the link restored: every capture reaches the
/// bus log exactly once, and the run ends as an uninterrupted one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn gateway_killed_while_spooling_drains_once_after_restart() {
    const TEST: &str = "gateway_killed_while_spooling_drains_once_after_restart";
    let scenario = scenario();
    let Some(expected) = uninterrupted(TEST, &scenario).await else {
        return;
    };
    let Some(db) = migrated(TEST).await else {
        return;
    };
    let link = link_to(&db).await;
    let upstream = FakeUpstream::start(Script::new()).await.expect("upstream");
    let dir = tempfile::tempdir().expect("a temp dir");
    let data = dir.path().join("data");
    let clock = ManualClock::at(scenario.start);
    let url = linked_url(&db, &link);
    let gateway_config = config(&upstream.base_url(), &data, serde_json::json!({}));

    // The first gateway runs on a runtime of its own, so a kill can drop
    // every one of its tasks at once, as a crashed process loses them.
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("a runtime");
    let running = {
        let config = gateway_config.clone();
        let url = url.clone();
        let clock = clock.clone();
        runtime
            .spawn(async move { start(&config, url, &clock).await })
            .await
            .expect("the first gateway starts")
    };
    let first = Gateway {
        running,
        clock: clock.clone(),
    };
    first.settled(&db, "the first gateway's start").await;
    first.send(&upstream, &scenario.exchanges[..1], 1).await;
    first.settled(&db, "the first exchange's pipeline").await;
    link.cut();
    first.send(&upstream, &scenario.exchanges[1..2], 2).await;
    let spool = first.running.health().spool.expect("a spool");
    assert_eq!(spool.records, 1, "spooled before the kill: {spool:?}");

    // Killed: the runtime and every task on it gone, nothing drained.
    let shut = tokio::task::spawn_blocking(move || {
        runtime.shutdown_timeout(Duration::from_secs(30));
    });
    tokio::time::timeout(WAIT, shut)
        .await
        .expect("the kill finishes")
        .expect("the runtime shuts down");
    drop(first);

    // Restarted with the link still cut: the spool's record is recovered,
    // the next capture spools behind it.
    let second = Gateway {
        running: start(&gateway_config, url, &clock).await,
        clock: clock.clone(),
    };
    let recovered = second.running.health().spool.expect("a spool");
    assert_eq!(recovered.records, 1, "recovered from disk: {recovered:?}");
    second
        .readyz_until("the restarted gateway spooling", |status, body| {
            status == StatusCode::OK
                && body["capture"] == "spooling"
                && body["pipeline"] == "waiting_for_database"
        })
        .await;
    second.send(&upstream, &scenario.exchanges[2..3], 1).await;
    let spool = second.running.health().spool.expect("a spool");
    assert_eq!(spool.records, 2, "{spool:?}");

    link.restore();
    second.settled(&db, "the drain after the restart").await;
    second.send(&upstream, &scenario.exchanges[3..], 2).await;
    second.settled(&db, "the last exchange's pipeline").await;
    second.shutdown().await;

    let all = i64::try_from(scenario.exchanges.len()).expect("fits");
    assert_eq!(
        captured_in_log(&db).await,
        (all, all),
        "every capture in the bus log once"
    );
    let observed = read_back(&db, data.join("blobs"), &scenario).await;
    for (pass, (observed, expected)) in observed.iter().zip(&expected).enumerate() {
        common::assert_same(
            observed,
            expected,
            &format!(
                "pass {pass}: the killed and restarted run differs from the uninterrupted one"
            ),
        );
    }
    db.close().await.expect("drops");
}
