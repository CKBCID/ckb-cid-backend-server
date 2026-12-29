//! Exercise the daemon's actual health listener independently of its RPC thread.

use cid_backend_core::{ProcessRegistration, ProcessRegistry};
use serde_json::{json, Value};
use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command};
use std::thread;
use std::time::{Duration, Instant};

struct Fixture {
    dir: PathBuf,
    daemon: Option<Child>,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        if let Some(child) = &mut self.daemon {
            let _ = child.kill();
            let _ = child.wait();
        }
        let _ = fs::remove_dir_all(&self.dir);
    }
}

#[track_caller]
fn wait_for<T>(mut poll: impl FnMut() -> Option<T>) -> T {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Some(value) = poll() {
            return value;
        }
        assert!(Instant::now() < deadline, "timed out waiting for daemon");
        thread::sleep(Duration::from_millis(20));
    }
}

fn reply(mut socket: TcpStream, result: Value) {
    let body = json!({"jsonrpc":"2.0","id":1,"result":result}).to_string();
    write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
}

// Let the caller hold the next tip request open. Between tips the indexer
// successfully returns an empty set for both Process code and state lookups.
fn next_tip(listener: &TcpListener) -> TcpStream {
    wait_for(|| {
        let (socket, _) = listener.accept().ok()?;
        socket.set_nonblocking(false).unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let mut reader = BufReader::new(&socket);
        let mut len = None;
        for line in reader.by_ref().lines() {
            let line = line.unwrap();
            if line.is_empty() {
                break;
            }
            if let Some(raw) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                len = Some(raw.trim().parse::<u64>().unwrap());
            }
        }
        let request: Value = serde_json::from_reader(reader.take(len.unwrap())).unwrap();
        match request["method"].as_str() {
            Some("get_tip_block_number") => Some(socket),
            Some("get_cells") => {
                reply(socket, json!({"objects": [], "last_cursor": "0x"}));
                None
            }
            other => panic!("unexpected RPC {other:?}"),
        }
    })
}

#[test]
fn unresolved_process_and_stalled_tick_have_distinct_health_and_recover() {
    let rpc = TcpListener::bind("127.0.0.1:0").unwrap();
    rpc.set_nonblocking(true).unwrap();
    let addr = rpc.local_addr().unwrap();
    let dir =
        std::env::temp_dir().join(format!("cid-health-{}-{}", std::process::id(), addr.port()));
    fs::create_dir(&dir).unwrap();
    let mut fixture = Fixture { dir, daemon: None };
    let registration = ProcessRegistration {
        identity_type_id_args: [0x22; 32],
        identity_type_id: None,
        code_type_id_args: [0x33; 32],
        code_type_id: None,
    };
    let hash = format!("0x{}", hex::encode(registration.identity_type_hash()));
    ProcessRegistry::open(fixture.dir.join("registry.json"), 1)
        .unwrap()
        .register(registration)
        .unwrap();
    let log = fixture.dir.join("daemon.log");
    fixture.daemon = Some(
        Command::new(env!("CARGO_BIN_EXE_cid-backend-daemon"))
            .current_dir(&fixture.dir)
            .env_clear()
            .env("CID_CKB_RPC_URL", format!("http://{addr}"))
            .env("CID_LOCK_CODE_HASH", "11".repeat(32))
            .env("CID_REGISTRY_PATH", "registry.json")
            .env("CID_HEALTH_BIND", "127.0.0.1:0")
            .env("CID_POLL_INTERVAL_SECS", "1")
            .env("CID_TICK_TIMEOUT_SECS", "1")
            .env("CID_LOG_FORMAT", "json")
            .stdout(fs::File::create(&log).unwrap())
            .spawn()
            .unwrap(),
    );
    let base = wait_for(|| {
        fs::read_to_string(&log).unwrap().lines().find_map(|line| {
            let event: Value = serde_json::from_str(line).ok()?;
            let fields = &event["fields"];
            (fields["event"] == "health.listen")
                .then(|| format!("http://{}", fields["bind"].as_str().unwrap()))
        })
    });
    let get = |path: &str| match ureq::get(&format!("{base}{path}"))
        .timeout(Duration::from_secs(2))
        .call()
    {
        Ok(response) | Err(ureq::Error::Status(_, response)) => response,
        Err(error) => panic!("{path}: {error}"),
    };
    let stats = || get("/stats").into_json::<Value>().unwrap();

    reply(next_tip(&rpc), json!("0x2a"));
    let blocked = next_tip(&rpc);
    let first = stats();
    assert_eq!(first["ticks"], 1);
    assert_eq!(first["stale"], false);
    assert_eq!(first["ready"], false);
    assert_eq!(first["processes"][0]["process_type_hash"], hash);
    assert_eq!(first["processes"][0]["healthy"], false);
    assert_eq!(get("/healthz").status(), 200);
    assert_eq!(get("/readyz").status(), 503);
    let metrics = get("/metrics").into_string().unwrap();
    assert!(
        metrics
            .lines()
            .any(|line| line.starts_with("cid_backend_process_healthy{")
                && line.contains(&hash)
                && line.ends_with(" 0")),
        "{metrics}"
    );

    wait_for(|| (stats()["stale"] == true).then_some(()));
    assert_eq!(get("/healthz").status(), 503);
    assert_eq!(get("/readyz").status(), 503);
    assert_eq!(stats()["ticks"], 1);

    reply(blocked, json!("0x2b"));
    let _next = next_tip(&rpc);
    let recovered = stats();
    assert_eq!(recovered["ticks"], 2);
    assert_eq!(recovered["stale"], false);
    assert_eq!(get("/healthz").status(), 200);
    assert_eq!(get("/readyz").status(), 503);
}
