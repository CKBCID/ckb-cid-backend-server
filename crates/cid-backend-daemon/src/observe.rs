//! In-process counters and an optional tiny HTTP health/stats server.
//!
//! Bind with `CID_HEALTH_BIND` (unset/empty = disabled). The digest loop is
//! not blocked: the listener runs on a background thread. State is memory-only.

use crate::activity::{write_activity, Activity};
use crate::backlog::BacklogSample;
use crate::config::DEFAULT_TICK_TIMEOUT;
use crate::rpc_metrics::{RpcMetrics, RpcSnapshot};
use cid_backend_core::{ProcessStatus, TickReport};
use serde::Serialize;
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::io::{self, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// Health is GET-only. Any declared request body is rejected without draining
/// it (tiny_http 0.12 would block forever in `EqualReader::drop`).
const MAX_BODY_BYTES: usize = 0;
const MAX_HEADER_BYTES: usize = 8 * 1024;
/// Absolute deadline for reading the request head (not a per-read window).
const IO_TIMEOUT: Duration = Duration::from_secs(2);
/// Opt-in liveness port: a few dozen workers is enough for probes + scrape.
const MAX_HEALTH_WORKERS: usize = 32;

const BACKLOG_MIN_TTL: Duration = Duration::from_secs(120);

/// The HTTP thread never locks a worker or performs RPC. Completed ticks publish
/// worker state. RPC counters advance after each request. Probe deadlines use monotonic time.
#[derive(Debug)]
pub struct DaemonStats {
    poll_interval: Duration,
    tick_timeout: Duration,
    rpc: Arc<RpcMetrics>,
    state: Mutex<Published>,
}

#[derive(Debug)]
struct Published {
    updated_at: Instant,
    backlog_sample: Option<(Instant, u64)>,
    activity: Activity,
    ticks: u64,
    scanned: u64,
    skipped: u64,
    submitted: u64,
    conflicts: u64,
    last_tick_at: u64,
    last_error: Option<String>,
    scan_ok: bool,
    processes: BTreeMap<[u8; 32], ProcessSnapshot>,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct ProcessSnapshot {
    pub process_type_hash: String,
    pub status: ProcessStatus,
    pub healthy: bool,
    pub scanned: u64,
    pub skipped: u64,
    pub submitted: u64,
    pub conflicts: u64,
    pub pending_in_flight: u64,
    pub confirming: u64,
    pub oldest_pending_age_seconds: f64,
    pub intentions_backlog: Option<u64>,
    #[serde(flatten)]
    pub activity: Activity,
    #[serde(skip)]
    oldest_pending: Option<Instant>,
    pub last_success_at: Option<u64>,
    pub last_submit_at: Option<u64>,
    pub last_error: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct StatsSnapshot {
    pub ticks: u64,
    pub scanned: u64,
    pub skipped: u64,
    pub submitted: u64,
    pub conflicts: u64,
    pub pending_in_flight: u64,
    pub confirming: u64,
    pub oldest_pending_age_seconds: f64,
    pub intentions_backlog: Option<u64>,
    #[serde(flatten)]
    pub activity: Activity,
    pub backlog_sampled_at: Option<u64>,
    pub rpc: RpcSnapshot,
    pub last_tick_at: u64,
    pub last_error: Option<String>,
    pub scan_ok: bool,
    pub stale: bool,
    pub ready: bool,
    pub not_ready_reason: Option<&'static str>,
    pub processes: Vec<ProcessSnapshot>,
}

impl DaemonStats {
    pub fn new() -> Self {
        Self::with_timing(Duration::ZERO, DEFAULT_TICK_TIMEOUT)
    }

    pub fn with_timing(poll_interval: Duration, tick_timeout: Duration) -> Self {
        Self {
            poll_interval,
            tick_timeout,
            rpc: Arc::default(),
            state: Mutex::new(Published {
                activity: Activity::default(),
                backlog_sample: None,
                updated_at: Instant::now(),
                ticks: 0,
                scanned: 0,
                skipped: 0,
                submitted: 0,
                conflicts: 0,
                last_tick_at: 0,
                last_error: None,
                scan_ok: false,
                processes: BTreeMap::new(),
            }),
        }
    }

    pub fn rpc_metrics(&self) -> Arc<RpcMetrics> {
        Arc::clone(&self.rpc)
    }

    pub fn observe(&self, report: &TickReport) {
        self.observe_with_backlog(report, None);
    }

    pub fn observe_with_backlog(&self, report: &TickReport, backlog: Option<&BacklogSample>) {
        let backlog = backlog.filter(|sample| {
            !report.processes.is_empty() && sample.counts.keys().eq(report.processes.keys())
        });
        let mut state = self.state.lock().expect("daemon stats");
        state.updated_at = Instant::now();
        let now = now_ms();
        state.ticks += 1;
        state.scanned += report.scanned as u64;
        state.skipped += report.skipped as u64;
        state.submitted += report.submitted as u64;
        state.conflicts += report.conflicts as u64;
        state.last_tick_at = now;
        state.backlog_sample = backlog.map(|s| (s.completed_at, s.sampled_at_ms));
        state.scan_ok = report.scan_ok;
        state.last_error.clone_from(&report.last_error);
        state
            .processes
            .retain(|hash, _| report.processes.contains_key(hash));
        for (hash, tick) in &report.processes {
            state.activity.record(tick);
            let process = state
                .processes
                .entry(*hash)
                .or_insert_with(|| ProcessSnapshot {
                    process_type_hash: format!("0x{}", hex::encode(hash)),
                    ..Default::default()
                });
            process.activity.record(tick);
            process.confirming = tick.transactions.confirming as u64;
            process.oldest_pending = tick.transactions.oldest_pending;
            process.intentions_backlog = backlog.map(|sample| sample.counts[hash]);
            process.status = tick.status;
            process.healthy = tick.status == ProcessStatus::Healthy;
            process.scanned += tick.scanned as u64;
            process.skipped += tick.skipped as u64;
            process.submitted += tick.submitted as u64;
            process.conflicts += tick.conflicts as u64;
            process.pending_in_flight = tick.pending_in_flight as u64;
            process.last_error.clone_from(&tick.last_error);
            if process.healthy {
                process.last_success_at = Some(now);
            }
            if tick.submitted > 0 {
                process.last_submit_at = Some(now);
            }
        }
    }

    fn stale(&self, state: &Published, now: Instant) -> bool {
        // There is no scheduled sleep before the first tick.
        let budget = if state.ticks == 0 {
            self.tick_timeout
        } else {
            self.poll_interval.saturating_add(self.tick_timeout)
        };
        now.saturating_duration_since(state.updated_at) >= budget
    }

    fn not_ready_reason(state: &Published, stale: bool) -> Option<&'static str> {
        if stale {
            Some("tick_timeout")
        } else if state.ticks == 0 {
            Some("starting")
        } else if !state.scan_ok {
            Some("scan_failed")
        } else if state.processes.is_empty() {
            Some("no_processes")
        } else if state.processes.values().any(|p| !p.healthy) {
            Some("process_unhealthy")
        } else {
            None
        }
    }

    pub fn is_live(&self) -> bool {
        let state = self.state.lock().expect("daemon stats");
        !self.stale(&state, Instant::now())
    }

    pub fn is_ready(&self) -> bool {
        let state = self.state.lock().expect("daemon stats");
        Self::not_ready_reason(&state, self.stale(&state, Instant::now())).is_none()
    }

    pub fn snapshot(&self) -> StatsSnapshot {
        let rpc = self.rpc.snapshot();
        let state = self.state.lock().expect("daemon stats");
        let now = Instant::now();
        let stale = self.stale(&state, now);
        let not_ready_reason = Self::not_ready_reason(&state, stale);
        // Polling publishes an asynchronous result on the following tick.
        // A long configured sleep must not expire every sample before publication.
        let max_age = BACKLOG_MIN_TTL.max(self.poll_interval.saturating_mul(2));
        let backlog_sampled_at = state
            .backlog_sample
            .filter(|(completed, _)| !stale && now.saturating_duration_since(*completed) < max_age)
            .map(|(_, ms)| ms);
        let mut processes: Vec<_> = state.processes.values().cloned().collect();
        for process in &mut processes {
            if stale && process.healthy {
                process.status = ProcessStatus::Stale;
                process.healthy = false;
            }
            process.oldest_pending_age_seconds = process
                .oldest_pending
                .map_or(0., |t| now.saturating_duration_since(t).as_secs_f64());
            if backlog_sampled_at.is_none() {
                process.intentions_backlog = None;
            }
        }
        StatsSnapshot {
            rpc,
            activity: state.activity.clone(),
            confirming: processes.iter().map(|p| p.confirming).sum(),
            oldest_pending_age_seconds: processes
                .iter()
                .map(|p| p.oldest_pending_age_seconds)
                .fold(0., f64::max),
            backlog_sampled_at,
            intentions_backlog: backlog_sampled_at
                .map(|_| processes.iter().filter_map(|p| p.intentions_backlog).sum()),
            ticks: state.ticks,
            scanned: state.scanned,
            skipped: state.skipped,
            submitted: state.submitted,
            conflicts: state.conflicts,
            pending_in_flight: processes.iter().map(|p| p.pending_in_flight).sum(),
            last_tick_at: state.last_tick_at,
            last_error: state.last_error.clone(),
            scan_ok: state.scan_ok,
            stale,
            ready: not_ready_reason.is_none(),
            not_ready_reason,
            processes,
        }
    }

    fn prometheus(&self) -> String {
        let s = self.snapshot();
        let mut text = String::from("# HELP cid_backend_ticks_total Digest loop ticks\n");
        for (name, kind, value) in [
            ("ticks_total", "counter", s.ticks),
            ("scanned_total", "counter", s.scanned),
            ("skipped_total", "counter", s.skipped),
            ("submitted_total", "counter", s.submitted),
            ("conflicts_total", "counter", s.conflicts),
            ("pending_in_flight", "gauge", s.pending_in_flight),
            ("confirming", "gauge", s.confirming),
            (
                "backlog_available",
                "gauge",
                u64::from(s.intentions_backlog.is_some()),
            ),
            ("last_tick_at_ms", "gauge", s.last_tick_at),
            ("ready", "gauge", u64::from(s.ready)),
            ("tick_stale", "gauge", u64::from(s.stale)),
            ("processes", "gauge", s.processes.len() as u64),
        ] {
            writeln!(
                text,
                "# TYPE cid_backend_{name} {kind}\ncid_backend_{name} {value}"
            )
            .unwrap();
        }

        // Keep each metric family together. Only registered identities become labels.
        type ReadValue = fn(&ProcessSnapshot) -> u64;
        let metrics: &[(&str, &str, ReadValue)] = &[
            ("healthy", "gauge", |p| u64::from(p.healthy)),
            ("checked", "gauge", |p| {
                u64::from(!matches!(
                    p.status,
                    ProcessStatus::NotChecked | ProcessStatus::Updating | ProcessStatus::Stale
                ))
            }),
            ("quarantined", "gauge", |p| {
                u64::from(p.status == ProcessStatus::Quarantined)
            }),
            ("unfunded", "gauge", |p| {
                u64::from(p.status == ProcessStatus::Unfunded)
            }),
            ("scanned_total", "counter", |p| p.scanned),
            ("skipped_total", "counter", |p| p.skipped),
            ("submitted_total", "counter", |p| p.submitted),
            ("conflicts_total", "counter", |p| p.conflicts),
            ("pending_in_flight", "gauge", |p| p.pending_in_flight),
            ("confirming", "gauge", |p| p.confirming),
            ("last_success_at_ms", "gauge", |p| {
                p.last_success_at.unwrap_or(0)
            }),
            ("last_submit_at_ms", "gauge", |p| {
                p.last_submit_at.unwrap_or(0)
            }),
        ];
        for (name, kind, value) in metrics {
            writeln!(text, "# TYPE cid_backend_process_{name} {kind}").unwrap();
            for p in &s.processes {
                writeln!(
                    text,
                    "cid_backend_process_{name}{{process_type_hash=\"{}\"}} {}",
                    p.process_type_hash,
                    value(p)
                )
                .unwrap();
            }
        }
        writeln!(text, "# TYPE cid_backend_oldest_pending_age_seconds gauge\ncid_backend_oldest_pending_age_seconds {}", s.oldest_pending_age_seconds).unwrap();
        writeln!(
            text,
            "# TYPE cid_backend_process_oldest_pending_age_seconds gauge"
        )
        .unwrap();
        let mut activity = Vec::with_capacity(s.processes.len());
        for process in &s.processes {
            let label = format!("process_type_hash=\"{}\"", process.process_type_hash);
            writeln!(
                text,
                "cid_backend_process_oldest_pending_age_seconds{{{label}}} {}",
                process.oldest_pending_age_seconds
            )
            .unwrap();
            activity.push((label, &process.activity));
        }
        if let (Some(count), Some(ms)) = (s.intentions_backlog, s.backlog_sampled_at) {
            writeln!(text, "# TYPE cid_backend_backlog_sampled_at_ms gauge\ncid_backend_backlog_sampled_at_ms {ms}").unwrap();
            writeln!(text, "# TYPE cid_backend_intentions_backlog gauge\ncid_backend_intentions_backlog {count}").unwrap();
            writeln!(text, "# TYPE cid_backend_process_intentions_backlog gauge").unwrap();
            for process in &s.processes {
                if let Some(value) = process.intentions_backlog {
                    writeln!(text, "cid_backend_process_intentions_backlog{{process_type_hash=\"{}\"}} {value}", process.process_type_hash).unwrap();
                }
            }
        }
        write_activity(&mut text, "cid_backend_", &[(String::new(), &s.activity)]);
        write_activity(&mut text, "cid_backend_process_", &activity);
        s.rpc.write_prometheus(&mut text);
        text
    }
}

impl Default for DaemonStats {
    fn default() -> Self {
        Self::new()
    }
}

pub(crate) fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

pub struct HealthHandle {
    pub local_addr: SocketAddr,
    #[cfg(test)]
    live_workers: Arc<AtomicUsize>,
}

/// Start `/healthz`, `/readyz`, `/stats`, `/metrics` on `bind`.
///
/// Accept runs on `cid-health`; each connection is a worker with an absolute
/// 2s request-head deadline so a slow drip of bytes cannot occupy it forever.
/// At most `MAX_HEALTH_WORKERS` workers run at once; further sockets are
/// refused on the accept thread (503) and shut down. Bodies over
/// `MAX_BODY_BYTES` are rejected and the socket is shut down without draining.
pub fn spawn_health(bind: SocketAddr, stats: Arc<DaemonStats>) -> io::Result<HealthHandle> {
    let listener = TcpListener::bind(bind)?;
    let local_addr = listener.local_addr()?;
    let workers = Arc::new(AtomicUsize::new(0));
    #[cfg(test)]
    let live_workers = workers.clone();
    thread::Builder::new()
        .name("cid-health".into())
        .spawn(move || {
            for incoming in listener.incoming() {
                let Ok(stream) = incoming else {
                    continue;
                };
                let prev = workers.fetch_add(1, Ordering::AcqRel);
                if prev >= MAX_HEALTH_WORKERS {
                    workers.fetch_sub(1, Ordering::AcqRel);
                    refuse_busy(stream);
                    continue;
                }
                let stats = stats.clone();
                let worker_slot = workers.clone();
                match thread::Builder::new()
                    .name("cid-health-conn".into())
                    .spawn(move || {
                        let _guard = WorkerGuard(worker_slot);
                        handle_stream(stream, &stats);
                    }) {
                    Ok(_) => {}
                    Err(_) => {
                        // Closure (and stream) dropped without running WorkerGuard.
                        workers.fetch_sub(1, Ordering::AcqRel);
                    }
                }
            }
        })?;
    Ok(HealthHandle {
        local_addr,
        #[cfg(test)]
        live_workers,
    })
}

struct WorkerGuard(Arc<AtomicUsize>);

impl Drop for WorkerGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

fn refuse_busy(mut stream: TcpStream) {
    let _ = stream.set_nodelay(true);
    let _ = stream.set_nonblocking(true);
    write_http(
        &mut stream,
        503,
        "Service Unavailable",
        "text/plain; charset=utf-8",
        b"busy\n",
    );
    close_stream(stream);
}

fn handle_stream(mut stream: TcpStream, stats: &DaemonStats) {
    let _ = stream.set_nodelay(true);
    let _ = stream.set_write_timeout(Some(IO_TIMEOUT));
    let parsed = match read_request_head(&mut stream) {
        Ok(p) => p,
        Err(HeadError::Timeout) => {
            write_http(
                &mut stream,
                408,
                "Request Timeout",
                "text/plain; charset=utf-8",
                b"timeout\n",
            );
            close_stream(stream);
            return;
        }
        Err(_) => {
            close_stream(stream);
            return;
        }
    };
    if parsed.body_len > MAX_BODY_BYTES || parsed.chunked {
        // Do not read the declared body. Shutdown so a client that never
        // sends it cannot pin this worker.
        write_http(
            &mut stream,
            413,
            "Payload Too Large",
            "text/plain; charset=utf-8",
            b"body not allowed\n",
        );
        close_stream(stream);
        return;
    }
    let path = parsed.path.split('?').next().unwrap_or("/");
    let (status, reason, ctype, body) = match (parsed.method.as_str(), path) {
        ("GET", "/healthz") if !stats.is_live() => (
            503,
            "Service Unavailable",
            "text/plain; charset=utf-8",
            b"tick timeout\n".to_vec(),
        ),
        ("GET", "/healthz") => (200, "OK", "text/plain; charset=utf-8", b"ok\n".to_vec()),
        ("GET", "/readyz") => {
            if stats.is_ready() {
                (200, "OK", "text/plain; charset=utf-8", b"ready\n".to_vec())
            } else {
                (
                    503,
                    "Service Unavailable",
                    "text/plain; charset=utf-8",
                    b"not ready\n".to_vec(),
                )
            }
        }
        ("GET", "/stats") => {
            let json = serde_json::to_string(&stats.snapshot()).unwrap_or_else(|_| "{}".into());
            (200, "OK", "application/json", json.into_bytes())
        }
        ("GET", "/metrics") => (
            200,
            "OK",
            "text/plain; version=0.0.4; charset=utf-8",
            stats.prometheus().into_bytes(),
        ),
        _ => (
            404,
            "Not Found",
            "text/plain; charset=utf-8",
            b"not found\n".to_vec(),
        ),
    };
    write_http(&mut stream, status, reason, ctype, &body);
    close_stream(stream);
}

struct RequestHead {
    method: String,
    path: String,
    body_len: usize,
    chunked: bool,
}

enum HeadError {
    Timeout,
    Closed,
    TooLarge,
    Invalid,
}

fn read_request_head(stream: &mut TcpStream) -> Result<RequestHead, HeadError> {
    let deadline = Instant::now() + IO_TIMEOUT;
    let mut buf = Vec::new();
    let mut tmp = [0u8; 512];
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        // SO_RCVTIMEO of zero means "wait forever" on some platforms.
        if remaining.is_zero() {
            return Err(HeadError::Timeout);
        }
        let _ = stream.set_read_timeout(Some(remaining));
        match stream.read(&mut tmp) {
            Ok(0) => return Err(HeadError::Closed),
            Ok(n) => {
                buf.extend_from_slice(&tmp[..n]);
                if buf.len() > MAX_HEADER_BYTES {
                    return Err(HeadError::TooLarge);
                }
                if let Some(pos) = find_headers_end(&buf) {
                    return parse_head(&buf[..pos]);
                }
            }
            Err(e)
                if e.kind() == io::ErrorKind::TimedOut || e.kind() == io::ErrorKind::WouldBlock =>
            {
                return Err(HeadError::Timeout);
            }
            Err(_) => return Err(HeadError::Closed),
        }
    }
}

fn find_headers_end(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|w| w == b"\r\n\r\n")
}

fn parse_head(head: &[u8]) -> Result<RequestHead, HeadError> {
    let text = std::str::from_utf8(head).map_err(|_| HeadError::Invalid)?;
    let mut lines = text.split("\r\n");
    let req_line = lines.next().ok_or(HeadError::Invalid)?;
    let mut parts = req_line.split_whitespace();
    let method = parts.next().ok_or(HeadError::Invalid)?.to_string();
    let path = parts.next().ok_or(HeadError::Invalid)?.to_string();
    let mut body_len = 0usize;
    let mut chunked = false;
    for line in lines {
        if line.is_empty() {
            continue;
        }
        let Some((name, value)) = line.split_once(':') else {
            continue;
        };
        let name = name.trim();
        let value = value.trim();
        if name.eq_ignore_ascii_case("Content-Length") {
            body_len = value.parse().map_err(|_| HeadError::Invalid)?;
        } else if name.eq_ignore_ascii_case("Transfer-Encoding") {
            chunked = value
                .to_ascii_lowercase()
                .split(',')
                .any(|t| t.trim() == "chunked");
        }
    }
    Ok(RequestHead {
        method,
        path,
        body_len,
        chunked,
    })
}

fn write_http(stream: &mut TcpStream, status: u16, reason: &str, ctype: &str, body: &[u8]) {
    let header = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: {ctype}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    let _ = stream.write_all(header.as_bytes());
    if !body.is_empty() {
        let _ = stream.write_all(body);
    }
    let _ = stream.flush();
}

fn close_stream(stream: TcpStream) {
    let _ = stream.shutdown(Shutdown::Both);
}

#[cfg(test)]
mod tests {
    use super::*;
    use cid_backend_core::digest_loop::{DigestLoop, LoopConfig, NopClock};
    use cid_backend_core::rpc::{LiveCell, Rpc, RpcError, TxStatus};
    use cid_backend_core::ssri::{SsriError, SsriHost};
    use cid_process_executor::{AssembledTx, MockHost};
    use ckb_types::core::{ScriptHashType, TransactionView};
    use ckb_types::packed::Byte32;
    use std::io::{Read, Write};
    use std::net::TcpStream;
    use std::time::{Duration, Instant};

    fn get(url: &str) -> (u16, String) {
        let resp = ureq::get(url).call().map_err(|e| match e {
            ureq::Error::Status(code, resp) => {
                let body = resp.into_string().unwrap_or_default();
                (code, body)
            }
            other => panic!("request {url}: {other}"),
        });
        match resp {
            Ok(r) => (r.status(), r.into_string().unwrap_or_default()),
            Err((code, body)) => (code, body),
        }
    }

    fn healthy_tick() -> TickReport {
        let worker = cid_backend_core::ProcessReport {
            status: ProcessStatus::Healthy,
            scanned: 3,
            skipped: 1,
            submitted: 1,
            pending_in_flight: 2,
            ..Default::default()
        };
        TickReport {
            scan_ok: true,
            scanned: worker.scanned,
            skipped: worker.skipped,
            submitted: worker.submitted,
            processes: BTreeMap::from([([1; 32], worker)]),
            ..Default::default()
        }
    }

    #[test]
    fn process_checked_distinguishes_skipped_checks_from_worker_failures() {
        let stats = DaemonStats::new();
        let mut tick = healthy_tick();
        let label = format!("process_type_hash=\"0x{}\"", "01".repeat(32));
        for (status, checked, healthy) in [
            (ProcessStatus::Healthy, 1, 1),
            (ProcessStatus::NotChecked, 0, 0),
            (ProcessStatus::Updating, 0, 0),
            (ProcessStatus::ResolveFailed, 1, 0),
            (ProcessStatus::PendingUnavailable, 1, 0),
        ] {
            tick.processes.get_mut(&[1; 32]).unwrap().status = status;
            stats.observe(&tick);
            let metrics = stats.prometheus();
            assert!(
                metrics.contains(&format!(
                    "cid_backend_process_checked{{{label}}} {checked}\n"
                )),
                "{status:?}"
            );
            assert!(
                metrics.contains(&format!(
                    "cid_backend_process_healthy{{{label}}} {healthy}\n"
                )),
                "{status:?}"
            );
        }
    }

    #[test]
    fn ssri_failure_counter_starts_at_zero_and_counts_the_first_burst_across_stages() {
        use cid_backend_core::ssri::SsriStage;

        let stats = DaemonStats::new();
        let mut tick = healthy_tick();
        let label = format!("process_type_hash=\"0x{}\"", "01".repeat(32));
        stats.observe(&tick);
        let before = stats.prometheus();
        assert!(before.contains(&format!(
            "cid_backend_process_ssri_failures_total{{{label}}} 0\n"
        )));
        assert!(!before.contains("cid_backend_process_ssri_errors_total{"));

        let failures = &mut tick.processes.get_mut(&[1; 32]).unwrap().ssri_failures;
        for _ in 0..4 {
            failures.record(SsriStage::Handle, &SsriError::MethodNotFound);
        }
        failures.record(SsriStage::Assemble, &SsriError::ContextTooLarge);
        stats.observe(&tick);
        stats.observe(&healthy_tick());
        let after = stats.prometheus();
        assert!(after.contains(&format!(
            "cid_backend_process_ssri_failures_total{{{label}}} 5\n"
        )));
        assert!(after.contains("cid_backend_ssri_failures_total 5\n"));
        assert!(after.contains(&format!("cid_backend_process_ssri_errors_total{{{label},stage=\"handle\",reason=\"method_not_found\"}} 4\n")));
    }

    #[test]
    fn activity_is_cumulative_but_pending_and_process_membership_are_current() {
        use cid_backend_core::ssri::SsriStage;
        use cid_backend_core::{ProcessReport, TransactionReport};

        let stats = DaemonStats::new();
        let mut tick = healthy_tick();
        let first = tick.processes.get_mut(&[1; 32]).unwrap();
        first.transactions = TransactionReport {
            oldest_pending: Some(Instant::now() - Duration::from_secs(8)),
            confirming: 1,
            commit_times: vec![Duration::from_millis(1500), Duration::from_secs(5)],
            confirmation_times: vec![Duration::from_secs(6)],
            rejected: 1,
            policy_rejected: 3,
            ambiguous: 2,
            dropped: 1,
            reorged: 1,
        };
        first
            .ssri_failures
            .record(SsriStage::Handle, &SsriError::Unusable("guest text".into()));
        let mut second = ProcessReport {
            status: ProcessStatus::Healthy,
            ..Default::default()
        };
        second
            .ssri_failures
            .record(SsriStage::Handle, &SsriError::Unusable("other".into()));
        second
            .transactions
            .commit_times
            .push(Duration::from_secs(2));
        tick.processes.insert([2; 32], second);
        stats.observe(&tick);
        let json = serde_json::to_value(stats.snapshot()).unwrap();
        assert_eq!(json["transactions"]["committed"], 3);
        assert_eq!(json["transactions"]["settled"], 1);
        assert_eq!(json["transactions"]["rejected"], 1);
        assert_eq!(json["transactions"]["policy_rejected"], 3);
        assert_eq!(json["transactions"]["ambiguous"], 2);
        assert_eq!(json["transactions"]["commit_duration_seconds"]["sum"], 8.5);
        assert_eq!(
            json["transactions"]["confirmation_duration_seconds"]["sum"],
            6.
        );
        assert_eq!(json["processes"][0]["transactions"]["committed"], 2);
        assert_eq!(
            json["processes"][0]["ssri_failures"]["handle"]["unusable"],
            1
        );
        assert_eq!(json["ssri_failures"]["handle"]["unusable"], 2);
        assert_eq!(json["confirming"], 1);
        assert!(json["oldest_pending_age_seconds"].as_f64().unwrap() >= 8.);
        assert_eq!(
            json["oldest_pending_age_seconds"],
            json["processes"][0]["oldest_pending_age_seconds"]
        );
        assert!(json["processes"][0].get("oldest_pending").is_none());

        let metrics = stats.prometheus();
        let label = format!("process_type_hash=\"0x{}\"", "01".repeat(32));
        assert!(metrics.contains("cid_backend_transactions_dropped_total 1\n"));
        assert!(metrics.contains("cid_backend_transactions_reorged_total 1\n"));
        assert!(metrics
            .contains("cid_backend_transaction_commit_duration_seconds_bucket{le=\"2\"} 2\n"));
        assert!(metrics.contains(&format!(
            "cid_backend_process_transaction_confirmation_duration_seconds_count{{{label}}} 1\n"
        )));
        assert!(metrics
            .contains("cid_backend_ssri_errors_total{stage=\"handle\",reason=\"unusable\"} 2\n"));
        assert!(metrics.contains(&format!("cid_backend_process_ssri_errors_total{{{label},stage=\"handle\",reason=\"unusable\"}} 1\n")));
        assert!(!metrics.contains("guest text"));
        let mut families = std::collections::HashSet::new();
        for line in metrics.lines().filter(|l| l.starts_with("# TYPE ")) {
            assert!(
                families.insert(line.split_whitespace().nth(2).unwrap()),
                "{line}"
            );
        }

        stats.observe(&healthy_tick());
        let current = stats.snapshot();
        assert_eq!(current.processes.len(), 1);
        assert_eq!(current.activity.transactions.committed, 3);
        assert_eq!(current.processes[0].activity.transactions.committed, 2);
        assert_eq!(current.confirming, 0);
        assert_eq!(current.oldest_pending_age_seconds, 0.);
        assert!(!stats.prometheus().contains(&"02".repeat(32)));
    }

    #[test]
    fn zero_backlog_is_distinct_from_absent_partial_expired_and_stalled_samples() {
        let stats = DaemonStats::new();
        let mut report = healthy_tick();
        let mut sample = BacklogSample {
            completed_at: Instant::now(),
            sampled_at_ms: 12345,
            counts: BTreeMap::from([([1; 32], 0)]),
        };
        stats.observe_with_backlog(&report, Some(&sample));
        assert_eq!(stats.snapshot().intentions_backlog, Some(0));
        assert!(stats
            .prometheus()
            .contains("cid_backend_intentions_backlog 0\n"));
        report
            .processes
            .insert([2; 32], report.processes[&[1; 32]].clone());
        stats.observe_with_backlog(&report, Some(&sample));
        assert_eq!(stats.snapshot().intentions_backlog, None);

        sample.counts.insert([2; 32], 17);
        stats.observe_with_backlog(&report, Some(&sample));
        let snapshot = stats.snapshot();
        assert_eq!(snapshot.intentions_backlog, Some(17));
        assert_eq!(snapshot.backlog_sampled_at, Some(12345));
        assert_eq!(snapshot.processes[0].intentions_backlog, Some(0));
        assert_eq!(snapshot.processes[1].intentions_backlog, Some(17));
        assert!(stats
            .prometheus()
            .contains("cid_backend_backlog_available 1\n"));

        stats.state.lock().unwrap().updated_at -= DEFAULT_TICK_TIMEOUT;
        assert_eq!(stats.snapshot().intentions_backlog, None);
        sample.completed_at -= BACKLOG_MIN_TTL;
        let slow = DaemonStats::with_timing(Duration::from_secs(120), DEFAULT_TICK_TIMEOUT);
        slow.observe_with_backlog(&report, Some(&sample));
        assert_eq!(slow.snapshot().intentions_backlog, Some(17));
        for unavailable in [Some(&sample), None] {
            stats.observe_with_backlog(&report, unavailable);
            let snapshot = stats.snapshot();
            assert!(snapshot.ready);
            assert_eq!(snapshot.intentions_backlog, None);
            assert_eq!(snapshot.backlog_sampled_at, None);
            assert!(snapshot
                .processes
                .iter()
                .all(|p| p.intentions_backlog.is_none()));
            let metrics = stats.prometheus();
            assert!(metrics.contains("cid_backend_backlog_available 0\n"));
            assert!(!metrics.contains("intentions_backlog"));
        }
    }

    #[test]
    fn dashboard_and_prometheus_rules_reference_exported_metrics() {
        // PromQL accepts unknown metrics. Check names against the daemon's
        // actual TYPE declarations, including sparse and conditional series.
        let stats = DaemonStats::new();
        let sample = BacklogSample {
            completed_at: Instant::now(),
            sampled_at_ms: 12345,
            counts: BTreeMap::from([([1; 32], 0)]),
        };
        stats.observe_with_backlog(&healthy_tick(), Some(&sample));
        let mut metrics = std::collections::HashSet::new();
        let output = stats.prometheus();
        for line in output
            .lines()
            .filter_map(|line| line.strip_prefix("# TYPE "))
        {
            let (name, kind) = line.split_once(' ').unwrap();
            if kind == "histogram" {
                for suffix in ["bucket", "sum", "count"] {
                    metrics.insert(format!("{name}_{suffix}"));
                }
            } else {
                metrics.insert(name.to_owned());
            }
        }
        for source in [
            include_str!("../../../monitoring/grafana/cid-backend.json"),
            include_str!("../../../monitoring/prometheus/cid-backend.rules.yml"),
        ] {
            let names =
                source.split(|c: char| !c.is_ascii_alphanumeric() && !matches!(c, '_' | ':'));
            for name in names.filter(|s| s.starts_with("cid_backend_")) {
                assert!(metrics.contains(name), "unknown monitoring metric {name}");
            }
        }
    }

    #[test]
    fn rpc_series_update_between_ticks_without_changing_health() {
        use crate::rpc_metrics::Endpoint;
        let stats = DaemonStats::new();
        stats.observe(&healthy_tick());
        let rpc = stats.rpc_metrics();
        rpc.observe(
            Endpoint::Node,
            "get_transaction",
            Duration::from_millis(50),
            false,
        );
        rpc.observe(
            Endpoint::Node,
            "get_transaction",
            Duration::from_millis(100),
            true,
        );
        let s = stats.snapshot();
        assert!(s.ready);
        assert_eq!(
            (s.rpc.requests, s.rpc.errors, s.rpc.error_ratio),
            (2, 1, 0.5)
        );
        assert_eq!(s.ticks, 1);
        let metrics = stats.prometheus();
        assert!(metrics.contains(
            "cid_backend_rpc_error_ratio{endpoint=\"node\",method=\"get_transaction\"} 0.5\n"
        ));
        assert!(metrics.contains("cid_backend_rpc_request_duration_seconds_count{endpoint=\"node\",method=\"get_transaction\"} 2\n"));
    }

    #[test]
    fn healthz_live_readyz_requires_healthy_workers() {
        let stats = Arc::new(DaemonStats::new());
        let h = spawn_health("127.0.0.1:0".parse().unwrap(), stats.clone()).expect("bind");
        let base = format!("http://{}", h.local_addr);

        let (code, body) = get(&format!("{base}/healthz"));
        assert_eq!(code, 200);
        assert_eq!(body, "ok\n");

        let (code, body) = get(&format!("{base}/readyz"));
        assert_eq!(code, 503);
        assert!(body.contains("not ready"));

        stats.observe(&healthy_tick());

        let (code, _) = get(&format!("{base}/readyz"));
        assert_eq!(code, 200);

        let (code, body) = get(&format!("{base}/stats"));
        assert_eq!(code, 200);
        let v: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(v["ticks"], 1);
        assert_eq!(v["scanned"], 3);
        assert_eq!(v["skipped"], 1);
        assert_eq!(v["submitted"], 1);
        assert_eq!(v["pending_in_flight"], 2);
        assert_eq!(v["ready"], true);
        assert_eq!(v["stale"], false);
        assert_eq!(v["processes"][0]["status"], "healthy");
        assert_eq!(v["processes"][0]["healthy"], true);
        assert_eq!(v["processes"][0]["pending_in_flight"], 2);
        assert_eq!(v["processes"][0]["last_success_at"], v["last_tick_at"]);
        assert_eq!(v["processes"][0]["last_submit_at"], v["last_tick_at"]);

        let (code, body) = get(&format!("{base}/metrics"));
        assert_eq!(code, 200);
        assert!(body.contains("cid_backend_ticks_total 1"));
        assert!(body.contains("cid_backend_ready 1"));
        assert!(body.contains("cid_backend_pending_in_flight 2"));
    }

    /// A client that declares a body and never sends it must not pin `/healthz`.
    #[test]
    fn incomplete_request_body_does_not_stall_healthz() {
        let stats = Arc::new(DaemonStats::new());
        let h = spawn_health("127.0.0.1:0".parse().unwrap(), stats).expect("bind");
        let mut slow = TcpStream::connect(h.local_addr).expect("slow connect");
        let _ = slow.set_nodelay(true);
        slow.write_all(b"GET /healthz HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: 2048\r\n\r\n")
            .expect("slow headers");
        let _ = slow.flush();

        let start = Instant::now();
        let (code, body) = get(&format!("http://{}/healthz", h.local_addr));
        let elapsed = start.elapsed();
        assert_eq!(code, 200, "second /healthz: {body}");
        assert_eq!(body, "ok\n");
        assert!(
            elapsed < Duration::from_millis(800),
            "second /healthz stalled for {elapsed:?} behind an incomplete body"
        );
        drop(slow);
    }

    /// A client that drips header bytes slower than the *total* 2s deadline
    /// (but faster than a naive per-read 2s timeout) must be closed with 408
    /// without pinning a second `/healthz`.
    #[test]
    fn drip_feed_headers_past_deadline_does_not_stall_healthz() {
        let stats = Arc::new(DaemonStats::new());
        let h = spawn_health("127.0.0.1:0".parse().unwrap(), stats).expect("bind");
        let mut slow = TcpStream::connect(h.local_addr).expect("slow connect");
        let _ = slow.set_nodelay(true);
        slow.set_read_timeout(Some(Duration::from_secs(5)))
            .expect("read timeout");
        slow.set_write_timeout(Some(Duration::from_secs(5)))
            .expect("write timeout");
        let mut writer = slow.try_clone().expect("clone");
        let started = Instant::now();
        let drip = thread::spawn(move || {
            // Interval is well under IO_TIMEOUT so a per-read reset would not
            // fire; the absolute deadline must.
            for &b in b"GET /healthz HTTP/1.1\r\nHost: 127.0.0.1\r\nX-Slow: " {
                if writer.write_all(&[b]).is_err() {
                    return;
                }
                let _ = writer.flush();
                thread::sleep(Duration::from_millis(400));
            }
        });

        thread::sleep(Duration::from_millis(50));
        let probe_start = Instant::now();
        let (code, body) = get(&format!("http://{}/healthz", h.local_addr));
        let probe_elapsed = probe_start.elapsed();
        assert_eq!(code, 200, "second /healthz: {body}");
        assert_eq!(body, "ok\n");
        assert!(
            probe_elapsed < Duration::from_millis(800),
            "second /healthz stalled for {probe_elapsed:?} behind a drip-feed client"
        );

        let mut resp = Vec::new();
        let read_res = slow.read_to_end(&mut resp);
        let elapsed = started.elapsed();
        let _ = drip.join();
        let text = String::from_utf8_lossy(&resp);
        assert!(
            read_res.is_ok() && text.contains("408"),
            "slow client should get 408 after the total deadline, got {read_res:?} {text:?}"
        );
        assert!(
            elapsed < Duration::from_millis(3500),
            "worker hung for {elapsed:?} under drip-feed headers (absolute deadline is 2s)"
        );
        assert!(
            elapsed >= Duration::from_millis(500),
            "408 arrived too fast ({elapsed:?}); drip should occupy the remaining-time budget"
        );
    }

    #[test]
    fn health_worker_cap_refuses_extra_connections() {
        let stats = Arc::new(DaemonStats::new());
        let h = spawn_health("127.0.0.1:0".parse().unwrap(), stats).expect("bind");
        let mut held = Vec::with_capacity(MAX_HEALTH_WORKERS);
        for i in 0..MAX_HEALTH_WORKERS {
            let s = TcpStream::connect(h.local_addr).unwrap_or_else(|e| panic!("hold {i}: {e}"));
            let _ = s.set_nodelay(true);
            held.push(s);
        }
        let wait_cap = Instant::now() + Duration::from_secs(1);
        while h.live_workers.load(Ordering::Acquire) < MAX_HEALTH_WORKERS {
            assert!(
                Instant::now() < wait_cap,
                "workers did not reach cap ({}/{})",
                h.live_workers.load(Ordering::Acquire),
                MAX_HEALTH_WORKERS
            );
            thread::sleep(Duration::from_millis(5));
        }

        let mut extra = TcpStream::connect(h.local_addr).expect("extra connect");
        let _ = extra.set_nodelay(true);
        extra
            .set_read_timeout(Some(Duration::from_millis(500)))
            .expect("extra read timeout");
        extra
            .set_write_timeout(Some(Duration::from_millis(500)))
            .expect("extra write timeout");
        let start = Instant::now();
        let _ = extra.write_all(b"GET /healthz HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n");
        let _ = extra.flush();
        let mut buf = [0u8; 256];
        let n = extra
            .read(&mut buf)
            .expect("extra should be refused, not hang");
        let elapsed = start.elapsed();
        let text = String::from_utf8_lossy(&buf[..n]);
        assert!(
            text.contains("503"),
            "over-cap connection should get 503, got {text:?}"
        );
        assert!(
            elapsed < Duration::from_millis(500),
            "over-cap refuse stalled for {elapsed:?}"
        );

        drop(held);
        let drain = Instant::now() + Duration::from_secs(1);
        while h.live_workers.load(Ordering::Acquire) != 0 {
            assert!(
                Instant::now() < drain,
                "workers did not drain after clients closed ({})",
                h.live_workers.load(Ordering::Acquire)
            );
            thread::sleep(Duration::from_millis(5));
        }
        let (code, body) = get(&format!("http://{}/healthz", h.local_addr));
        assert_eq!(code, 200, "healthz after cap drain: {body}");
    }

    #[test]
    fn failed_scan_clears_readiness_and_records_last_error() {
        let stats = DaemonStats::new();
        stats.observe(&healthy_tick());
        assert!(stats.is_ready());
        stats.observe(&TickReport {
            scan_ok: false,
            last_error: Some("scan unavailable: down".into()),
            ..TickReport::default()
        });
        assert!(stats.is_live());
        assert_eq!(stats.snapshot().not_ready_reason, Some("scan_failed"));
        assert!(!stats.is_ready());
        assert_eq!(
            stats.snapshot().last_error.as_deref(),
            Some("scan unavailable: down")
        );
        assert_eq!(stats.snapshot().ticks, 2);
    }

    #[test]
    fn stalled_loop_expires_before_first_tick_and_after_scheduled_sleep() {
        let timeout = Duration::from_secs(60);
        let poll = Duration::from_secs(90);
        let stats = DaemonStats::with_timing(poll, timeout);
        assert_eq!(stats.snapshot().not_ready_reason, Some("starting"));
        {
            let mut state = stats.state.lock().unwrap();
            assert!(!stats.stale(
                &state,
                state.updated_at + timeout - Duration::from_millis(1)
            ));
            assert!(stats.stale(&state, state.updated_at + timeout));
            state.updated_at -= timeout;
        }
        assert!(!stats.is_live());
        assert_eq!(stats.snapshot().not_ready_reason, Some("tick_timeout"));

        stats.observe(&healthy_tick());
        assert!(stats.is_live() && stats.is_ready());
        {
            let mut state = stats.state.lock().unwrap();
            assert!(!stats.stale(&state, state.updated_at + poll));
            assert!(stats.stale(&state, state.updated_at + poll + timeout));
            state.updated_at -= poll + timeout;
        }
        assert!(!stats.is_live() && !stats.is_ready());
        let stale = stats.snapshot();
        assert!(stale.stale && !stale.ready && !stale.processes[0].healthy);
        assert_eq!(stale.ticks, 1);
        assert_eq!(stale.processes[0].status, ProcessStatus::Stale);
        let metrics = stats.prometheus();
        assert!(metrics.contains("cid_backend_tick_stale 1\n"));
        assert!(metrics.contains("cid_backend_ready 0\n"));
        assert!(metrics.contains(&format!(
            "cid_backend_process_healthy{{process_type_hash=\"0x{}\"}} 0\n",
            "01".repeat(32)
        )));
        stats.observe(&healthy_tick());
        assert!(stats.is_live() && stats.is_ready());
        assert!(!stats.snapshot().stale);
    }

    #[test]
    fn unhealthy_peer_blocks_readiness_until_recovery_or_removal() {
        let stats = DaemonStats::new();
        let mut report = healthy_tick();
        stats.observe(&report);
        let failed = cid_backend_core::ProcessReport {
            status: ProcessStatus::Quarantined,
            last_error: Some("exit 41".into()),
            ..Default::default()
        };
        report.processes.insert([2; 32], failed);
        stats.observe(&report);
        let mixed = stats.snapshot();
        assert!(stats.is_live() && !stats.is_ready());
        assert_eq!(mixed.not_ready_reason, Some("process_unhealthy"));
        assert!(mixed.processes[0].healthy);
        assert_eq!(mixed.processes[0].submitted, 2);
        assert_eq!(mixed.processes[1].last_success_at, None);
        assert_eq!(mixed.processes[1].last_error.as_deref(), Some("exit 41"));
        let peer = format!("{{process_type_hash=\"0x{}\"}}", "02".repeat(32));
        assert!(stats
            .prometheus()
            .contains(&format!("cid_backend_process_quarantined{peer} 1\n")));

        stats.observe(&healthy_tick());
        assert!(stats.is_ready());
        assert!(!stats.prometheus().contains(&peer));
        let last_good = stats.snapshot().processes[0].clone();
        assert!(last_good.last_success_at.is_some());
        let mut paused = TickReport {
            scan_ok: true,
            ..Default::default()
        };
        paused.processes.insert(
            [1; 32],
            cid_backend_core::ProcessReport {
                status: ProcessStatus::Unfunded,
                ..Default::default()
            },
        );
        stats.observe(&paused);
        let paused = stats.snapshot();
        assert!(!paused.ready);
        assert_eq!(
            paused.processes[0].last_success_at,
            last_good.last_success_at
        );
        assert_eq!(paused.processes[0].last_submit_at, last_good.last_submit_at);
        assert!(stats.prometheus().contains(&format!(
            "cid_backend_process_unfunded{{process_type_hash=\"0x{}\"}} 1\n",
            "01".repeat(32)
        )));
        stats.observe(&healthy_tick());
        assert!(stats.is_ready());
        assert_eq!(stats.snapshot().processes[0].submitted, 4);
    }

    struct EmptyRpc;
    cid_backend_core::impl_host_query_rpc_stubs!(EmptyRpc);
    impl Rpc for EmptyRpc {
        fn list_live_intentions(
            &self,
            _: &[u8; 32],
            _: ScriptHashType,
        ) -> Result<Vec<LiveCell>, RpcError> {
            Ok(Vec::new())
        }
        fn get_live_process_by_type_hash(
            &self,
            _: &[u8; 32],
        ) -> Result<Option<LiveCell>, RpcError> {
            Ok(None)
        }
        fn find_live_cells_by_type_script(
            &self,
            _: &ckb_types::packed::Script,
            _: usize,
        ) -> Result<Vec<LiveCell>, RpcError> {
            Ok(Vec::new())
        }
        fn dry_run_transaction(&self, _: &TransactionView) -> Result<(), RpcError> {
            Ok(())
        }
        fn submit_transaction(&self, _: &TransactionView) -> Result<Byte32, RpcError> {
            Err(RpcError::Unavailable("no".into()))
        }
        fn get_transaction_status(&self, _: &Byte32) -> Result<TxStatus, RpcError> {
            Ok(TxStatus::Dropped)
        }
        fn tip_block_number(&self) -> Result<u64, RpcError> {
            Ok(0)
        }
    }

    struct DownRpc;

    impl cid_backend_core::HostQueryRpc for DownRpc {
        fn get_live_cell(
            &self,
            _: &ckb_types::packed::OutPoint,
        ) -> Result<Option<cid_backend_core::rpc::LiveCell>, cid_backend_core::rpc::RpcError>
        {
            Err(RpcError::Unavailable("indexer down".into()))
        }

        fn get_block_hash(
            &self,
            _: u64,
        ) -> Result<Option<[u8; 32]>, cid_backend_core::rpc::RpcError> {
            Err(RpcError::Unavailable("indexer down".into()))
        }

        fn get_header_by_number(
            &self,
            _: u64,
        ) -> Result<Option<Vec<u8>>, cid_backend_core::rpc::RpcError> {
            Err(RpcError::Unavailable("indexer down".into()))
        }

        fn get_header(
            &self,
            _: &[u8; 32],
        ) -> Result<Option<Vec<u8>>, cid_backend_core::rpc::RpcError> {
            Err(RpcError::Unavailable("indexer down".into()))
        }

        fn get_cells_page(
            &self,
            _: &[u8],
            _: u64,
            _: u32,
            _: &[u8],
        ) -> Result<
            (Vec<cid_backend_core::IndexedLiveCell>, Vec<u8>),
            cid_backend_core::rpc::RpcError,
        > {
            Err(RpcError::Unavailable("indexer down".into()))
        }
    }

    impl Rpc for DownRpc {
        fn list_live_intentions(
            &self,
            _: &[u8; 32],
            _: ScriptHashType,
        ) -> Result<Vec<LiveCell>, RpcError> {
            Err(RpcError::Unavailable("indexer down".into()))
        }
        fn get_live_process_by_type_hash(
            &self,
            _: &[u8; 32],
        ) -> Result<Option<LiveCell>, RpcError> {
            Err(RpcError::Unavailable("indexer down".into()))
        }
        fn find_live_cells_by_type_script(
            &self,
            _: &ckb_types::packed::Script,
            _: usize,
        ) -> Result<Vec<LiveCell>, RpcError> {
            Err(RpcError::Unavailable("indexer down".into()))
        }
        fn dry_run_transaction(&self, _: &TransactionView) -> Result<(), RpcError> {
            Ok(())
        }
        fn submit_transaction(&self, _: &TransactionView) -> Result<Byte32, RpcError> {
            Err(RpcError::Unavailable("down".into()))
        }
        fn get_transaction_status(&self, _: &Byte32) -> Result<TxStatus, RpcError> {
            Err(RpcError::Unavailable("down".into()))
        }
        fn tip_block_number(&self) -> Result<u64, RpcError> {
            Err(RpcError::Unavailable("down".into()))
        }
    }

    struct NoopSsri;
    impl SsriHost for NoopSsri {
        fn new_context(&self, _: &[u8]) -> Result<Vec<u8>, SsriError> {
            Ok(Vec::new())
        }
        fn get_batch_plan(&self, _: &[u8]) -> Result<cid_intention_filter::BatchPlan, SsriError> {
            Ok(cid_intention_filter::BatchPlan {
                max_intentions: 4,
                order: cid_intention_filter::Order::Asc,
                handle_size: 4,
            })
        }
        fn handle(
            &self,
            _: &[u8],
            request: &cid_intention_filter::HandleRequest,
        ) -> Result<Vec<u8>, SsriError> {
            cid_backend_core::encode_handle_result(&cid_backend_core::HandleResult {
                context: request.context.clone(),
                assemble: cid_backend_core::HANDLE_ASSEMBLE_CONTINUE,
            })
        }
        fn assemble(
            &self,
            _: &[u8],
            _: &[u8],
            _: MockHost,
        ) -> Result<Option<AssembledTx>, SsriError> {
            Err(SsriError::Unusable("stub".into()))
        }
    }

    fn loop_cfg() -> LoopConfig {
        use ckb_types::core::DepType;
        use ckb_types::packed::{Byte32, CellDep, OutPoint};
        use ckb_types::prelude::*;
        LoopConfig {
            cid_code_hash: [0xC1; 32],
            hash_type: ScriptHashType::Type,
            poll_interval: Duration::from_secs(1),
            extra_cell_deps: vec![CellDep::new_builder()
                .out_point(
                    OutPoint::new_builder()
                        .tx_hash(Byte32::from_slice(&[0xDEu8; 32]).unwrap())
                        .index(0u32.pack())
                        .build(),
                )
                .dep_type(DepType::Code.into())
                .build()],
            type_id_code_deps: vec![],
            confirmation_depth: 1,
            extra_scan_locks: vec![],
            refund_policy: Default::default(),
            max_assembled_tx_bytes: 512 * 1024,
            tick_scan_page_limit: 50,
            tick_scan_max_pages: 2_000,
            tick_scan_time_budget: Duration::from_secs(60),
            tick_scan_max_memory_bytes: 64 * 1024 * 1024,
        }
    }

    #[test]
    fn empty_registry_counts_ticks_but_is_not_ready() {
        let mut loop_ = DigestLoop::new(EmptyRpc, NopClock, NoopSsri, loop_cfg());
        let stats = DaemonStats::new();
        let report = loop_.tick();
        stats.observe(&report);
        let snap = stats.snapshot();
        assert_eq!(snap.ticks, 1);
        assert!(report.scan_ok);
        assert!(!snap.ready);
        assert!(stats.is_live());
        assert_eq!(snap.not_ready_reason, Some("no_processes"));
        assert_eq!(snap.scanned, 0);
        assert!(snap.last_tick_at > 0);
    }

    #[test]
    fn unavailable_mock_tick_is_not_ready() {
        let mut loop_ = DigestLoop::new(DownRpc, NopClock, NoopSsri, loop_cfg());
        let stats = DaemonStats::new();
        let report = loop_.tick();
        stats.observe(&report);
        assert!(!report.scan_ok);
        assert!(!stats.is_ready());
        assert!(stats
            .snapshot()
            .last_error
            .as_deref()
            .unwrap()
            .contains("tip unavailable"));
    }
}
