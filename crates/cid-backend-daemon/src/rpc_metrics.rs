//! Cumulative results for completed JSON-RPC requests, including fallback calls.
//! A single URL may serve both roles. Labels describe the caller's route.

use crate::metrics::Histogram;
use serde::Serialize;
use std::collections::BTreeMap;
use std::fmt::Write;
use std::sync::Mutex;
use std::time::Duration;

const BUCKETS: &[f64] = &[
    0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0,
];

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Endpoint {
    Node,
    Indexer,
}

// call_node accepts arbitrary method names. Retain only fixed, label-safe strings.
fn method_label(method: &str) -> &'static str {
    const METHODS: &[&str] = &[
        "estimate_cycles",
        "get_block",
        "get_block_hash",
        "get_blockchain_info",
        "get_cells",
        "get_header",
        "get_header_by_number",
        "get_live_cell",
        "get_tip_block_number",
        "get_transaction",
        "send_transaction",
        "test_tx_pool_accept",
        "tx_pool_info",
    ];
    METHODS
        .iter()
        .copied()
        .find(|m| *m == method)
        .unwrap_or("other")
}

#[derive(Debug)]
struct Totals {
    errors: u64,
    duration: Histogram,
}

#[derive(Debug, Default)]
pub struct RpcMetrics {
    series: Mutex<BTreeMap<(Endpoint, &'static str), Totals>>,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct RpcSnapshot {
    pub requests: u64,
    pub errors: u64,
    pub error_ratio: f64,
    pub series: Vec<RpcSeries>,
}

#[derive(Clone, Debug, Serialize)]
pub struct RpcSeries {
    pub endpoint: Endpoint,
    pub method: &'static str,
    pub requests: u64,
    pub errors: u64,
    pub error_ratio: f64,
    pub request_duration_seconds: Histogram,
}

impl RpcMetrics {
    pub(crate) fn observe(
        &self,
        endpoint: Endpoint,
        method: &str,
        elapsed: Duration,
        failed: bool,
    ) {
        let key = (endpoint, method_label(method));
        let mut series = self.series.lock().unwrap_or_else(|e| e.into_inner());
        let totals = series.entry(key).or_insert_with(|| Totals {
            errors: 0,
            duration: Histogram::new(BUCKETS),
        });
        totals.duration.observe(elapsed);
        totals.errors += u64::from(failed);
    }

    pub fn snapshot(&self) -> RpcSnapshot {
        let series = self.series.lock().unwrap_or_else(|e| e.into_inner());
        let mut snapshot = RpcSnapshot::default();
        for (&(endpoint, method), totals) in series.iter() {
            let requests = totals.duration.count();
            snapshot.requests += requests;
            snapshot.errors += totals.errors;
            snapshot.series.push(RpcSeries {
                endpoint,
                method,
                requests,
                errors: totals.errors,
                error_ratio: totals.errors as f64 / requests as f64,
                request_duration_seconds: totals.duration.clone(),
            });
        }
        if snapshot.requests > 0 {
            snapshot.error_ratio = snapshot.errors as f64 / snapshot.requests as f64;
        }
        snapshot
    }
}

impl RpcSeries {
    fn labels(&self) -> String {
        let endpoint = match self.endpoint {
            Endpoint::Node => "node",
            Endpoint::Indexer => "indexer",
        };
        format!("endpoint=\"{endpoint}\",method=\"{}\"", self.method)
    }
}

impl RpcSnapshot {
    pub fn write_prometheus(&self, text: &mut String) {
        text.push_str("# TYPE cid_backend_rpc_requests_total counter\n");
        for s in &self.series {
            writeln!(
                text,
                "cid_backend_rpc_requests_total{{{}}} {}",
                s.labels(),
                s.requests
            )
            .unwrap();
        }
        text.push_str("# TYPE cid_backend_rpc_errors_total counter\n");
        for s in &self.series {
            writeln!(
                text,
                "cid_backend_rpc_errors_total{{{}}} {}",
                s.labels(),
                s.errors
            )
            .unwrap();
        }
        text.push_str("# TYPE cid_backend_rpc_error_ratio gauge\n");
        for s in &self.series {
            writeln!(
                text,
                "cid_backend_rpc_error_ratio{{{}}} {}",
                s.labels(),
                s.error_ratio
            )
            .unwrap();
        }
        text.push_str("# TYPE cid_backend_rpc_request_duration_seconds histogram\n");
        for s in &self.series {
            s.request_duration_seconds.write_prometheus(
                text,
                "cid_backend_rpc_request_duration_seconds",
                &s.labels(),
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snapshots_are_weighted_and_only_use_fixed_labels() {
        let metrics = RpcMetrics::default();
        assert_eq!(metrics.snapshot().error_ratio, 0.0);
        metrics.observe(
            Endpoint::Node,
            "secret_query",
            Duration::from_millis(5),
            true,
        );
        metrics.observe(
            Endpoint::Node,
            "untrusted\"\n",
            Duration::from_millis(15),
            false,
        );
        metrics.observe(
            Endpoint::Indexer,
            "get_cells",
            Duration::from_secs(31),
            false,
        );
        let snapshot = metrics.snapshot();
        assert_eq!((snapshot.requests, snapshot.errors), (3, 1));
        assert_eq!(snapshot.error_ratio, 1.0 / 3.0);
        let json = serde_json::to_value(&snapshot).unwrap();
        assert_eq!(snapshot.series.len(), 2);
        assert_eq!(json["series"][0]["endpoint"], "node");
        assert_eq!(json["series"][0]["method"], "other");
        assert_eq!(json["series"][0]["error_ratio"], 0.5);
        assert_eq!(json["series"][1]["endpoint"], "indexer");

        let mut text = String::new();
        snapshot.write_prometheus(&mut text);
        assert!(!text.contains("secret_query"));
        assert!(!text.contains("untrusted"));
        assert_eq!(text.matches("# TYPE cid_backend_rpc_").count(), 4);
        for line in [
            r#"cid_backend_rpc_requests_total{endpoint="node",method="other"} 2"#,
            r#"cid_backend_rpc_errors_total{endpoint="node",method="other"} 1"#,
            r#"cid_backend_rpc_error_ratio{endpoint="node",method="other"} 0.5"#,
            r#"cid_backend_rpc_request_duration_seconds_bucket{endpoint="node",method="other",le="0.005"} 1"#,
            r#"cid_backend_rpc_request_duration_seconds_count{endpoint="node",method="other"} 2"#,
            r#"cid_backend_rpc_request_duration_seconds_bucket{endpoint="indexer",method="get_cells",le="+Inf"} 1"#,
        ] {
            assert!(
                text.lines().any(|row| row == line),
                "{line} missing from {text}"
            );
        }
    }
}
