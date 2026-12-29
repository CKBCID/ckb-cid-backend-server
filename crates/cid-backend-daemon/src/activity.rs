//! Tick deltas accumulated independently for the daemon and each active Process.

use crate::metrics::Histogram;
use cid_backend_core::ProcessReport;
use serde::Serialize;
use std::collections::BTreeMap;
use std::fmt::Write;

const TX_SECONDS: &[f64] = &[
    1., 2., 5., 10., 20., 30., 60., 120., 180., 300., 600., 1200., 3600.,
];

#[derive(Clone, Debug, Default, Serialize)]
pub struct Activity {
    pub transactions: Transactions,
    pub ssri_failures: BTreeMap<&'static str, BTreeMap<&'static str, u64>>,
}

#[derive(Clone, Debug, Serialize)]
pub struct Transactions {
    pub ambiguous: u64,
    pub rejected: u64,
    pub policy_rejected: u64,
    pub committed: u64,
    pub settled: u64,
    pub dropped: u64,
    pub reorged: u64,
    pub commit_duration_seconds: Histogram,
    pub confirmation_duration_seconds: Histogram,
}

impl Default for Transactions {
    fn default() -> Self {
        Self {
            ambiguous: 0,
            rejected: 0,
            policy_rejected: 0,
            committed: 0,
            settled: 0,
            dropped: 0,
            reorged: 0,
            commit_duration_seconds: Histogram::new(TX_SECONDS),
            confirmation_duration_seconds: Histogram::new(TX_SECONDS),
        }
    }
}

impl Activity {
    pub(crate) fn record(&mut self, tick: &ProcessReport) {
        for (stage, reason, count) in tick.ssri_failures.iter() {
            *self
                .ssri_failures
                .entry(stage)
                .or_default()
                .entry(reason)
                .or_default() += count;
        }
        let tx = &mut self.transactions;
        let delta = &tick.transactions;
        tx.ambiguous += delta.ambiguous as u64;
        tx.rejected += delta.rejected as u64;
        tx.policy_rejected += delta.policy_rejected as u64;
        tx.dropped += delta.dropped as u64;
        tx.reorged += delta.reorged as u64;
        for &duration in &delta.commit_times {
            tx.commit_duration_seconds.observe(duration);
        }
        for &duration in &delta.confirmation_times {
            tx.confirmation_duration_seconds.observe(duration);
        }
        tx.committed = tx.commit_duration_seconds.count();
        tx.settled = tx.confirmation_duration_seconds.count();
    }
}

/// Each family is contiguous with one TYPE line. The only variable label is a
/// registered Process identity. Empty labels select the daemon-wide series.
pub(crate) fn write_activity(text: &mut String, prefix: &str, series: &[(String, &Activity)]) {
    type Counter = fn(&Activity) -> u64;
    let counters: &[(&str, Counter)] = &[
        ("transactions_ambiguous", |a| a.transactions.ambiguous),
        ("transactions_rejected", |a| a.transactions.rejected),
        ("transactions_policy_rejected", |a| {
            a.transactions.policy_rejected
        }),
        ("transactions_committed", |a| a.transactions.committed),
        ("transactions_settled", |a| a.transactions.settled),
        ("transactions_dropped", |a| a.transactions.dropped),
        ("transactions_reorged", |a| a.transactions.reorged),
        // Always export a baseline for increase(), even before any stage has failed.
        ("ssri_failures", |a| {
            a.ssri_failures
                .values()
                .flat_map(|reasons| reasons.values())
                .sum()
        }),
    ];
    for (event, value) in counters {
        let name = format!("{prefix}{event}_total");
        writeln!(text, "# TYPE {name} counter").unwrap();
        for (labels, activity) in series {
            text.push_str(&name);
            if !labels.is_empty() {
                write!(text, "{{{labels}}}").unwrap();
            }
            writeln!(text, " {}", value(activity)).unwrap();
        }
    }
    type Latency = fn(&Transactions) -> &Histogram;
    let latencies: &[(&str, Latency)] = &[
        ("commit", |t| &t.commit_duration_seconds),
        ("confirmation", |t| &t.confirmation_duration_seconds),
    ];
    for (event, histogram) in latencies {
        let name = format!("{prefix}transaction_{event}_duration_seconds");
        writeln!(text, "# TYPE {name} histogram").unwrap();
        for (labels, activity) in series {
            histogram(&activity.transactions).write_prometheus(text, &name, labels);
        }
    }
    writeln!(text, "# TYPE {prefix}ssri_errors_total counter").unwrap();
    for (labels, activity) in series {
        let sep = if labels.is_empty() { "" } else { "," };
        for (stage, reasons) in &activity.ssri_failures {
            for (reason, count) in reasons {
                writeln!(text, "{prefix}ssri_errors_total{{{labels}{sep}stage=\"{stage}\",reason=\"{reason}\"}} {count}").unwrap();
            }
        }
    }
}
