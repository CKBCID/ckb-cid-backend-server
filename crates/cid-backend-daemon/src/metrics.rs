//! Fixed-size cumulative latency buckets, in seconds, shared by RPC and transaction metrics.

use serde::Serialize;
use std::fmt::Write;
use std::time::Duration;

#[derive(Clone, Debug, Serialize)]
pub struct Histogram {
    bounds: &'static [f64],
    cumulative_counts: Vec<u64>,
    count: u64,
    sum: f64,
}

impl Histogram {
    pub fn new(bounds: &'static [f64]) -> Self {
        debug_assert!(bounds.windows(2).all(|pair| pair[0] < pair[1]));
        Self {
            bounds,
            cumulative_counts: vec![0; bounds.len()],
            count: 0,
            sum: 0.0,
        }
    }

    pub fn observe(&mut self, duration: Duration) {
        let seconds = duration.as_secs_f64();
        self.count += 1;
        self.sum += seconds;
        for (bound, count) in self.bounds.iter().zip(&mut self.cumulative_counts) {
            if seconds <= *bound {
                *count += 1;
            }
        }
    }

    pub fn count(&self) -> u64 {
        self.count
    }

    /// The caller emits one TYPE line per family. Labels are preformatted,
    /// using only fixed values or hexadecimal identities.
    pub fn write_prometheus(&self, text: &mut String, name: &str, labels: &str) {
        let sep = if labels.is_empty() { "" } else { "," };
        for (bound, count) in self.bounds.iter().zip(&self.cumulative_counts) {
            writeln!(text, "{name}_bucket{{{labels}{sep}le=\"{bound}\"}} {count}").unwrap();
        }
        writeln!(
            text,
            "{name}_bucket{{{labels}{sep}le=\"+Inf\"}} {}",
            self.count
        )
        .unwrap();
        let suffix = if labels.is_empty() {
            String::new()
        } else {
            format!("{{{labels}}}")
        };
        writeln!(text, "{name}_sum{suffix} {}", self.sum).unwrap();
        writeln!(text, "{name}_count{suffix} {}", self.count).unwrap();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn inclusive_cumulative_buckets_include_overflow_and_preserve_labels() {
        let mut h = Histogram::new(&[0.5, 1.0]);
        for ms in [500, 750, 2000] {
            h.observe(Duration::from_millis(ms));
        }
        let mut output = String::new();
        h.write_prometheus(&mut output, "seconds", "");
        assert_eq!(
            output,
            concat!(
                "seconds_bucket{le=\"0.5\"} 1\n",
                "seconds_bucket{le=\"1\"} 2\n",
                "seconds_bucket{le=\"+Inf\"} 3\n",
                "seconds_sum 3.25\nseconds_count 3\n",
            )
        );
        output.clear();
        h.write_prometheus(&mut output, "test", "endpoint=\"node\"");
        assert!(output.contains("test_bucket{endpoint=\"node\",le=\"1\"} 2\n"));
        assert!(output.contains("test_count{endpoint=\"node\"} 3\n"));
    }
}
