//! Minimal Prometheus text-format reading — just enough to sum counters
//! and read gauges from marekvs's /metrics endpoint.

/// Index just past the `}` that closes a label set starting at `rest[0] ==
/// '{'`, honouring quoted label values (which may contain `}` and escaped
/// quotes). `None` when unterminated.
fn label_set_end(rest: &str) -> Option<usize> {
    let mut in_str = false;
    let mut escaped = false;
    for (i, c) in rest.char_indices() {
        if in_str {
            if escaped {
                escaped = false;
            } else if c == '\\' {
                escaped = true;
            } else if c == '"' {
                in_str = false;
            }
        } else if c == '"' {
            in_str = true;
        } else if c == '}' {
            return Some(i + 1);
        }
    }
    None
}

/// Sum every sample of `name` (all label sets) in one exposition body.
/// Returns None when the metric is absent entirely.
///
/// Samples whose value is not a finite number (`NaN`, `+Inf`, garbage) are
/// ignored: they must never turn into a number that looks like a healthy
/// reading.
pub fn sum_metric(body: &str, name: &str) -> Option<f64> {
    let mut sum = 0.0;
    let mut seen = false;
    for line in body.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        // "<name>{labels} <value>" or "<name> <value>"
        let Some(rest) = line.strip_prefix(name) else {
            continue;
        };
        // Guard against prefix collisions (foo vs foo_total).
        let rest = match rest.chars().next() {
            Some('{') => match label_set_end(rest) {
                Some(i) => &rest[i..],
                None => continue,
            },
            Some(' ') | Some('\t') => rest,
            _ => continue,
        };
        if let Some(v) = rest
            .split_whitespace()
            .next()
            .and_then(|t| t.parse::<f64>().ok())
            .filter(|v| v.is_finite())
        {
            sum += v;
            seen = true;
        }
    }
    seen.then_some(sum)
}

/// Gauge read as an integer (samples of all label sets are summed). `None`
/// when absent, or when the value does not fit an `i64` exactly enough to
/// trust (an `as` cast would have turned NaN into 0 and saturated overflow).
pub fn gauge(body: &str, name: &str) -> Option<i64> {
    let v = sum_metric(body, name)?;
    (v.is_finite() && v.abs() < 9.0e15).then_some(v as i64)
}

#[cfg(test)]
mod tests {
    use super::*;

    const BODY: &str = r#"
# HELP marekvs_commands_total Commands processed
# TYPE marekvs_commands_total counter
marekvs_commands_total{cmd="get"} 1200
marekvs_commands_total{cmd="set"} 800
marekvs_commands_total_created 1.7e9
marekvs_cluster_underreplicated_partitions 0
marekvs_cluster_members 3
"#;

    #[test]
    fn sums_labeled_counter() {
        assert_eq!(sum_metric(BODY, "marekvs_commands_total"), Some(2000.0));
    }

    #[test]
    fn no_prefix_collision() {
        // _created must not leak into the _total sum (checked above), and
        // asking for a substring name must not match longer metrics.
        assert_eq!(sum_metric(BODY, "marekvs_commands"), None);
    }

    #[test]
    fn braces_inside_label_values_do_not_end_the_label_set() {
        let body = "m{path=\"a}b\",q=\"x\\\"}\"} 7\n";
        assert_eq!(sum_metric(body, "m"), Some(7.0));
    }

    /// `NaN as i64` is 0: a NaN underreplicated gauge would read as healthy.
    #[test]
    fn non_finite_values_are_not_readings() {
        assert_eq!(gauge("g NaN\n", "g"), None);
        assert_eq!(gauge("g +Inf\n", "g"), None);
        assert_eq!(gauge("g 1e300\n", "g"), None);
        assert_eq!(sum_metric("c 5\nc NaN\n", "c"), Some(5.0));
    }

    #[test]
    fn malformed_lines_are_skipped() {
        let body = "g{unterminated 1\ng\ng abc\ng{a=\"b\"}\ng 4 1700000000\n";
        assert_eq!(sum_metric(body, "g"), Some(4.0)); // value + timestamp
        assert_eq!(sum_metric("", "g"), None);
        assert_eq!(sum_metric("\u{0}\u{1}garbage", "g"), None);
    }

    #[test]
    fn reads_gauges() {
        assert_eq!(
            gauge(BODY, "marekvs_cluster_underreplicated_partitions"),
            Some(0)
        );
        assert_eq!(gauge(BODY, "marekvs_cluster_members"), Some(3));
        assert_eq!(gauge(BODY, "nope"), None);
    }
}
