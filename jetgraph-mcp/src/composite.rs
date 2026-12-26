//! Pure derived-metric helpers shared (by identical formulas) with the
//! standalone jetgraph-mcp crate. No I/O: the MCP servers gather raw values
//! with their point tools / Cypher and call these functions so an agent never
//! has to do rate, share, or novelty arithmetic itself.

use serde_json::{json, Value};

pub const MAX_COMPARE: usize = 20;
pub const MAX_EDGE_TYPES: usize = 32;

pub fn age_secs(server_time_secs: u64, last_seen_secs: u64) -> u64 {
    server_time_secs.saturating_sub(last_seen_secs)
}

pub fn rate_per_hour(events: f64, hours: f64) -> f64 {
    if hours <= 0.0 {
        0.0
    } else {
        events / hours
    }
}

/// Burst verdict using a baseline that EXCLUDES the short window.
pub fn burst(short_events: f64, short_hours: f64, long_events: f64, baseline_days: f64) -> Value {
    let baseline_hours = baseline_days * 24.0 - short_hours;
    let baseline_events = (long_events - short_events).max(0.0);
    let short_rate = rate_per_hour(short_events, short_hours);
    if baseline_hours <= 0.0 || (short_events <= 0.0 && baseline_events <= 0.0) {
        return json!({
            "verdict": "insufficient_data", "short_rate_per_hour": short_rate,
            "baseline_events_excluding_short": baseline_events,
            "baseline_hours_excluding_short": baseline_hours.max(0.0),
            "ratio": Value::Null,
        });
    }
    let baseline_rate = rate_per_hour(baseline_events, baseline_hours);
    let (verdict, ratio) = if baseline_rate <= 0.0 {
        if short_events > 0.0 {
            ("accelerating", Value::Null)
        } else {
            ("insufficient_data", Value::Null)
        }
    } else {
        let r = short_rate / baseline_rate;
        let v = if r >= 2.0 {
            "accelerating"
        } else if r <= 0.5 {
            "cooling"
        } else {
            "steady"
        };
        (v, json!(r))
    };
    json!({
        "verdict": verdict, "short_rate_per_hour": short_rate,
        "baseline_rate_per_hour": baseline_rate,
        "baseline_events_excluding_short": baseline_events,
        "baseline_hours_excluding_short": baseline_hours,
        "ratio": ratio,
    })
}

pub fn concentration(pair_events: f64, node_events: f64) -> Value {
    if node_events <= 0.0 {
        return json!({ "share": Value::Null, "verdict": "insufficient_data", "pair_events": pair_events, "node_events": node_events });
    }
    let share = pair_events / node_events;
    let verdict = if share >= 0.5 {
        "concentrated"
    } else if share >= 0.2 {
        "shared"
    } else {
        "spread"
    };
    json!({ "share": share, "verdict": verdict, "pair_events": pair_events, "node_events": node_events })
}

pub fn novelty(found: bool, tx_count: u64, state_ttl_secs: u64) -> &'static str {
    if !found {
        if state_ttl_secs == 0 {
            "never_seen"
        } else {
            "no_live_record_within_retention"
        }
    } else if tx_count <= 1 {
        "single_event"
    } else if tx_count <= 2 {
        "thin"
    } else {
        "established"
    }
}

pub fn activity_may_be_saturated(count: u64, window_secs: u64, tick_secs: u64) -> bool {
    if tick_secs == 0 || window_secs == 0 {
        return false;
    }
    let ticks = window_secs.div_ceil(tick_secs).clamp(1, 21);
    let max = 7u128 * ticks as u128;
    (count as u128) * 10 >= max * 9
}

pub fn histogram_may_be_saturated(bin_counts: &[u64]) -> bool {
    histogram_may_be_saturated_for_width(bin_counts, "u8")
}

pub fn histogram_may_be_saturated_for_width(bin_counts: &[u64], counter_width: &str) -> bool {
    let ceiling = if counter_width.eq_ignore_ascii_case("u16") {
        u16::MAX as u64
    } else {
        u8::MAX as u64
    };
    bin_counts.iter().any(|c| *c >= ceiling)
}

pub fn bin_labels(bin_counts: &[u64], boundaries: &[f64]) -> Vec<Value> {
    bin_counts
        .iter()
        .enumerate()
        .map(|(i, count)| {
            let range = if boundaries.is_empty() {
                format!("bin {i}")
            } else if i == 0 {
                format!("< {}", fmt_num(boundaries[0]))
            } else if i >= boundaries.len() {
                format!(">= {}", fmt_num(boundaries[boundaries.len() - 1]))
            } else {
                format!("{}-{}", fmt_num(boundaries[i - 1]), fmt_num(boundaries[i]))
            };
            json!({ "bin": i, "range": range, "count": count })
        })
        .collect()
}

fn fmt_num(v: f64) -> String {
    if v.fract() == 0.0 {
        format!("{}", v as i64)
    } else {
        format!("{v}")
    }
}

pub fn median(values: &[f64]) -> f64 {
    if values.is_empty() {
        return 0.0;
    }
    let mut v = values.to_vec();
    v.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let mid = v.len() / 2;
    if v.len() % 2 == 1 {
        v[mid]
    } else {
        (v[mid - 1] + v[mid]) / 2.0
    }
}

/// rank (1 = largest) and delta from median for each value, same order.
pub fn compare_derived(values: &[f64]) -> Vec<Value> {
    let med = median(values);
    values
        .iter()
        .map(|v| {
            let rank = 1 + values.iter().filter(|o| **o > *v).count();
            let delta_pct = if med == 0.0 {
                Value::Null
            } else {
                json!((v - med) / med * 100.0)
            };
            json!({ "value": v, "rank": rank, "median": med, "delta_from_median_pct": delta_pct,
                "outlier": med > 0.0 && *v >= 2.0 * med })
        })
        .collect()
}

#[allow(clippy::too_many_arguments)]
pub fn envelope(
    tool: &str,
    server_time_secs: u64,
    subject: Value,
    data: Value,
    derived: Value,
    caveats: Vec<String>,
    evidence: Vec<Value>,
    suggested_next: Vec<&str>,
) -> Value {
    json!({
        "tool": tool, "server_time_secs": server_time_secs, "subject": subject,
        "data": data, "derived": derived, "caveats": caveats,
        "evidence": evidence, "suggested_next": suggested_next,
    })
}

pub fn valid_ident(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 128
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn burst_excludes_short_window() {
        // 12 in 24h and 12 in 7d: prior 6 days are 0, not "no change".
        let b = burst(12.0, 24.0, 12.0, 7.0);
        assert_eq!(b["verdict"], "accelerating");
        assert_eq!(b["baseline_events_excluding_short"], 0.0);
        let steady = burst(24.0, 24.0, 168.0, 7.0);
        assert_eq!(steady["verdict"], "steady");
        let cooling = burst(1.0, 24.0, 100.0, 7.0);
        assert_eq!(cooling["verdict"], "cooling");
        assert_eq!(burst(0.0, 24.0, 0.0, 7.0)["verdict"], "insufficient_data");
    }

    #[test]
    fn concentration_thresholds() {
        assert_eq!(concentration(1.0, 12.0)["verdict"], "spread");
        assert_eq!(concentration(6.0, 12.0)["verdict"], "concentrated");
        assert_eq!(concentration(3.0, 12.0)["verdict"], "shared");
        assert_eq!(concentration(1.0, 0.0)["verdict"], "insufficient_data");
    }

    #[test]
    fn novelty_respects_ttl() {
        assert_eq!(novelty(false, 0, 0), "never_seen");
        assert_eq!(
            novelty(false, 0, 7_776_000),
            "no_live_record_within_retention"
        );
        assert_eq!(novelty(true, 1, 0), "single_event");
        assert_eq!(novelty(true, 5, 0), "established");
    }

    #[test]
    fn saturation_and_bins() {
        assert!(activity_may_be_saturated(147, 3600, 300)); // 12 ticks, max 84*? -> over
        assert!(activity_may_be_saturated(147, 86_400, 300)); // clamped to 21 ticks (max 147)
        assert!(activity_may_be_saturated(133, 86_400, 300)); // >= 90% of 147
        assert!(!activity_may_be_saturated(10, 86_400, 300));
        assert!(!activity_may_be_saturated(1, 3600, 300));
        assert!(histogram_may_be_saturated(&[0, 255, 0]));
        assert!(!histogram_may_be_saturated_for_width(&[0, 255, 10_000], "u16"));
        assert!(histogram_may_be_saturated_for_width(&[0, 65_535, 0], "u16"));
        let labels = bin_labels(&[1, 2, 3], &[5.0, 25.0]);
        assert_eq!(labels[0]["range"], "< 5");
        assert_eq!(labels[2]["range"], ">= 25");
    }

    #[test]
    fn compare_median_rank_outlier() {
        let d = compare_derived(&[12.0, 1.0, 1.0]);
        assert_eq!(d[0]["rank"], 1);
        assert_eq!(d[0]["outlier"], true);
        assert_eq!(d[1]["median"], 1.0);
    }

    #[test]
    fn age_saturates() {
        assert_eq!(age_secs(100, 40), 60);
        assert_eq!(age_secs(40, 100), 0);
    }
}
