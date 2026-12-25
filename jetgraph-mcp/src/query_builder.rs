//! Graph-Aware Smart Cypher Query Builder & Pre-Execution Guard for standalone `jetgraph-mcp`.
//!
//! Mirrors `Graph/src/api/mcp_query_builder.rs` using live `get_schema` stats +
//! server-side `EXPLAIN` plan inspection (zero data scans) so both embedded and
//! standalone MCP servers enforce identical big-graph guardrails and intents.

use std::collections::{HashMap, HashSet};

use rmcp::schemars;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::composite as comp;

pub const MAX_IN_LIST_EXPAND: usize = 100;
pub const MAX_IN_LIST_LOOKUP: usize = 500;
pub const BIG_DATA_THRESHOLD: u64 = 1_000_000;
pub const LARGE_TYPE_THRESHOLD: u64 = 500_000;
pub const DEFAULT_MAX_RESULT_ROWS: u64 = 1_000_000;
pub const SAFE_TWO_HOP_BUDGET: u64 = 250_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ScaleTier {
    Small,
    Medium,
    Large,
    Massive,
}

impl ScaleTier {
    pub fn from_counts(total_nodes: u64, total_pairs: u64) -> Self {
        let peak = total_nodes.max(total_pairs);
        if peak >= 10_000_000 {
            Self::Massive
        } else if peak >= BIG_DATA_THRESHOLD {
            Self::Large
        } else if peak >= 100_000 {
            Self::Medium
        } else {
            Self::Small
        }
    }

    pub fn is_big_data(self) -> bool {
        matches!(self, Self::Large | Self::Massive)
    }
}

#[derive(Debug, Clone)]
pub struct NodeStats {
    pub name: String,
    pub node_count: u64,
}

#[derive(Debug, Clone)]
pub struct EdgeStats {
    pub name: String,
    pub from: String,
    pub to: String,
    pub pair_count: u64,
    pub src_node_count: u64,
    pub avg_out_degree: f64,
    pub avg_in_degree: f64,
    pub forward_only: bool,
    pub has_inverse: bool,
    pub symmetric: bool,
    pub minimal_payload: bool,
    pub has_tracked_property: bool,
    pub has_bool_property: bool,
}

#[derive(Debug, Clone)]
pub struct SchemaProfile {
    pub total_nodes: u64,
    pub total_pairs: u64,
    pub scale_tier: ScaleTier,
    pub big_data_mode: bool,
    pub max_result_bytes: u64,
    pub nodes: HashMap<String, NodeStats>,
    pub edges: HashMap<String, EdgeStats>,
}

impl SchemaProfile {
    pub fn from_schema_json(schema: &Value) -> Self {
        let mut nodes = HashMap::new();
        let mut total_nodes = 0u64;
        let mut any_large = false;
        if let Some(arr) = schema.get("node_types").and_then(Value::as_array) {
            for n in arr {
                let name = n.get("name").and_then(Value::as_str).unwrap_or_default().to_string();
                let count = n.get("node_count").and_then(Value::as_u64).unwrap_or(0);
                total_nodes = total_nodes.saturating_add(count);
                if count >= LARGE_TYPE_THRESHOLD {
                    any_large = true;
                }
                nodes.insert(
                    name.to_ascii_lowercase(),
                    NodeStats {
                        name,
                        node_count: count,
                    },
                );
            }
        }
        let mut edges = HashMap::new();
        let mut total_pairs = 0u64;
        if let Some(arr) = schema.get("edge_types").and_then(Value::as_array) {
            for e in arr {
                let name = e.get("name").and_then(Value::as_str).unwrap_or_default().to_string();
                let from = e.get("from").and_then(Value::as_str).unwrap_or_default().to_string();
                let to = e.get("to").and_then(Value::as_str).unwrap_or_default().to_string();
                let pair_count = e.get("pair_count").and_then(Value::as_u64).unwrap_or(0);
                let src_node_count = e.get("src_node_count").and_then(Value::as_u64).unwrap_or(0);
                total_pairs = total_pairs.saturating_add(pair_count);
                if pair_count >= LARGE_TYPE_THRESHOLD {
                    any_large = true;
                }
                let avg_out = if src_node_count > 0 {
                    pair_count as f64 / src_node_count as f64
                } else {
                    0.0
                };
                let dst_nodes = nodes
                    .get(&to.to_ascii_lowercase())
                    .map(|n| n.node_count)
                    .unwrap_or(0);
                let avg_in = if dst_nodes > 0 {
                    pair_count as f64 / dst_nodes as f64
                } else {
                    avg_out
                };
                let has_tracked = e
                    .get("tracked_property")
                    .and_then(Value::as_str)
                    .is_some_and(|s| !s.is_empty());
                let has_bool = e
                    .get("bool_property")
                    .and_then(Value::as_str)
                    .is_some_and(|s| !s.is_empty());
                let forward_only = e
                    .get("forward_only")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let symmetric = e.get("symmetric").and_then(Value::as_bool).unwrap_or(false);
                let minimal_payload = e
                    .get("minimal_payload")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let has_inverse = e
                    .get("has_inverse")
                    .and_then(Value::as_bool)
                    .unwrap_or_else(|| {
                        !forward_only
                            && (!minimal_payload
                                || symmetric
                                || name.trim().eq_ignore_ascii_case("MEMBER_OF"))
                    });
                edges.insert(
                    name.to_ascii_lowercase(),
                    EdgeStats {
                        name,
                        from,
                        to,
                        pair_count,
                        src_node_count,
                        avg_out_degree: avg_out,
                        avg_in_degree: avg_in,
                        forward_only,
                        has_inverse,
                        symmetric,
                        minimal_payload,
                        has_tracked_property: has_tracked,
                        has_bool_property: has_bool,
                    },
                );
            }
        }
        let max_result_bytes = schema
            .get("max_result_bytes")
            .and_then(Value::as_u64)
            .unwrap_or(512 << 20);
        let scale_tier = ScaleTier::from_counts(total_nodes, total_pairs);
        let big_data_mode = scale_tier.is_big_data() || any_large;
        Self {
            total_nodes,
            total_pairs,
            scale_tier,
            big_data_mode,
            max_result_bytes,
            nodes,
            edges,
        }
    }

    pub fn node(&self, name: &str) -> Option<&NodeStats> {
        self.nodes.get(&name.to_ascii_lowercase())
    }

    pub fn edge(&self, name: &str) -> Option<&EdgeStats> {
        self.edges.get(&name.to_ascii_lowercase())
    }

    pub fn limits_json(&self) -> Value {
        json!({
            "max_result_rows": DEFAULT_MAX_RESULT_ROWS,
            "max_result_bytes": self.max_result_bytes,
            "max_in_list_expand": MAX_IN_LIST_EXPAND,
            "max_in_list_lookup": MAX_IN_LIST_LOOKUP,
            "big_data_threshold": BIG_DATA_THRESHOLD,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum FindingSeverity {
    Block,
    Warn,
    Info,
}

#[derive(Debug, Clone, Serialize)]
pub struct QueryFinding {
    pub severity: FindingSeverity,
    pub code: &'static str,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rewrite_suggestion: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct PlanStepSummary {
    pub step: usize,
    pub operator: String,
    pub details: String,
    pub mode: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct QueryAnalysis {
    pub query: String,
    pub scale_tier: ScaleTier,
    pub big_data_mode: bool,
    pub total_nodes: u64,
    pub total_pairs: u64,
    pub would_block: bool,
    pub risk_level: &'static str,
    pub plan_steps: Vec<PlanStepSummary>,
    pub findings: Vec<QueryFinding>,
    pub suggested_rewrites: Vec<String>,
}

impl QueryAnalysis {
    pub fn compact_summary(&self) -> Value {
        let warnings: Vec<&QueryFinding> = self
            .findings
            .iter()
            .filter(|f| f.severity != FindingSeverity::Info)
            .collect();
        json!({
            "scale_tier": self.scale_tier,
            "big_data_mode": self.big_data_mode,
            "risk_level": self.risk_level,
            "warnings": warnings,
        })
    }

    pub fn block_error_json(&self) -> String {
        let blocking: Vec<&QueryFinding> = self
            .findings
            .iter()
            .filter(|f| f.severity == FindingSeverity::Block)
            .collect();
        json!({
            "blocked": true,
            "reason": "Query blocked by JetGraph Graph-Aware Query Guard to prevent large intermediate row expansion.",
            "scale_tier": self.scale_tier,
            "big_data_mode": self.big_data_mode,
            "total_nodes": self.total_nodes,
            "total_pairs": self.total_pairs,
            "blocking_findings": blocking,
            "suggested_rewrites": self.suggested_rewrites,
            "plan_steps": self.plan_steps,
        })
        .to_string()
    }
}

pub fn strip_leading_explain(query: &str) -> &str {
    let trimmed = query.trim_start();
    if trimmed.len() > 7 && trimmed[..7].eq_ignore_ascii_case("EXPLAIN") {
        let rest = &trimmed[7..];
        if rest.chars().next().is_some_and(char::is_whitespace) {
            return rest.trim_start();
        }
    }
    trimmed
}

/// Analyze a Cypher query + parameters against `SchemaProfile` and server `EXPLAIN` rows.
pub fn analyze_with_explain(
    profile: &SchemaProfile,
    query: &str,
    parameters: &Value,
    explain_rows: &[Value],
) -> QueryAnalysis {
    let lower = query.to_ascii_lowercase();
    let has_expansion_or_join = query.contains("->")
        || query.contains("<-")
        || query.contains("-[")
        || lower.contains("optional match")
        || lower.contains("exists");
    let max_in = if has_expansion_or_join {
        MAX_IN_LIST_EXPAND
    } else {
        MAX_IN_LIST_LOOKUP
    };

    let mut findings: Vec<QueryFinding> = Vec::new();

    // 1. Enforce IN / UNWIND parameter and literal array ceilings.
    if let Some(obj) = parameters.as_object() {
        for (k, v) in obj {
            if let Some(arr) = v.as_array() {
                if arr.len() > max_in {
                    findings.push(QueryFinding {
                        severity: FindingSeverity::Block,
                        code: "IN_LIST_TOO_LARGE",
                        message: format!(
                            "Parameter '${k}' array has {} elements, exceeding the {} cap ({max_in}).",
                            arr.len(),
                            if has_expansion_or_join { "expansion/join" } else { "lookup/degree" }
                        ),
                        rewrite_suggestion: Some(format!(
                            "Batch IN/UNWIND lists to <= {max_in} IDs (or <= {MAX_IN_LIST_LOOKUP} for pure lookup/degree() queries), or use smart_query."
                        )),
                    });
                }
            }
        }
    }
    for literal_len in scan_inline_in_list_lengths(query) {
        if literal_len > max_in {
            findings.push(QueryFinding {
                severity: FindingSeverity::Block,
                code: "IN_LIST_TOO_LARGE",
                message: format!(
                    "Inline IN/UNWIND list literal has {literal_len} elements, exceeding the {} cap ({max_in}).",
                    if has_expansion_or_join { "expansion/join" } else { "lookup/degree" }
                ),
                rewrite_suggestion: Some(format!(
                    "Pass a bounded parameter list (<= {max_in} IDs) or use smart_query instead of large inline IN lists."
                )),
            });
        }
    }

    // 2. Syntactic hints.
    if lower.contains(".external_id <>") || lower.contains(".external_id !=") {
        findings.push(QueryFinding {
            severity: FindingSeverity::Warn,
            code: "EXTERNAL_ID_SELF_EXCLUSION",
            message: "Comparing external_id with '<>' triggers an external-id lookup on every intermediate row.".into(),
            rewrite_suggestion: Some("Use O(1) internal id comparison instead: WHERE id(x) <> id(n).".into()),
        });
    }

    // 3. Parse EXPLAIN plan steps and evaluate against live SchemaProfile.
    let mut plan_steps: Vec<PlanStepSummary> = Vec::new();
    for (idx, row) in explain_rows.iter().enumerate() {
        let operator = row
            .get("operator")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        let details = row
            .get("details")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        let mode = row
            .get("mode")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        plan_steps.push(PlanStepSummary {
            step: idx,
            operator,
            details,
            mode,
        });
    }

    let has_index_anchor = plan_steps.iter().any(|s| {
        matches!(
            s.operator.as_str(),
            "IndexLookup" | "IndexLookupMany" | "NodeByIdSeek" | "NodeByIdSeekMany"
        )
    });
    let has_topk = plan_steps.iter().any(|s| s.operator == "TopK");

    for (i, step) in plan_steps.iter().enumerate() {
        match step.operator.as_str() {
            "CrossApply" => {
                findings.push(QueryFinding {
                    severity: if profile.big_data_mode {
                        FindingSeverity::Block
                    } else {
                        FindingSeverity::Warn
                    },
                    code: "CARTESIAN_CROSS_APPLY",
                    message: "Disconnected MATCH patterns form a Cartesian product (CrossApply).".into(),
                    rewrite_suggestion: Some(
                        "Connect patterns through a shared variable or anchor both sides on external_id / id(n)."
                            .into(),
                    ),
                });
            }
            "NodeScan" => {
                let next_is_filter = plan_steps
                    .get(i + 1)
                    .is_some_and(|n| n.operator == "Filter");
                let has_limit_none = step.details.contains("limit=None");
                let scanned_count = extract_scan_node_count(profile, &step.details);
                if next_is_filter && has_limit_none && scanned_count >= 100_000 {
                    findings.push(QueryFinding {
                        severity: if profile.big_data_mode {
                            FindingSeverity::Block
                        } else {
                            FindingSeverity::Warn
                        },
                        code: "UNINDEXED_FULL_NODE_SCAN",
                        message: format!(
                            "Unindexed WHERE Filter over NodeScan ({}) scans ~{scanned_count} nodes. Only external_id and id(n) are indexed.",
                            step.details
                        ),
                        rewrite_suggestion: Some(
                            "Anchor on external_id = $id or external_id IN $ids (<= 100 expand / <= 500 lookup), or use smart_query."
                                .into(),
                        ),
                    });
                }
            }
            "LeftJoin" => {
                if !has_index_anchor && profile.big_data_mode {
                    findings.push(QueryFinding {
                        severity: FindingSeverity::Block,
                        code: "UNBOUNDED_LEFT_JOIN",
                        message: "Unanchored OPTIONAL MATCH (LeftJoin) on a big graph materializes outer rows and runs per-row joins.".into(),
                        rewrite_suggestion: Some(
                            "Use degree() for unfiltered counts, anchor the hub node on external_id, or use smart_query(intent='cohort_funnel')."
                                .into(),
                        ),
                    });
                }
            }
            "SemiJoin" | "AntiSemiJoin" => {
                let is_fast_single_hop = step.details.contains("RowSeed")
                    && step.details.matches("Expand(").count() == 1;
                if !is_fast_single_hop && !has_index_anchor && profile.big_data_mode {
                    findings.push(QueryFinding {
                        severity: FindingSeverity::Block,
                        code: "CORRELATED_SUBQUERY_SCAN",
                        message: "Unanchored multi-hop/filtered WHERE EXISTS executes per outer row.".into(),
                        rewrite_suggestion: Some(
                            "Anchor the outer MATCH first or simplify EXISTS { MATCH (a)-[:EDGE]->(b) } to a single hop on already-bound variables."
                                .into(),
                        ),
                    });
                }
            }
            "VariableExpand" => {
                if !has_index_anchor && profile.big_data_mode {
                    findings.push(QueryFinding {
                        severity: FindingSeverity::Block,
                        code: "MULTI_HOP_EXPLOSION",
                        message: format!("Unanchored variable-length traversal ({}) on a big graph.", step.details),
                        rewrite_suggestion: Some(
                            "Anchor the starting node on external_id, keep hops <= 2, and add inline edge filters."
                                .into(),
                        ),
                    });
                }
            }
            "Aggregate" => {
                let downstream_expands = plan_steps[i + 1..].iter().any(|s| {
                    matches!(s.operator.as_str(), "Expand" | "LeftJoin" | "BidirExpand")
                });
                let staged_with = lower.contains(" with ") && !has_index_anchor && !has_topk;
                if (downstream_expands || staged_with) && !has_index_anchor && profile.big_data_mode
                {
                    findings.push(QueryFinding {
                        severity: FindingSeverity::Block,
                        code: "NON_STREAMING_WITH_AGG",
                        message: "Unanchored aggregation staged in WITH materializes every group against max_result_bytes.".into(),
                        rewrite_suggestion: Some(
                            "Keep RETURN <key>, <agg> ORDER BY <agg> DESC LIMIT k in one single block or use smart_query(intent='top_entities')."
                                .into(),
                        ),
                    });
                }
            }
            _ => {}
        }
    }

    let would_block = findings.iter().any(|f| f.severity == FindingSeverity::Block);
    let has_warn = findings.iter().any(|f| f.severity == FindingSeverity::Warn);
    let risk_level = if would_block {
        "high"
    } else if has_warn {
        "medium"
    } else {
        "low"
    };

    let mut suggested_rewrites = Vec::new();
    let mut seen = HashSet::new();
    for f in &findings {
        if let Some(r) = &f.rewrite_suggestion {
            if seen.insert(r.clone()) {
                suggested_rewrites.push(r.clone());
            }
        }
    }

    QueryAnalysis {
        query: query.to_string(),
        scale_tier: profile.scale_tier,
        big_data_mode: profile.big_data_mode,
        total_nodes: profile.total_nodes,
        total_pairs: profile.total_pairs,
        would_block,
        risk_level,
        plan_steps,
        findings,
        suggested_rewrites,
    }
}

fn extract_scan_node_count(profile: &SchemaProfile, details: &str) -> u64 {
    // Format from collect_plan_steps: "(var:Label) limit=..."
    if let (Some(colon), Some(close)) = (details.find(':'), details.find(')')) {
        if colon < close {
            let label = &details[colon + 1..close];
            if label == "*" {
                return profile.total_nodes;
            }
            if let Some(n) = profile.node(label) {
                return n.node_count;
            }
        }
    }
    profile.total_nodes
}

fn scan_inline_in_list_lengths(query: &str) -> Vec<usize> {
    let mut lengths = Vec::new();
    let lower = query.to_ascii_lowercase();
    let bytes = lower.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        let is_in = i + 2 <= bytes.len()
            && &lower[i..i + 2] == "in"
            && (i == 0 || !bytes[i - 1].is_ascii_alphanumeric() && bytes[i - 1] != b'_')
            && (i + 2 == bytes.len() || !bytes[i + 2].is_ascii_alphanumeric() && bytes[i + 2] != b'_');
        let is_unwind = i + 6 <= bytes.len()
            && &lower[i..i + 6] == "unwind"
            && (i == 0 || !bytes[i - 1].is_ascii_alphanumeric() && bytes[i - 1] != b'_')
            && (i + 6 == bytes.len() || !bytes[i + 6].is_ascii_alphanumeric() && bytes[i + 6] != b'_');
        if is_in || is_unwind {
            let start = i + if is_unwind { 6 } else { 2 };
            let rest = query[start..].trim_start();
            if let Some(inner) = rest.strip_prefix('[') {
                if let Some(end) = inner.find(']') {
                    let body = inner[..end].trim();
                    if !body.is_empty() {
                        lengths.push(body.split(',').count());
                    }
                }
            }
        }
        i += 1;
    }
    lengths
}

// ---------------------------------------------------------------------------
// Structured Smart Query Builder (identical tool schema to embedded server)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum SmartQueryIntent {
    BatchDegrees,
    TopEntities,
    TopNeighbors,
    SharedNeighbors,
    CohortFunnel,
}

#[derive(Debug, Clone, Deserialize, schemars::JsonSchema)]
pub struct SmartQueryArgs {
    pub intent: SmartQueryIntent,
    pub node_type: String,
    #[serde(default)]
    pub external_id: Option<String>,
    #[serde(default)]
    pub external_ids: Vec<String>,
    #[serde(default)]
    pub edge_type: Option<String>,
    #[serde(default)]
    pub edge_types: Vec<String>,
    #[serde(default)]
    pub direction: Option<String>,
    #[serde(default)]
    pub metric: Option<String>,
    #[serde(default)]
    pub funnel_mode: Option<String>,
    #[serde(default)]
    pub min_tx_count: Option<u64>,
    #[serde(default)]
    pub min_last_seen_secs: Option<u64>,
    #[serde(default)]
    pub min_approx_sum: Option<f64>,
    #[serde(default)]
    pub bool_flag: Option<bool>,
    #[serde(default)]
    pub min_degree: Option<u64>,
    #[serde(default)]
    pub max_degree: Option<u64>,
    #[serde(default)]
    pub limit: Option<u32>,
    #[serde(default)]
    pub dry_run: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct BuiltSmartQuery {
    pub intent: &'static str,
    pub query: String,
    pub parameters: Value,
    pub strategy: String,
    pub caveats: Vec<String>,
}

pub fn build_smart_query(
    profile: &SchemaProfile,
    args: &SmartQueryArgs,
    anchor_live_degree: Option<u64>,
) -> Result<BuiltSmartQuery, String> {
    if !comp::valid_ident(&args.node_type) {
        return Err("node_type must be a valid identifier".into());
    }
    let node = profile
        .node(&args.node_type)
        .ok_or_else(|| format!("unknown node_type '{}' (call get_schema first)", args.node_type))?;
    let limit = match args.limit {
        None => 25u32,
        Some(0) | Some(101..) => return Err("limit must be from 1 to 100".into()),
        Some(v) => v,
    };

    match args.intent {
        SmartQueryIntent::BatchDegrees => build_batch_degrees(profile, node, args, limit),
        SmartQueryIntent::TopEntities => build_top_entities(profile, &node.name, args, limit),
        SmartQueryIntent::TopNeighbors => {
            build_top_neighbors(profile, node, args, limit, anchor_live_degree)
        }
        SmartQueryIntent::SharedNeighbors => {
            build_shared_neighbors(profile, node, args, limit, anchor_live_degree)
        }
        SmartQueryIntent::CohortFunnel => build_cohort_funnel(profile, node, args, limit),
    }
}

fn resolve_dir(edge: &EdgeStats, node_type: &str, requested: Option<&str>) -> Result<&'static str, String> {
    let inferred = if edge.symmetric {
        "both"
    } else if edge.from.eq_ignore_ascii_case(node_type) && edge.to.eq_ignore_ascii_case(node_type) {
        "both"
    } else if edge.from.eq_ignore_ascii_case(node_type) {
        "out"
    } else if edge.to.eq_ignore_ascii_case(node_type) {
        "in"
    } else {
        return Err(format!(
            "edge_type '{}' ({} -> {}) does not touch node_type '{}'",
            edge.name, edge.from, edge.to, node_type
        ));
    };
    let dir = match requested {
        None => inferred,
        Some("out") => "out",
        Some("in") => "in",
        Some("both") => "both",
        Some(other) => return Err(format!("direction must be 'out', 'in', or 'both', got '{other}'")),
    };
    if !edge.has_inverse && dir != "out" {
        let reason = if edge.forward_only {
            "forward_only=true"
        } else {
            "static (minimal_payload=true, symmetric=false)"
        };
        return Err(format!(
            "edge_type '{}' is {reason} and has no inverse index (has_inverse=false) for '{dir}' traversal",
            edge.name
        ));
    }
    Ok(dir)
}

fn inline_edge_filter(
    rel_var: &str,
    edge: &EdgeStats,
    args: &SmartQueryArgs,
    params: &mut serde_json::Map<String, Value>,
    caveats: &mut Vec<String>,
) -> String {
    let mut preds = Vec::new();
    if let Some(min_tx) = args.min_tx_count {
        if edge.minimal_payload {
            caveats.push(format!("{} is static: tx_count is always 1", edge.name));
        }
        preds.push(format!("{rel_var}.tx_count >= $min_tx_count"));
        params.insert("min_tx_count".into(), json!(min_tx));
    }
    if let Some(min_ls) = args.min_last_seen_secs {
        preds.push(format!("{rel_var}.last_seen >= $min_last_seen"));
        params.insert("min_last_seen".into(), json!(min_ls));
    }
    if let Some(min_sum) = args.min_approx_sum {
        if !edge.has_tracked_property && !edge.minimal_payload {
            caveats.push(format!("{} has no tracked_property: approx_sum is 0", edge.name));
        }
        preds.push(format!("{rel_var}.approx_sum >= $min_approx_sum"));
        params.insert("min_approx_sum".into(), json!(min_sum));
    }
    if let Some(flag) = args.bool_flag {
        if !edge.has_bool_property {
            caveats.push(format!("{} has no bool_property registered", edge.name));
        }
        preds.push(format!("{rel_var}.bool_flag = $bool_flag"));
        params.insert("bool_flag".into(), json!(flag));
    }
    if preds.is_empty() {
        String::new()
    } else {
        format!(" WHERE {}", preds.join(" AND "))
    }
}

fn build_batch_degrees(
    profile: &SchemaProfile,
    node: &NodeStats,
    args: &SmartQueryArgs,
    limit: u32,
) -> Result<BuiltSmartQuery, String> {
    let mut ids = args.external_ids.clone();
    if let Some(single) = &args.external_id {
        if !single.trim().is_empty() && !ids.contains(single) {
            ids.push(single.clone());
        }
    }
    if ids.len() > MAX_IN_LIST_LOOKUP {
        return Err(format!(
            "batch_degrees accepts at most {MAX_IN_LIST_LOOKUP} external_ids (got {})",
            ids.len()
        ));
    }
    if ids.is_empty() && node.node_count > 100 {
        return Err(format!(
            "node_type '{}' has {} nodes (> 100); supply external_ids (<= {MAX_IN_LIST_LOOKUP}) or use intent='top_entities'",
            node.name, node.node_count
        ));
    }
    let mut caveats = Vec::new();
    let candidate_edges: Vec<&EdgeStats> = if args.edge_types.is_empty() {
        profile
            .edges
            .values()
            .filter(|e| e.from.eq_ignore_ascii_case(&node.name) || e.to.eq_ignore_ascii_case(&node.name))
            .take(comp::MAX_EDGE_TYPES)
            .collect()
    } else {
        let mut list = Vec::new();
        for name in args.edge_types.iter().take(comp::MAX_EDGE_TYPES) {
            let e = profile.edge(name).ok_or_else(|| format!("unknown edge_type '{name}'"))?;
            list.push(e);
        }
        list
    };
    let mut selects = vec!["n.external_id AS external_id".to_string()];
    let mut included = 0usize;
    for edge in candidate_edges {
        if !comp::valid_ident(&edge.name) {
            continue;
        }
        match resolve_dir(edge, &node.name, args.direction.as_deref()) {
            Ok(dir) => {
                selects.push(format!("degree(n, '{n}', '{dir}') AS {n}", n = edge.name));
                included += 1;
            }
            Err(reason) => caveats.push(format!("skipped {}: {reason}", edge.name)),
        }
    }
    if included == 0 {
        return Err(format!("no traversable edge types touching '{}'", node.name));
    }
    let (query, parameters, strategy) = if ids.is_empty() {
        (
            format!(
                "MATCH (n:{}) RETURN {} LIMIT {}",
                node.name,
                selects.join(", "),
                limit.min(100)
            ),
            json!({}),
            "O(1) degree() projection across small hub type (zero edge scans)".into(),
        )
    } else if ids.len() == 1 {
        (
            format!(
                "MATCH (n:{} {{external_id: $id}}) RETURN {} LIMIT 1",
                node.name,
                selects.join(", ")
            ),
            json!({ "id": ids[0] }),
            "O(1) IndexLookup + O(1) degree() batch".into(),
        )
    } else {
        let lim = (ids.len() as u32).min(100);
        if ids.len() > 100 {
            caveats.push("cypher_read returns at most 100 rows; batch <= 100 IDs for full output".into());
        }
        (
            format!(
                "MATCH (n:{}) WHERE n.external_id IN $ids RETURN {} LIMIT {lim}",
                node.name,
                selects.join(", ")
            ),
            json!({ "ids": ids }),
            "O(1)-per-id IndexLookupMany + O(1) degree() batch".into(),
        )
    };
    Ok(BuiltSmartQuery {
        intent: "batch_degrees",
        query,
        parameters,
        strategy,
        caveats,
    })
}

fn build_top_entities(
    profile: &SchemaProfile,
    nt: &str,
    args: &SmartQueryArgs,
    limit: u32,
) -> Result<BuiltSmartQuery, String> {
    let edge_name = args.edge_type.as_deref().ok_or("top_entities requires edge_type")?;
    let edge = profile.edge(edge_name).ok_or_else(|| format!("unknown edge_type '{edge_name}'"))?;
    let dir = resolve_dir(edge, nt, args.direction.as_deref())?;
    let metric = args.metric.as_deref().unwrap_or("tx_count");
    let mut caveats = Vec::new();
    let mut params = serde_json::Map::new();
    let has_edge_filters = args.min_tx_count.is_some()
        || args.min_last_seen_secs.is_some()
        || args.min_approx_sum.is_some()
        || args.bool_flag.is_some();

    if metric == "degree" && !has_edge_filters {
        let mut where_parts = Vec::new();
        if let Some(min_d) = args.min_degree {
            where_parts.push(format!("degree(n, '{}', '{dir}') >= $min_degree", edge.name));
            params.insert("min_degree".into(), json!(min_d));
        }
        if let Some(max_d) = args.max_degree {
            where_parts.push(format!("degree(n, '{}', '{dir}') <= $max_degree", edge.name));
            params.insert("max_degree".into(), json!(max_d));
        }
        let w = if where_parts.is_empty() {
            String::new()
        } else {
            format!(" WHERE {}", where_parts.join(" AND "))
        };
        return Ok(BuiltSmartQuery {
            intent: "top_entities",
            query: format!(
                "MATCH (n:{nt}){w} RETURN n.external_id AS external_id, degree(n, '{}', '{dir}') AS degree ORDER BY degree DESC LIMIT {limit}",
                edge.name
            ),
            parameters: Value::Object(params),
            strategy: "O(1)-per-node degree() streaming Top-K with zero edge scans".into(),
            caveats,
        });
    }

    let other_nt = if dir == "in" { &edge.from } else { &edge.to };
    let f = inline_edge_filter("r", edge, args, &mut params, &mut caveats);
    let rel_pat = match dir {
        "out" => format!("-[r:{}{f}]->", edge.name),
        "in" => format!("<-[r:{}{f}]-", edge.name),
        _ => format!("-[r:{}{f}]-", edge.name),
    };
    let mut where_parts = Vec::new();
    if let Some(min_d) = args.min_degree {
        where_parts.push(format!("degree(n, '{}', '{dir}') >= $min_degree", edge.name));
        params.insert("min_degree".into(), json!(min_d));
    }
    if let Some(max_d) = args.max_degree {
        where_parts.push(format!("degree(n, '{}', '{dir}') <= $max_degree", edge.name));
        params.insert("max_degree".into(), json!(max_d));
    }
    let w = if where_parts.is_empty() {
        String::new()
    } else {
        format!(" WHERE {}", where_parts.join(" AND "))
    };
    let order_col = match metric {
        "tx_count" | "events" => "total_events",
        "approx_sum" | "amount" => "total_amount",
        "pair_count" | "pairs" | "degree" => "pair_count",
        "last_seen" => "latest_seen",
        other => return Err(format!("unsupported metric '{other}' for top_entities")),
    };
    if edge.src_node_count >= LARGE_TYPE_THRESHOLD && args.min_degree.is_none() {
        caveats.push(format!(
            "{} has {} active sources; pass min_degree >= 2 if needed to stay well under max_result_bytes",
            edge.name, edge.src_node_count
        ));
    }
    Ok(BuiltSmartQuery {
        intent: "top_entities",
        query: format!(
            "MATCH (n:{nt}){rel_pat}(m:{other_nt}){w} RETURN n.external_id AS external_id, count(r) AS pair_count, sum(r.tx_count) AS total_events, sum(r.approx_sum) AS total_amount, max(r.last_seen) AS latest_seen ORDER BY {order_col} DESC LIMIT {limit}"
        ),
        parameters: Value::Object(params),
        strategy: "Single-block fused streaming Top-K with explicit labels and pushable edge filters".into(),
        caveats,
    })
}

fn build_top_neighbors(
    profile: &SchemaProfile,
    node: &NodeStats,
    args: &SmartQueryArgs,
    limit: u32,
    anchor_live_degree: Option<u64>,
) -> Result<BuiltSmartQuery, String> {
    let edge_name = args.edge_type.as_deref().ok_or("top_neighbors requires edge_type")?;
    let edge = profile.edge(edge_name).ok_or_else(|| format!("unknown edge_type '{edge_name}'"))?;
    let dir = resolve_dir(edge, &node.name, args.direction.as_deref())?;
    let mut ids = args.external_ids.clone();
    if let Some(single) = &args.external_id {
        if !single.trim().is_empty() && !ids.contains(single) {
            ids.push(single.clone());
        }
    }
    if ids.is_empty() {
        return Err("top_neighbors requires external_id or external_ids (1..=100)".into());
    }
    if ids.len() > MAX_IN_LIST_EXPAND {
        return Err(format!(
            "top_neighbors accepts at most {MAX_IN_LIST_EXPAND} external_ids (got {})",
            ids.len()
        ));
    }
    let other_nt = if dir == "in" { &edge.from } else { &edge.to };
    let mut caveats = Vec::new();
    let mut params = serde_json::Map::new();
    let f = inline_edge_filter("r", edge, args, &mut params, &mut caveats);
    let rel_pat = match dir {
        "out" => format!("-[r:{}{f}]->", edge.name),
        "in" => format!("<-[r:{}{f}]-", edge.name),
        _ => format!("-[r:{}{f}]-", edge.name),
    };
    let order_col = match args.metric.as_deref().unwrap_or("tx_count") {
        "tx_count" | "events" => "events",
        "approx_sum" | "amount" => "amount",
        "last_seen" => "last_seen",
        other => return Err(format!("unsupported metric '{other}' for top_neighbors")),
    };
    if let Some(deg) = anchor_live_degree {
        if deg > 50_000 {
            caveats.push(format!("anchor live degree={deg}; streaming Top-K keeps only {limit} rows"));
        }
    }
    let query = if ids.len() == 1 {
        params.insert("id".into(), json!(ids[0]));
        format!(
            "MATCH (n:{} {{external_id: $id}}){rel_pat}(m:{other_nt}) RETURN m.external_id AS counterparty, r.tx_count AS events, r.approx_sum AS amount, r.last_seen AS last_seen ORDER BY {order_col} DESC LIMIT {limit}",
            node.name
        )
    } else {
        params.insert("ids".into(), json!(ids));
        format!(
            "MATCH (n:{}){rel_pat}(m:{other_nt}) WHERE n.external_id IN $ids RETURN n.external_id AS source, m.external_id AS counterparty, r.tx_count AS events, r.approx_sum AS amount, r.last_seen AS last_seen ORDER BY {order_col} DESC LIMIT {limit}",
            node.name
        )
    };
    Ok(BuiltSmartQuery {
        intent: "top_neighbors",
        query,
        parameters: Value::Object(params),
        strategy: "Anchored IndexLookup + pushable inline EdgeFilter + streaming Top-K".into(),
        caveats,
    })
}

fn build_shared_neighbors(
    profile: &SchemaProfile,
    node: &NodeStats,
    args: &SmartQueryArgs,
    limit: u32,
    anchor_live_degree: Option<u64>,
) -> Result<BuiltSmartQuery, String> {
    let ext_id = args
        .external_id
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .or_else(|| args.external_ids.first().map(String::as_str))
        .ok_or("shared_neighbors requires external_id")?;
    let edge_name = args.edge_type.as_deref().ok_or("shared_neighbors requires edge_type")?;
    let edge = profile.edge(edge_name).ok_or_else(|| format!("unknown edge_type '{edge_name}'"))?;
    let nt = &node.name;
    let is_src = edge.from.eq_ignore_ascii_case(nt);
    let is_dst = edge.to.eq_ignore_ascii_case(nt);
    if !is_src && !is_dst {
        return Err(format!("edge_type '{}' does not touch node_type '{nt}'", edge.name));
    }
    let bipartite = !edge.from.eq_ignore_ascii_case(&edge.to);
    if !edge.has_inverse && (bipartite || !is_src) {
        let reason = if edge.forward_only {
            "forward_only=true"
        } else {
            "static (minimal_payload=true, symmetric=false)"
        };
        return Err(format!(
            "edge_type '{}' is {reason} (has_inverse=false); shared_neighbors requires an inverse index",
            edge.name
        ));
    }
    let mid_nt = if edge.symmetric || is_src { &edge.to } else { &edge.from };
    let mut caveats = Vec::new();
    let mut params = serde_json::Map::new();
    params.insert("id".into(), json!(ext_id));
    let f1 = inline_edge_filter("r1", edge, args, &mut params, &mut caveats);

    let deg = anchor_live_degree.unwrap_or_else(|| {
        if is_src {
            edge.avg_out_degree.ceil() as u64
        } else {
            edge.avg_in_degree.ceil() as u64
        }
    });
    let hop2_avg = if bipartite {
        if is_src {
            edge.avg_in_degree.max(1.0)
        } else {
            edge.avg_out_degree.max(1.0)
        }
    } else if is_src {
        edge.avg_out_degree.max(1.0)
    } else {
        edge.avg_in_degree.max(1.0)
    };
    let est = ((deg as f64) * hop2_avg).ceil() as u64;
    let bound_hop1 = est > SAFE_TWO_HOP_BUDGET || deg > 500;

    let (h1, h2) = if edge.symmetric {
        (format!("-[r1:{}{f1}]-", edge.name), format!("-[r2:{}]-", edge.name))
    } else if bipartite {
        if is_src {
            (format!("-[r1:{}{f1}]->", edge.name), format!("<-[r2:{}]-", edge.name))
        } else {
            (format!("<-[r1:{}{f1}]-", edge.name), format!("-[r2:{}]->", edge.name))
        }
    } else if is_src {
        (format!("-[r1:{}{f1}]->", edge.name), format!("-[r2:{}]->", edge.name))
    } else {
        (format!("<-[r1:{}{f1}]-", edge.name), format!("<-[r2:{}]-", edge.name))
    };

    let (query, strategy) = if bound_hop1 {
        caveats.push(format!(
            "supernode guard engaged (anchor degree={deg}, est 2-hop={est}): bounded hop-1 to top 50 intermediates"
        ));
        (
            format!(
                "MATCH (n:{nt} {{external_id: $id}}){h1}(m:{mid_nt}) WITH n, m ORDER BY r1.tx_count DESC LIMIT 50 MATCH (m){h2}(x:{nt}) WHERE id(x) <> id(n) RETURN x.external_id AS counterparty, count(m) AS via_count, sum(r2.tx_count) AS events ORDER BY via_count DESC LIMIT {limit}"
            ),
            "Supernode-bounded 2-hop shared neighbors (top-50 hop-1 pruning, O(1) id() self-exclusion)".into(),
        )
    } else {
        (
            format!(
                "MATCH (n:{nt} {{external_id: $id}}){h1}(m:{mid_nt}){h2}(x:{nt}) WHERE id(x) <> id(n) RETURN x.external_id AS counterparty, count(m) AS via_count, sum(r2.tx_count) AS events ORDER BY via_count DESC LIMIT {limit}"
            ),
            "Anchored 2-hop shared neighbors (correct bipartite direction, explicit labels, O(1) id() self-exclusion)".into(),
        )
    };
    Ok(BuiltSmartQuery {
        intent: "shared_neighbors",
        query,
        parameters: Value::Object(params),
        strategy,
        caveats,
    })
}

fn build_cohort_funnel(
    profile: &SchemaProfile,
    hub: &NodeStats,
    args: &SmartQueryArgs,
    limit: u32,
) -> Result<BuiltSmartQuery, String> {
    if args.edge_types.len() < 2 || args.edge_types.len() > 6 {
        return Err("cohort_funnel requires between 2 and 6 edge_types in stage order".into());
    }
    let mut stages = Vec::new();
    for name in &args.edge_types {
        let edge = profile.edge(name).ok_or_else(|| format!("unknown edge_type '{name}'"))?;
        let dir = resolve_dir(edge, &hub.name, args.direction.as_deref())?;
        stages.push((edge, dir));
    }
    let mode = args.funnel_mode.as_deref().unwrap_or("counts");
    let mut caveats = Vec::new();
    let mut params = serde_json::Map::new();
    let mut hub_ids = args.external_ids.clone();
    if let Some(single) = &args.external_id {
        if !single.trim().is_empty() && !hub_ids.contains(single) {
            hub_ids.push(single.clone());
        }
    }
    if hub_ids.len() > MAX_IN_LIST_EXPAND {
        return Err(format!("cohort_funnel accepts at most {MAX_IN_LIST_EXPAND} hub external_ids"));
    }

    match mode {
        "counts" => {
            if hub_ids.is_empty() && hub.node_count > 100 {
                return Err(format!(
                    "hub '{}' has {} nodes (> 100); supply external_ids (<= {MAX_IN_LIST_EXPAND})",
                    hub.name, hub.node_count
                ));
            }
            let mut cols = vec!["h.external_id AS hub_id".to_string()];
            for (i, (edge, dir)) in stages.iter().enumerate() {
                cols.push(format!(
                    "degree(h, '{}', '{dir}') AS stage_{}_{}",
                    edge.name,
                    i + 1,
                    edge.name
                ));
            }
            let first = format!("stage_1_{}", stages[0].0.name);
            let w = if hub_ids.is_empty() {
                String::new()
            } else {
                params.insert("ids".into(), json!(hub_ids));
                " WHERE h.external_id IN $ids".into()
            };
            Ok(BuiltSmartQuery {
                intent: "cohort_funnel",
                query: format!(
                    "MATCH (h:{}){w} RETURN {} ORDER BY {first} DESC LIMIT {limit}",
                    hub.name,
                    cols.join(", ")
                ),
                parameters: Value::Object(params),
                strategy: "O(1) degree() per hub per stage (zero edge scans)".into(),
                caveats,
            })
        }
        "verified_overlap" => {
            let (first_edge, first_dir) = stages[0];
            let entity_nt = if first_dir == "in" { &first_edge.from } else { &first_edge.to };
            if hub_ids.is_empty() && first_edge.pair_count >= LARGE_TYPE_THRESHOLD {
                return Err(format!(
                    "stage-1 edge '{}' has {} pairs; anchor with external_id/external_ids",
                    first_edge.name, first_edge.pair_count
                ));
            }
            let f1 = inline_edge_filter("r1", first_edge, args, &mut params, &mut caveats);
            let hub_match = if hub_ids.len() == 1 {
                params.insert("id".into(), json!(hub_ids[0]));
                format!("(h:{} {{external_id: $id}})", hub.name)
            } else {
                format!("(h:{})", hub.name)
            };
            let entry_pat = match first_dir {
                "in" => format!("(e:{entity_nt})-[r1:{}{f1}]->{hub_match}", first_edge.name),
                "out" => format!("{hub_match}-[r1:{}{f1}]->(e:{entity_nt})", first_edge.name),
                _ => format!("{hub_match}-[r1:{}{f1}]-(e:{entity_nt})", first_edge.name),
            };
            let w = if hub_ids.len() > 1 {
                params.insert("ids".into(), json!(hub_ids));
                " WHERE h.external_id IN $ids".into()
            } else {
                String::new()
            };
            let mut opts = Vec::new();
            let mut rets = vec![
                "h.external_id AS hub_id".to_string(),
                format!("count(r1) AS stage_1_{}", first_edge.name),
                "sum(r1.tx_count) AS stage_1_events".to_string(),
            ];
            for (i, (edge, dir)) in stages.iter().enumerate().skip(1) {
                let rv = format!("r{}", i + 1);
                let pat = match *dir {
                    "in" => format!("(e)-[{rv}:{}]->(h)", edge.name),
                    "out" => format!("(h)-[{rv}:{}]->(e)", edge.name),
                    _ => format!("(h)-[{rv}:{}]-(e)", edge.name),
                };
                opts.push(format!("OPTIONAL MATCH {pat}"));
                rets.push(format!("count({rv}) AS stage_1_and_{}_{}", i + 1, edge.name));
            }
            Ok(BuiltSmartQuery {
                intent: "cohort_funnel",
                query: format!(
                    "MATCH {entry_pat}{w} {} RETURN {} ORDER BY stage_1_{} DESC LIMIT {limit}",
                    opts.join(" "),
                    rets.join(", "),
                    first_edge.name
                ),
                parameters: Value::Object(params),
                strategy: "Single-bind (e, h) + O(log deg) OPTIONAL MATCH pair probes".into(),
                caveats,
            })
        }
        other => Err(format!("funnel_mode must be 'counts' or 'verified_overlap', got '{other}'")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn big_schema() -> SchemaProfile {
        SchemaProfile::from_schema_json(&json!({
            "max_result_bytes": 536_870_912u64,
            "node_types": [
                { "name": "CARD", "node_count": 10_000_000 },
                { "name": "MERCHANT", "node_count": 500_000 }
            ],
            "edge_types": [
                {
                    "name": "PAYS", "from": "CARD", "to": "MERCHANT",
                    "pair_count": 50_000_000, "src_node_count": 8_000_000,
                    "symmetric": false, "forward_only": false, "minimal_payload": false,
                    "tracked_property": "amount", "bool_property": ""
                }
            ]
        }))
    }

    #[test]
    fn blocks_large_in_lists_and_big_data_unindexed_scans() {
        let profile = big_schema();
        assert_eq!(profile.scale_tier, ScaleTier::Massive);
        assert!(profile.big_data_mode);

        let ids: Vec<Value> = (0..101).map(|i| json!(format!("c-{i}"))).collect();
        let a = analyze_with_explain(
            &profile,
            "MATCH (c:CARD)-[r:PAYS]->(m:MERCHANT) WHERE c.external_id IN $ids RETURN c.external_id LIMIT 10",
            &json!({ "ids": ids }),
            &[],
        );
        assert!(a.would_block);
        assert!(a.findings.iter().any(|f| f.code == "IN_LIST_TOO_LARGE"));

        let explain = vec![
            json!({"operator": "NodeScan", "details": "(c:CARD) limit=None", "mode": "type_scan"}),
            json!({"operator": "Filter", "details": "predicate=...", "mode": "streaming_filter"}),
        ];
        let b = analyze_with_explain(
            &profile,
            "MATCH (c:CARD) WHERE c.country = 'US' RETURN count(c) LIMIT 1",
            &json!({}),
            &explain,
        );
        assert!(b.would_block);
        assert!(b.findings.iter().any(|f| f.code == "UNINDEXED_FULL_NODE_SCAN"));
    }

    #[test]
    fn builds_bipartite_shared_neighbors_with_supernode_guard() {
        let profile = big_schema();
        let built = build_smart_query(
            &profile,
            &SmartQueryArgs {
                intent: SmartQueryIntent::SharedNeighbors,
                node_type: "CARD".into(),
                external_id: Some("c-1".into()),
                external_ids: vec![],
                edge_type: Some("PAYS".into()),
                edge_types: vec![],
                direction: None,
                metric: None,
                funnel_mode: None,
                min_tx_count: None,
                min_last_seen_secs: None,
                min_approx_sum: None,
                bool_flag: None,
                min_degree: None,
                max_degree: None,
                limit: Some(10),
                dry_run: false,
            },
            Some(5_000),
        )
        .unwrap();
        assert!(built.query.contains("WITH n, m ORDER BY r1.tx_count DESC LIMIT 50"));
        assert!(built.query.contains("<-[r2:PAYS]-"));
        assert!(built.query.contains("id(x) <> id(n)"));
    }

    #[test]
    fn rejects_static_edge_without_inverse_even_when_forward_only_is_false() {
        let schema = json!({
            "max_result_bytes": 536_870_912u64,
            "node_types": [
                {"name": "CUSTOMER", "node_count": 100_000},
                {"name": "LOCATION", "node_count": 500}
            ],
            "edge_types": [
                {
                    "name": "LIVES_IN",
                    "from": "CUSTOMER",
                    "to": "LOCATION",
                    "pair_count": 100_000,
                    "src_node_count": 100_000,
                    "symmetric": false,
                    "forward_only": false,
                    "minimal_payload": true
                }
            ]
        });
        let profile = SchemaProfile::from_schema_json(&schema);
        let edge = profile.edge("LIVES_IN").unwrap();
        assert!(!edge.forward_only);
        assert!(edge.minimal_payload);
        assert!(!edge.has_inverse);

        let in_err = build_smart_query(
            &profile,
            &SmartQueryArgs {
                intent: SmartQueryIntent::TopNeighbors,
                node_type: "LOCATION".into(),
                external_id: Some("Munich|DE".into()),
                external_ids: vec![],
                edge_type: Some("LIVES_IN".into()),
                edge_types: vec![],
                direction: None,
                metric: None,
                funnel_mode: None,
                min_tx_count: None,
                min_last_seen_secs: None,
                min_approx_sum: None,
                bool_flag: None,
                min_degree: None,
                max_degree: None,
                limit: Some(10),
                dry_run: false,
            },
            None,
        )
        .expect_err("static non-symmetric edge must reject inbound top_neighbors");
        assert!(in_err.contains("has_inverse=false"));

        let shared_err = build_smart_query(
            &profile,
            &SmartQueryArgs {
                intent: SmartQueryIntent::SharedNeighbors,
                node_type: "CUSTOMER".into(),
                external_id: Some("cust-bulk-00592".into()),
                external_ids: vec![],
                edge_type: Some("LIVES_IN".into()),
                edge_types: vec![],
                direction: None,
                metric: None,
                funnel_mode: None,
                min_tx_count: None,
                min_last_seen_secs: None,
                min_approx_sum: None,
                bool_flag: None,
                min_degree: None,
                max_degree: None,
                limit: Some(10),
                dry_run: false,
            },
            None,
        )
        .expect_err("static non-symmetric edge must reject shared_neighbors");
        assert!(shared_err.contains("has_inverse=false"));
    }
}
