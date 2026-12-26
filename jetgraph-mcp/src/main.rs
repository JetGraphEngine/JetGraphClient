//! JetGraph investigation MCP server.
//!
//! Cursor, or any other MCP host, is the agent. This process only runs tools
//! against the engine and the segment evaluator.

mod admin;
mod composite;
mod guard;
mod query_builder;

use crate::composite as comp;
use crate::query_builder as qb;
use Jetgraph as McpHost;

use std::time::Duration;

use jetgraph_client::{
    Client, ConditionOp, EdgeFeatureMetric, EdgeTypeWeight, FeatureDirection, FraudCaseMetric,
    NodeFeatureSourceKind, NodeRef, SegmentCondition, SegmentConfigClient, SegmentDefinition,
    SegmentLogic, SignalDefinition, SignalValueKind,
};
use rmcp::{
    handler::server::{
        router::{prompt::PromptRouter, tool::ToolRouter},
        wrapper::Parameters,
    },
    model::{CallToolResult, ContentBlock, PromptMessage, Role},
    prompt, prompt_handler, prompt_router, schemars, tool, tool_handler, tool_router,
    ServerHandler, ServiceExt,
};
use serde::Deserialize;
use serde_json::{json, Value};

const INSTRUCTIONS: &str = include_str!("../instructions.md");

const DEFAULT_PAGE: u32 = 25;
const MAX_PAGE: u32 = 100;
const MAX_SIMILAR: u32 = 25;
const MAX_WINDOWS: usize = 4;

#[derive(Clone)]
struct Jetgraph {
    graph: Client,
    segments: SegmentConfigClient,
    http: reqwest::Client,
    cypher_url: String,
    reset_url: String,
    tool_router: ToolRouter<Self>,
    prompt_router: PromptRouter<Self>,
}

impl Jetgraph {
    fn from_env() -> anyhow::Result<Self> {
        let grpc =
            std::env::var("JETGRAPH_GRPC_URL").unwrap_or_else(|_| "http://127.0.0.1:50051".into());
        let http =
            std::env::var("JETGRAPH_HTTP_URL").unwrap_or_else(|_| "http://127.0.0.1:8080".into());
        let segments = std::env::var("JETGRAPH_SEGMENTS_URL")
            .unwrap_or_else(|_| "http://127.0.0.1:8081".into());
        let graph = Client::connect_lazy(&grpc)?;
        let http_client = reqwest::Client::builder()
            .timeout(Duration::from_secs(8))
            .build()?;
        Ok(Self {
            graph,
            segments: SegmentConfigClient::connect(segments),
            http: http_client,
            cypher_url: format!("{}/cypher", http.trim_end_matches('/')),
            reset_url: format!("{}/admin/reset", http.trim_end_matches('/')),
            tool_router: admin::router(admin::enabled()),
            prompt_router: Self::prompt_router(),
        })
    }

    async fn perform_reset(&self) -> Result<Value, String> {
        let response = self
            .http
            .post(&self.reset_url)
            .timeout(Duration::from_secs(120))
            .send()
            .await
            .map_err(|e| format!("Reset outcome unknown; check get_schema: {e}"))?;
        let status = response.status();
        let body: Value = response
            .json()
            .await
            .map_err(|e| format!("Reset HTTP {status}: {e}"))?;
        if !status.is_success() || body["ok"] != true {
            return Err(format!("Reset HTTP {status}: {body}"));
        }
        Ok(body)
    }
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
struct NodeArgs {
    /// Node type name from get_schema.
    node_type: String,
    /// External id of the node.
    external_id: String,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
struct NeighborsArgs {
    node_type: String,
    external_id: String,
    /// Edge type name from get_schema.
    edge_type: String,
    /// `out` follows edges leaving the node. `in` follows edges arriving at it.
    #[serde(default = "default_direction")]
    direction: String,
    /// Page size. Default 25, maximum 100. Zero is rejected.
    #[serde(default)]
    limit: Option<u32>,
    /// Pass the previous page's next_cursor to continue. Zero starts at the beginning.
    #[serde(default)]
    cursor: u64,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
struct CountArgs {
    node_type: String,
    external_id: String,
    edge_type: String,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
struct EdgeStateArgs {
    edge_type: String,
    src_type: String,
    src_id: String,
    dst_type: String,
    dst_id: String,
    /// Activity windows in seconds, at most four. Counts come back in the same order.
    #[serde(default)]
    activity_windows_secs: Vec<u64>,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
struct HistogramArgs {
    node_type: String,
    external_id: String,
    edge_type: String,
    /// Trailing hours. Set one of window_hours, window_days, or window_secs.
    #[serde(default)]
    window_hours: u32,
    /// Trailing days. Set one of window_hours, window_days, or window_secs.
    #[serde(default)]
    window_days: u32,
    /// Arbitrary trailing window in seconds (e.g. 52 weeks = 31449600, 10 years = 311040000).
    #[serde(default)]
    window_secs: u64,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
struct EdgeWeightArg {
    edge_type: String,
    /// Relative weight. The engine normalizes the set.
    weight: f32,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
struct SimilarArgs {
    node_type: String,
    external_id: String,
    /// Edge types whose shared neighbors define behavior.
    edge_weights: Vec<EdgeWeightArg>,
    /// A candidate must overlap on every listed edge type.
    #[serde(default)]
    required_edge_types: Vec<String>,
    /// Maximum neighbors to return. Default 10, maximum 25.
    #[serde(default)]
    k: Option<u32>,
    /// Drop candidates below this weighted overlap. Default 0.
    #[serde(default)]
    min_similarity: f32,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
struct CompareArgs {
    node_type: String,
    /// Between 2 and 20 external ids, all compared on identical windows.
    external_ids: Vec<String>,
    /// Optional subset of edge types for the breadth total. Default: all touching the node type.
    #[serde(default)]
    edge_types: Vec<String>,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
struct BurstArgs {
    node_type: String,
    external_id: String,
    edge_type: String,
    #[serde(default = "default_short_hours")]
    short_hours: u32,
    #[serde(default = "default_baseline_days")]
    baseline_days: u32,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
struct RelationshipArgs {
    edge_type: String,
    src_type: String,
    src_id: String,
    dst_type: String,
    dst_id: String,
    /// Matched window for pair-vs-node concentration. Default 86400 (24h).
    #[serde(default = "default_window_secs")]
    window_secs: u64,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
struct ExploreArgs {
    node_type: String,
    external_id: String,
    #[serde(default)]
    edge_types: Vec<String>,
    /// 1 or 2. Default 1.
    #[serde(default = "default_hops")]
    hops: u32,
    #[serde(default)]
    k: Option<u32>,
}

fn default_short_hours() -> u32 {
    24
}
fn default_baseline_days() -> u32 {
    7
}
fn default_window_secs() -> u64 {
    86_400
}
fn default_hops() -> u32 {
    1
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
struct CypherArgs {
    /// One read-only statement. LIMIT is required above 100 and is added when missing.
    query: String,
    /// Cypher parameters. Omit when the query has none.
    #[serde(default)]
    parameters: Value,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
struct CreateSignalArgs {
    name: String,
    /// Read-only Cypher. Bind $node and return one column named value.
    query: String,
    /// `number` or `epoch_secs`. epoch_secs means value is a unix timestamp.
    #[serde(default = "default_value_kind")]
    value_kind: String,
    /// True when the value changes as time passes, even without a new event.
    #[serde(default)]
    time_sensitive: bool,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
struct ConditionArg {
    signal: String,
    /// `gt`, `lt`, `gte`, `lte`, `eq`, or `between`.
    op: String,
    threshold: f64,
    #[serde(default)]
    threshold_max: Option<f64>,
    #[serde(default)]
    weight: Option<f32>,
    #[serde(default)]
    reason: String,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
struct CreateSegmentArgs {
    name: String,
    #[serde(default)]
    label: String,
    /// Node type whose instances this segment describes.
    entity_type: String,
    /// `all`, `any`, or `weighted`. Default `all`.
    #[serde(default = "default_logic")]
    logic: String,
    #[serde(default)]
    min_confidence: Option<f32>,
    conditions: Vec<ConditionArg>,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
struct MembersArgs {
    /// Segment name, which is also the segment node's external id.
    name: String,
    #[serde(default)]
    limit: Option<u32>,
    #[serde(default)]
    cursor: u64,
}

fn default_direction() -> String {
    "out".into()
}
fn default_value_kind() -> String {
    "number".into()
}
fn default_logic() -> String {
    "all".into()
}

#[tool_router]
impl Jetgraph {
    #[tool(
        description = "Live schema and O(1) graph size stats: node types (with node_count and registered properties), edge types (with pair_count, src_node_count, compact payload, histogram, bin boundaries, and activity bitmap settings), max_result_bytes, descriptions, business meanings, and stored feature-vector slots. Call this before using a type or property name."
    )]
    async fn get_schema(&self) -> CallToolResult {
        let mut schema_client = self.graph.schema();
        let schema = match schema_client.get_schema().await {
            Ok(schema) => schema,
            Err(error) => return tool_err(error.to_string()),
        };
        let node_types: Vec<Value> = schema
            .node_types
            .iter()
            .map(|node| {
                let mut props: Vec<Value> = schema
                    .properties
                    .iter()
                    .filter(|p| {
                        p.owner_is_node && p.owner_type_name.eq_ignore_ascii_case(&node.name)
                    })
                    .map(|p| {
                        json!({
                            "name": p.name,
                            "value_type": value_type_label(p.value_type),
                        })
                    })
                    .collect();
                props.sort_by(|a, b| {
                    a.get("name")
                        .and_then(Value::as_str)
                        .cmp(&b.get("name").and_then(Value::as_str))
                });
                json!({
                    "name": node.name,
                    "description": node.description,
                    "business_meaning": node.business_meaning,
                    "external_id": if node.numeric_ids { "numeric" } else { "string" },
                    "node_count": node.node_count,
                    "properties": props,
                })
            })
            .collect();
        let edge_types: Vec<Value> = schema
            .edge_types
            .iter()
            .map(|edge| {
                let mut props: Vec<Value> = schema
                    .properties
                    .iter()
                    .filter(|p| {
                        !p.owner_is_node && p.owner_type_name.eq_ignore_ascii_case(&edge.name)
                    })
                    .map(|p| {
                        json!({
                            "name": p.name,
                            "value_type": value_type_label(p.value_type),
                        })
                    })
                    .collect();
                props.sort_by(|a, b| {
                    a.get("name")
                        .and_then(Value::as_str)
                        .cmp(&b.get("name").and_then(Value::as_str))
                });
                let activity_horizon_secs = if edge.minimal_payload {
                    0
                } else {
                    edge.tick_size_secs.saturating_mul(21)
                };
                let node_histogram = edge.node_histogram.as_ref().map(|h| {
                    json!({
                        "enabled_for_src": h.enabled_for_src,
                        "enabled_for_dst": h.enabled_for_dst,
                        "hourly_slots": h.hourly_slots,
                        "daily_slots": h.daily_slots,
                        "fine_tier": {
                            "unit": h.fine_tier.unit.as_str(),
                            "slots": h.fine_tier.slots,
                            "slot_secs": h.fine_tier.slot_secs(),
                            "max_range_secs": h.fine_tier.max_range_secs(),
                        },
                        "coarse_tier": {
                            "unit": h.coarse_tier.unit.as_str(),
                            "slots": h.coarse_tier.slots,
                            "slot_secs": h.coarse_tier.slot_secs(),
                            "max_range_secs": h.coarse_tier.max_range_secs(),
                        },
                        "counter_width": h.counter_width.as_str(),
                    })
                });
                json!({
                    "name": edge.name,
                    "from": edge.from_node_type,
                    "to": edge.to_node_type,
                    "description": edge.description,
                    "business_meaning": edge.business_meaning,
                    "symmetric": edge.is_symmetric,
                    "forward_only": edge.forward_only,
                    "has_inverse": edge.has_inverse,
                    "minimal_payload": edge.minimal_payload,
                    "state_ttl_secs": edge.state_ttl_secs,
                    "activity_tick_secs": edge.tick_size_secs,
                    "activity_horizon_secs": activity_horizon_secs,
                    "bool_property": edge.bool_property,
                    "tracked_property": edge.tracked_property,
                    "bin_boundaries": edge.bin_boundaries,
                    "node_histogram": node_histogram,
                    "pair_count": edge.pair_count,
                    "src_node_count": edge.src_node_count,
                    "avg_out_degree": if edge.src_node_count > 0 {
                        (edge.pair_count as f64) / (edge.src_node_count as f64)
                    } else {
                        0.0
                    },
                    "properties": props,
                })
            })
            .collect();
        let feature_schemas: Vec<Value> = schema
            .node_feature_schemas
            .iter()
            .map(|spec| {
                let slots: Vec<Value> = spec
                    .slots
                    .iter()
                    .filter(|slot| {
                        slot.source_kind != NodeFeatureSourceKind::NodeFeatureSourceUnused as i32
                    })
                    .map(feature_slot)
                    .collect();
                json!({
                    "node_type": spec.node_type,
                    "version": spec.version,
                    "enabled": spec.enabled,
                    "slots": slots,
                })
            })
            .collect();
        let profiles: Vec<Value> = schema
            .transaction_feature_profiles
            .iter()
            .map(|profile| json!({ "name": profile.name, "version": profile.version }))
            .collect();
        let raw_payload = json!({
            "schema_version": schema.schema_version,
            "max_result_bytes": schema.max_result_bytes,
            "node_types": node_types,
            "edge_types": edge_types,
            "feature_schemas": feature_schemas,
            "transaction_profiles": profiles,
        });
        let sp = qb::SchemaProfile::from_schema_json(&raw_payload);
        let mut enriched = raw_payload;
        enriched["scale_tier"] = json!(sp.scale_tier);
        enriched["big_data_mode"] = json!(sp.big_data_mode);
        enriched["total_nodes"] = json!(sp.total_nodes);
        enriched["total_pairs"] = json!(sp.total_pairs);
        enriched["indexed_fields"] = json!(["external_id", "id(n)"]);
        enriched["limits"] = sp.limits_json();
        tool_ok(enriched)
    }

    #[tool(
        description = "One page of neighbors on one edge type. Returns ids and last_seen_secs (epoch seconds) only: no pair payload (tx_count, approx_sum, bins) and no recency ordering, so use cypher_read for payloads. Pass direction 'in' when starting from the edge type's 'to' node. Use next_cursor to continue. Maximum 100."
    )]
    async fn get_neighbors(&self, Parameters(args): Parameters<NeighborsArgs>) -> CallToolResult {
        let limit = match guard::clamp_page(args.limit, DEFAULT_PAGE, MAX_PAGE) {
            Ok(limit) => limit,
            Err(error) => return tool_err(error),
        };
        let out = match direction(&args.direction) {
            Ok(out) => out,
            Err(error) => return tool_err(error),
        };
        let node = match node_ref(&args.node_type, &args.external_id) {
            Ok(node) => node,
            Err(error) => return tool_err(error),
        };
        match self
            .graph
            .get_neighbors(node, &args.edge_type, out, limit, args.cursor, &[], true)
            .await
        {
            Ok((edges, has_more)) => {
                let next_cursor = edges.last().map(|edge| edge.neighbor_node_id);
                let neighbors: Vec<Value> = edges
                    .into_iter()
                    .map(|edge| {
                        json!({
                            "node_type": edge.neighbor_node_type,
                            "external_id": edge.neighbor_external_id,
                            "node_id": edge.neighbor_node_id,
                            "last_seen_secs": edge.created_at_us / 1_000_000,
                        })
                    })
                    .collect();
                tool_ok(json!({
                    "edge_type": args.edge_type,
                    "direction": args.direction,
                    "neighbors": neighbors,
                    "has_more": has_more,
                    "next_cursor": next_cursor,
                }))
            }
            Err(error) => tool_err(error.to_string()),
        }
    }

    #[tool(
        description = "How many distinct counterparties a node has on one edge type (pairs, not events: use cypher_read sum(r.tx_count) for events). For multiple edge types or comparing up to 100 nodes in one call, use cypher_read with degree(n, 'EDGE', 'out'|'in'|'both'). When approximate is true, report the count as about N. Counts only live pairs, so expired pairs (state_ttl_secs) are not included."
    )]
    async fn get_neighbor_count(&self, Parameters(args): Parameters<CountArgs>) -> CallToolResult {
        let node = match node_ref(&args.node_type, &args.external_id) {
            Ok(node) => node,
            Err(error) => return tool_err(error),
        };
        match self
            .graph
            .graph()
            .get_neighbor_count(node, &args.edge_type)
            .await
        {
            Ok((count, approximate)) => tool_ok(json!({
                "edge_type": args.edge_type,
                "count": count,
                "approximate": approximate,
            })),
            Err(error) => tool_err(error.to_string()),
        }
    }

    #[tool(
        description = "The outgoing ('from' -> 'to') neighbor with the latest last_seen on one edge type, plus that timestamp in epoch seconds. Subtract it from server_time_secs to get the age. For inbound recency use cypher_read ordered by r.last_seen DESC."
    )]
    async fn get_last_neighbor(&self, Parameters(args): Parameters<CountArgs>) -> CallToolResult {
        let node = match node_ref(&args.node_type, &args.external_id) {
            Ok(node) => node,
            Err(error) => return tool_err(error),
        };
        match self
            .graph
            .graph()
            .get_last_neighbor(node, &args.edge_type, None)
            .await
        {
            Ok(None) => tool_ok(json!({
                "found": false,
                "edge_type": args.edge_type,
                "server_time_secs": now_secs(),
            })),
            Ok(Some((node_id, last_seen_secs))) => {
                let identity = self.identity(node_id).await;
                tool_ok(json!({
                    "found": true,
                    "edge_type": args.edge_type,
                    "node_id": node_id,
                    "node_type": identity.as_ref().map(|item| item.0.clone()),
                    "external_id": identity.and_then(|item| item.1),
                    "last_seen_secs": last_seen_secs,
                    "server_time_secs": now_secs(),
                }))
            }
            Err(error) => tool_err(error.to_string()),
        }
    }

    #[tool(
        description = "State of one (src, dst) pair: tx_count (lifetime events), approx_sum (approximate tracked value; 0 on edge types without a tracked property), last_seen_secs (epoch seconds), bool_flag, and activity_counts for up to four windows in seconds, aligned to server_time_secs. activity_counts are LOWER BOUNDS (each 3-bit tick saturates at 7), rounded up to whole ticks and capped at 21 x activity_tick_secs. found: false means no live record: it is novelty only when state_ttl_secs is 0, because pairs idle longer than state_ttl_secs are deleted. Static (minimal_payload) edge types have no activity windows."
    )]
    async fn get_edge_state(&self, Parameters(args): Parameters<EdgeStateArgs>) -> CallToolResult {
        if args.activity_windows_secs.len() > MAX_WINDOWS {
            return tool_err(format!("at most {MAX_WINDOWS} activity windows"));
        }
        if args.activity_windows_secs.iter().any(|window| *window == 0) {
            return tool_err("activity windows must be greater than zero");
        }
        let src = match node_ref(&args.src_type, &args.src_id) {
            Ok(node) => node,
            Err(error) => return tool_err(error),
        };
        let dst = match node_ref(&args.dst_type, &args.dst_id) {
            Ok(node) => node,
            Err(error) => return tool_err(error),
        };
        let windows = if args.activity_windows_secs.is_empty() {
            None
        } else {
            Some(args.activity_windows_secs.as_slice())
        };
        let query_time_secs = windows.map(|_| now_secs() as u32);
        match self
            .graph
            .get_edge_state(&args.edge_type, src, dst, query_time_secs, windows)
            .await
        {
            Ok(None) => tool_ok(json!({
                "found": false,
                "edge_type": args.edge_type,
                "server_time_secs": now_secs(),
            })),
            Ok(Some(state)) => tool_ok(json!({
                "found": state.found,
                "edge_type": args.edge_type,
                "tx_count": state.tx_count,
                "approx_sum": state.approx_sum,
                "last_seen_secs": state.last_seen,
                "activity_windows_secs": args.activity_windows_secs,
                "activity_counts": state.activity_counts,
                "bool_flag": state.bool_flag,
                "server_time_secs": now_secs(),
            })),
            Err(error) => tool_err(error.to_string()),
        }
    }

    #[tool(
        description = "Histogram totals for one source ('from') node on one edge type, across all its counterparties: total_events (a count, never a value sum), bin_counts (8 value buckets from bin_boundaries), window_covered_secs, slot_secs, and counter_width ('u8' saturates at 255/bin/slot, 'u16' at 65535/bin/slot). Pass window_secs (arbitrary multi-year window aligned to fine/coarse tiers), OR window_hours, OR window_days. Zero on a 'to'-only node does not mean no activity. Compare rates, not raw totals, when windows differ."
    )]
    async fn get_histogram(&self, Parameters(args): Parameters<HistogramArgs>) -> CallToolResult {
        let specified = usize::from(args.window_hours > 0)
            + usize::from(args.window_days > 0)
            + usize::from(args.window_secs > 0);
        if specified != 1 {
            return tool_err("set exactly one of window_secs, window_hours, or window_days");
        }
        const MAX_WINDOW_SECS: u64 = 4_095u64 * 2_592_000;
        let requested_secs = if args.window_secs > 0 {
            args.window_secs
        } else if args.window_hours > 0 {
            u64::from(args.window_hours) * 3_600
        } else {
            u64::from(args.window_days) * 86_400
        };
        if requested_secs > MAX_WINDOW_SECS {
            return tool_err("requested histogram window exceeds maximum supported horizon");
        }
        let node = match node_ref(&args.node_type, &args.external_id) {
            Ok(node) => node,
            Err(error) => return tool_err(error),
        };
        let mut features = self.graph.features();
        let res = if args.window_secs > 0 {
            features
                .query_node_histogram_secs(node, &args.edge_type, args.window_secs, false)
                .await
        } else {
            features
                .query_node_histogram(node, &args.edge_type, args.window_hours, args.window_days)
                .await
        };
        match res {
            Ok(result) => tool_ok(json!({
                "edge_type": args.edge_type,
                "window_hours": args.window_hours,
                "window_days": args.window_days,
                "window_secs": requested_secs,
                "total_events": result.total_events,
                "bin_counts": result.total_counts,
                "window_covered_secs": result.window_covered_secs,
                "slot_secs": result.slot_secs,
                "counter_width": result.counter_width,
                "server_time_secs": now_secs(),
            })),
            Err(error) => tool_err(error.to_string()),
        }
    }

    #[tool(
        description = "Stored 32-slot feature vector for one node (only when get_schema.feature_schemas has enabled: true for its node_type). Per slot: raw (measured), effective (after transform, weight and fallback), support (evidence count) and used_fallback (true means a default, not an observation). Vector level: confidence, age_secs (time since computed), quality_flags (non-zero means a data-quality condition; mention it)."
    )]
    async fn get_feature_vector(&self, Parameters(args): Parameters<NodeArgs>) -> CallToolResult {
        let node = match node_ref(&args.node_type, &args.external_id) {
            Ok(node) => node,
            Err(error) => return tool_err(error),
        };
        let mut features = self.graph.features();
        match features.get_stored_node_feature_vector(node).await {
            Ok(vector) => {
                let slots: Vec<Value> = vector
                    .slots
                    .into_iter()
                    .filter(|slot| !slot.name.is_empty() && !slot.name.starts_with("unused_"))
                    .map(|slot| {
                        json!({
                            "index": slot.index,
                            "name": slot.name,
                            "raw": slot.raw,
                            "effective": slot.effective,
                            "support": slot.support,
                            "used_fallback": slot.used_fallback,
                        })
                    })
                    .collect();
                tool_ok(json!({
                    "node_type": args.node_type,
                    "external_id": args.external_id,
                    "schema_version": vector.schema_version,
                    "confidence": vector.confidence,
                    "age_secs": vector.age_secs,
                    "quality_flags": vector.quality_flags,
                    "slots": slots,
                }))
            }
            Err(error) => tool_err(error.to_string()),
        }
    }

    #[tool(
        description = "Peers that share neighbors with this node on the given edge types (works from either the from-side or to-side of edges with has_inverse=true, and on symmetric edges; errors on unrelated node types or has_inverse=false edges). The score is weighted Jaccard overlap. This call does not write SIMILAR_TO edges. k is at most 25."
    )]
    async fn find_similar(&self, Parameters(args): Parameters<SimilarArgs>) -> CallToolResult {
        let k = match guard::clamp_page(args.k, 10, MAX_SIMILAR) {
            Ok(k) => k,
            Err(error) => return tool_err(error.replace("limit", "k")),
        };
        if args.edge_weights.is_empty() {
            return tool_err("edge_weights needs at least one edge type");
        }
        if !args.min_similarity.is_finite() || args.min_similarity < 0.0 {
            return tool_err("min_similarity must be zero or greater");
        }
        let mut weights = Vec::with_capacity(args.edge_weights.len());
        for weight in &args.edge_weights {
            if weight.edge_type.is_empty() || !weight.weight.is_finite() || weight.weight < 0.0 {
                return tool_err("each edge weight needs an edge type and a non-negative weight");
            }
            weights.push(EdgeTypeWeight::new(weight.edge_type.clone(), weight.weight));
        }
        let node = match node_ref(&args.node_type, &args.external_id) {
            Ok(node) => node,
            Err(error) => return tool_err(error),
        };
        let required: Vec<&str> = args
            .required_edge_types
            .iter()
            .map(String::as_str)
            .collect();
        let found = match self
            .graph
            .find_similar_nodes(
                node,
                &weights,
                &required,
                &[],
                &[],
                k,
                args.min_similarity,
                false,
                "",
            )
            .await
        {
            Ok(found) => found,
            Err(error) => return tool_err(error.to_string()),
        };
        let mut similar = Vec::with_capacity(found.similar_nodes.len());
        for item in found.similar_nodes {
            let identity = self.identity(item.node_id).await;
            similar.push(json!({
                "node_id": item.node_id,
                "node_type": identity.as_ref().map(|value| value.0.clone()),
                "external_id": identity.and_then(|value| value.1),
                "similarity": item.similarity,
                "shared_neighbors": item.shared_neighbors,
            }));
        }
        tool_ok(json!({
            "edge_weights": args.edge_weights.iter().map(|weight| json!({
                "edge_type": weight.edge_type,
                "weight": weight.weight,
            })).collect::<Vec<_>>(),
            "required_edge_types": args.required_edge_types,
            "min_similarity": args.min_similarity,
            "k": k,
            "similar": similar,
        }))
    }

    #[tool(
        description = "COMPOSITE: full entity profile in one call — counterparty breadth per edge type (one O(1) degree() batch), recency as age_secs, source histograms with bin ranges, stored feature vector (fallback slots listed, not hidden), fraud and segment context. Sections that fail carry an error field instead of failing the call. Prefer this over chaining get_neighbor_count/get_last_neighbor/get_histogram/get_feature_vector."
    )]
    async fn profile_entity(&self, Parameters(args): Parameters<NodeArgs>) -> CallToolResult {
        match self.profile_value(&args.node_type, &args.external_id).await {
            Ok(value) => tool_ok(value),
            Err(error) => tool_err(error),
        }
    }

    #[tool(
        description = "COMPOSITE: compare 2-20 entities of one type on IDENTICAL windows/edge types. Returns per-entity summaries plus server-computed median, rank, delta_from_median_pct and outlier flags for total counterparty breadth. Replaces running a full profile per entity by hand."
    )]
    async fn compare_entities(&self, Parameters(args): Parameters<CompareArgs>) -> CallToolResult {
        if args.external_ids.len() < 2 || args.external_ids.len() > comp::MAX_COMPARE {
            return tool_err("external_ids must contain between 2 and 20 ids");
        }
        let server = now_secs();
        let schema = match self.schema_value().await {
            Ok(s) => s,
            Err(e) => return tool_err(e),
        };
        let batched_breadth = self
            .batch_entity_breadth(&schema, &args.node_type, &args.external_ids)
            .await;
        let mut rows = Vec::new();
        let mut totals: Vec<f64> = Vec::new();
        let mut caveats: Vec<String> = Vec::new();
        for id in &args.external_ids {
            let precomputed = batched_breadth.as_ref().ok().and_then(|m| m.get(id).cloned());
            match self
                .profile_value_with_schema(&schema, &args.node_type, id, precomputed)
                .await
            {
                Ok(profile) => {
                    let breadth = profile
                        .pointer("/data/breadth")
                        .cloned()
                        .unwrap_or(json!({}));
                    let mut total = 0.0f64;
                    if let Some(obj) = breadth.as_object() {
                        for (edge, entry) in obj {
                            if !args.edge_types.is_empty()
                                && !args.edge_types.iter().any(|e| e.eq_ignore_ascii_case(edge))
                            {
                                continue;
                            }
                            total += entry.get("count").and_then(Value::as_f64).unwrap_or(0.0);
                        }
                    }
                    totals.push(total);
                    let ages: Vec<u64> = profile
                        .pointer("/derived/ages_secs")
                        .and_then(Value::as_object)
                        .map(|o| o.values().filter_map(Value::as_u64).collect())
                        .unwrap_or_default();
                    rows.push(json!({
                        "external_id": id, "total_counterparties": total,
                        "breadth": breadth,
                        "most_recent_age_secs": ages.into_iter().min(),
                        "profile_caveats": profile.get("caveats").cloned().unwrap_or(json!([])),
                    }));
                }
                Err(error) => {
                    totals.push(0.0);
                    rows.push(json!({ "external_id": id, "error": error }));
                }
            }
        }
        if rows.iter().any(|r| r.get("error").is_some()) {
            caveats.push(
                "some entities failed to profile; their total is 0 and must not be ranked".into(),
            );
        }
        let derived_rows = comp::compare_derived(&totals);
        for (row, derived) in rows.iter_mut().zip(derived_rows.iter()) {
            row["derived_breadth"] = derived.clone();
        }
        tool_ok(comp::envelope(
            "compare_entities",
            server,
            json!({ "node_type": args.node_type, "external_ids": args.external_ids }),
            json!({ "rows": rows, "edge_types": args.edge_types }),
            json!({ "breadth": derived_rows }),
            caveats,
            vec![
                json!({ "source": "profile_entity per entity (degree batch + histograms)", "precision": "exact for degree counts; see per-profile caveats" }),
            ],
            vec![
                "profile_entity",
                "detect_activity_change",
                "explore_neighborhood",
            ],
        ))
    }

    #[tool(
        description = "COMPOSITE: burst/cooling detection for one node+edge type. Compares short-window rate/hour against a baseline that EXCLUDES the short window (long total minus short total), so equal raw totals are never misread as 'no change'. Verdict: accelerating|steady|cooling|insufficient_data, computed server-side."
    )]
    async fn detect_activity_change(
        &self,
        Parameters(args): Parameters<BurstArgs>,
    ) -> CallToolResult {
        if args.short_hours == 0
            || args.short_hours > 1440
            || args.baseline_days == 0
            || args.baseline_days > 365
        {
            return tool_err("short_hours must be 1..=1440 and baseline_days 1..=365");
        }
        if (args.baseline_days as u64) * 24 <= args.short_hours as u64 {
            return tool_err("baseline window must be longer than the short window");
        }
        let server = now_secs();
        let short = result_json(
            self.get_histogram(Parameters(HistogramArgs {
                node_type: args.node_type.clone(),
                external_id: args.external_id.clone(),
                edge_type: args.edge_type.clone(),
                window_hours: args.short_hours,
                window_days: 0,
                window_secs: 0,
            }))
            .await,
        );
        let long = result_json(
            self.get_histogram(Parameters(HistogramArgs {
                node_type: args.node_type.clone(),
                external_id: args.external_id.clone(),
                edge_type: args.edge_type.clone(),
                window_hours: 0,
                window_days: args.baseline_days,
                window_secs: 0,
            }))
            .await,
        );
        let (short, long) = match (short, long) {
            (Ok(s), Ok(l)) => (s, l),
            (Err(e), _) | (_, Err(e)) => {
                return tool_ok(comp::envelope("detect_activity_change", server,
                    json!({ "node_type": args.node_type, "external_id": args.external_id, "edge_type": args.edge_type }),
                    json!({ "error": e }), json!({ "verdict": "insufficient_data" }),
                    vec!["histogram unavailable for this node/edge (check node_histogram.enabled_for_src in get_schema)".into()],
                    vec![], vec!["get_schema", "profile_entity"]));
            }
        };
        let short_events = short
            .get("total_events")
            .and_then(Value::as_f64)
            .unwrap_or(0.0);
        let long_events = long
            .get("total_events")
            .and_then(Value::as_f64)
            .unwrap_or(0.0);
        let burst = comp::burst(
            short_events,
            args.short_hours as f64,
            long_events,
            args.baseline_days as f64,
        );
        let mut caveats = Vec::new();
        let short_bins: Vec<u64> = short
            .get("bin_counts")
            .and_then(Value::as_array)
            .map(|a| a.iter().filter_map(Value::as_u64).collect())
            .unwrap_or_default();
        let short_cw = short
            .get("counter_width")
            .and_then(Value::as_str)
            .unwrap_or("u8");
        if comp::histogram_may_be_saturated_for_width(&short_bins, short_cw) {
            let ceiling = if short_cw.eq_ignore_ascii_case("u16") { 65535 } else { 255 };
            caveats.push(format!(
                "a short-window bin_count is >= {ceiling} ({short_cw}): total_events is a lower bound"
            ));
        }
        caveats.push("baseline excludes the short window: baseline_events = long-window total minus short-window total".into());
        // Feature-vector regularity (distinct active ticks vs volume) when available.
        let mut regularity = json!({ "available": false });
        if let Ok(fv) = result_json(
            self.get_feature_vector(Parameters(NodeArgs {
                node_type: args.node_type.clone(),
                external_id: args.external_id.clone(),
            }))
            .await,
        ) {
            let slots: Vec<Value> = fv
                .get("slots")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default()
                .into_iter()
                .filter(|s| {
                    let n = s.get("name").and_then(Value::as_str).unwrap_or("");
                    !s.get("used_fallback")
                        .and_then(Value::as_bool)
                        .unwrap_or(false)
                        && (n.contains("activity_tick_count") || n.contains("event_count"))
                })
                .collect();
            if !slots.is_empty() {
                regularity = json!({ "available": true, "slots": slots });
            }
        }
        tool_ok(comp::envelope(
            "detect_activity_change",
            server,
            json!({ "node_type": args.node_type, "external_id": args.external_id, "edge_type": args.edge_type }),
            json!({ "short": short, "long": long, "regularity": regularity }),
            burst,
            caveats,
            vec![
                json!({ "source": "get_histogram short+long, identical edge_type", "precision": "exact unless saturation caveat applies" }),
            ],
            vec!["profile_entity", "explore_neighborhood"],
        ))
    }

    #[tool(
        description = "COMPOSITE: deep-dive one (src,dst) pair — pair state, server-computed novelty applying the state_ttl_secs rule (found:false is never_seen only when TTL is 0), age, and concentration (pair activity / node total over a matched window). Verdicts and shares are computed server-side."
    )]
    async fn investigate_relationship(
        &self,
        Parameters(args): Parameters<RelationshipArgs>,
    ) -> CallToolResult {
        if args.window_secs == 0 || args.window_secs > 31 * 86_400 {
            return tool_err("window_secs must be 1..=2678400");
        }
        let server = now_secs();
        let schema = match self.schema_value().await {
            Ok(s) => s,
            Err(e) => return tool_err(e),
        };
        let edge = find_edge(&schema, &args.edge_type)
            .cloned()
            .unwrap_or(json!({}));
        let ttl = edge
            .get("state_ttl_secs")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let tick = edge
            .get("activity_tick_secs")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let state = match result_json(
            self.get_edge_state(Parameters(EdgeStateArgs {
                edge_type: args.edge_type.clone(),
                src_type: args.src_type.clone(),
                src_id: args.src_id.clone(),
                dst_type: args.dst_type.clone(),
                dst_id: args.dst_id.clone(),
                activity_windows_secs: vec![args.window_secs],
            }))
            .await,
        ) {
            Ok(s) => s,
            Err(e) => return tool_err(e),
        };
        let found = state.get("found").and_then(Value::as_bool).unwrap_or(false);
        let tx_count = state.get("tx_count").and_then(Value::as_u64).unwrap_or(0);
        let last_seen = state
            .get("last_seen_secs")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let pair_activity = state
            .get("activity_counts")
            .and_then(Value::as_array)
            .and_then(|a| a.first())
            .and_then(Value::as_f64)
            .unwrap_or(0.0);
        let mut caveats = Vec::new();
        let minimal_payload = edge
            .get("minimal_payload")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        if minimal_payload {
            caveats.push(
                "static (minimal_payload) edge: no activity bitmap, tx_count is not an event count"
                    .into(),
            );
        }
        let bitmap_horizon_secs = if minimal_payload || tick == 0 {
            0
        } else {
            tick.saturating_mul(21)
        };
        let matched_window_secs = if bitmap_horizon_secs > 0 {
            args.window_secs.min(bitmap_horizon_secs)
        } else {
            args.window_secs
        };
        let future_skew = found && last_seen > server;
        if future_skew {
            caveats.push(format!(
                "last_seen_secs ({last_seen}) is {}s ahead of server_time_secs ({server}); future-dated events are excluded from current-time activity and histogram windows",
                last_seen - server
            ));
        }
        let pair_age = if found {
            comp::age_secs(server, last_seen)
        } else {
            0
        };
        let aged_out_of_bitmap =
            found && !future_skew && bitmap_horizon_secs > 0 && pair_age > bitmap_horizon_secs;
        if aged_out_of_bitmap {
            caveats.push(format!(
                "pair last_seen is {}s old, outside the 21-tick activity bitmap horizon ({}s = 21 * {}s); activity_counts is 0 and concentration cannot be computed for window_secs={} (lifetime tx_count={})",
                pair_age, bitmap_horizon_secs, tick, args.window_secs, tx_count
            ));
        } else if bitmap_horizon_secs > 0 && args.window_secs > bitmap_horizon_secs {
            caveats.push(format!(
                "requested window_secs={} exceeds the 21-tick activity bitmap horizon ({}s = 21 * {}s); matched-window concentration uses {}s for both pair activity and node histogram",
                args.window_secs, bitmap_horizon_secs, tick, matched_window_secs
            ));
        }
        if comp::activity_may_be_saturated(pair_activity as u64, matched_window_secs, tick) {
            caveats.push("pair activity_counts may be saturated (3-bit ticks cap at 7): treat as lower bound".into());
        }
        // Matched-window node total for concentration (source side only).
        let mut concentration = comp::concentration(0.0, 0.0);
        let mut node_total = Value::Null;
        let hist_enabled = edge
            .pointer("/node_histogram/enabled_for_src")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        if found
            && !minimal_payload
            && !future_skew
            && !aged_out_of_bitmap
            && hist_enabled
            && edge.get("from").and_then(Value::as_str) == Some(args.src_type.as_str())
        {
            if let Ok(hist) = result_json(
                self.get_histogram(Parameters(HistogramArgs {
                    node_type: args.src_type.clone(),
                    external_id: args.src_id.clone(),
                    edge_type: args.edge_type.clone(),
                    window_hours: 0,
                    window_days: 0,
                    window_secs: matched_window_secs,
                }))
                .await,
            ) {
                let total = hist
                    .get("total_events")
                    .and_then(Value::as_f64)
                    .unwrap_or(0.0);
                node_total = json!(total);
                concentration = comp::concentration(pair_activity, total);
            }
        }
        if !found && ttl > 0 {
            caveats.push(format!("no live record, but pairs idle longer than state_ttl_secs={ttl} are deleted: this is not proof the pair never existed"));
        }
        tool_ok(comp::envelope(
            "investigate_relationship",
            server,
            json!({ "edge_type": args.edge_type, "src": format!("{}:{}", args.src_type, args.src_id), "dst": format!("{}:{}", args.dst_type, args.dst_id) }),
            json!({
                "pair": state,
                "node_total_events_matched_window": node_total,
                "matched_window_secs": matched_window_secs,
                "edge": {
                    "state_ttl_secs": ttl,
                    "activity_tick_secs": tick,
                    "activity_bitmap_horizon_secs": bitmap_horizon_secs,
                    "tracked_property": edge.get("tracked_property"),
                    "minimal_payload": edge.get("minimal_payload"),
                }
            }),
            json!({
                "novelty": comp::novelty(found, tx_count, ttl),
                "age_secs": if found { json!(comp::age_secs(server, last_seen)) } else { Value::Null },
                "concentration": concentration,
            }),
            caveats,
            vec![
                json!({ "source": "get_edge_state + matched-window get_histogram", "precision": "activity_counts are lower bounds; approx_sum is approximate" }),
            ],
            vec!["profile_entity", "explore_neighborhood", "find_similar"],
        ))
    }

    #[tool(
        description = "COMPOSITE: bounded ego-network — top counterparties per edge type WITH pair payloads (tx_count, approx_sum, last_seen, age) from anchored single-block Top-K Cypher, ranked by events. hops=2 also returns second-hop nodes with the count of distinct intermediates connecting them (shared-counterparty pattern, no fan-out chains). k <= 25."
    )]
    async fn explore_neighborhood(
        &self,
        Parameters(args): Parameters<ExploreArgs>,
    ) -> CallToolResult {
        let k = match guard::clamp_page(args.k, 10, MAX_SIMILAR) {
            Ok(k) => k,
            Err(e) => return tool_err(e.replace("limit", "k")),
        };
        if !(1..=2).contains(&args.hops) {
            return tool_err("hops must be 1 or 2");
        }
        if !comp::valid_ident(&args.node_type) {
            return tool_err("node_type must be an identifier");
        }
        let server = now_secs();
        let schema = match self.schema_value().await {
            Ok(s) => s,
            Err(e) => return tool_err(e),
        };
        let mut edges: Vec<Value> = schema
            .get("edge_types")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default()
            .into_iter()
            .filter(|e| {
                edge_touches(e, &args.node_type)
                    && (args.edge_types.is_empty()
                        || args.edge_types.iter().any(|t| {
                            t.eq_ignore_ascii_case(
                                e.get("name").and_then(Value::as_str).unwrap_or(""),
                            )
                        }))
            })
            .collect();
        edges.truncate(comp::MAX_EDGE_TYPES);
        let sp = qb::SchemaProfile::from_schema_json(&schema);
        let mut sections = serde_json::Map::new();
        let mut caveats = vec!["top counterparties are ranked per edge type by tx_count for this anchored node; approx_sum is approximate".to_string()];
        for edge in &edges {
            let name = edge
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            if !comp::valid_ident(&name) {
                continue;
            }
            let symmetric = edge
                .get("symmetric")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let has_inverse = edge_has_inverse(edge);
            let from_type = edge.get("from").and_then(Value::as_str).unwrap_or_default();
            let to_type = edge.get("to").and_then(Value::as_str).unwrap_or_default();
            let is_src = from_type == args.node_type.as_str();
            let bipartite = from_type != to_type;

            if !has_inverse && !is_src {
                caveats.push(format!(
                    "{name} has has_inverse=false: inbound traversal from {} is unavailable",
                    args.node_type
                ));
                sections.insert(
                    name,
                    json!({ "skipped": true, "reason": "edge has no inverse index (has_inverse=false)" }),
                );
                continue;
            }

            let (pattern, other_type) = if symmetric {
                let other = if to_type.is_empty() { args.node_type.as_str() } else { to_type };
                (
                    format!(
                        "(n:{nt} {{external_id: $id}})-[r:{name}]-(m:{other})",
                        nt = args.node_type
                    ),
                    other.to_string(),
                )
            } else if is_src {
                let other = if to_type.is_empty() { args.node_type.as_str() } else { to_type };
                (
                    format!(
                        "(n:{nt} {{external_id: $id}})-[r:{name}]->(m:{other})",
                        nt = args.node_type
                    ),
                    other.to_string(),
                )
            } else {
                let other = if from_type.is_empty() { args.node_type.as_str() } else { from_type };
                (
                    format!(
                        "(n:{nt} {{external_id: $id}})<-[r:{name}]-(m:{other})",
                        nt = args.node_type
                    ),
                    other.to_string(),
                )
            };
            let query = format!("MATCH {pattern} RETURN m.external_id AS counterparty, r.tx_count AS events, r.approx_sum AS amount, r.last_seen AS last_seen ORDER BY events DESC LIMIT {k}");
            let mut section = match self
                .cypher_value(&query, json!({ "id": args.external_id }))
                .await
            {
                Ok(body) => {
                    let mut rows = body.get("rows").cloned().unwrap_or(json!([]));
                    if let Some(arr) = rows.as_array_mut() {
                        for row in arr.iter_mut() {
                            let ls = row.get("last_seen").and_then(Value::as_u64).unwrap_or(0);
                            row["counterparty_type"] = json!(other_type);
                            row["age_secs"] = json!(comp::age_secs(server, ls));
                        }
                    }
                    json!({ "counterparty_type": other_type, "top": rows, "truncated": body.get("truncated") })
                }
                Err(e) => json!({ "error": e }),
            };
            if args.hops == 2 && section.get("error").is_none() {
                if !has_inverse && (bipartite || !is_src) {
                    caveats.push(format!(
                        "{name} has has_inverse=false: 2-hop shared-counterparty traversal requires an inverse index"
                    ));
                    section["second_hop"] = json!({
                        "skipped": true,
                        "reason": "edge has no inverse index (has_inverse=false) for 2-hop traversal"
                    });
                } else {
                    let live_deg = self
                        .graph
                        .graph()
                        .get_neighbor_count(
                            NodeRef::external(&args.node_type, &args.external_id),
                            &name,
                        )
                        .await
                        .ok()
                        .map(|(c, _)| c)
                        .unwrap_or(0);
                    let hop2_avg = sp
                        .edge(&name)
                        .map(|es| {
                            if bipartite {
                                if is_src { es.avg_in_degree.max(1.0) } else { es.avg_out_degree.max(1.0) }
                            } else if is_src {
                                es.avg_out_degree.max(1.0)
                            } else {
                                es.avg_in_degree.max(1.0)
                            }
                        })
                        .unwrap_or(1.0);
                    let est = ((live_deg as f64) * hop2_avg).ceil() as u64;
                    let bound_hop1 = est > qb::SAFE_TWO_HOP_BUDGET || live_deg > 500;
                    if bound_hop1 {
                        caveats.push(format!(
                            "{name} 2-hop bounded to top-50 intermediates (anchor degree={live_deg}, est 2-hop={est}); use find_similar for full overlap"
                        ));
                    }
                    let (hop1_rel, hop2_rel) = if symmetric {
                        (format!("-[r1:{name}]-"), format!("-[r2:{name}]-"))
                    } else if bipartite {
                        if is_src {
                            (format!("-[r1:{name}]->"), format!("<-[r2:{name}]-"))
                        } else {
                            (format!("<-[r1:{name}]-"), format!("-[r2:{name}]->"))
                        }
                    } else if is_src {
                        (format!("-[r1:{name}]->"), format!("-[r2:{name}]->"))
                    } else {
                        (format!("<-[r1:{name}]-"), format!("<-[r2:{name}]-"))
                    };
                    let q2 = if bound_hop1 {
                        format!(
                            "MATCH (n:{nt} {{external_id: $id}}){hop1_rel}(m:{other_type}) WITH n, m ORDER BY r1.tx_count DESC LIMIT 50 MATCH (m){hop2_rel}(x:{nt}) WHERE id(x) <> id(n) RETURN x.external_id AS counterparty, count(m) AS via_count, sum(r2.tx_count) AS events ORDER BY via_count DESC LIMIT {k}",
                            nt = args.node_type
                        )
                    } else {
                        format!(
                            "MATCH (n:{nt} {{external_id: $id}}){hop1_rel}(m:{other_type}){hop2_rel}(x:{nt}) WHERE id(x) <> id(n) RETURN x.external_id AS counterparty, count(m) AS via_count, sum(r2.tx_count) AS events ORDER BY via_count DESC LIMIT {k}",
                            nt = args.node_type
                        )
                    };
                    section["second_hop"] = match self
                        .cypher_value(&q2, json!({ "id": args.external_id }))
                        .await
                    {
                        Ok(body) => body.get("rows").cloned().unwrap_or(json!([])),
                        Err(e) => json!({ "error": e }),
                    };
                }
            }
            if edge
                .get("minimal_payload")
                .and_then(Value::as_bool)
                .unwrap_or(false)
            {
                caveats.push(format!(
                    "{name} is static: events/amount are a score, not event counts or money"
                ));
            }
            sections.insert(name, section);
        }
        tool_ok(comp::envelope(
            "explore_neighborhood",
            server,
            json!({ "node_type": args.node_type, "external_id": args.external_id, "hops": args.hops, "k": k }),
            json!({ "edges": Value::Object(sections) }),
            json!({ "edge_types_covered": edges.len() }),
            caveats,
            vec![
                json!({ "source": "anchored Top-K cypher_read per edge type", "precision": "tx_count exact; approx_sum approximate" }),
            ],
            vec!["investigate_relationship", "find_similar", "profile_entity"],
        ))
    }

    #[tool(
        description = "SMART QUERY BUILDER (preferred over hand-written Cypher on large/10M+ graphs): compiles a structured analytical intent into graph-aware, indexed, bounded Cypher using live node/edge cardinality, has_inverse flags, and O(1) anchor degrees. Intents: 'batch_degrees', 'top_entities', 'top_neighbors', 'shared_neighbors', 'cohort_funnel'. Pass dry_run=true to preview the generated Cypher and EXPLAIN cost analysis without executing."
    )]
    async fn smart_query(&self, Parameters(args): Parameters<qb::SmartQueryArgs>) -> CallToolResult {
        let schema = match self.schema_value().await {
            Ok(s) => s,
            Err(e) => return tool_err(e),
        };
        let sp = qb::SchemaProfile::from_schema_json(&schema);
        let anchor_deg = match (&args.external_id, &args.edge_type) {
            (Some(ext), Some(edge)) if !ext.trim().is_empty() => self
                .graph
                .graph()
                .get_neighbor_count(NodeRef::external(&args.node_type, ext), edge)
                .await
                .ok()
                .map(|(c, _)| c),
            _ => None,
        };
        let built = match qb::build_smart_query(&sp, &args, anchor_deg) {
            Ok(b) => b,
            Err(e) => return tool_err(e),
        };
        if args.dry_run {
            let analysis = self
                .analyze_cypher_remote(&sp, &built.query, &built.parameters)
                .await
                .ok();
            return tool_ok(json!({
                "dry_run": true,
                "intent": built.intent,
                "strategy": built.strategy,
                "query": built.query,
                "parameters": built.parameters,
                "caveats": built.caveats,
                "analysis": analysis,
            }));
        }
        match self.cypher_value(&built.query, built.parameters.clone()).await {
            Ok(mut body) => {
                body["intent"] = json!(built.intent);
                body["strategy"] = json!(built.strategy);
                body["caveats"] = json!(built.caveats);
                tool_ok(body)
            }
            Err(error) => tool_err(error),
        }
    }

    #[tool(
        description = "Dry-run Cypher plan & cost estimator (executes ZERO scans): runs server EXPLAIN and evaluates plan steps against live graph cardinality from get_schema, returning scale_tier, big_data_mode, would_block, risk_level, plan_steps, findings, and rewritten Cypher suggestions."
    )]
    async fn explain_cypher(&self, Parameters(args): Parameters<CypherArgs>) -> CallToolResult {
        let inner = qb::strip_leading_explain(&args.query);
        let prepared = match guard::prepare_cypher(inner) {
            Ok(q) => q,
            Err(e) => return tool_err(e),
        };
        let parameters = if args.parameters.is_null() {
            json!({})
        } else if args.parameters.is_object() {
            args.parameters
        } else {
            return tool_err("parameters must be an object");
        };
        let schema = match self.schema_value().await {
            Ok(s) => s,
            Err(e) => return tool_err(e),
        };
        let sp = qb::SchemaProfile::from_schema_json(&schema);
        match self.analyze_cypher_remote(&sp, &prepared, &parameters).await {
            Ok(analysis) => tool_ok(json!(analysis)),
            Err(e) => tool_err(e),
        }
    }

    #[tool(
        description = "One read-only Cypher statement for a pattern the other tools (including smart_query) do not express. Guarded by the Graph-Aware Query Cost Guard: CREATE/MERGE/DELETE/SET/REMOVE/DROP are rejected; LIMIT is 1..=100; IN/UNWIND lists are capped at 100 when expanding/joining and 500 for pure lookups/degree(); and in big_data_mode (>=1M nodes or pairs) unindexed full scans, Cartesian joins, non-fast-path correlated EXISTS, unbounded OPTIONAL MATCH, and non-streaming WITH aggregations are auto-blocked with rewritten Cypher suggestions. Prefer smart_query or explain_cypher first on large graphs."
    )]
    async fn cypher_read(&self, Parameters(args): Parameters<CypherArgs>) -> CallToolResult {
        let parameters = if args.parameters.is_null() {
            json!({})
        } else if args.parameters.is_object() {
            args.parameters
        } else {
            return tool_err("parameters must be an object");
        };
        match self.cypher_value(&args.query, parameters).await {
            Ok(body) => tool_ok(body),
            Err(error) => tool_err(error),
        }
    }

    #[tool(description = "Signal definitions already stored by the segment evaluator.")]
    async fn list_signals(&self) -> CallToolResult {
        match self.segments.list_signals().await {
            Ok(signals) => match serde_json::to_value(&signals) {
                Ok(signals) => tool_ok(json!({ "signals": signals })),
                Err(error) => tool_err(error.to_string()),
            },
            Err(error) => tool_err(error.to_string()),
        }
    }

    #[tool(description = "Segment definitions already stored by the segment evaluator.")]
    async fn list_segments(&self) -> CallToolResult {
        match self.segments.list_segments().await {
            Ok(segments) => match serde_json::to_value(&segments) {
                Ok(segments) => tool_ok(json!({ "segments": segments })),
                Err(error) => tool_err(error.to_string()),
            },
            Err(error) => tool_err(error.to_string()),
        }
    }

    #[tool(
        description = "Store a signal. The query is read-only, binds $node, and returns one column named value. A signal with the same name is replaced. This changes evaluator configuration, not the graph."
    )]
    async fn create_signal(
        &self,
        Parameters(args): Parameters<CreateSignalArgs>,
    ) -> CallToolResult {
        if let Err(error) = guard::require_name(&args.name) {
            return tool_err(error);
        }
        if let Err(error) = guard::validate_signal_query(&args.query) {
            return tool_err(error);
        }
        let value_kind = match args.value_kind.as_str() {
            "number" => SignalValueKind::Number,
            "epoch_secs" => SignalValueKind::EpochSecs,
            other => {
                return tool_err(format!(
                    "value_kind must be number or epoch_secs, got {other}"
                ))
            }
        };
        let definition =
            SignalDefinition::new(args.name, args.query, value_kind, args.time_sensitive);
        match self.segments.create_signal(&definition).await {
            Ok(()) => match serde_json::to_value(&definition) {
                Ok(definition) => tool_ok(json!({
                    "stored": true,
                    "definition": definition,
                })),
                Err(error) => tool_err(error.to_string()),
            },
            Err(error) => tool_err(error.to_string()),
        }
    }

    #[tool(
        description = "Store a segment over existing signals (note: epoch_secs signals compare thresholds in elapsed DAYS). A segment with the same name is replaced. This changes evaluator configuration, not the graph. Membership appears in list_segment_members only after the evaluator has processed those nodes."
    )]
    async fn create_segment(
        &self,
        Parameters(args): Parameters<CreateSegmentArgs>,
    ) -> CallToolResult {
        if let Err(error) = guard::require_name(&args.name) {
            return tool_err(error);
        }
        if args.entity_type.trim().is_empty() {
            return tool_err("entity_type is required");
        }
        if args.conditions.is_empty() {
            return tool_err("a segment needs at least one condition");
        }
        let logic = match args.logic.as_str() {
            "all" => SegmentLogic::All,
            "any" => SegmentLogic::Any,
            "weighted" => SegmentLogic::Weighted,
            other => return tool_err(format!("logic must be all, any, or weighted, got {other}")),
        };
        let mut conditions = Vec::with_capacity(args.conditions.len());
        for condition in args.conditions {
            if let Err(error) = guard::require_name(&condition.signal) {
                return tool_err(error);
            }
            let op = match condition.op.as_str() {
                "gt" => ConditionOp::Gt,
                "lt" => ConditionOp::Lt,
                "gte" => ConditionOp::Gte,
                "lte" => ConditionOp::Lte,
                "eq" => ConditionOp::Eq,
                "between" => ConditionOp::Between,
                other => {
                    return tool_err(format!(
                        "op must be gt, lt, gte, lte, eq, or between, got {other}"
                    ))
                }
            };
            if op == ConditionOp::Between && condition.threshold_max.is_none() {
                return tool_err("between requires threshold_max");
            }
            let mut built =
                SegmentCondition::new(condition.signal, op, condition.threshold, condition.reason);
            built.threshold_max = condition.threshold_max;
            if let Some(weight) = condition.weight {
                built.weight = weight;
            }
            conditions.push(built);
        }
        let definition = SegmentDefinition {
            name: args.name,
            label: args.label,
            entity_type: args.entity_type,
            logic,
            min_confidence: args.min_confidence.unwrap_or(0.5),
            modes: vec![
                jetgraph_client::EvalMode::Realtime,
                jetgraph_client::EvalMode::Batch,
            ],
            conditions,
        };
        match self.segments.create_segment(&definition).await {
            Ok(()) => match serde_json::to_value(&definition) {
                Ok(definition) => tool_ok(json!({
                    "stored": true,
                    "definition": definition,
                })),
                Err(error) => tool_err(error.to_string()),
            },
            Err(error) => tool_err(error.to_string()),
        }
    }

    #[tool(
        description = "Customers already linked to a segment by the evaluator. A segment created moments ago can be empty here until the evaluator processes nodes. Maximum 100."
    )]
    async fn list_segment_members(
        &self,
        Parameters(args): Parameters<MembersArgs>,
    ) -> CallToolResult {
        if let Err(error) = guard::require_name(&args.name) {
            return tool_err(error);
        }
        let limit = match guard::clamp_page(args.limit, DEFAULT_PAGE, MAX_PAGE) {
            Ok(limit) => limit,
            Err(error) => return tool_err(error),
        };
        match self
            .graph
            .segment()
            .get_segment_members(NodeRef::external("segment", &args.name), limit, args.cursor)
            .await
        {
            Ok((members, has_more)) => {
                let next_cursor = members.last().map(|member| member.customer_node_id);
                let members: Vec<Value> = members
                    .into_iter()
                    .map(|member| {
                        json!({
                            "external_id": member.external_id,
                            "node_id": member.customer_node_id,
                            "confidence": member.confidence,
                            "last_seen_secs": member.last_seen_secs,
                        })
                    })
                    .collect();
                tool_ok(json!({
                    "segment": args.name,
                    "members": members,
                    "has_more": has_more,
                    "next_cursor": next_cursor,
                    "note": "These are customers the evaluator has already linked. A new segment stays empty until that processing happens.",
                }))
            }
            Err(error) => tool_err(error.to_string()),
        }
    }

    async fn schema_value(&self) -> Result<Value, String> {
        result_json(self.get_schema().await)
    }

    async fn analyze_cypher_remote(
        &self,
        profile: &qb::SchemaProfile,
        query: &str,
        parameters: &Value,
    ) -> Result<qb::QueryAnalysis, String> {
        // Fast local check first (blocks oversized IN/UNWIND lists before even hitting HTTP).
        let pre = qb::analyze_with_explain(profile, query, parameters, &[]);
        if pre.would_block {
            return Ok(pre);
        }
        let explain_query = format!("EXPLAIN {query}");
        let explain_rows = match self.run_cypher(&explain_query, parameters).await {
            Ok(body) => body
                .get("rows")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default(),
            Err(e) => return Err(e),
        };
        Ok(qb::analyze_with_explain(
            profile,
            query,
            parameters,
            &explain_rows,
        ))
    }

    async fn cypher_value(&self, query: &str, parameters: Value) -> Result<Value, String> {
        let query = guard::prepare_cypher(query)?;
        let cost_summary = if let Ok(schema) = self.schema_value().await {
            let sp = qb::SchemaProfile::from_schema_json(&schema);
            let analysis = self.analyze_cypher_remote(&sp, &query, &parameters).await?;
            if analysis.would_block {
                return Err(analysis.block_error_json());
            }
            Some(analysis.compact_summary())
        } else {
            // Still enforce IN/UNWIND ceilings even if get_schema is unavailable.
            let empty = qb::SchemaProfile::from_schema_json(&json!({}));
            let pre = qb::analyze_with_explain(&empty, &query, &parameters, &[]);
            if pre.would_block {
                return Err(pre.block_error_json());
            }
            None
        };
        let mut body = self.run_cypher(&query, &parameters).await?;
        body["query"] = json!(query);
        if let Some(summary) = cost_summary {
            body["cost_summary"] = summary;
        }
        Ok(body)
    }

    async fn fraud_segment_value(&self, node_type: &str, external_id: &str) -> (Value, Value) {
        let node_ref_str = format!("{node_type}:{external_id}");
        let fraud = async {
            let body = self.cypher_value(
                "CALL graph.fraudContext($ref) YIELD flagged, cases, case_count, max_risk_score RETURN flagged, cases, case_count, max_risk_score LIMIT 1",
                json!({ "ref": node_ref_str }),
            ).await?;
            Ok::<Value, String>(first_row(&body))
        }.await.unwrap_or_else(|e| json!({ "error": e }));
        let segment = async {
            let body = self.cypher_value(
                "CALL graph.segmentContext($ref) YIELD total_tx_count, total_approx_sum, neighbor_count, direct_fraud_score RETURN total_tx_count, total_approx_sum, neighbor_count, direct_fraud_score LIMIT 1",
                json!({ "ref": format!("{node_type}:{external_id}") }),
            ).await?;
            Ok::<Value, String>(first_row(&body))
        }.await.unwrap_or_else(|e| json!({ "error": e }));
        (fraud, segment)
    }

    async fn batch_entity_breadth(
        &self,
        schema: &Value,
        node_type: &str,
        external_ids: &[String],
    ) -> Result<std::collections::HashMap<String, serde_json::Map<String, Value>>, String> {
        if !comp::valid_ident(node_type) || external_ids.is_empty() {
            return Ok(std::collections::HashMap::new());
        }
        let all_edges = schema
            .get("edge_types")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let mut edges: Vec<Value> = all_edges
            .into_iter()
            .filter(|e| edge_touches(e, node_type))
            .collect();
        edges.truncate(comp::MAX_EDGE_TYPES);

        let mut aliases: Vec<(String, String, String)> = Vec::new();
        let mut selects: Vec<String> = vec!["n.external_id AS _ext_id".to_string()];
        for (i, edge) in edges.iter().enumerate() {
            let name = edge.get("name").and_then(Value::as_str).unwrap_or_default();
            if !comp::valid_ident(name) {
                continue;
            }
            let dir = edge_direction(edge, node_type);
            if !edge_has_inverse(edge) && dir != "out" {
                continue;
            }
            let alias = format!("d{i}");
            selects.push(format!("degree(n, '{name}', '{dir}') AS {alias}"));
            aliases.push((alias, name.to_string(), dir.to_string()));
        }
        if aliases.is_empty() {
            return Ok(std::collections::HashMap::new());
        }
        let lim = external_ids.len().min(100);
        let query = format!(
            "MATCH (n:{node_type}) WHERE n.external_id IN $ids RETURN {} LIMIT {lim}",
            selects.join(", ")
        );
        let body = self
            .cypher_value(&query, json!({ "ids": external_ids }))
            .await?;
        let mut by_id = std::collections::HashMap::new();
        if let Some(rows) = body.get("rows").and_then(Value::as_array) {
            for row in rows {
                let Some(ext_id) = row.get("_ext_id").and_then(Value::as_str) else {
                    continue;
                };
                let mut map = serde_json::Map::new();
                for (alias, name, dir) in &aliases {
                    map.insert(
                        name.clone(),
                        json!({
                            "direction": dir,
                            "count": row.get(alias).cloned().unwrap_or(json!(0)),
                            "precision": "exact",
                        }),
                    );
                }
                by_id.insert(ext_id.to_string(), map);
            }
        }
        Ok(by_id)
    }

    async fn profile_value(&self, node_type: &str, external_id: &str) -> Result<Value, String> {
        let schema = self.schema_value().await?;
        self.profile_value_with_schema(&schema, node_type, external_id, None)
            .await
    }

    async fn profile_value_with_schema(
        &self,
        schema: &Value,
        node_type: &str,
        external_id: &str,
        precomputed_breadth: Option<serde_json::Map<String, Value>>,
    ) -> Result<Value, String> {
        if !comp::valid_ident(node_type) {
            return Err("node_type must be an identifier".into());
        }
        if external_id.trim().is_empty() {
            return Err("external_id is required".into());
        }
        let server = now_secs();
        let all_edges = schema
            .get("edge_types")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let mut edges: Vec<Value> = all_edges
            .into_iter()
            .filter(|e| edge_touches(e, node_type))
            .collect();
        edges.truncate(comp::MAX_EDGE_TYPES);
        let mut caveats: Vec<String> = Vec::new();
        // Breadth: one degree() batch for every touching edge type (skip forward_only inbound).
        let breadth = match precomputed_breadth {
            Some(map) => map,
            None => {
                let mut map = serde_json::Map::new();
                let mut aliases: Vec<(String, String, String)> = Vec::new();
                let mut selects: Vec<String> = Vec::new();
                for (i, edge) in edges.iter().enumerate() {
                    let name = edge.get("name").and_then(Value::as_str).unwrap_or_default();
                    if !comp::valid_ident(name) {
                        continue;
                    }
                    let dir = edge_direction(edge, node_type);
                    if !edge_has_inverse(edge) && dir != "out" {
                        caveats.push(format!(
                            "{name} has has_inverse=false: inbound degree() is unavailable"
                        ));
                        continue;
                    }
                    let alias = format!("d{i}");
                    selects.push(format!("degree(n, '{name}', '{dir}') AS {alias}"));
                    aliases.push((alias, name.to_string(), dir.to_string()));
                }
                if !selects.is_empty() {
                    let query = format!(
                        "MATCH (n:{node_type} {{external_id: $id}}) RETURN {} LIMIT 1",
                        selects.join(", ")
                    );
                    match self
                        .cypher_value(&query, json!({ "id": external_id }))
                        .await
                    {
                        Ok(body) => {
                            let row = first_row(&body);
                            for (alias, name, dir) in &aliases {
                                map.insert(
                                    name.clone(),
                                    json!({
                                        "direction": dir,
                                        "count": row.get(alias).cloned().unwrap_or(json!(0)),
                                        "precision": "exact",
                                    }),
                                );
                            }
                        }
                        Err(e) => caveats.push(format!("degree batch failed: {e}")),
                    }
                }
                map
            }
        };
        // Recency + histograms per edge.
        let mut recency = serde_json::Map::new();
        let mut histograms = serde_json::Map::new();
        let mut ages = serde_json::Map::new();
        for edge in &edges {
            let name = edge
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            let dir = edge_direction(edge, node_type);
            // Recency: point tool is outgoing-only; inbound uses an anchored Cypher probe (when has_inverse=true).
            let recency_value = if !edge_has_inverse(edge) && dir != "out" {
                json!({
                    "skipped": true,
                    "reason": "edge has no inverse index (has_inverse=false) for inbound recency",
                    "server_time_secs": server,
                })
            } else if dir == "out" || dir == "both" {
                match result_json(
                    self.get_last_neighbor(Parameters(CountArgs {
                        node_type: node_type.into(),
                        external_id: external_id.into(),
                        edge_type: name.clone(),
                    }))
                    .await,
                ) {
                    Ok(v) => {
                        if let Some(ls) = v.get("last_seen_secs").and_then(Value::as_u64) {
                            ages.insert(name.clone(), json!(comp::age_secs(server, ls)));
                        }
                        v
                    }
                    Err(e) => json!({ "error": e }),
                }
            } else {
                let from_type = edge.get("from").and_then(Value::as_str).unwrap_or_default();
                let m_pat = if comp::valid_ident(from_type) {
                    format!("(m:{from_type})")
                } else {
                    "(m)".to_string()
                };
                let q = format!("MATCH (n:{node_type} {{external_id: $id}})<-[r:{name}]-{m_pat} RETURN m.external_id AS neighbor, r.last_seen AS last_seen ORDER BY r.last_seen DESC LIMIT 1");
                match self.cypher_value(&q, json!({ "id": external_id })).await {
                    Ok(body) => {
                        let row = first_row(&body);
                        if let Some(ls) = row.get("last_seen").and_then(Value::as_u64) {
                            ages.insert(name.clone(), json!(comp::age_secs(server, ls)));
                            json!({ "found": true, "neighbor": row.get("neighbor"), "last_seen_secs": ls, "server_time_secs": server })
                        } else {
                            json!({ "found": false, "server_time_secs": server })
                        }
                    }
                    Err(e) => json!({ "error": e }),
                }
            };
            recency.insert(name.clone(), recency_value);
            // Histogram: source side only.
            let is_src = edge.get("from").and_then(Value::as_str) == Some(node_type);
            let hist_enabled = edge
                .pointer("/node_histogram/enabled_for_src")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            if is_src && hist_enabled {
                let hourly = edge
                    .pointer("/node_histogram/hourly_slots")
                    .and_then(Value::as_u64)
                    .unwrap_or(0);
                let daily = edge
                    .pointer("/node_histogram/daily_slots")
                    .and_then(Value::as_u64)
                    .unwrap_or(0);
                let fine_max = edge
                    .pointer("/node_histogram/fine_tier/max_range_secs")
                    .and_then(Value::as_u64)
                    .unwrap_or(hourly * 3_600);
                let coarse_max = edge
                    .pointer("/node_histogram/coarse_tier/max_range_secs")
                    .and_then(Value::as_u64)
                    .unwrap_or(daily * 86_400);
                let cw = edge
                    .pointer("/node_histogram/counter_width")
                    .and_then(Value::as_str)
                    .unwrap_or("u8");
                let mut entry = serde_json::Map::new();
                if hourly >= 24 {
                    match result_json(
                        self.get_histogram(Parameters(HistogramArgs {
                            node_type: node_type.into(),
                            external_id: external_id.into(),
                            edge_type: name.clone(),
                            window_hours: 24,
                            window_days: 0,
                            window_secs: 0,
                        }))
                        .await,
                    ) {
                        Ok(h) => {
                            let bins: Vec<u64> = h
                                .get("bin_counts")
                                .and_then(Value::as_array)
                                .map(|a| a.iter().filter_map(Value::as_u64).collect())
                                .unwrap_or_default();
                            if comp::histogram_may_be_saturated_for_width(&bins, cw) {
                                let ceiling = if cw.eq_ignore_ascii_case("u16") { 65535 } else { 255 };
                                caveats.push(format!(
                                    "{name} 24h histogram has a bin >= {ceiling} ({cw}): total is a lower bound"
                                ));
                            }
                            entry.insert("window_24h".into(), h);
                        }
                        Err(e) => {
                            entry.insert("window_24h".into(), json!({ "error": e }));
                        }
                    }
                } else if fine_max > 0 {
                    if let Ok(h) = result_json(
                        self.get_histogram(Parameters(HistogramArgs {
                            node_type: node_type.into(),
                            external_id: external_id.into(),
                            edge_type: name.clone(),
                            window_hours: 0,
                            window_days: 0,
                            window_secs: fine_max,
                        }))
                        .await,
                    ) {
                        let bins: Vec<u64> = h
                            .get("bin_counts")
                            .and_then(Value::as_array)
                            .map(|a| a.iter().filter_map(Value::as_u64).collect())
                            .unwrap_or_default();
                        if comp::histogram_may_be_saturated_for_width(&bins, cw) {
                            let ceiling = if cw.eq_ignore_ascii_case("u16") { 65535 } else { 255 };
                            caveats.push(format!(
                                "{name} fine-tier histogram has a bin >= {ceiling} ({cw}): total is a lower bound"
                            ));
                        }
                        entry.insert("window_fine".into(), h);
                    }
                }
                if daily >= 1 {
                    let days = daily.min(7) as u32;
                    if let Ok(h) = result_json(
                        self.get_histogram(Parameters(HistogramArgs {
                            node_type: node_type.into(),
                            external_id: external_id.into(),
                            edge_type: name.clone(),
                            window_hours: 0,
                            window_days: days,
                            window_secs: 0,
                        }))
                        .await,
                    ) {
                        entry.insert(format!("window_{days}d"), h);
                    }
                } else if coarse_max > 0 && coarse_max != fine_max {
                    if let Ok(h) = result_json(
                        self.get_histogram(Parameters(HistogramArgs {
                            node_type: node_type.into(),
                            external_id: external_id.into(),
                            edge_type: name.clone(),
                            window_hours: 0,
                            window_days: 0,
                            window_secs: coarse_max,
                        }))
                        .await,
                    ) {
                        entry.insert("window_coarse".into(), h);
                    }
                }
                if !entry.is_empty() {
                    histograms.insert(name.clone(), Value::Object(entry));
                }
            }
            if edge
                .get("minimal_payload")
                .and_then(Value::as_bool)
                .unwrap_or(false)
            {
                caveats.push(format!(
                    "{name} is static (minimal_payload): no activity/bin reasoning applies"
                ));
            }
        }
        // Feature vector when enabled.
        let mut features = json!({ "available": false });
        let mut fallback_slots: Vec<String> = Vec::new();
        let feature_enabled = schema
            .get("feature_schemas")
            .and_then(Value::as_array)
            .map(|a| {
                a.iter().any(|f| {
                    f.get("node_type").and_then(Value::as_str) == Some(node_type)
                        && f.get("enabled").and_then(Value::as_bool).unwrap_or(false)
                })
            })
            .unwrap_or(false);
        if feature_enabled {
            match result_json(
                self.get_feature_vector(Parameters(NodeArgs {
                    node_type: node_type.into(),
                    external_id: external_id.into(),
                }))
                .await,
            ) {
                Ok(fv) => {
                    if let Some(slots) = fv.get("slots").and_then(Value::as_array) {
                        for s in slots {
                            if s.get("used_fallback")
                                .and_then(Value::as_bool)
                                .unwrap_or(false)
                            {
                                if let Some(n) = s.get("name").and_then(Value::as_str) {
                                    fallback_slots.push(n.to_string());
                                }
                            }
                        }
                    }
                    if !fallback_slots.is_empty() {
                        caveats.push("feature slots with used_fallback=true are defaults, not observations (listed in derived)".into());
                    }
                    features = fv;
                }
                Err(e) => features = json!({ "available": false, "error": e }),
            }
        }
        let (fraud, segment) = self.fraud_segment_value(node_type, external_id).await;
        if fraud.get("error").is_some() {
            caveats.push("fraud context unavailable".into());
        }
        // Bin labels for each histogram edge.
        let mut bin_map = serde_json::Map::new();
        for edge in &edges {
            let name = edge.get("name").and_then(Value::as_str).unwrap_or_default();
            if let Some(h24) = histograms.get(name).and_then(|e| e.get("window_24h")) {
                let bins: Vec<u64> = h24
                    .get("bin_counts")
                    .and_then(Value::as_array)
                    .map(|a| a.iter().filter_map(Value::as_u64).collect())
                    .unwrap_or_default();
                let bounds: Vec<f64> = edge
                    .get("bin_boundaries")
                    .and_then(Value::as_array)
                    .map(|a| a.iter().filter_map(Value::as_f64).collect())
                    .unwrap_or_default();
                if !bins.is_empty() {
                    bin_map.insert(
                        name.to_string(),
                        Value::Array(comp::bin_labels(&bins, &bounds)),
                    );
                }
            }
        }
        Ok(comp::envelope(
            "profile_entity",
            server,
            json!({ "node_type": node_type, "external_id": external_id }),
            json!({
                "breadth": Value::Object(breadth), "recency": Value::Object(recency),
                "histograms": Value::Object(histograms), "features": features,
                "fraud": fraud, "segments": segment,
            }),
            json!({ "ages_secs": Value::Object(ages), "bin_labels": Value::Object(bin_map), "fallback_slots_ignored": fallback_slots }),
            caveats,
            vec![
                json!({ "source": "degree() cypher batch", "precision": "exact" }),
                json!({ "source": "get_last_neighbor / inbound last_seen probe", "precision": "exact" }),
                json!({ "source": "get_histogram (source side)", "precision": "exact unless saturation caveat applies" }),
                json!({ "source": "graph.fraudContext + graph.segmentContext", "precision": "exact" }),
            ],
            vec![
                "detect_activity_change",
                "explore_neighborhood",
                "investigate_relationship",
                "find_similar",
            ],
        ))
    }

    async fn identity(&self, node_id: u64) -> Option<(String, Option<String>)> {
        self.graph
            .graph()
            .get_node(NodeRef::node_id(node_id))
            .await
            .ok()
            .map(|node| (node.node_type, node.external_id))
    }

    async fn run_cypher(&self, query: &str, parameters: &Value) -> Result<Value, String> {
        let response = self
            .http
            .post(&self.cypher_url)
            .json(&json!({ "query": query, "parameters": parameters }))
            .send()
            .await
            .map_err(|error| error.to_string())?;
        let status = response.status();
        let body: Value = response.json().await.map_err(|error| error.to_string())?;
        if !status.is_success() {
            let message = body
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("cypher query failed");
            return Err(message.to_string());
        }
        Ok(body)
    }
}

#[prompt_router]
impl Jetgraph {
    /// Order of work for an investigation. The question itself is not part of this prompt.
    #[prompt(
        name = "investigate",
        description = "How to investigate a JetGraph question with these tools."
    )]
    fn investigate(&self) -> Vec<PromptMessage> {
        vec![PromptMessage::new_text(Role::User, INSTRUCTIONS)]
    }
}

#[tool_handler(router = self.tool_router)]
#[prompt_handler(router = self.prompt_router)]
impl ServerHandler for Jetgraph {
    fn get_info(&self) -> rmcp::model::ServerConfig {
        rmcp::model::ServerConfig::new(
            rmcp::model::ServerCapabilities::builder()
                .enable_tools()
                .enable_prompts()
                .build(),
        )
        .with_server_info(rmcp::model::Implementation::new("jetgraph", "0.1.0"))
        .with_instructions(INSTRUCTIONS)
    }
}

/// Current time in epoch seconds. Agents need it to turn `last_seen_secs` into an age.
fn now_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// Parse the JSON text body of an inner tool call (composites reuse point tools).
fn result_json(result: CallToolResult) -> Result<Value, String> {
    let text = result
        .content
        .first()
        .and_then(|c| c.as_text())
        .map(|t| t.text.clone())
        .unwrap_or_default();
    if result.is_error == Some(true) {
        return Err(text);
    }
    serde_json::from_str(&text).map_err(|e| format!("inner tool returned non-JSON: {e}"))
}

fn first_row(body: &Value) -> Value {
    body.get("rows")
        .and_then(Value::as_array)
        .and_then(|a| a.first())
        .cloned()
        .unwrap_or(json!({}))
}

fn find_edge<'a>(schema: &'a Value, name: &str) -> Option<&'a Value> {
    schema.get("edge_types")?.as_array()?.iter().find(|e| {
        e.get("name")
            .and_then(Value::as_str)
            .is_some_and(|n| n.eq_ignore_ascii_case(name))
    })
}

fn edge_touches(edge: &Value, node_type: &str) -> bool {
    edge.get("from").and_then(Value::as_str) == Some(node_type)
        || edge.get("to").and_then(Value::as_str) == Some(node_type)
}

fn edge_direction(edge: &Value, node_type: &str) -> &'static str {
    if edge
        .get("symmetric")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        return "both";
    }
    let is_src = edge.get("from").and_then(Value::as_str) == Some(node_type);
    let is_dst = edge.get("to").and_then(Value::as_str) == Some(node_type);
    match (is_src, is_dst) {
        (true, true) => "both",
        (true, false) => "out",
        _ => "in",
    }
}

fn edge_has_inverse(edge: &Value) -> bool {
    if let Some(v) = edge.get("has_inverse").and_then(Value::as_bool) {
        return v;
    }
    let forward_only = edge
        .get("forward_only")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let minimal_payload = edge
        .get("minimal_payload")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let symmetric = edge
        .get("symmetric")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let name = edge.get("name").and_then(Value::as_str).unwrap_or_default();
    !forward_only && (!minimal_payload || symmetric || name.trim().eq_ignore_ascii_case("MEMBER_OF"))
}

fn tool_ok(value: Value) -> CallToolResult {
    CallToolResult::success(vec![ContentBlock::text(value.to_string())])
}

fn tool_err(message: impl Into<String>) -> CallToolResult {
    CallToolResult::error(vec![ContentBlock::text(message.into())])
}

fn node_ref(node_type: &str, external_id: &str) -> Result<NodeRef, String> {
    if node_type.trim().is_empty() || external_id.trim().is_empty() {
        return Err("node_type and external_id are required".into());
    }
    Ok(NodeRef::external(node_type, external_id))
}

fn direction(value: &str) -> Result<bool, String> {
    match value {
        "out" => Ok(true),
        "in" => Ok(false),
        other => Err(format!("direction must be out or in, got {other}")),
    }
}

fn feature_slot(slot: &jetgraph_client::NodeFeatureSlotSpec) -> Value {
    let source = NodeFeatureSourceKind::try_from(slot.source_kind).ok();
    json!({
        "index": slot.index,
        "name": slot.name,
        "source": source.map(source_label).unwrap_or("unknown"),
        "edge_type": empty_as_none(&slot.edge_type),
        "direction": FeatureDirection::try_from(slot.direction).ok().map(direction_label),
        "metric": EdgeFeatureMetric::try_from(slot.edge_metric).ok().map(metric_label),
        "window_secs": slot.window_secs,
        "node_property": empty_as_none(&slot.node_property),
        "fraud_case": FraudCaseMetric::try_from(slot.fraud_case_metric).ok().map(fraud_label),
    })
}

fn source_label(kind: NodeFeatureSourceKind) -> &'static str {
    match kind {
        NodeFeatureSourceKind::NodeFeatureSourceUnused => "unused",
        NodeFeatureSourceKind::NodeFeatureSourceConstant => "constant",
        NodeFeatureSourceKind::NodeFeatureSourceNodeProperty => "node_property",
        NodeFeatureSourceKind::NodeFeatureSourceEdgeAggregate => "edge_aggregate",
        NodeFeatureSourceKind::NodeFeatureSourceFraudCase => "fraud_case",
        NodeFeatureSourceKind::NodeFeatureSourceNodeAge => "node_age",
        NodeFeatureSourceKind::NodeFeatureSourceConfidence => "confidence",
    }
}

fn direction_label(direction: FeatureDirection) -> &'static str {
    match direction {
        FeatureDirection::Out => "out",
        FeatureDirection::In => "in",
        FeatureDirection::Both => "both",
    }
}

fn metric_label(metric: EdgeFeatureMetric) -> &'static str {
    match metric {
        EdgeFeatureMetric::EdgeFeatureEventCount => "event_count",
        EdgeFeatureMetric::EdgeFeatureValueSum => "value_sum",
        EdgeFeatureMetric::EdgeFeatureValueMean => "value_mean",
        EdgeFeatureMetric::EdgeFeatureActiveDegree => "active_degree",
        EdgeFeatureMetric::EdgeFeatureLastSeen => "last_seen",
        EdgeFeatureMetric::EdgeFeatureHistogramCount => "histogram_count",
        EdgeFeatureMetric::EdgeFeatureNeighborEntropy => "neighbor_entropy",
        EdgeFeatureMetric::EdgeFeatureActivityTickCount => "activity_tick_count",
    }
}

fn fraud_label(metric: FraudCaseMetric) -> &'static str {
    match metric {
        FraudCaseMetric::Count => "count",
        FraudCaseMetric::MaxScore => "max_score",
        FraudCaseMetric::LastSeen => "last_seen",
    }
}

fn value_type_label(vt: jetgraph_client::ValueType) -> &'static str {
    match vt {
        jetgraph_client::ValueType::Int => "int",
        jetgraph_client::ValueType::Float => "float",
        jetgraph_client::ValueType::Timestamp => "timestamp",
        jetgraph_client::ValueType::String => "string",
        jetgraph_client::ValueType::Bool => "bool",
    }
}

fn empty_as_none(value: &str) -> Option<&str> {
    if value.is_empty() {
        None
    } else {
        Some(value)
    }
}

fn build_http_router(
    server: Jetgraph,
    cancellation_token: tokio_util::sync::CancellationToken,
) -> axum::Router {
    use axum::{routing::get, Json};
    use rmcp::transport::streamable_http_server::{
        session::local::LocalSessionManager, StreamableHttpServerConfig, StreamableHttpService,
    };

    let mut cfg = StreamableHttpServerConfig::default()
        .with_cancellation_token(cancellation_token)
        .disable_allowed_hosts();

    if let Ok(hosts) = std::env::var("JETGRAPH_MCP_ALLOWED_HOSTS") {
        let parsed: Vec<String> = hosts
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from)
            .collect();
        if !parsed.is_empty() {
            cfg = cfg.with_allowed_hosts(parsed);
        }
    }

    let s1 = server.clone();
    let mcp_service: StreamableHttpService<Jetgraph, LocalSessionManager> =
        StreamableHttpService::new(move || Ok(s1.clone()), Default::default(), cfg.clone());

    let s2 = server;
    let api_mcp_service: StreamableHttpService<Jetgraph, LocalSessionManager> =
        StreamableHttpService::new(move || Ok(s2.clone()), Default::default(), cfg);

    axum::Router::new()
        .route(
            "/health",
            get(|| async {
                Json(json!({
                    "status": "ok",
                    "service": "jetgraph-mcp",
                    "transport": "streamable-http",
                    "mcp_path": "/mcp",
                }))
            }),
        )
        .nest_service("/mcp", mcp_service)
        .nest_service("/api/mcp", api_mcp_service)
}

fn parse_listen_addr() -> Option<String> {
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        if arg == "--listen" || arg == "-l" {
            if let Some(val) = args.next() {
                if !val.trim().is_empty() {
                    return Some(val);
                }
            }
        } else if let Some(val) = arg.strip_prefix("--listen=") {
            if !val.trim().is_empty() {
                return Some(val.to_string());
            }
        } else if arg == "--http" {
            return Some("0.0.0.0:8090".to_string());
        }
    }
    for var in ["JETGRAPH_MCP_ADDR", "MCP_LISTEN_ADDR"] {
        if let Ok(val) = std::env::var(var) {
            let trimmed = val.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_string());
            }
        }
    }
    None
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let server = Jetgraph::from_env().map_err(|error| {
        anyhow::anyhow!("jetgraph-mcp could not read its configuration: {error}")
    })?;
    if let Some(listen_addr) = parse_listen_addr() {
        let listener = tokio::net::TcpListener::bind(&listen_addr)
            .await
            .map_err(|e| anyhow::anyhow!("jetgraph-mcp could not bind {listen_addr}: {e}"))?;
        let local_addr = listener.local_addr()?;
        eprintln!("jetgraph-mcp Streamable HTTP listening on http://{local_addr}/mcp");
        let ct = tokio_util::sync::CancellationToken::new();
        let router = build_http_router(server, ct.child_token());
        axum::serve(listener, router)
            .with_graceful_shutdown(async move {
                let _ = tokio::signal::ctrl_c().await;
                ct.cancel();
            })
            .await?;
        return Ok(());
    }
    let running = server.serve(rmcp::transport::stdio()).await?;
    running.waiting().await?;
    Ok(())
}

#[cfg(test)]
mod handshake {
    use rmcp::model::{GetPromptRequestParams, PaginatedRequestParams};
    use rmcp::{ClientHandler, ServerHandler, ServiceExt};

    use super::Jetgraph;

    use crate::{now_secs, INSTRUCTIONS};

    #[test]
    fn instructions_cover_jetgraph_data_semantics() {
        for required in [
            "business_meaning",
            "get_schema",
            "COMPACT RECORD PER PAIR",
            "Slim",
            "Static",
            "saturate",
            "state_ttl_secs",
            "approximate",
            "server_time_secs",
            "last_seen_secs",
            "ANALYSIS PLAYBOOK",
            "HOW TO REPORT",
            "MemoryLimitExceeded",
            "COMPOSITE TOOLS",
            "profile_entity",
            "compare_entities",
            "detect_activity_change",
            "investigate_relationship",
            "explore_neighborhood",
            "Baseline EXCLUDES",
            "delta_from_median_pct",
        ] {
            assert!(
                INSTRUCTIONS.contains(required),
                "INSTRUCTIONS is missing {required:?}"
            );
        }
        for forbidden in ["CUST-", "Customer", "MERCHANT", "HOLDS", "NEXT_OFFER"] {
            assert!(
                !INSTRUCTIONS.contains(forbidden),
                "INSTRUCTIONS must stay schema-independent but contains {forbidden:?}"
            );
        }
    }

    #[test]
    fn now_secs_is_a_plausible_epoch() {
        let now = now_secs();
        assert!(now > 1_704_067_200 && now < 4_102_444_800, "now={now}");
    }

    #[derive(Default)]
    struct NopClient;

    impl ClientHandler for NopClient {}

    #[tokio::test]
    async fn lists_investigation_tools_and_the_prompt() -> anyhow::Result<()> {
        let (server_transport, client_transport) = tokio::io::duplex(4096);
        let mut server = Jetgraph::from_env()?;
        server.tool_router = super::admin::router(false);
        let instructions = server.get_info().instructions.unwrap_or_default();
        assert!(instructions.contains("business_meaning"));
        assert!(server.get_info().capabilities.prompts.is_some());
        let server_task = tokio::spawn(async move {
            server.serve(server_transport).await?.waiting().await?;
            anyhow::Ok(())
        });

        let client = NopClient.serve(client_transport).await?;
        let tools = client.list_tools(None::<PaginatedRequestParams>).await?;
        let names: Vec<&str> = tools.tools.iter().map(|tool| tool.name.as_ref()).collect();
        assert!(client
            .call_tool(rmcp::model::CallToolRequestParams::new("reset_graph"))
            .await
            .is_err());
        for required in [
            "get_schema",
            "get_neighbors",
            "get_neighbor_count",
            "get_last_neighbor",
            "get_edge_state",
            "get_histogram",
            "get_feature_vector",
            "find_similar",
            "smart_query",
            "explain_cypher",
            "cypher_read",
            "list_signals",
            "list_segments",
            "create_signal",
            "create_segment",
            "list_segment_members",
            "profile_entity",
            "compare_entities",
            "detect_activity_change",
            "investigate_relationship",
            "explore_neighborhood",
        ] {
            assert_eq!(names.len(), 21, "tool contract drifted: {names:?}");
            assert!(names.contains(&required), "missing tool {required}");
        }

        let prompts = client.list_prompts(None).await?;
        assert!(prompts
            .prompts
            .iter()
            .any(|prompt| prompt.name == "investigate"));
        let prompt = client
            .get_prompt(GetPromptRequestParams::new("investigate"))
            .await?;
        let text = prompt
            .messages
            .first()
            .and_then(|message| message.content.as_text())
            .map(|text| text.text.as_str())
            .unwrap_or("");
        assert!(text.contains("get_schema"));
        assert!(text.contains("business_meaning"));

        client.cancel().await?;
        server_task.await??;
        Ok(())
    }

    #[tokio::test]
    async fn opt_in_admin_tools_and_reset_confirmation() -> anyhow::Result<()> {
        use rmcp::model::CallToolRequestParams;
        use serde_json::json;
        use std::sync::{
            atomic::{AtomicUsize, Ordering},
            Arc,
        };

        let calls = Arc::new(AtomicUsize::new(0));
        let counter = calls.clone();
        let app = axum::Router::new().route(
            "/admin/reset",
            axum::routing::post(move || async move {
                counter.fetch_add(1, Ordering::Relaxed);
                axum::Json(json!({"ok":true}))
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let mut server = Jetgraph::from_env()?;
        server.reset_url = format!("http://{}/admin/reset", listener.local_addr()?);
        server.tool_router = super::admin::router(true);
        let mock = tokio::spawn(async move { axum::serve(listener, app).await });
        let (transport, peer) = tokio::io::duplex(4096);
        let task = tokio::spawn(async move {
            server.serve(transport).await?.waiting().await?;
            anyhow::Ok(())
        });
        let client = NopClient.serve(peer).await?;
        let tools = client.list_tools(None).await?.tools;
        assert_eq!(tools.len(), 27);
        for name in [
            "reset_graph",
            "create_schema",
            "finalize_schema",
            "load_nodes",
            "load_edges",
            "load_data",
        ] {
            assert!(tools.iter().any(|t| t.name == name), "missing {name}");
        }
        let reset = |confirm: &str| {
            CallToolRequestParams::new("reset_graph")
                .with_arguments(json!({"confirm":confirm}).as_object().unwrap().clone())
        };
        assert_eq!(client.call_tool(reset("no")).await?.is_error, Some(true));
        assert_eq!(calls.load(Ordering::Relaxed), 0);
        assert_ne!(
            client.call_tool(reset("RESET GRAPH")).await?.is_error,
            Some(true)
        );
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        client.cancel().await?;
        task.await??;
        mock.abort();
        Ok(())
    }

    #[tokio::test]
    async fn serves_mcp_over_streamable_http_url() -> anyhow::Result<()> {
        use rmcp::transport::{
            streamable_http_client::StreamableHttpClientTransportConfig,
            StreamableHttpClientTransport,
        };

        let ct = tokio_util::sync::CancellationToken::new();
        let server = Jetgraph::from_env()?;
        let router = super::build_http_router(server, ct.child_token());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;

        let server_task = tokio::spawn({
            let ct = ct.clone();
            async move {
                let _ = axum::serve(listener, router)
                    .with_graceful_shutdown(async move { ct.cancelled_owned().await })
                    .await;
            }
        });

        let health: serde_json::Value = reqwest::get(format!("http://{addr}/health"))
            .await?
            .json()
            .await?;
        assert_eq!(health.get("status").and_then(|v| v.as_str()), Some("ok"));
        assert_eq!(
            health.get("mcp_path").and_then(|v| v.as_str()),
            Some("/mcp")
        );

        let transport = StreamableHttpClientTransport::from_config(
            StreamableHttpClientTransportConfig::with_uri(format!("http://{addr}/mcp")),
        );
        let client = NopClient.serve(transport).await?;
        let tools = client.list_tools(None::<PaginatedRequestParams>).await?;
        let names: Vec<&str> = tools.tools.iter().map(|tool| tool.name.as_ref()).collect();
        assert!(names.contains(&"get_schema"));
        assert!(names.contains(&"create_signal"));
        assert!(names.contains(&"create_segment"));

        client.cancel().await?;
        ct.cancel();
        let _ = server_task.await;
        Ok(())
    }

    #[tokio::test]
    async fn reads_the_live_schema_when_the_engine_is_up() -> anyhow::Result<()> {
        if std::env::var("JETGRAPH_LIVE").ok().as_deref() != Some("1") {
            return Ok(());
        }
        let server = Jetgraph::from_env()?;
        let result = server.get_schema().await;
        let text = result
            .content
            .first()
            .and_then(|block| block.as_text())
            .map(|text| text.text.clone())
            .unwrap_or_default();
        assert!(result.is_error != Some(true), "get_schema failed: {text}");
        let body: serde_json::Value = serde_json::from_str(&text)?;
        assert!(body.get("node_types").is_some());
        assert!(body.get("edge_types").is_some());
        Ok(())
    }
}
