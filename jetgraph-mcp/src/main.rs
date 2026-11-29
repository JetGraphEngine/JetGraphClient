//! JetGraph investigation MCP server.
//!
//! Cursor, or any other MCP host, is the agent. This process only runs tools
//! against the engine and the segment evaluator.

mod guard;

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
            tool_router: Self::tool_router(),
            prompt_router: Self::prompt_router(),
        })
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
    /// Trailing hours. Set this or window_days, not both.
    #[serde(default)]
    window_hours: u32,
    /// Trailing days. Set this or window_hours, not both.
    #[serde(default)]
    window_days: u32,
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
        tool_ok(json!({
            "schema_version": schema.schema_version,
            "max_result_bytes": schema.max_result_bytes,
            "node_types": node_types,
            "edge_types": edge_types,
            "feature_schemas": feature_schemas,
            "transaction_profiles": profiles,
        }))
    }

    #[tool(
        description = "One page of neighbors on one edge type. Returns ids and created_at_us (epoch MICROseconds) only: no pair payload (tx_count, approx_sum, bins) and no recency ordering, so use cypher_read for payloads. Pass direction 'in' when starting from the edge type's 'to' node. Use next_cursor to continue. Maximum 100."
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
                            "created_at_us": edge.created_at_us,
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

    #[tool(description = "How many distinct counterparties a node has on one edge type (pairs, not events: use cypher_read sum(r.tx_count) for events). For multiple edge types or comparing up to 100 nodes in one call, use cypher_read with degree(n, 'EDGE', 'out'|'in'|'both'). When approximate is true, report the count as about N. Counts only live pairs, so expired pairs (state_ttl_secs) are not included.")]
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
        match self
            .graph
            .get_edge_state(&args.edge_type, src, dst, None, windows)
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
        description = "Histogram totals for one source ('from') node on one edge type, across all its counterparties: total_events (a count, never a value sum), bin_counts (8 value buckets from bin_boundaries) and window_covered_secs. Pass window_hours (<= hourly_slots) OR window_days (<= daily_slots), and the same window for every node in a comparison. Zero on a 'to'-only node does not mean no activity. Each bin per slot saturates at 255, so very busy windows are lower bounds. Compare rates, not raw totals, when windows differ."
    )]
    async fn get_histogram(&self, Parameters(args): Parameters<HistogramArgs>) -> CallToolResult {
        if (args.window_hours == 0 && args.window_days == 0)
            || (args.window_hours > 0 && args.window_days > 0)
        {
            return tool_err("set exactly one of window_hours or window_days");
        }
        if args.window_hours > 24 * 60 || args.window_days > 365 {
            return tool_err("window_hours must be at most 1440 and window_days at most 365");
        }
        let node = match node_ref(&args.node_type, &args.external_id) {
            Ok(node) => node,
            Err(error) => return tool_err(error),
        };
        let mut features = self.graph.features();
        match features
            .query_node_histogram(node, &args.edge_type, args.window_hours, args.window_days)
            .await
        {
            Ok(result) => tool_ok(json!({
                "edge_type": args.edge_type,
                "window_hours": args.window_hours,
                "window_days": args.window_days,
                "total_events": result.total_events,
                "bin_counts": result.total_counts,
                "window_covered_secs": result.window_covered_secs,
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
        description = "Customers or other nodes that share neighbors with this node on the given edge types. The score is weighted overlap. This call does not write SIMILAR_TO edges. k is at most 25."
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
        description = "One read-only Cypher statement for a pattern the other tools do not express. CREATE, MERGE, DELETE, SET, REMOVE, and DROP are rejected. LIMIT above 100 is rejected; a missing LIMIT becomes 100. Use degree(n, 'EDGE', 'out'|'in'|'both') for O(1) multi-edge or funnel pair counts across nodes without scanning edges; never chain independent OPTIONAL MATCH fan-outs on a hub (bind (e, h) once, then OPTIONAL MATCH (e)-[r2:EDGE2]->(h)); and for unanchored rankings keep RETURN <key>, <agg> ORDER BY <agg> DESC LIMIT k in one single block (never stage an unanchored aggregation before WITH)."
    )]
    async fn cypher_read(&self, Parameters(args): Parameters<CypherArgs>) -> CallToolResult {
        let query = match guard::prepare_cypher(&args.query) {
            Ok(query) => query,
            Err(error) => return tool_err(error),
        };
        let parameters = if args.parameters.is_null() {
            json!({})
        } else if args.parameters.is_object() {
            args.parameters
        } else {
            return tool_err("parameters must be an object");
        };
        match self.run_cypher(&query, &parameters).await {
            Ok(body) => tool_ok(json!({
                "query": query,
                "columns": body.get("columns").cloned().unwrap_or(Value::Null),
                "rows": body.get("rows").cloned().unwrap_or(Value::Null),
                "elapsed_us": body.get("elapsed_us").cloned().unwrap_or(Value::Null),
                "truncated": body.get("truncated").cloned().unwrap_or(Value::Bool(false)),
            })),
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
            "created_at_us",
            "ANALYSIS PLAYBOOK",
            "HOW TO REPORT",
            "MemoryLimitExceeded",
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
        let server = Jetgraph::from_env()?;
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
        for required in [
            "get_schema",
            "get_neighbors",
            "get_neighbor_count",
            "get_last_neighbor",
            "get_edge_state",
            "get_histogram",
            "get_feature_vector",
            "find_similar",
            "cypher_read",
            "list_signals",
            "list_segments",
            "create_signal",
            "create_segment",
            "list_segment_members",
        ] {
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
