//! Opt-in graph administration, shared by the standalone and embedded MCP servers.
use super::{tool_err, tool_ok, value_type_label, McpHost};
use jetgraph_client::{
    schema::schema_proto::{ActivityBitmapConfig, CompactEdgeTypeSpec, CompactFieldSchema},
    Client, GetSchemaResult, NodeRef, PropertyEntry, PropertyValue, TransactionEdge,
    TransactionNode, TransactionNodeRef, ValueType,
};
use rmcp::{
    handler::server::{router::tool::ToolRouter, wrapper::Parameters},
    model::CallToolResult,
    schemars, tool, tool_router,
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};

pub(super) fn enabled() -> bool {
    std::env::var("JETGRAPH_MCP_ENABLE_ADMIN").as_deref() == Ok("true")
}

pub(super) fn router(enable_admin: bool) -> ToolRouter<McpHost> {
    let mut tools = McpHost::tool_router();
    if enable_admin {
        tools += McpHost::admin_router();
    }
    tools
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct ResetArgs {
    /// Must be exactly "RESET GRAPH". Obtain explicit user approval first.
    confirm: String,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "lowercase")]
enum IdKind {
    Numeric,
    String,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
struct NodeType {
    name: String,
    /// Choose string to preserve leading zeros or non-numeric IDs.
    external_id: IdKind,
    #[serde(default)]
    description: String,
    #[serde(default)]
    business_meaning: String,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
struct EdgeType {
    name: String,
    from: String,
    to: String,
    #[serde(default)]
    state_ttl_secs: u64,
    #[serde(default)]
    minimal_payload: bool,
    #[serde(default)]
    symmetric: bool,
    #[serde(default)]
    forward_only: bool,
    #[serde(default)]
    bool_property: String,
    activity_tick_secs: Option<u64>,
    tracked_property: Option<String>,
    /// Seven increasing thresholds; required with tracked_property.
    bin_boundaries: Option<[f32; 7]>,
    #[serde(default)]
    description: String,
    #[serde(default)]
    business_meaning: String,
}

impl EdgeType {
    fn into_spec(self) -> Result<CompactEdgeTypeSpec, String> {
        if self.symmetric && (self.from != self.to || self.forward_only) {
            return Err(format!(
                "{}: symmetric requires equal endpoints and an inverse index",
                self.name
            ));
        }
        if self.minimal_payload
            && (self.tracked_property.is_some()
                || !self.bool_property.is_empty()
                || self.activity_tick_secs.is_some())
        {
            return Err(format!(
                "{}: static edges have no bins, flag or activity bitmap",
                self.name
            ));
        }
        let field_schema = match (self.tracked_property, self.bin_boundaries) {
            (None, None) => None,
            (Some(name), Some(bins))
                if !name.trim().is_empty()
                    && bins.iter().all(|b| b.is_finite())
                    && bins.windows(2).all(|w| w[0] < w[1]) =>
            {
                Some(CompactFieldSchema {
                    tracked_property: name,
                    bin_boundaries: bins.to_vec(),
                })
            }
            _ => {
                return Err(format!(
                    "{}: provide tracked_property and seven increasing bin_boundaries together",
                    self.name
                ))
            }
        };
        Ok(CompactEdgeTypeSpec {
            name: self.name,
            from_node_type: self.from,
            to_node_type: self.to,
            state_ttl_secs: self.state_ttl_secs,
            minimal_payload: self.minimal_payload,
            symmetric: self.symmetric,
            forward_only: self.forward_only,
            bool_property: self.bool_property,
            activity_bitmap: self
                .activity_tick_secs
                .map(|tick_size_secs| ActivityBitmapConfig {
                    tick_size_secs,
                    align_with_histogram_unit: false,
                }),
            field_schema,
            description: self.description,
            business_meaning: self.business_meaning,
            ..Default::default()
        })
    }
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "lowercase")]
enum PropertyKind {
    Int,
    Float,
    Timestamp,
    String,
    Bool,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
struct Property {
    name: String,
    owner_type_name: String,
    owner_is_node: bool,
    value_type: PropertyKind,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct SchemaArgs {
    #[serde(default)]
    node_types: Vec<NodeType>,
    #[serde(default)]
    edge_types: Vec<EdgeType>,
    #[serde(default)]
    properties: Vec<Property>,
}

async fn register(graph: &Client, args: SchemaArgs) -> Result<Value, String> {
    let mut client = graph.schema();
    let count = args.node_types.len() + args.edge_types.len() + args.properties.len();
    if !(1..=256).contains(&count) {
        return Err("Provide 1–256 schema definitions per call".into());
    }
    // Check references before the first RPC that can change the schema.
    let current = client.get_schema().await.map_err(|e| e.to_string())?;
    let mut nodes: HashSet<_> = current.node_types.iter().map(|n| n.name.as_str()).collect();
    for node in &args.node_types {
        if node.name.trim().is_empty() || !nodes.insert(&node.name) {
            return Err(format!("Empty or existing node type: {}", node.name));
        }
    }
    let specs = args
        .edge_types
        .into_iter()
        .map(EdgeType::into_spec)
        .collect::<Result<Vec<_>, _>>()?;
    let mut edges: HashSet<_> = current.edge_types.iter().map(|e| e.name.as_str()).collect();
    for edge in &specs {
        if edge.name.trim().is_empty() || !edges.insert(&edge.name) {
            return Err(format!("Empty or existing edge type: {}", edge.name));
        }
        if !nodes.contains(edge.from_node_type.as_str())
            || !nodes.contains(edge.to_node_type.as_str())
        {
            return Err(format!("{}: unknown endpoint type", edge.name));
        }
    }
    let mut props: HashSet<_> = current
        .properties
        .iter()
        .map(|p| (p.owner_is_node, p.owner_type_name.as_str(), p.name.as_str()))
        .collect();
    for p in &args.properties {
        let owners = if p.owner_is_node { &nodes } else { &edges };
        if !owners.contains(p.owner_type_name.as_str())
            || p.name.trim().is_empty()
            || !props.insert((p.owner_is_node, &p.owner_type_name, &p.name))
        {
            return Err(format!(
                "Unknown owner or empty/duplicate property: {}.{}",
                p.owner_type_name, p.name
            ));
        }
    }
    let failed = |name: &str, e: jetgraph_client::ClientError| {
        format!("Registration failed for {name}: {e}. Earlier changes may persist; inspect get_schema before retrying.")
    };
    for n in args.node_types {
        client
            .register_node_type_with_notes(
                &n.name,
                matches!(n.external_id, IdKind::Numeric),
                &n.description,
                &n.business_meaning,
            )
            .await
            .map_err(|e| failed(&n.name, e))?;
    }
    for spec in specs {
        let name = spec.name.clone();
        client
            .register_compact_edge_type_spec(spec)
            .await
            .map_err(|e| failed(&name, e))?;
    }
    for p in args.properties {
        let kind = match p.value_type {
            PropertyKind::Int => ValueType::Int,
            PropertyKind::Float => ValueType::Float,
            PropertyKind::Timestamp => ValueType::Timestamp,
            PropertyKind::String => ValueType::String,
            PropertyKind::Bool => ValueType::Bool,
        };
        client
            .register_property(&p.name, &p.owner_type_name, p.owner_is_node, kind)
            .await
            .map_err(|e| failed(&p.name, e))?;
    }
    Ok(json!({"registered": count, "next": "finalize_schema"}))
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
struct Node {
    node_type: String,
    external_id: String,
    /// Registered node property names mapped to JSON scalars. Timestamps are integers.
    #[serde(default)]
    properties: HashMap<String, Value>,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
struct Edge {
    edge_type: String,
    /// Source external ID; type is inferred from the edge schema.
    src_id: String,
    /// Destination external ID.
    dst_id: String,
    numeric_value: Option<f32>,
    event_ts_secs: Option<u32>,
    bool_property_value: Option<bool>,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct NodesArgs {
    nodes: Vec<Node>,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct EdgesArgs {
    edges: Vec<Edge>,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct DataArgs {
    #[serde(default)]
    nodes: Vec<Node>,
    #[serde(default)]
    edges: Vec<Edge>,
}

fn property(
    schema: &GetSchemaResult,
    owner: &str,
    name: String,
    raw: Value,
) -> Result<PropertyEntry, String> {
    let kind = schema
        .properties
        .iter()
        .find(|p| p.owner_is_node && p.owner_type_name == owner && p.name == name)
        .ok_or_else(|| format!("Unknown property {owner}.{name}"))?
        .value_type;
    let value = match kind {
        ValueType::Int => raw.as_i64().map(PropertyValue::Int),
        ValueType::Float => raw.as_f64().map(PropertyValue::Float),
        ValueType::Timestamp => raw.as_i64().map(PropertyValue::Timestamp),
        ValueType::String => raw.as_str().map(|s| PropertyValue::String(s.to_owned())),
        ValueType::Bool => raw.as_bool().map(PropertyValue::Bool),
    }
    .ok_or_else(|| format!("{owner}.{name} expects {}", value_type_label(kind)))?;
    Ok(PropertyEntry { name, value })
}

async fn ingest(graph: &Client, args: DataArgs) -> Result<Value, String> {
    if !(1..=1000).contains(&(args.nodes.len() + args.edges.len())) {
        return Err("Provide 1–1000 total nodes and edges per call".into());
    }
    let schema = graph
        .schema()
        .get_schema()
        .await
        .map_err(|e| e.to_string())?;
    let check_id = |ty: &str, id: &str| {
        let kind = schema
            .node_types
            .iter()
            .find(|n| n.name == ty)
            .ok_or_else(|| format!("Unknown node type {ty}"))?;
        if id.trim().is_empty() || (kind.numeric_ids && id.parse::<u64>().is_err()) {
            return Err(format!("Invalid external ID for {ty}"));
        }
        Ok(())
    };
    let mut nodes = Vec::with_capacity(args.nodes.len());
    for (i, node) in args.nodes.into_iter().enumerate() {
        check_id(&node.node_type, &node.external_id).map_err(|e| format!("nodes[{i}]: {e}"))?;
        let props = node
            .properties
            .into_iter()
            .map(|(k, v)| property(&schema, &node.node_type, k, v))
            .collect::<Result<_, _>>()
            .map_err(|e| format!("nodes[{i}]: {e}"))?;
        nodes.push(TransactionNode::new(node.node_type, node.external_id).with_properties(props));
    }
    let mut edges = Vec::with_capacity(args.edges.len());
    for (i, edge) in args.edges.into_iter().enumerate() {
        let ty = schema
            .edge_types
            .iter()
            .find(|t| t.name == edge.edge_type)
            .ok_or_else(|| format!("edges[{i}]: unknown edge type {}", edge.edge_type))?;
        let endpoint = |name: &str, id: &str| {
            check_id(name, id).map_err(|e| format!("edges[{i}]: {e}"))?;
            Ok::<_, String>(TransactionNodeRef::node(NodeRef::external(name, id)))
        };
        if edge.bool_property_value.is_some() && ty.bool_property.is_none() {
            return Err(format!("edges[{i}]: no bool_property registered"));
        }
        if edge.numeric_value.is_some_and(|v| !v.is_finite()) {
            return Err(format!("edges[{i}]: invalid numeric_value"));
        }
        let mut tx = TransactionEdge::new(
            edge.edge_type,
            endpoint(&ty.from_node_type, &edge.src_id)?,
            endpoint(&ty.to_node_type, &edge.dst_id)?,
        );
        tx.numeric_value = edge.numeric_value;
        tx.event_ts_secs = edge.event_ts_secs;
        tx.bool_property_value = edge.bool_property_value;
        edges.push(tx);
    }
    let r = graph
        .ingest_transaction(None, &nodes, &edges)
        .await
        .map_err(|e| {
            format!("Ingest failed: {e}. Verify state before retrying; edge events can accumulate.")
        })?;
    let mut errors = Vec::new();
    let mut warnings = Vec::new();
    for node in r.node_results {
        if let Some(error) = node.error {
            errors.push(json!({"node_index":node.index, "error":error}));
        }
    }
    for edge in r.edge_results {
        if let Some(error) = edge.error {
            errors.push(json!({"edge_index":edge.index, "error":error}));
        }
        if let Some(warning) = edge.warning {
            warnings.push(json!({"edge_index":edge.index, "warning":warning}));
        }
    }
    let summary = json!({
        "nodes_created":r.nodes_created, "nodes_existing":r.nodes_existing, "node_errors":r.node_errors,
        "edges_created":r.edges_created, "edges_updated":r.edges_updated, "edge_errors":r.edge_errors,
        "errors":errors, "warnings":warnings
    });
    if r.node_errors > 0 || r.edge_errors > 0 {
        return Err(summary.to_string());
    }
    Ok(summary)
}

#[tool_router(router = admin_router)]
impl McpHost {
    #[tool(
        description = "DESTRUCTIVE: erase the entire graph, schema and persistent snapshots. Only after explicit user approval; never required for additive changes. Requires engine admin reset permission.",
        annotations(
            read_only_hint = false,
            destructive_hint = true,
            idempotent_hint = false
        )
    )]
    pub(super) async fn reset_graph(
        &self,
        Parameters(args): Parameters<ResetArgs>,
    ) -> CallToolResult {
        if args.confirm != "RESET GRAPH" {
            return tool_err("Reset cancelled: explicit confirmation required");
        }
        self.perform_reset().await.map_or_else(tool_err, tool_ok)
    }

    #[tool(
        description = "Register 1–256 NEW node types, edge types and properties in that order. Not atomic. Inspect get_schema first; call finalize_schema before loading data."
    )]
    pub(super) async fn create_schema(
        &self,
        Parameters(args): Parameters<SchemaArgs>,
    ) -> CallToolResult {
        register(&self.graph, args)
            .await
            .map_or_else(tool_err, tool_ok)
    }

    #[tool(
        description = "Finalize the registered schema before ingest. Returns the schema version."
    )]
    pub(super) async fn finalize_schema(&self) -> CallToolResult {
        match self.graph.schema().finalize().await {
            Ok(version) => tool_ok(json!({"schema_version":version})),
            Err(e) => tool_err(e.to_string()),
        }
    }

    #[tool(
        description = "Ensure 1–1000 nodes by external ID. Existing nodes are not updated. Best effort; check row errors."
    )]
    pub(super) async fn load_nodes(
        &self,
        Parameters(args): Parameters<NodesArgs>,
    ) -> CallToolResult {
        ingest(
            &self.graph,
            DataArgs {
                nodes: args.nodes,
                edges: vec![],
            },
        )
        .await
        .map_or_else(tool_err, tool_ok)
    }

    #[tool(
        description = "Upsert 1–1000 edge events between existing nodes. Check errors and warnings: an unresolved endpoint can still result in a written edge. Do not replay successful events."
    )]
    pub(super) async fn load_edges(
        &self,
        Parameters(args): Parameters<EdgesArgs>,
    ) -> CallToolResult {
        ingest(
            &self.graph,
            DataArgs {
                nodes: vec![],
                edges: args.edges,
            },
        )
        .await
        .map_or_else(tool_err, tool_ok)
    }

    #[tool(
        description = "Bulk ingest an inline JSON dataset (1–1000 rows total). Ensures nodes then upserts edge events in one best-effort request. Check zero-based row errors; never retry successful events."
    )]
    pub(super) async fn load_data(&self, Parameters(args): Parameters<DataArgs>) -> CallToolResult {
        ingest(&self.graph, args)
            .await
            .map_or_else(tool_err, tool_ok)
    }
}
