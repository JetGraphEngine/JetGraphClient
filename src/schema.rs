//! Schema service client: register types, finalize.

use crate::ClientError;
use tonic::transport::Channel;

pub mod schema_proto {
    tonic::include_proto!("schema");
}

use schema_proto::schema_service_client::SchemaServiceClient;

#[derive(Clone)]
pub struct SchemaClient {
    client: SchemaServiceClient<Channel>,
}

impl SchemaClient {
    pub(crate) fn new(channel: Channel) -> Self {
        Self {
            client: SchemaServiceClient::new(channel),
        }
    }

    /// Register a node type with the given name and external ID kind.
    ///
    /// `numeric` (default): external IDs are stored as `u64`. Saves ~28 B/node vs `string`.
    /// Use `numeric` when all external IDs for this type are pure integers.
    ///
    /// `string`: external IDs are stored as `Arc<str>`. Use when IDs contain non-numeric chars.
    ///
    /// The kind is **frozen at registration** — changing it after nodes are written corrupts NodeIds.
    pub async fn register_node_type(
        &mut self,
        name: &str,
        numeric_ids: bool,
    ) -> Result<u32, ClientError> {
        self.register_node_type_with_notes(name, numeric_ids, "", "")
            .await
    }

    /// Register a node type together with its description and business meaning.
    ///
    /// Empty notes are not stored. Later edits use the same fields on [`Self::get_schema`].
    pub async fn register_node_type_with_notes(
        &mut self,
        name: &str,
        numeric_ids: bool,
        description: &str,
        business_meaning: &str,
    ) -> Result<u32, ClientError> {
        let ext_id_kind = if numeric_ids {
            schema_proto::ExternalIdKind::Numeric as i32
        } else {
            schema_proto::ExternalIdKind::String as i32
        };
        let req = schema_proto::NodeTypeSpec {
            name: name.to_string(),
            ext_id_kind,
            description: description.to_string(),
            business_meaning: business_meaning.to_string(),
        };
        let r = self
            .client
            .register_node_type(req)
            .await
            .map_err(ClientError::from)?;
        Ok(r.into_inner().node_type_id)
    }

    /// Register a compact edge type. Activity bitmap is mandatory; pass tick_size_secs (e.g. 3600).
    ///
    /// `bool_property_name`: optional name for the single boolean property stored in bit 63 of
    /// the activity flags field. Pass `None` (or `Some("")`) for no boolean property. Cannot be
    /// combined with static edge types (`minimal_payload = true`).
    ///
    /// `symmetric`: when true, edges are undirected — upserts normalize to (min,max) and
    /// neighbor queries return out ∪ in. Requires `from_node_type == to_node_type`.
    pub async fn register_compact_edge_type(
        &mut self,
        name: &str,
        from_node_type: &str,
        to_node_type: &str,
        state_ttl_secs: u64,
        bin_boundaries: Vec<f32>,
        tracked_property: &str,
        activity_tick_size_secs: u64,
        bool_property_name: Option<&str>,
        symmetric: bool,
    ) -> Result<u32, ClientError> {
        self.register_compact_edge_type_with_notes(
            name,
            from_node_type,
            to_node_type,
            state_ttl_secs,
            bin_boundaries,
            tracked_property,
            activity_tick_size_secs,
            bool_property_name,
            symmetric,
            "",
            "",
        )
        .await
    }

    /// Register a compact edge type together with its description and business meaning.
    #[allow(clippy::too_many_arguments)]
    pub async fn register_compact_edge_type_with_notes(
        &mut self,
        name: &str,
        from_node_type: &str,
        to_node_type: &str,
        state_ttl_secs: u64,
        bin_boundaries: Vec<f32>,
        tracked_property: &str,
        activity_tick_size_secs: u64,
        bool_property_name: Option<&str>,
        symmetric: bool,
        description: &str,
        business_meaning: &str,
    ) -> Result<u32, ClientError> {
        let field_schema = if !bin_boundaries.is_empty() {
            Some(schema_proto::CompactFieldSchema {
                bin_boundaries,
                tracked_property: tracked_property.to_string(),
            })
        } else {
            None
        };
        let node_histogram = if field_schema.is_some() {
            Some(schema_proto::NodeHistogramConfig {
                enabled_for_src: true,
                enabled_for_dst: true,
                hourly_slots: 48,
                daily_slots: 30,
                fine_tier: Some(schema_proto::HistogramTierConfig {
                    unit: schema_proto::HistogramUnit::Hour as i32,
                    slots: 48,
                    max_range_secs: 48 * 3_600,
                }),
                coarse_tier: Some(schema_proto::HistogramTierConfig {
                    unit: schema_proto::HistogramUnit::Day as i32,
                    slots: 30,
                    max_range_secs: 30 * 86_400,
                }),
                counter_width: schema_proto::HistogramCounterWidth::U16 as i32,
            })
        } else {
            None
        };
        let req = schema_proto::CompactEdgeTypeSpec {
            name: name.to_string(),
            from_node_type: from_node_type.to_string(),
            to_node_type: to_node_type.to_string(),
            state_ttl_secs,
            field_schema,
            node_histogram,
            activity_bitmap: Some(schema_proto::ActivityBitmapConfig {
                tick_size_secs: activity_tick_size_secs,
                align_with_histogram_unit: false,
            }),
            minimal_payload: false,
            bool_property: bool_property_name.unwrap_or("").to_string(),
            symmetric,
            description: description.to_string(),
            business_meaning: business_meaning.to_string(),
            forward_only: false,
        };
        self.register_compact_edge_type_spec(req).await
    }

    /// Register a compact edge type with an explicit selectable-granularity
    /// [`EdgeHistogramConfig`] (e.g. `EdgeHistogramConfig::weekly_1y()` or
    /// `EdgeHistogramConfig::monthly_10y()`).
    #[allow(clippy::too_many_arguments)]
    pub async fn register_compact_edge_type_with_histogram(
        &mut self,
        name: &str,
        from_node_type: &str,
        to_node_type: &str,
        state_ttl_secs: u64,
        bin_boundaries: Vec<f32>,
        tracked_property: &str,
        histogram: Option<EdgeHistogramConfig>,
        activity_tick_size_secs: u64,
        align_activity_with_histogram_unit: bool,
        bool_property_name: Option<&str>,
        symmetric: bool,
        forward_only: bool,
    ) -> Result<u32, ClientError> {
        let field_schema = if !bin_boundaries.is_empty() {
            Some(schema_proto::CompactFieldSchema {
                bin_boundaries,
                tracked_property: tracked_property.to_string(),
            })
        } else {
            None
        };
        let req = schema_proto::CompactEdgeTypeSpec {
            name: name.to_string(),
            from_node_type: from_node_type.to_string(),
            to_node_type: to_node_type.to_string(),
            state_ttl_secs,
            field_schema,
            node_histogram: histogram.map(|h| h.to_proto()),
            activity_bitmap: Some(schema_proto::ActivityBitmapConfig {
                tick_size_secs: activity_tick_size_secs,
                align_with_histogram_unit: align_activity_with_histogram_unit,
            }),
            minimal_payload: false,
            bool_property: bool_property_name.unwrap_or("").to_string(),
            symmetric,
            description: String::new(),
            business_meaning: String::new(),
            forward_only,
        };
        self.register_compact_edge_type_spec(req).await
    }

    /// Register a compact edge type directly from a [`schema_proto::CompactEdgeTypeSpec`]
    /// (for advanced options such as `forward_only = true` or custom histogram settings).
    pub async fn register_compact_edge_type_spec(
        &mut self,
        spec: schema_proto::CompactEdgeTypeSpec,
    ) -> Result<u32, ClientError> {
        let r = self
            .client
            .register_compact_edge_type(spec)
            .await
            .map_err(ClientError::from)?;
        Ok(r.into_inner().edge_type_id)
    }

    /// Register a property.
    pub async fn register_property(
        &mut self,
        name: &str,
        owner_type_name: &str,
        owner_is_node: bool,
        value_type: schema_proto::ValueType,
    ) -> Result<u32, ClientError> {
        let req = schema_proto::PropertySpec {
            name: name.to_string(),
            owner_type_name: owner_type_name.to_string(),
            owner_is_node,
            value_type: value_type.into(),
        };
        let r = self
            .client
            .register_property(req)
            .await
            .map_err(ClientError::from)?;
        Ok(r.into_inner().property_id)
    }

    /// Register a static (minimal) edge type for computed edges (e.g. SIMILAR_TO).
    ///
    /// Uses the 8-byte `StaticEdgePayload` (value + last_seen only). No activity bitmap,
    /// no bins, no tx_count. Ideal for similarity scores or any float-tagged relationship.
    /// Register with `state_ttl_secs > 0` for automatic TTL-based expiry.
    ///
    /// `symmetric`: when true, edges are undirected — upserts normalize to (min,max) and
    /// neighbor queries return out ∪ in. Requires `from_node_type == to_node_type`.
    pub async fn register_static_edge_type(
        &mut self,
        name: &str,
        from_node_type: &str,
        to_node_type: &str,
        state_ttl_secs: u64,
        symmetric: bool,
    ) -> Result<u32, ClientError> {
        self.register_static_edge_type_with_notes(
            name,
            from_node_type,
            to_node_type,
            state_ttl_secs,
            symmetric,
            "",
            "",
        )
        .await
    }

    /// Register a static edge type together with its description and business meaning.
    pub async fn register_static_edge_type_with_notes(
        &mut self,
        name: &str,
        from_node_type: &str,
        to_node_type: &str,
        state_ttl_secs: u64,
        symmetric: bool,
        description: &str,
        business_meaning: &str,
    ) -> Result<u32, ClientError> {
        let req = schema_proto::CompactEdgeTypeSpec {
            name: name.to_string(),
            from_node_type: from_node_type.to_string(),
            to_node_type: to_node_type.to_string(),
            state_ttl_secs,
            field_schema: None,
            node_histogram: None,
            activity_bitmap: Some(schema_proto::ActivityBitmapConfig {
                tick_size_secs: 3600,
                align_with_histogram_unit: false,
            }),
            minimal_payload: true,
            bool_property: String::new(), // static edge types cannot have a bool property
            symmetric,
            description: description.to_string(),
            business_meaning: business_meaning.to_string(),
            forward_only: false,
        };
        let r = self
            .client
            .register_compact_edge_type(req)
            .await
            .map_err(ClientError::from)?;
        Ok(r.into_inner().edge_type_id)
    }

    /// Remove an edge type from the engine schema and drop **all** stored edges of that type.
    ///
    /// This is a destructive, irreversible operation. Use it to clean up transition edge
    /// types created by the pattern miner when deleting a rule, or to reclaim memory from
    /// an edge type that is no longer needed.
    ///
    /// Returns `(edge_type_id, pairs_dropped)` on success.
    /// Returns an error if `name` is not found in the live schema.
    pub async fn remove_edge_type(
        &mut self,
        name: &str,
    ) -> Result<RemoveEdgeTypeResult, ClientError> {
        let req = schema_proto::RemoveEdgeTypeRequest {
            name: name.to_string(),
            require_empty: false,
        };
        let r = self
            .client
            .remove_edge_type(req)
            .await
            .map_err(ClientError::from)?;
        let inner = r.into_inner();
        Ok(RemoveEdgeTypeResult {
            edge_type_id: inner.edge_type_id,
            pairs_dropped: inner.pairs_dropped,
        })
    }

    /// Remove an edge type only when it currently stores zero edge pairs.
    pub async fn remove_edge_type_if_empty(
        &mut self,
        name: &str,
    ) -> Result<u32, ClientError> {
        let req = schema_proto::RemoveEdgeTypeRequest {
            name: name.to_string(),
            require_empty: true,
        };
        let r = self
            .client
            .remove_edge_type(req)
            .await
            .map_err(ClientError::from)?;
        Ok(r.into_inner().edge_type_id)
    }

    /// Remove an empty node type from the schema (fails if nodes or referencing edges/features exist).
    pub async fn remove_node_type(&mut self, name: &str) -> Result<u32, ClientError> {
        let req = schema_proto::RemoveNodeTypeRequest {
            name: name.to_string(),
        };
        let r = self
            .client
            .remove_node_type(req)
            .await
            .map_err(ClientError::from)?;
        Ok(r.into_inner().node_type_id)
    }

    /// Remove an empty property from a node or edge type.
    pub async fn remove_property(
        &mut self,
        owner_type_name: &str,
        owner_is_node: bool,
        name: &str,
    ) -> Result<u32, ClientError> {
        let req = schema_proto::RemovePropertyRequest {
            name: name.to_string(),
            owner_type_name: owner_type_name.to_string(),
            owner_is_node,
        };
        let r = self
            .client
            .remove_property(req)
            .await
            .map_err(ClientError::from)?;
        Ok(r.into_inner().property_id)
    }

    /// Query current memory usage across nodes, edges, histograms, and runtime overhead.
    pub async fn get_memory_usage(&mut self) -> Result<MemoryUsage, ClientError> {
        let req = schema_proto::GetMemoryUsageRequest {};
        let r = self
            .client
            .get_memory_usage(req)
            .await
            .map_err(ClientError::from)?;
        let inner = r.into_inner();
        let est = inner.estimate.unwrap_or_default();
        Ok(MemoryUsage {
            total_bytes: est.total_bytes,
            nodes_bytes: est.nodes_bytes,
            compact_store_bytes: est.compact_store_bytes,
            histogram_bytes: est.histogram_bytes,
            runtime_bytes: est.runtime_bytes,
            feature_bytes: est.feature_bytes,
            breakdown_text: est.breakdown_text,
            node_count: inner.node_count,
            compact_pair_count: inner.compact_pair_count,
        })
    }

    /// Register or replace the versioned deterministic 32D schema for one node
    /// type.
    pub async fn register_node_feature_schema(
        &mut self,
        spec: schema_proto::NodeFeatureSchemaSpec,
    ) -> Result<u32, ClientError> {
        let response = self
            .client
            .register_node_feature_schema(spec)
            .await
            .map_err(ClientError::from)?;
        Ok(response.into_inner().version)
    }

    /// Register a named transaction feature profile and logistic model.
    ///
    /// Use [`Self::register_transaction_feature_profile_checked`] when the
    /// caller should see advisory warnings about saturating weights.
    pub async fn register_transaction_feature_profile(
        &mut self,
        spec: schema_proto::TransactionFeatureProfileSpec,
    ) -> Result<u32, ClientError> {
        self.register_transaction_feature_profile_checked(spec)
            .await
            .map(|(version, _)| version)
    }

    /// Register a profile and return its version together with any advisory
    /// warnings. Registration succeeded either way; a warning means these
    /// weights would leave the risk score saturated and unable to rank cases.
    pub async fn register_transaction_feature_profile_checked(
        &mut self,
        spec: schema_proto::TransactionFeatureProfileSpec,
    ) -> Result<(u32, Vec<String>), ClientError> {
        let response = self
            .client
            .register_transaction_feature_profile(spec)
            .await
            .map_err(ClientError::from)?
            .into_inner();
        Ok((response.version, response.warnings))
    }

    /// Ask the engine which features are worth keeping for a node type.
    ///
    /// The returned schema is compile-legal, fitted to `budget` slots, and
    /// arrives disabled so the caller decides when it starts costing memory.
    /// `budget` of zero means the full 32.
    pub async fn suggest_node_feature_schema(
        &mut self,
        node_type: &str,
        role: schema_proto::NodeRole,
        budget: u32,
    ) -> Result<schema_proto::SuggestNodeFeatureSchemaResponse, ClientError> {
        self.client
            .suggest_node_feature_schema(schema_proto::SuggestNodeFeatureSchemaRequest {
                node_type: node_type.to_string(),
                role: role as i32,
                budget,
            })
            .await
            .map(|response| response.into_inner())
            .map_err(ClientError::from)
    }

    /// Ask the engine for a scoring profile over the enabled feature schemas of
    /// `node_types`. Weights are scaled so ordinary traffic ranks mid-range.
    pub async fn suggest_transaction_profile(
        &mut self,
        node_types: &[String],
        role: schema_proto::NodeRole,
    ) -> Result<Option<schema_proto::TransactionFeatureProfileSpec>, ClientError> {
        self.client
            .suggest_transaction_profile(schema_proto::SuggestTransactionProfileRequest {
                node_types: node_types.to_vec(),
                role: role as i32,
            })
            .await
            .map(|response| response.into_inner().profile)
            .map_err(ClientError::from)
    }

    pub async fn get_feature_configuration(
        &mut self,
    ) -> Result<schema_proto::GetFeatureConfigurationResponse, ClientError> {
        self.client
            .get_feature_configuration(schema_proto::GetFeatureConfigurationRequest {})
            .await
            .map(|response| response.into_inner())
            .map_err(ClientError::from)
    }

    /// Finalize the schema. Call after all types are registered.
    pub async fn finalize(&mut self) -> Result<u32, ClientError> {
        let req = schema_proto::FinalizeRequest {};
        let r = self
            .client
            .finalize_schema(req)
            .await
            .map_err(ClientError::from)?;
        Ok(r.into_inner().schema_version)
    }

    /// Get the current schema, including each type's description and business meaning.
    pub async fn get_schema(&mut self) -> Result<GetSchemaResult, ClientError> {
        let req = schema_proto::GetSchemaRequest {};
        let r = self
            .client
            .get_schema(req)
            .await
            .map_err(ClientError::from)?;
        let inner = r.into_inner();
        Ok(GetSchemaResult {
            schema_version: inner.schema_version,
            max_result_bytes: inner.max_result_bytes,
            node_feature_schemas: inner.node_feature_schemas,
            transaction_feature_profiles: inner.transaction_feature_profiles,
            properties: inner
                .properties
                .into_iter()
                .map(|p| PropertyInfo {
                    name: p.name,
                    owner_type_name: p.owner_type_name,
                    owner_is_node: p.owner_is_node,
                    value_type: schema_proto::ValueType::try_from(p.value_type)
                        .unwrap_or(schema_proto::ValueType::String),
                })
                .collect(),
            node_types: inner
                .node_types
                .into_iter()
                .map(|n| NodeTypeInfo {
                    id: n.id,
                    name: n.name,
                    numeric_ids: n.ext_id_kind != schema_proto::ExternalIdKind::String as i32,
                    description: n.description,
                    business_meaning: n.business_meaning,
                    node_count: n.node_count,
                })
                .collect(),
            edge_types: inner
                .edge_types
                .into_iter()
                .map(|e| {
                    let (bin_boundaries, tracked_property) = match e.field_schema {
                        Some(fs) => (
                            fs.bin_boundaries,
                            if fs.tracked_property.is_empty() {
                                None
                            } else {
                                Some(fs.tracked_property)
                            },
                        ),
                        None => (Vec::new(), None),
                    };
                    let node_histogram = e.node_histogram.map(|h| {
                        let fine_tier = h
                            .fine_tier
                            .as_ref()
                            .map(|t| {
                                HistogramTierConfig::new(
                                    HistogramUnit::from_proto(t.unit),
                                    t.slots,
                                )
                            })
                            .unwrap_or_else(|| {
                                HistogramTierConfig::new(
                                    HistogramUnit::Hour,
                                    if h.hourly_slots > 0 { h.hourly_slots } else { 24 },
                                )
                            });
                        let coarse_tier = h
                            .coarse_tier
                            .as_ref()
                            .map(|t| {
                                HistogramTierConfig::new(
                                    HistogramUnit::from_proto(t.unit),
                                    t.slots,
                                )
                            })
                            .unwrap_or_else(|| {
                                HistogramTierConfig::new(
                                    HistogramUnit::Day,
                                    if h.daily_slots > 0 { h.daily_slots } else { 7 },
                                )
                            });
                        let counter_width = HistogramCounterWidth::from_proto(h.counter_width);
                        EdgeHistogramInfo {
                            enabled_for_src: h.enabled_for_src,
                            enabled_for_dst: h.enabled_for_dst,
                            hourly_slots: h.hourly_slots,
                            daily_slots: h.daily_slots,
                            fine_tier,
                            coarse_tier,
                            counter_width,
                        }
                    });
                    let has_inverse = e.has_inverse.unwrap_or_else(|| {
                        !e.forward_only
                            && (!e.minimal_payload
                                || e.is_symmetric
                                || e.name.trim().eq_ignore_ascii_case("MEMBER_OF"))
                    });
                    EdgeTypeInfo {
                        id: e.id,
                        name: e.name,
                        from_node_type: e.from_node_type,
                        to_node_type: e.to_node_type,
                        state_ttl_secs: e.state_ttl_secs,
                        tick_size_secs: e.tick_size_secs,
                        bool_property: if e.bool_property.is_empty() {
                            None
                        } else {
                            Some(e.bool_property)
                        },
                        is_symmetric: e.is_symmetric,
                        forward_only: e.forward_only,
                        has_inverse,
                        description: e.description,
                        business_meaning: e.business_meaning,
                        minimal_payload: e.minimal_payload,
                        bin_boundaries,
                        tracked_property,
                        node_histogram,
                        pair_count: e.pair_count,
                        src_node_count: e.src_node_count,
                    }
                })
                .collect(),
        })
    }
}

#[derive(Debug, Clone)]
pub struct GetSchemaResult {
    pub schema_version: u32,
    pub max_result_bytes: u64,
    pub node_types: Vec<NodeTypeInfo>,
    pub edge_types: Vec<EdgeTypeInfo>,
    pub properties: Vec<PropertyInfo>,
    pub node_feature_schemas: Vec<schema_proto::NodeFeatureSchemaSpec>,
    pub transaction_feature_profiles: Vec<schema_proto::TransactionFeatureProfileSpec>,
}

#[derive(Debug, Clone)]
pub struct PropertyInfo {
    pub name: String,
    pub owner_type_name: String,
    pub owner_is_node: bool,
    pub value_type: schema_proto::ValueType,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HistogramUnit {
    Hour,
    Day,
    Week,
    Month30d,
}

impl HistogramUnit {
    pub const fn slot_secs(self) -> u32 {
        match self {
            Self::Hour => 3_600,
            Self::Day => 86_400,
            Self::Week => 604_800,
            Self::Month30d => 2_592_000,
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Hour => "hour",
            Self::Day => "day",
            Self::Week => "week",
            Self::Month30d => "month_30d",
        }
    }

    pub fn to_proto(self) -> i32 {
        match self {
            Self::Hour => schema_proto::HistogramUnit::Hour as i32,
            Self::Day => schema_proto::HistogramUnit::Day as i32,
            Self::Week => schema_proto::HistogramUnit::Week as i32,
            Self::Month30d => schema_proto::HistogramUnit::Month30d as i32,
        }
    }

    pub fn from_proto(raw: i32) -> Self {
        match schema_proto::HistogramUnit::try_from(raw) {
            Ok(schema_proto::HistogramUnit::Day) => Self::Day,
            Ok(schema_proto::HistogramUnit::Week) => Self::Week,
            Ok(schema_proto::HistogramUnit::Month30d) => Self::Month30d,
            _ => Self::Hour,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum HistogramCounterWidth {
    #[default]
    U8,
    U16,
}

impl HistogramCounterWidth {
    pub const fn bytes_per_slot(self) -> usize {
        match self {
            Self::U8 => 8,
            Self::U16 => 16,
        }
    }

    pub const fn max_per_bin(self) -> u32 {
        match self {
            Self::U8 => u8::MAX as u32,
            Self::U16 => u16::MAX as u32,
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::U8 => "u8",
            Self::U16 => "u16",
        }
    }

    pub fn to_proto(self) -> i32 {
        match self {
            Self::U8 => schema_proto::HistogramCounterWidth::U8 as i32,
            Self::U16 => schema_proto::HistogramCounterWidth::U16 as i32,
        }
    }

    pub fn from_proto(raw: i32) -> Self {
        match schema_proto::HistogramCounterWidth::try_from(raw) {
            Ok(schema_proto::HistogramCounterWidth::U16) => Self::U16,
            _ => Self::U8,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HistogramTierConfig {
    pub unit: HistogramUnit,
    pub slots: u32,
}

impl HistogramTierConfig {
    pub const fn new(unit: HistogramUnit, slots: u32) -> Self {
        Self { unit, slots }
    }

    pub const fn slot_secs(self) -> u32 {
        self.unit.slot_secs()
    }

    pub const fn max_range_secs(self) -> u64 {
        (self.unit.slot_secs() as u64).saturating_mul(self.slots as u64)
    }

    pub fn to_proto(self) -> schema_proto::HistogramTierConfig {
        schema_proto::HistogramTierConfig {
            unit: self.unit.to_proto(),
            slots: self.slots,
            max_range_secs: self.max_range_secs(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EdgeHistogramConfig {
    pub enabled_for_src: bool,
    pub enabled_for_dst: bool,
    pub fine_tier: HistogramTierConfig,
    pub coarse_tier: HistogramTierConfig,
    pub counter_width: HistogramCounterWidth,
}

impl EdgeHistogramConfig {
    pub const fn with_tiers(
        enabled_for_src: bool,
        enabled_for_dst: bool,
        fine_tier: HistogramTierConfig,
        coarse_tier: HistogramTierConfig,
        counter_width: HistogramCounterWidth,
    ) -> Self {
        Self {
            enabled_for_src,
            enabled_for_dst,
            fine_tier,
            coarse_tier,
            counter_width,
        }
    }

    /// Hourly + daily tiers with U16 counters (65,535/bin/slot) by default so
    /// high-frequency inserts do not silently saturate at 255/bin/slot.
    /// Call `.with_counter_width(HistogramCounterWidth::U8)` to opt into U8.
    pub const fn hourly_daily(
        enabled_for_src: bool,
        enabled_for_dst: bool,
        hourly_slots: u32,
        daily_slots: u32,
    ) -> Self {
        Self::with_tiers(
            enabled_for_src,
            enabled_for_dst,
            HistogramTierConfig::new(HistogramUnit::Hour, hourly_slots),
            HistogramTierConfig::new(HistogramUnit::Day, daily_slots),
            HistogramCounterWidth::U16,
        )
    }

    /// Override the per-bin counter width (e.g. `HistogramCounterWidth::U8` for
    /// lower memory footprint when bin counts per slot stay below 255).
    pub const fn with_counter_width(mut self, counter_width: HistogramCounterWidth) -> Self {
        self.counter_width = counter_width;
        self
    }

    /// 30 daily slots + 52 weekly slots (1 year) with U16 counters (65,535/bin/slot).
    pub const fn weekly_1y(enabled_for_src: bool, enabled_for_dst: bool) -> Self {
        Self::with_tiers(
            enabled_for_src,
            enabled_for_dst,
            HistogramTierConfig::new(HistogramUnit::Day, 30),
            HistogramTierConfig::new(HistogramUnit::Week, 52),
            HistogramCounterWidth::U16,
        )
    }

    /// 52 weekly slots + 120 monthly (30d) slots (~10 years) with U16 counters.
    pub const fn monthly_10y(enabled_for_src: bool, enabled_for_dst: bool) -> Self {
        Self::with_tiers(
            enabled_for_src,
            enabled_for_dst,
            HistogramTierConfig::new(HistogramUnit::Week, 52),
            HistogramTierConfig::new(HistogramUnit::Month30d, 120),
            HistogramCounterWidth::U16,
        )
    }

    pub fn to_proto(&self) -> schema_proto::NodeHistogramConfig {
        let hourly_slots = if self.fine_tier.unit == HistogramUnit::Hour {
            self.fine_tier.slots
        } else {
            0
        };
        let daily_slots = if self.coarse_tier.unit == HistogramUnit::Day {
            self.coarse_tier.slots
        } else if self.fine_tier.unit == HistogramUnit::Day {
            self.fine_tier.slots
        } else {
            0
        };
        schema_proto::NodeHistogramConfig {
            enabled_for_src: self.enabled_for_src,
            enabled_for_dst: self.enabled_for_dst,
            hourly_slots,
            daily_slots,
            fine_tier: Some(self.fine_tier.to_proto()),
            coarse_tier: Some(self.coarse_tier.to_proto()),
            counter_width: self.counter_width.to_proto(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct EdgeHistogramInfo {
    pub enabled_for_src: bool,
    pub enabled_for_dst: bool,
    pub hourly_slots: u32,
    pub daily_slots: u32,
    pub fine_tier: HistogramTierConfig,
    pub coarse_tier: HistogramTierConfig,
    pub counter_width: HistogramCounterWidth,
}

impl EdgeHistogramInfo {
    pub const fn max_horizon_secs(&self) -> u64 {
        let a = self.fine_tier.max_range_secs();
        let b = self.coarse_tier.max_range_secs();
        if a > b { a } else { b }
    }
}

#[derive(Debug, Clone)]
pub struct NodeTypeInfo {
    pub id: u32,
    pub name: String,
    /// True when external IDs for this node type are stored as `u64` (numeric).
    /// False when stored as `Arc<str>` (string).
    pub numeric_ids: bool,
    /// Plain-language description. Empty when none was written.
    pub description: String,
    /// Why this type exists in the business. Empty when none was written.
    pub business_meaning: String,
    /// Live O(1) count of nodes of this type currently in the engine.
    pub node_count: u64,
}

#[derive(Debug, Clone)]
pub struct EdgeTypeInfo {
    pub id: u32,
    pub name: String,
    pub from_node_type: String,
    pub to_node_type: String,
    pub state_ttl_secs: u64,
    /// Seconds per tick for the mandatory activity bitmap on this edge type.
    pub tick_size_secs: u64,
    /// Name of the single boolean property stored in bit 63 of the flags field.
    /// `None` when this edge type has no boolean property defined.
    pub bool_property: Option<String>,
    /// True when the edge type was registered as symmetric (undirected).
    /// Upserts normalize to (min(src,dst), max(src,dst)) and queries return out ∪ in.
    pub is_symmetric: bool,
    /// True when registered with `forward_only = true` (no inverse index).
    pub forward_only: bool,
    /// True when this edge type maintains an inverse adjacency index for
    /// inbound (`<-[:EDGE]-`), undirected (`-[:EDGE]-`), and `degree(..., 'in'|'both')`
    /// queries. False when `forward_only = true` OR `minimal_payload = true`
    /// with `is_symmetric = false` (except `MEMBER_OF`).
    pub has_inverse: bool,
    /// Plain-language description. Empty when none was written.
    pub description: String,
    /// Why this relationship exists in the business. Empty when none was written.
    pub business_meaning: String,
    /// True when registered with `minimal_payload = true` (8-byte static edge).
    pub minimal_payload: bool,
    /// 7 numeric bin thresholds defining the 8 value buckets (empty when no numeric field schema).
    pub bin_boundaries: Vec<f32>,
    /// Name of the numeric property driving bin assignment (e.g. `"amount"`).
    pub tracked_property: Option<String>,
    /// Per-node timed histogram ring configuration when enabled for this edge type.
    pub node_histogram: Option<EdgeHistogramInfo>,
    /// Live O(1) count of distinct (src, dst) edge records currently stored.
    pub pair_count: u64,
    /// Live O(1) count of distinct source nodes that have at least one edge of this type.
    pub src_node_count: u64,
}

/// Result returned by [`SchemaClient::remove_edge_type`].
#[derive(Debug, Clone)]
pub struct RemoveEdgeTypeResult {
    /// Numeric ID of the edge type that was removed.
    pub edge_type_id: u32,
    /// Number of edge pairs that were dropped from the in-memory store.
    pub pairs_dropped: u64,
}

/// Memory usage breakdown returned by [`SchemaClient::get_memory_usage`].
#[derive(Debug, Clone, Default)]
pub struct MemoryUsage {
    pub total_bytes: u64,
    pub nodes_bytes: u64,
    pub compact_store_bytes: u64,
    pub histogram_bytes: u64,
    pub runtime_bytes: u64,
    pub feature_bytes: u64,
    /// Human-readable per-type breakdown string produced by the engine.
    pub breakdown_text: String,
    pub node_count: u64,
    pub compact_pair_count: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hourly_daily_defaults_to_u16_and_allows_u8_override() {
        let default_cfg = EdgeHistogramConfig::hourly_daily(true, true, 48, 30);
        assert_eq!(default_cfg.counter_width, HistogramCounterWidth::U16);
        assert_eq!(
            default_cfg.to_proto().counter_width,
            schema_proto::HistogramCounterWidth::U16 as i32
        );

        let u8_cfg = default_cfg.with_counter_width(HistogramCounterWidth::U8);
        assert_eq!(u8_cfg.counter_width, HistogramCounterWidth::U8);
        assert_eq!(
            u8_cfg.to_proto().counter_width,
            schema_proto::HistogramCounterWidth::U8 as i32
        );
    }
}
