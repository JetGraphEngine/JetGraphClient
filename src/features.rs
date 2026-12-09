//! Feature service client: histograms, fraud context, flagging.

use crate::{BoolPropertyWeight, ClientError, EdgeTypeWeight, NodeRef};
use tonic::transport::Channel;

pub(crate) mod features_proto {
    tonic::include_proto!("features");
}

use features_proto::feature_service_client::FeatureServiceClient;

fn node_ref_to_proto(r: &NodeRef) -> features_proto::NodeRef {
    match r {
        NodeRef::NodeId(id) => features_proto::NodeRef {
            identifier: Some(features_proto::node_ref::Identifier::NodeId(*id)),
        },
        NodeRef::External {
            node_type,
            external_id,
        } => features_proto::NodeRef {
            identifier: Some(features_proto::node_ref::Identifier::External(
                features_proto::ExternalRef {
                    node_type_name: node_type.clone(),
                    external_id: external_id.clone(),
                },
            )),
        },
    }
}

#[derive(Clone)]
pub struct FeatureClient {
    client: FeatureServiceClient<Channel>,
}

impl FeatureClient {
    pub(crate) fn new(channel: Channel) -> Self {
        Self {
            client: FeatureServiceClient::new(channel),
        }
    }

    /// Query node histogram (compact edge type) by hours or days.
    pub async fn query_node_histogram(
        &mut self,
        node: NodeRef,
        edge_type_name: &str,
        window_hours: u32,
        window_days: u32,
    ) -> Result<NodeHistogramResult, ClientError> {
        let req = features_proto::NodeHistogramQuery {
            node: Some(node_ref_to_proto(&node)),
            edge_type_name: edge_type_name.to_string(),
            window_hours,
            window_days,
            include_buckets: false,
            window_secs: 0,
        };
        let r = self
            .client
            .query_node_histogram(req)
            .await
            .map_err(ClientError::from)?;
        let inner = r.into_inner();
        Ok(NodeHistogramResult {
            total_events: inner.total_events,
            total_counts: inner.totals.map(|t| t.counts).unwrap_or_default(),
            window_covered_secs: inner.window_covered_secs,
            slot_secs: inner.slot_secs,
            counter_width: inner.counter_width,
            buckets: inner.buckets.into_iter().map(|b| b.counts).collect(),
        })
    }

    /// Query node histogram for an arbitrary window in seconds (e.g. `52 * 604_800`
    /// for 52 weeks or `120 * 2_592_000` for 10 years), optionally returning per-slot
    /// 8-bin buckets newest-first.
    pub async fn query_node_histogram_secs(
        &mut self,
        node: NodeRef,
        edge_type_name: &str,
        window_secs: u64,
        include_buckets: bool,
    ) -> Result<NodeHistogramResult, ClientError> {
        let req = features_proto::NodeHistogramQuery {
            node: Some(node_ref_to_proto(&node)),
            edge_type_name: edge_type_name.to_string(),
            window_hours: 0,
            window_days: 0,
            include_buckets,
            window_secs,
        };
        let r = self
            .client
            .query_node_histogram(req)
            .await
            .map_err(ClientError::from)?;
        let inner = r.into_inner();
        Ok(NodeHistogramResult {
            total_events: inner.total_events,
            total_counts: inner.totals.map(|t| t.counts).unwrap_or_default(),
            window_covered_secs: inner.window_covered_secs,
            slot_secs: inner.slot_secs,
            counter_width: inner.counter_width,
            buckets: inner.buckets.into_iter().map(|b| b.counts).collect(),
        })
    }

    /// Get combined feature vector for a node.
    /// `nodes_to_check_fraud`: transaction context (e.g. merchant, device, IP) to check for fraud.
    pub async fn get_node_feature_vector(
        &mut self,
        node: NodeRef,
        edge_types: &[&str],
        histogram_window_hours: u32,
        histogram_window_days: u32,
        nodes_to_check_fraud: &[NodeRef],
    ) -> Result<NodeFeatureVectorResponse, ClientError> {
        let req = features_proto::NodeFeatureVectorRequest {
            node: Some(node_ref_to_proto(&node)),
            edge_types: edge_types.iter().map(|s| (*s).to_string()).collect(),
            histogram_window_hours,
            histogram_window_days,
            nodes_to_check_fraud: nodes_to_check_fraud
                .iter()
                .map(|n| node_ref_to_proto(n))
                .collect(),
            histogram_window_secs: 0,
        };
        let r = self
            .client
            .get_node_feature_vector(req)
            .await
            .map_err(ClientError::from)?;
        let inner = r.into_inner();
        Ok(NodeFeatureVectorResponse {
            node_id: inner.node_id,
            edge_features: inner
                .edge_features
                .into_iter()
                .map(|ef| EdgeTypeFeatures {
                    edge_type_name: ef.edge_type_name,
                    neighbor_count: ef.neighbor_count,
                    activity_bitmap_union: ef.activity_bitmap_union,
                    total_approx_sum: ef.total_approx_sum,
                    total_tx_count: ef.total_tx_count,
                })
                .collect(),
            direct_fraud_score: inner.direct_fraud_score,
            fraudulent_neighbor_count: inner.fraudulent_neighbor_count,
            max_neighbor_fraud_score: inner.max_neighbor_fraud_score,
        })
    }

    /// Read the persistent deterministic historical 32D vector without an
    /// adjacency scan.
    pub async fn get_stored_node_feature_vector(
        &mut self,
        node: NodeRef,
    ) -> Result<StoredNodeFeatureVector, ClientError> {
        let response = self
            .client
            .get_stored_node_feature_vector(features_proto::StoredNodeFeatureVectorRequest {
                node: Some(node_ref_to_proto(&node)),
            })
            .await
            .map_err(ClientError::from)?
            .into_inner();
        Ok(StoredNodeFeatureVector {
            node_id: response.node_id,
            slots: response
                .slots
                .into_iter()
                .map(|slot| StoredNodeFeatureSlot {
                    index: slot.index,
                    name: slot.name,
                    raw: slot.raw,
                    effective: slot.effective,
                    support: slot.support,
                    used_fallback: slot.used_fallback,
                })
                .collect(),
            valid_mask: response.valid_mask,
            fallback_mask: response.fallback_mask,
            age_secs: response.age_secs,
            confidence: response.confidence,
            schema_version: response.schema_version,
            quality_flags: response.quality_flags,
        })
    }

    pub async fn get_feature_backfill_status(
        &mut self,
    ) -> Result<Vec<FeatureBackfillStatus>, ClientError> {
        let response = self
            .client
            .get_feature_backfill_status(features_proto::FeatureBackfillStatusRequest {})
            .await
            .map_err(ClientError::from)?
            .into_inner();
        Ok(response
            .statuses
            .into_iter()
            .map(FeatureBackfillStatus::from)
            .collect())
    }

    pub async fn start_feature_backfill(
        &mut self,
        node_type: &str,
    ) -> Result<FeatureBackfillStatus, ClientError> {
        self.start_feature_backfill_rate_limited(node_type, 0, 0)
            .await
    }

    pub async fn start_feature_backfill_rate_limited(
        &mut self,
        node_type: &str,
        batch_size: u32,
        nodes_per_second: u32,
    ) -> Result<FeatureBackfillStatus, ClientError> {
        self.client
            .start_feature_backfill(features_proto::StartFeatureBackfillRequest {
                node_type: node_type.to_string(),
                batch_size,
                nodes_per_second,
            })
            .await
            .map(|response| FeatureBackfillStatus::from(response.into_inner()))
            .map_err(ClientError::from)
    }

    /// Check which of the given nodes are linked to fraud cases.
    pub async fn get_fraud_context(
        &mut self,
        nodes: &[NodeRef],
    ) -> Result<FraudContext, ClientError> {
        let req = features_proto::FraudContextQuery {
            nodes: nodes.iter().map(|n| node_ref_to_proto(n)).collect(),
        };
        let r = self
            .client
            .get_fraud_context(req)
            .await
            .map_err(ClientError::from)?;
        let inner = r.into_inner();
        Ok(FraudContext {
            flagged_nodes: inner
                .flagged_nodes
                .into_iter()
                .map(|n| NodeFraudInfo {
                    node_id: n.node_id,
                    cases: n
                        .cases
                        .into_iter()
                        .map(|case| FraudCaseInfo {
                            case_node_id: case.case_node_id,
                            case_id: case.case_id,
                            fraud_score: case.fraud_score,
                            reason: case.reason,
                            rule_id: case.rule_id,
                            verdict: case.verdict,
                        })
                        .collect(),
                })
                .collect(),
        })
    }

    /// Create a fraud case and link all participant nodes to it.
    ///
    /// Pass `rule_id` when a detection rule opened the case. It is stored apart
    /// from `reason` so labels can later be grouped by the rule that produced
    /// them, which is what keeps a model from simply relearning the rule set.
    pub async fn create_fraud_case(
        &mut self,
        case_id: &str,
        participants: &[NodeRef],
        fraud_score: f32,
        reason: &str,
        rule_id: Option<&str>,
    ) -> Result<u64, ClientError> {
        self.create_fraud_case_at(case_id, participants, fraud_score, reason, rule_id, None)
            .await
    }

    /// [`Self::create_fraud_case`] with an explicit event time.
    ///
    /// `event_ts_secs` (epoch seconds) is when the case became known. It stamps
    /// the participant->case edges that score-time case recency is read from,
    /// so historical replays must pass the confirmation time here. `None` lets
    /// the server use its own clock.
    pub async fn create_fraud_case_at(
        &mut self,
        case_id: &str,
        participants: &[NodeRef],
        fraud_score: f32,
        reason: &str,
        rule_id: Option<&str>,
        event_ts_secs: Option<u32>,
    ) -> Result<u64, ClientError> {
        let req = features_proto::CreateFraudCaseRequest {
            case_id: case_id.to_string(),
            participants: participants.iter().map(|n| node_ref_to_proto(n)).collect(),
            fraud_score,
            reason: reason.to_string(),
            rule_id: rule_id.unwrap_or_default().to_string(),
            event_ts_secs,
        };
        let r = self
            .client
            .create_fraud_case(req)
            .await
            .map_err(ClientError::from)?;
        Ok(r.into_inner().case_node_id)
    }

    /// Record what an analyst concluded about a case.
    ///
    /// `verdict` accepts `open`, `confirmed`, `false_positive` or
    /// `inconclusive`. Rejecting a case withdraws it as fraud evidence from
    /// every entity attached to it, so a misfiring rule stops raising their
    /// scores; reversing the rejection restores it. Sending the same verdict
    /// twice changes nothing.
    pub async fn resolve_fraud_case(
        &mut self,
        case_id: &str,
        verdict: &str,
        note: Option<&str>,
    ) -> Result<FraudCaseResolution, ClientError> {
        let req = features_proto::ResolveFraudCaseRequest {
            case_id: case_id.to_string(),
            verdict: verdict.to_string(),
            note: note.unwrap_or_default().to_string(),
        };
        let r = self
            .client
            .resolve_fraud_case(req)
            .await
            .map_err(ClientError::from)?;
        let inner = r.into_inner();
        Ok(FraudCaseResolution {
            case_node_id: inner.case_node_id,
            previous_verdict: inner.previous_verdict,
            verdict: inner.verdict,
            participants_retracted: inner.participants_retracted,
            participants_reinstated: inner.participants_reinstated,
        })
    }

    /// Add participants to an existing fraud case.
    pub async fn add_fraud_case_nodes(
        &mut self,
        case_id: &str,
        participants: &[NodeRef],
        fraud_score: f32,
    ) -> Result<(), ClientError> {
        self.add_fraud_case_nodes_at(case_id, participants, fraud_score, None)
            .await
    }

    /// [`Self::add_fraud_case_nodes`] with an explicit event time; see
    /// [`Self::create_fraud_case_at`].
    pub async fn add_fraud_case_nodes_at(
        &mut self,
        case_id: &str,
        participants: &[NodeRef],
        fraud_score: f32,
        event_ts_secs: Option<u32>,
    ) -> Result<(), ClientError> {
        let req = features_proto::AddFraudCaseNodesRequest {
            case_id: case_id.to_string(),
            participants: participants.iter().map(|n| node_ref_to_proto(n)).collect(),
            fraud_score,
            event_ts_secs,
        };
        self.client
            .add_fraud_case_nodes(req)
            .await
            .map_err(ClientError::from)?;
        Ok(())
    }

    /// Remove one participant from a fraud case.
    pub async fn remove_fraud_case_node(
        &mut self,
        case_id: &str,
        participant: NodeRef,
    ) -> Result<(), ClientError> {
        let req = features_proto::RemoveFraudCaseNodeRequest {
            case_id: case_id.to_string(),
            participant: Some(node_ref_to_proto(&participant)),
        };
        self.client
            .remove_fraud_case_node(req)
            .await
            .map_err(ClientError::from)?;
        Ok(())
    }

    /// Find the top-k most similar nodes to `node` using weighted per-type Jaccard.
    ///
    /// Each entry in `weighted_edge_types` specifies an edge type and its relative
    /// importance. The engine normalises internally; weights need not sum to 1.0.
    /// Matching on more (or more heavily weighted) types always increases the score.
    ///
    /// `required_edge_types`: names of edge types that must produce a non-zero
    /// per-type Jaccard score for a candidate to be returned. Pass `&[]` for
    /// no hard constraints (any score ≥ `min_similarity` is accepted).
    ///
    /// `bool_property_weights`: boolean node properties treated as virtual edges.
    /// A node with the property `true` scores Jaccard 1.0 when the candidate also
    /// has it `true`. Pass `&[]` to disable. See [`BoolPropertyWeight`].
    ///
    /// `required_bool_properties`: boolean property names that must score 1.0
    /// (both nodes `true`) for a candidate to be returned. Pass `&[]` for no constraints.
    ///
    /// If `upsert_edges` is true, the engine writes SIMILAR_TO edges with the
    /// weighted score into `similar_to_edge_type` (must exist with minimal_payload=true).
    pub async fn find_similar_nodes(
        &mut self,
        node: NodeRef,
        weighted_edge_types: &[EdgeTypeWeight],
        required_edge_types: &[&str],
        bool_property_weights: &[BoolPropertyWeight],
        required_bool_properties: &[&str],
        k: u32,
        min_similarity: f32,
        upsert_edges: bool,
        similar_to_edge_type: &str,
    ) -> Result<FindSimilarNodesResult, ClientError> {
        let req = features_proto::FindSimilarNodesRequest {
            node: Some(node_ref_to_proto(&node)),
            weighted_edge_types: weighted_edge_types
                .iter()
                .map(|etw| features_proto::EdgeTypeWeight {
                    edge_type: etw.edge_type.clone(),
                    weight: etw.weight,
                })
                .collect(),
            required_edge_types: required_edge_types
                .iter()
                .map(|s| (*s).to_string())
                .collect(),
            bool_property_weights: bool_property_weights
                .iter()
                .map(|bpw| features_proto::BoolPropertyWeight {
                    property_name: bpw.property_name.clone(),
                    weight: bpw.weight,
                })
                .collect(),
            required_bool_properties: required_bool_properties
                .iter()
                .map(|s| (*s).to_string())
                .collect(),
            edge_types: vec![],
            k,
            min_similarity,
            upsert_edges,
            similar_to_edge_type: similar_to_edge_type.to_string(),
        };
        let r = self
            .client
            .find_similar_nodes(req)
            .await
            .map_err(ClientError::from)?;
        let inner = r.into_inner();
        Ok(FindSimilarNodesResult {
            query_node_id: inner.query_node_id,
            similar_nodes: inner
                .similar_nodes
                .into_iter()
                .map(|sn| SimilarNodeInfo {
                    node_id: sn.node_id,
                    similarity: sn.similarity,
                    shared_neighbors: sn.shared_neighbors,
                })
                .collect(),
        })
    }

    /// Delete all stored edges of the given edge type.
    ///
    /// The edge type definition (schema) is preserved; only the data is removed.
    /// Returns the number of (src, dst) pairs that were cleared.
    pub async fn clear_edge_type_data(&mut self, edge_type_name: &str) -> Result<u64, ClientError> {
        let req = features_proto::ClearEdgeTypeDataRequest {
            edge_type_name: edge_type_name.to_string(),
        };
        let r = self
            .client
            .clear_edge_type_data(req)
            .await
            .map_err(ClientError::from)?;
        Ok(r.into_inner().pairs_removed)
    }

    /// Batch-build SIMILAR_TO edges for all nodes of `node_type` in parallel.
    ///
    /// Iterates every node of the given type, computes weighted per-type Jaccard
    /// similarity against co-neighbors, and upserts the top-k results as edges of
    /// `similar_to_edge_type` (must be registered with minimal_payload=true).
    ///
    /// `required_edge_types`: names of edge types that must produce a non-zero
    /// per-type Jaccard score for a candidate to be linked. Pass `&[]` for
    /// no hard constraints.
    ///
    /// `bool_property_weights`: boolean node properties treated as virtual edges.
    /// See [`BoolPropertyWeight`] and [`FeatureClient::find_similar_nodes`] for details.
    ///
    /// `required_bool_properties`: boolean property names that must score 1.0
    /// for a candidate to be linked. Pass `&[]` for no constraints.
    pub async fn build_similarity_graph(
        &mut self,
        node_type: &str,
        weighted_edge_types: &[EdgeTypeWeight],
        required_edge_types: &[&str],
        bool_property_weights: &[BoolPropertyWeight],
        required_bool_properties: &[&str],
        k: u32,
        min_similarity: f32,
        similar_to_edge_type: &str,
    ) -> Result<BuildSimilarityGraphResult, ClientError> {
        let req = features_proto::BuildSimilarityGraphRequest {
            node_type: node_type.to_string(),
            weighted_edge_types: weighted_edge_types
                .iter()
                .map(|etw| features_proto::EdgeTypeWeight {
                    edge_type: etw.edge_type.clone(),
                    weight: etw.weight,
                })
                .collect(),
            required_edge_types: required_edge_types
                .iter()
                .map(|s| (*s).to_string())
                .collect(),
            bool_property_weights: bool_property_weights
                .iter()
                .map(|bpw| features_proto::BoolPropertyWeight {
                    property_name: bpw.property_name.clone(),
                    weight: bpw.weight,
                })
                .collect(),
            required_bool_properties: required_bool_properties
                .iter()
                .map(|s| (*s).to_string())
                .collect(),
            edge_types: vec![],
            k,
            min_similarity,
            similar_to_edge_type: similar_to_edge_type.to_string(),
        };
        let r = self
            .client
            .build_similarity_graph(req)
            .await
            .map_err(ClientError::from)?;
        let inner = r.into_inner();
        Ok(BuildSimilarityGraphResult {
            nodes_processed: inner.nodes_processed,
            edges_created: inner.edges_created,
            edges_updated: inner.edges_updated,
            elapsed_ms: inner.elapsed_ms,
        })
    }
}

#[derive(Debug, Clone)]
pub struct NodeHistogramResult {
    pub total_events: u32,
    pub total_counts: Vec<u32>,
    pub window_covered_secs: u64,
    pub slot_secs: u32,
    pub counter_width: String,
    pub buckets: Vec<Vec<u32>>,
}

#[derive(Debug, Clone)]
pub struct NodeFeatureVectorResponse {
    pub node_id: u64,
    pub edge_features: Vec<EdgeTypeFeatures>,
    pub direct_fraud_score: f32,
    pub fraudulent_neighbor_count: u32,
    pub max_neighbor_fraud_score: f32,
}

#[derive(Debug, Clone)]
pub struct StoredNodeFeatureSlot {
    pub index: u32,
    pub name: String,
    pub raw: f32,
    pub effective: f32,
    pub support: u32,
    pub used_fallback: bool,
}

#[derive(Debug, Clone)]
pub struct StoredNodeFeatureVector {
    pub node_id: u64,
    pub slots: Vec<StoredNodeFeatureSlot>,
    pub valid_mask: u32,
    pub fallback_mask: u32,
    pub age_secs: u64,
    pub confidence: f32,
    pub schema_version: u32,
    pub quality_flags: u32,
}

#[derive(Debug, Clone)]
pub struct FeatureBackfillStatus {
    pub node_type: String,
    pub scanned: u64,
    pub total: u64,
    pub complete: bool,
}

impl From<features_proto::FeatureBackfillStatus> for FeatureBackfillStatus {
    fn from(value: features_proto::FeatureBackfillStatus) -> Self {
        Self {
            node_type: value.node_type,
            scanned: value.scanned,
            total: value.total,
            complete: value.complete,
        }
    }
}

#[derive(Debug, Clone)]
pub struct EdgeTypeFeatures {
    pub edge_type_name: String,
    pub neighbor_count: u64,
    /// Union of raw activity bitmap values across all neighbors of this type.
    pub activity_bitmap_union: u64,
    pub total_approx_sum: f32,
    pub total_tx_count: u32,
}

#[derive(Debug, Clone)]
pub struct FraudCaseInfo {
    pub case_node_id: u64,
    pub case_id: String,
    pub fraud_score: f32,
    pub reason: String,
    /// Detection rule that opened the case, empty when opened by hand.
    pub rule_id: String,
    /// `open`, `confirmed`, `false_positive` or `inconclusive`.
    pub verdict: String,
}

/// What recording a verdict changed on the server.
#[derive(Debug, Clone)]
pub struct FraudCaseResolution {
    pub case_node_id: u64,
    pub previous_verdict: String,
    pub verdict: String,
    /// Participants that lost this case as fraud evidence.
    pub participants_retracted: u32,
    /// Participants that regained it, when a rejection was reversed.
    pub participants_reinstated: u32,
}

#[derive(Debug, Clone)]
pub struct NodeFraudInfo {
    pub node_id: u64,
    pub cases: Vec<FraudCaseInfo>,
}

#[derive(Debug, Clone)]
pub struct FraudContext {
    pub flagged_nodes: Vec<NodeFraudInfo>,
}

#[derive(Debug, Clone)]
pub struct SimilarNodeInfo {
    pub node_id: u64,
    pub similarity: f32,
    pub shared_neighbors: u32,
}

#[derive(Debug, Clone)]
pub struct FindSimilarNodesResult {
    pub query_node_id: u64,
    pub similar_nodes: Vec<SimilarNodeInfo>,
}

#[derive(Debug, Clone)]
pub struct BuildSimilarityGraphResult {
    pub nodes_processed: u64,
    pub edges_created: u64,
    pub edges_updated: u64,
    pub elapsed_ms: u64,
}
