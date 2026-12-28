//! Adapter for Fluree server `/fluree/events` SSE payloads.
//!
//! The server's SSE payload schema is intentionally stable and independent from
//! internal `NsRecord` / `GraphSourceRecord` serialization. This module parses the
//! server-emitted JSON and converts it into canonical `fluree-db-nameservice`
//! types used by the sync layer.

use crate::watch::RemoteEvent;
use fluree_db_core::LedgerId;
use fluree_db_nameservice::{GraphSourceRecord, GraphSourceType, NsRecord};
use fluree_sse::{SSE_KIND_GRAPH_SOURCE, SSE_KIND_LEDGER};

#[derive(Debug, thiserror::Error)]
pub enum ServerSseParseError {
    #[error("invalid JSON: {0}")]
    InvalidJson(#[from] serde_json::Error),
}

/// Parse a single raw SSE event from the server into an optional `RemoteEvent`.
///
/// Returns:
/// - `Ok(Some(..))` for recognized events
/// - `Ok(None)` for ignored events (keepalive / unknown event types)
/// - `Err(..)` for malformed server events of recognized types
pub fn parse_server_sse_event(
    event: &fluree_sse::SseEvent,
) -> Result<Option<RemoteEvent>, ServerSseParseError> {
    let Some(event_type) = event.event_type.as_deref() else {
        return Ok(None);
    };

    match event_type {
        "ns-record" => parse_ns_record(&event.data),
        "ns-retracted" => parse_ns_retracted(&event.data),
        "ns-refresh" => parse_ns_refresh(&event.data),
        // The generation is optional: an older server sends none.
        "snapshot-complete" => Ok(Some(RemoteEvent::SnapshotComplete {
            erasures: serde_json::from_str::<ErasuresEnvelope>(&event.data)
                .ok()
                .and_then(|e| e.erasures),
        })),
        _ => Ok(None),
    }
}

// ============================================================================
// Payload parsing (matches crates/fluree-db-server/src/routes/events.rs)
// ============================================================================

#[derive(Debug, serde::Deserialize)]
struct NsRecordEnvelope {
    kind: String,
    record: serde_json::Value,
}

#[derive(Debug, serde::Deserialize)]
struct NsRetractedEnvelope {
    kind: String,
    resource_id: String,
    /// Sent by servers that name the ledger a retracted branch belonged to.
    #[serde(default)]
    instance: Option<String>,
}

#[derive(Debug, serde::Deserialize)]
struct NsRefreshEnvelope {
    kind: String,
    resource_id: String,
    #[serde(default)]
    erasures: Option<String>,
}

#[derive(Debug, serde::Deserialize)]
struct ErasuresEnvelope {
    #[serde(default)]
    erasures: Option<String>,
}

#[derive(Debug, serde::Deserialize)]
struct LedgerSseRecord {
    /// Canonical ledger alias, e.g. "books:main"
    ledger_id: String,
    #[serde(default)]
    commit_head_id: Option<String>,
    commit_t: i64,
    #[serde(default)]
    index_head_id: Option<String>,
    index_t: i64,
    /// `0` from a server that does not count index head changes.
    #[serde(default)]
    index_seq: u64,
    retracted: bool,
    #[serde(default)]
    source_branch: Option<String>,
    #[serde(default)]
    branches: u32,
    #[serde(default)]
    storage_root: Option<fluree_db_core::StorageRoot>,
    #[serde(default)]
    config_version: Option<i64>,
}

#[derive(Debug, serde::Deserialize)]
struct GraphSourceSseRecord {
    /// Canonical graph source alias, e.g. "search:main"
    graph_source_id: String,
    /// String form of graph source type, e.g. "f:Bm25Index"
    source_type: String,
    config: String,
    dependencies: Vec<String>,
    index_id: Option<String>,
    index_t: i64,
    retracted: bool,
}

fn parse_ns_record(data: &str) -> Result<Option<RemoteEvent>, ServerSseParseError> {
    let payload: NsRecordEnvelope = serde_json::from_str(data)?;

    match payload.kind.as_str() {
        SSE_KIND_LEDGER => {
            let record: LedgerSseRecord = serde_json::from_value(payload.record)?;
            let Some(id) = parse_event_id(&record.ledger_id) else {
                return Ok(None);
            };
            Ok(Some(RemoteEvent::LedgerUpdated(ledger_sse_to_ns_record(
                id, record,
            ))))
        }
        SSE_KIND_GRAPH_SOURCE => {
            let record: GraphSourceSseRecord = serde_json::from_value(payload.record)?;
            let Some(id) = parse_event_id(&record.graph_source_id) else {
                return Ok(None);
            };
            Ok(Some(RemoteEvent::GraphSourceUpdated(
                gs_sse_to_graph_source_record(id, record),
            )))
        }
        // Unknown kind is not an error; ignore for forwards compatibility.
        _ => Ok(None),
    }
}

fn parse_ns_retracted(data: &str) -> Result<Option<RemoteEvent>, ServerSseParseError> {
    let payload: NsRetractedEnvelope = serde_json::from_str(data)?;
    let Some(id) = parse_event_id(&payload.resource_id) else {
        return Ok(None);
    };

    match payload.kind.as_str() {
        SSE_KIND_LEDGER => Ok(Some(RemoteEvent::LedgerRetracted {
            ledger_id: id,
            // One this peer cannot read is treated as absent, which only
            // loses the check it enables.
            instance: payload
                .instance
                .and_then(|i| fluree_db_core::InstanceId::parse(&i).ok()),
        })),
        SSE_KIND_GRAPH_SOURCE => Ok(Some(RemoteEvent::GraphSourceRetracted {
            graph_source_id: id,
        })),
        _ => Ok(None),
    }
}

fn parse_ns_refresh(data: &str) -> Result<Option<RemoteEvent>, ServerSseParseError> {
    let payload: NsRefreshEnvelope = serde_json::from_str(data)?;
    if payload.kind != SSE_KIND_LEDGER {
        return Ok(None);
    }
    Ok(
        parse_event_id(&payload.resource_id).map(|ledger_id| RemoteEvent::LedgerRefresh {
            ledger_id,
            erasures: payload.erasures,
        }),
    )
}

/// An id this peer cannot represent is one resource it cannot mirror, not a
/// schema mismatch: skip the event rather than count it toward the
/// consecutive-parse-error limit that tears the stream down.
fn parse_event_id(raw: &str) -> Option<LedgerId> {
    LedgerId::parse(raw)
        .inspect_err(|e| tracing::warn!(error = %e, "skipping SSE event for unparseable id"))
        .ok()
}

fn ledger_sse_to_ns_record(ledger_id: LedgerId, record: LedgerSseRecord) -> NsRecord {
    use fluree_db_core::ContentId;

    NsRecord {
        name: ledger_id.name().to_string(),
        branch: ledger_id.branch().to_string(),
        ledger_id,
        commit_head_id: record
            .commit_head_id
            .and_then(|s| s.parse::<ContentId>().ok()),
        config_id: None,
        commit_t: record.commit_t,
        index_head_id: record
            .index_head_id
            .and_then(|s| s.parse::<ContentId>().ok()),
        index_t: record.index_t,
        index_seq: record.index_seq,
        default_context: None,
        retracted: record.retracted,
        source_branch: record.source_branch,
        branches: record.branches,
        storage_root: record.storage_root,
        fence: None,
        frozen: false,
        erasure_generation: 0,
        config_version: record.config_version,
    }
}

fn gs_sse_to_graph_source_record(
    graph_source_id: LedgerId,
    record: GraphSourceSseRecord,
) -> GraphSourceRecord {
    use fluree_db_core::ContentId;

    GraphSourceRecord {
        name: graph_source_id.name().to_string(),
        branch: graph_source_id.branch().to_string(),
        graph_source_id,
        source_type: GraphSourceType::from_type_string(&record.source_type),
        config: record.config,
        dependencies: record.dependencies,
        index_id: record.index_id.and_then(|s| s.parse::<ContentId>().ok()),
        index_t: record.index_t,
        retracted: record.retracted,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use fluree_sse::SseEvent;

    #[test]
    fn a_record_carries_a_config_revision_or_an_explicit_unknown() {
        for revision in [None, Some(0), Some(9)] {
            let mut value = serde_json::json!({"ledger_id":"test:main", "commit_t":1, "index_t":0, "retracted":false});
            if let Some(v) = revision {
                value["config_version"] = v.into();
            }
            let parsed: LedgerSseRecord = serde_json::from_value(value).unwrap();
            let record = ledger_sse_to_ns_record(LedgerId::parse("test:main").unwrap(), parsed);
            assert_eq!(record.config_version, revision);
        }
    }

    #[test]
    fn test_parse_ledger_ns_record_event() {
        let event = SseEvent {
            event_type: Some("ns-record".to_string()),
            data: r#"{
                "action": "ns-record",
                "kind": "ledger",
                "resource_id": "mydb:main",
                "record": {
                    "ledger_id": "mydb:main",
                    "branch": "main",
                    "commit_head_id": null,
                    "commit_t": 5,
                    "index_head_id": null,
                    "index_t": 0,
                    "retracted": false
                },
                "emitted_at": "2025-01-01T00:00:00Z"
            }"#
            .to_string(),
            id: None,
        };

        match parse_server_sse_event(&event).unwrap() {
            Some(RemoteEvent::LedgerUpdated(record)) => {
                assert_eq!(record.commit_t, 5);
                assert_eq!(record.ledger_id, "mydb:main");
                assert_eq!(record.name, "mydb");
                assert_eq!(record.branch, "main");
            }
            other => panic!("expected LedgerUpdated, got {other:?}"),
        }
    }

    /// `source_branch` and `branches` are carried from the wire.
    ///
    /// They were previously hardcoded to `None`/`0` here regardless of what
    /// the server sent, so a branched ledger arrived at the peer looking
    /// unbranched. Pinned because this is a deliberate behavior change made
    /// alongside a large restructure of the subscription task, and without a
    /// test a regression here has no failing test and no clean bisect
    /// boundary between "the refactor broke it" and "the intended change
    /// broke it".
    #[test]
    fn ledger_event_carries_branch_metadata_from_the_wire() {
        let event = SseEvent {
            event_type: Some("ns-record".to_string()),
            data: r#"{
                "action": "ns-record",
                "kind": "ledger",
                "resource_id": "mydb:feature",
                "record": {
                    "ledger_id": "mydb:feature",
                    "branch": "feature",
                    "commit_t": 7,
                    "index_t": 0,
                    "retracted": false,
                    "source_branch": "main",
                    "branches": 3
                },
                "emitted_at": "2025-01-01T00:00:00Z"
            }"#
            .to_string(),
            id: None,
        };

        match parse_server_sse_event(&event).unwrap() {
            Some(RemoteEvent::LedgerUpdated(record)) => {
                assert_eq!(record.source_branch.as_deref(), Some("main"));
                assert_eq!(record.branches, 3);
            }
            other => panic!("expected LedgerUpdated, got {other:?}"),
        }

        // Absent on the wire is still the old default, not an error: the
        // fields are `#[serde(default)]` so an older server stays readable.
        let older = SseEvent {
            event_type: Some("ns-record".to_string()),
            data: r#"{
                "action": "ns-record",
                "kind": "ledger",
                "resource_id": "mydb:main",
                "record": {
                    "ledger_id": "mydb:main",
                    "branch": "main",
                    "commit_t": 1,
                    "index_t": 0,
                    "retracted": false
                },
                "emitted_at": "2025-01-01T00:00:00Z"
            }"#
            .to_string(),
            id: None,
        };
        match parse_server_sse_event(&older).unwrap() {
            Some(RemoteEvent::LedgerUpdated(record)) => {
                assert_eq!(record.source_branch, None);
                assert_eq!(record.branches, 0);
            }
            other => panic!("expected LedgerUpdated, got {other:?}"),
        }
    }

    /// A `ledger_id` the parser rejects degrades to the verbatim id plus the
    /// wire's `branch`, rather than erroring the event and tearing down the
    /// stream.
    ///
    /// The trade is deliberate: one unreadable record should not stop a peer
    /// from receiving every other ledger's updates. Pinned so the choice is
    /// visible — the failure mode it accepts is a record whose `name` is not
    /// a real name, which is strictly better than a dead subscription.
    #[test]
    fn an_unparseable_ledger_id_degrades_rather_than_killing_the_stream() {
        let event = SseEvent {
            event_type: Some("ns-record".to_string()),
            data: r#"{
                "action": "ns-record",
                "kind": "ledger",
                "resource_id": "mydb:main:extra",
                "record": {
                    "ledger_id": "mydb:main:extra",
                    "branch": "main",
                    "commit_t": 2,
                    "index_t": 0,
                    "retracted": false
                },
                "emitted_at": "2025-01-01T00:00:00Z"
            }"#
            .to_string(),
            id: None,
        };

        // Precondition: this id really is one the canonical parser rejects,
        // so the test exercises the fallback rather than the happy path.
        assert!(
            fluree_db_core::ledger_id::split_ledger_id("mydb:main:extra").is_err(),
            "fixture must be an id the parser rejects, or this test is vacuous"
        );

        // Skipped (Ok(None)), not an Err: an Err counts toward the
        // consecutive-parse-error limit that tears the stream down.
        assert!(
            matches!(parse_server_sse_event(&event), Ok(None)),
            "an unrepresentable id must be skipped, not fail the stream"
        );
    }

    #[test]
    fn test_parse_retracted_event() {
        let event = SseEvent {
            event_type: Some("ns-retracted".to_string()),
            data: r#"{
                "action": "ns-retracted",
                "kind": "ledger",
                "resource_id": "mydb:main",
                "emitted_at": "2025-01-01T00:00:00Z"
            }"#
            .to_string(),
            id: None,
        };

        match parse_server_sse_event(&event).unwrap() {
            Some(RemoteEvent::LedgerRetracted {
                ledger_id,
                instance,
            }) => {
                assert_eq!(ledger_id, "mydb:main");
                assert_eq!(instance, None, "a server that sends none");
            }
            other => panic!("expected LedgerRetracted, got {other:?}"),
        }
    }

    #[test]
    fn a_retraction_names_the_ledger_it_belonged_to() {
        let retraction = |instance: &str| SseEvent {
            event_type: Some("ns-retracted".to_string()),
            data: format!(
                r#"{{"action": "ns-retracted", "kind": "ledger", "resource_id": "mydb:main",
                    "instance": "{instance}", "emitted_at": "2025-01-01T00:00:00Z"}}"#
            ),
            id: None,
        };
        let instance = fluree_db_core::InstanceId::parse("01JB8ZK4X5Y6Z7A8B9C0D1E2F3").unwrap();
        match parse_server_sse_event(&retraction(instance.as_str())).unwrap() {
            Some(RemoteEvent::LedgerRetracted { instance: got, .. }) => {
                assert_eq!(got, Some(instance));
            }
            other => panic!("expected LedgerRetracted, got {other:?}"),
        }
        // An instance this peer cannot read still retracts, unchecked.
        assert!(matches!(
            parse_server_sse_event(&retraction("not-an-instance")).unwrap(),
            Some(RemoteEvent::LedgerRetracted { instance: None, .. })
        ));
    }

    #[test]
    fn test_parse_graph_source_ns_record_event() {
        let event = SseEvent {
            event_type: Some("ns-record".to_string()),
            data: r#"{
                "action": "ns-record",
                "kind": "graph-source",
                "resource_id": "search:main",
                "record": {
                    "graph_source_id": "search:main",
                    "name": "search",
                    "branch": "main",
                    "source_type": "f:Bm25Index",
                    "config": "{\"k1\":1.2}",
                    "dependencies": ["books:main"],
                    "index_head_id": null,
                    "index_t": 0,
                    "retracted": false
                },
                "emitted_at": "2025-01-01T00:00:00Z"
            }"#
            .to_string(),
            id: None,
        };

        match parse_server_sse_event(&event).unwrap() {
            Some(RemoteEvent::GraphSourceUpdated(record)) => {
                assert_eq!(record.graph_source_id, "search:main");
                assert_eq!(record.name, "search");
                assert_eq!(record.branch, "main");
                assert_eq!(record.index_t, 0);
            }
            other => panic!("expected GraphSourceUpdated, got {other:?}"),
        }
    }

    #[test]
    fn test_parse_unknown_event_type_ignored() {
        let event = SseEvent {
            event_type: Some("keepalive".to_string()),
            data: "{}".to_string(),
            id: None,
        };

        assert!(parse_server_sse_event(&event).unwrap().is_none());
    }

    #[test]
    fn test_parse_event_without_type_ignored() {
        let event = SseEvent {
            event_type: None,
            data: "hello".to_string(),
            id: None,
        };

        assert!(parse_server_sse_event(&event).unwrap().is_none());
    }

    #[test]
    fn parse_snapshot_complete() {
        let event = fluree_sse::SseEvent {
            event_type: Some("snapshot-complete".to_string()),
            data: r#"{"action": "snapshot-complete", "records": 3}"#.to_string(),
            id: None,
        };
        assert!(matches!(
            parse_server_sse_event(&event).unwrap(),
            Some(RemoteEvent::SnapshotComplete { erasures: None })
        ));
        let event = fluree_sse::SseEvent {
            data: r#"{"action": "snapshot-complete", "records": 3, "erasures": "g1"}"#.to_string(),
            ..event
        };
        assert!(matches!(
            parse_server_sse_event(&event).unwrap(),
            Some(RemoteEvent::SnapshotComplete { erasures: Some(g) }) if g == "g1"
        ));
    }

    #[test]
    fn parse_ns_refresh() {
        let event = fluree_sse::SseEvent {
            event_type: Some("ns-refresh".to_string()),
            data: r#"{"action": "ns-refresh", "kind": "ledger", "resource_id": "books:main", "erasures": "g2"}"#
                .to_string(),
            id: None,
        };
        match parse_server_sse_event(&event).unwrap() {
            Some(RemoteEvent::LedgerRefresh {
                ledger_id,
                erasures,
            }) => {
                assert_eq!(ledger_id.as_str(), "books:main");
                assert_eq!(erasures.as_deref(), Some("g2"));
            }
            other => panic!("expected a refresh: {other:?}"),
        }
    }
}
