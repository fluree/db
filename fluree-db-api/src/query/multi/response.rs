//! Multi-query envelope response assembly.
//!
//! Turns the dispatcher's `Vec<AliasOutcome>` into the envelope response.
//! Each successful sub-query's result arrives as the JSON text its formatter
//! wrote (held to the per-sub-query limit as it was written), so assembly
//! never serializes a result again: [`AssembledEnvelope::into_parts`] writes
//! the envelope around the results, keeping each as a piece of its own, and
//! stops with [`ResponseAssemblyError::ResponseSizeExceeded`] as soon as the
//! bytes written pass the envelope's limit
//! ([`MultiQueryBounds::max_response_size_bytes`](crate::query::multi::MultiQueryBounds::max_response_size_bytes)).
//! [`AssembledEnvelope::into_response`] measures the same bytes and parses
//! each result into the value [`MultiQueryResponse`] carries.

use indexmap::IndexMap;
use serde_json::{Map as JsonMap, Value as JsonValue};

use super::dispatch::{AliasOutcome, AliasOutcomeKind};
use super::snapshot::EnvelopeSnapshot;
use crate::format::{ByteLimit, JsonParts, PartsWriter};
use crate::query::multi::{MultiQueryMeta, MultiQueryResponse, MultiQueryStatus, SnapshotInfo};
use crate::TrackingTally;

/// Envelope-level failure during response assembly. The server answers it
/// with a 400 (`err:db/ResponseTooLarge`), as it does a single answer past
/// the response-size limit; per-alias failures stay inside
/// [`MultiQueryResponse::errors`] and do not surface here.
#[derive(Debug, thiserror::Error)]
pub enum ResponseAssemblyError {
    #[error(
        "the multi-query response passed its size limit of {limit} bytes \
         (reached {actual} bytes at alias '{alias}'); split the envelope, or \
         page the larger sub-queries with LIMIT and OFFSET"
    )]
    ResponseSizeExceeded {
        alias: String,
        actual: usize,
        limit: usize,
    },
    /// The envelope or a result could not be written or read as JSON.
    #[error("multi-query response JSON: {0}")]
    Json(#[from] serde_json::Error),
}

/// A multi-query response whose results are still the text their formatters
/// wrote: [`Self::into_parts`] writes it, [`Self::into_response`] builds the
/// value.
#[derive(Debug)]
pub(crate) struct AssembledEnvelope {
    status: MultiQueryStatus,
    snapshot: SnapshotInfo,
    /// Per alias, in submission order: the result's JSON text.
    results: Vec<(String, String)>,
    errors: JsonMap<String, JsonValue>,
    tracking: IndexMap<String, TrackingTally>,
    meta: Option<MultiQueryMeta>,
}

/// The envelope's text around its results.
struct Frame {
    /// `{"status":…,"snapshot":…,"results":{`
    head: String,
    /// Per result, its member key: `"alias":`, with a leading comma after
    /// the first.
    keys: Vec<String>,
    /// `}` closing `results`, then the members after it and the closing `}`.
    tail: String,
}

impl AssembledEnvelope {
    /// The aggregate status.
    pub(crate) fn status(&self) -> MultiQueryStatus {
        self.status
    }

    /// The envelope's text around its results, written by the response
    /// type's own serialization so the whole is what `serde_json` writes for
    /// [`MultiQueryResponse`].
    fn frame(&mut self) -> Result<Frame, ResponseAssemblyError> {
        let shell = MultiQueryResponse {
            status: self.status,
            snapshot: self.snapshot.clone(),
            results: JsonMap::new(),
            errors: std::mem::take(&mut self.errors),
            tracking: std::mem::take(&mut self.tracking),
            meta: self.meta.take(),
        };
        let text = serde_json::to_string(&shell)?;
        let head = format!(
            "{{\"status\":{},\"snapshot\":{},\"results\":{{",
            serde_json::to_string(&shell.status)?,
            serde_json::to_string(&shell.snapshot)?,
        );
        // Restore what the shell borrowed: `into_response` builds from them.
        self.errors = shell.errors;
        self.tracking = shell.tracking;
        self.meta = shell.meta;
        let tail = text
            .strip_prefix(head.as_str())
            .ok_or_else(|| {
                serde_json::Error::io(std::io::Error::other("unexpected envelope shape"))
            })?
            .to_string();
        let mut keys = Vec::with_capacity(self.results.len());
        for (i, (alias, _)) in self.results.iter().enumerate() {
            let mut key = String::with_capacity(alias.len() + 4);
            if i > 0 {
                key.push(',');
            }
            key.push_str(&serde_json::to_string(alias)?);
            key.push(':');
            keys.push(key);
        }
        Ok(Frame { head, keys, tail })
    }

    /// The response as `serde_json` writes [`MultiQueryResponse`], in pieces
    /// so no result is copied, stopping as soon as it passes `limit`.
    pub(crate) fn into_parts(
        mut self,
        limit: ByteLimit,
    ) -> Result<JsonParts, ResponseAssemblyError> {
        let frame = self.frame()?;
        let mut out = PartsWriter::new(limit);
        let exceeded = |alias: &str, actual: usize| ResponseAssemblyError::ResponseSizeExceeded {
            alias: alias.to_string(),
            actual,
            limit: limit.get().unwrap_or(usize::MAX),
        };
        out.push_str(&frame.head)
            .map_err(|_| exceeded("", frame.head.len()))?;
        for ((alias, text), key) in self.results.into_iter().zip(frame.keys) {
            let actual = out.len() + key.len() + text.len();
            out.push_str(&key).map_err(|_| exceeded(&alias, actual))?;
            out.push_answer(text)
                .map_err(|_| exceeded(&alias, actual))?;
        }
        let actual = out.len() + frame.tail.len();
        out.push_str(&frame.tail)
            .map_err(|_| exceeded("", actual))?;
        Ok(out.finish())
    }

    /// The response as a value, held to `limit` as [`Self::into_parts`] holds
    /// its bytes: the length is measured without writing the results again,
    /// and each result is parsed into its value.
    pub(crate) fn into_response(
        mut self,
        limit: ByteLimit,
    ) -> Result<MultiQueryResponse, ResponseAssemblyError> {
        let frame = self.frame()?;
        let mut len = frame.head.len();
        for ((alias, text), key) in self.results.iter().zip(&frame.keys) {
            len += key.len() + text.len();
            if limit.check(len).is_err() {
                return Err(ResponseAssemblyError::ResponseSizeExceeded {
                    alias: alias.clone(),
                    actual: len,
                    limit: limit.get().unwrap_or(usize::MAX),
                });
            }
        }
        len += frame.tail.len();
        if limit.check(len).is_err() {
            return Err(ResponseAssemblyError::ResponseSizeExceeded {
                alias: String::new(),
                actual: len,
                limit: limit.get().unwrap_or(usize::MAX),
            });
        }
        let mut results = JsonMap::with_capacity(self.results.len());
        for (alias, text) in self.results {
            results.insert(alias, serde_json::from_str(&text)?);
        }
        Ok(MultiQueryResponse {
            status: self.status,
            snapshot: self.snapshot,
            results,
            errors: self.errors,
            tracking: self.tracking,
            meta: self.meta,
        })
    }
}

/// Assemble the envelope from the dispatcher's per-alias outcomes and the
/// resolved envelope snapshot.
///
/// Crate-internal — fed by `run_envelope` which the builder calls.
/// External callers reach the assembled response via the builder.
///
/// `include_meta` controls whether the response carries an aggregate
/// [`MultiQueryMeta`] block; the caller derives this from envelope opts
/// (`opts.meta` enabled at the envelope level).
pub(crate) fn assemble_response(
    outcomes: Vec<AliasOutcome>,
    snapshot: &EnvelopeSnapshot,
    include_meta: bool,
    envelope_elapsed_ms: u64,
) -> AssembledEnvelope {
    let snapshot_info = build_snapshot_info(snapshot);
    let mut results: Vec<(String, String)> = Vec::new();
    let mut errors: JsonMap<String, JsonValue> = JsonMap::new();
    // Per-alias tracking telemetry, preserved in submission order via
    // IndexMap so a client can correlate `tracking[alias]` against
    // `results[alias]` without re-sorting.
    let mut tracking: IndexMap<String, TrackingTally> = IndexMap::new();

    let mut success_count: usize = 0;
    let mut failure_count: usize = 0;
    let mut fuel_total: Option<f64> = None;

    for outcome in outcomes {
        let alias = outcome.alias;
        match outcome.kind {
            AliasOutcomeKind::Success { text, tally } => {
                success_count += 1;
                if include_meta {
                    accumulate_fuel(&mut fuel_total, tally.as_deref());
                }
                if let Some(t) = tally {
                    tracking.insert(alias.clone(), *t);
                }
                results.push((alias, text));
            }
            AliasOutcomeKind::Error { code, message } => {
                failure_count += 1;
                errors.insert(alias, error_entry(&code, &message));
            }
            AliasOutcomeKind::Timeout {
                effective_timeout_ms,
            } => {
                failure_count += 1;
                errors.insert(alias, timeout_entry(effective_timeout_ms));
            }
        }
    }

    let status = derive_status(success_count, failure_count);
    let meta = if include_meta {
        Some(MultiQueryMeta {
            fuel_total,
            elapsed_ms: Some(envelope_elapsed_ms),
        })
    } else {
        None
    };

    AssembledEnvelope {
        status,
        snapshot: snapshot_info,
        results,
        errors,
        tracking,
        meta,
    }
}

/// Status corresponds to the per-alias success/failure counts.
/// Validation already rejected empty envelopes, so the `(0, 0)` case is
/// unreachable in production — we still map it to `AllFailed` defensively.
fn derive_status(success_count: usize, failure_count: usize) -> MultiQueryStatus {
    match (success_count, failure_count) {
        (0, _) => MultiQueryStatus::AllFailed,
        (_, 0) => MultiQueryStatus::Ok,
        _ => MultiQueryStatus::Partial,
    }
}

fn build_snapshot_info(snapshot: &EnvelopeSnapshot) -> SnapshotInfo {
    let mut ledgers = JsonMap::new();
    // Sort ledgers by name for deterministic response shape (helps
    // caching and trace diffing across requests).
    let mut sorted: Vec<(&String, &i64)> = snapshot.ledgers.iter().collect();
    sorted.sort_by_key(|&(k, _)| k);
    for (ledger, t) in sorted {
        ledgers.insert(ledger.clone(), JsonValue::Number((*t).into()));
    }
    SnapshotInfo {
        as_of: snapshot.as_of.clone(),
        ledgers,
    }
}

fn error_entry(code: &str, message: &str) -> JsonValue {
    let mut obj = JsonMap::new();
    obj.insert("code".into(), JsonValue::String(code.to_string()));
    obj.insert("message".into(), JsonValue::String(message.to_string()));
    JsonValue::Object(obj)
}

fn timeout_entry(effective_timeout_ms: u64) -> JsonValue {
    let mut obj = JsonMap::new();
    obj.insert("code".into(), JsonValue::String("timeout".into()));
    obj.insert(
        "message".into(),
        JsonValue::String(format!(
            "sub-query exceeded effective deadline of {effective_timeout_ms}ms"
        )),
    );
    obj.insert(
        "effective_timeout_ms".into(),
        JsonValue::Number(effective_timeout_ms.into()),
    );
    JsonValue::Object(obj)
}

fn accumulate_fuel(total: &mut Option<f64>, tally: Option<&TrackingTally>) {
    let Some(t) = tally.and_then(|t| t.fuel) else {
        return;
    };
    *total = Some(total.unwrap_or(0.0) + t);
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn snapshot_with(pairs: &[(&str, i64)]) -> EnvelopeSnapshot {
        let mut ledgers = HashMap::new();
        for (k, v) in pairs {
            ledgers.insert((*k).to_string(), *v);
        }
        EnvelopeSnapshot {
            as_of: Some("2024-01-01T00:00:00.000Z".into()),
            ledgers,
        }
    }

    fn success(alias: &str, data: JsonValue) -> AliasOutcome {
        AliasOutcome {
            alias: alias.to_string(),
            kind: AliasOutcomeKind::Success {
                text: data.to_string(),
                tally: None,
            },
        }
    }

    fn err(alias: &str, code: &str, message: &str) -> AliasOutcome {
        AliasOutcome {
            alias: alias.to_string(),
            kind: AliasOutcomeKind::Error {
                code: code.to_string(),
                message: message.to_string(),
            },
        }
    }

    fn timeout(alias: &str, effective_timeout_ms: u64) -> AliasOutcome {
        AliasOutcome {
            alias: alias.to_string(),
            kind: AliasOutcomeKind::Timeout {
                effective_timeout_ms,
            },
        }
    }

    #[test]
    fn all_success_yields_ok_status() {
        let outcomes = vec![
            success("a", serde_json::json!([{"x": 1}])),
            success("b", serde_json::json!([{"x": 2}])),
        ];
        let snap = snapshot_with(&[("ledgerA", 42)]);
        let resp = assemble_response(outcomes, &snap, false, 5)
            .into_response(ByteLimit::NONE)
            .unwrap();
        assert_eq!(resp.status, MultiQueryStatus::Ok);
        assert_eq!(resp.results.len(), 2);
        assert!(resp.errors.is_empty());
    }

    #[test]
    fn all_failure_yields_all_failed_status() {
        let outcomes = vec![err("a", "api_error", "syntax"), timeout("b", 1_000)];
        let snap = snapshot_with(&[("ledgerA", 42)]);
        let resp = assemble_response(outcomes, &snap, false, 5)
            .into_response(ByteLimit::NONE)
            .unwrap();
        assert_eq!(resp.status, MultiQueryStatus::AllFailed);
        assert!(resp.results.is_empty());
        assert_eq!(resp.errors.len(), 2);
        assert_eq!(resp.errors["b"]["effective_timeout_ms"], 1_000);
    }

    #[test]
    fn mixed_yields_partial_status() {
        let outcomes = vec![
            success("a", serde_json::json!([{"x": 1}])),
            err("b", "api_error", "boom"),
        ];
        let snap = snapshot_with(&[("ledgerA", 42)]);
        let resp = assemble_response(outcomes, &snap, false, 5)
            .into_response(ByteLimit::NONE)
            .unwrap();
        assert_eq!(resp.status, MultiQueryStatus::Partial);
        assert_eq!(resp.results.len(), 1);
        assert_eq!(resp.errors.len(), 1);
    }

    #[test]
    fn snapshot_info_echoes_as_of_and_ledgers() {
        let outcomes = vec![success("a", serde_json::json!([]))];
        let snap = snapshot_with(&[("ledgerA", 42), ("ledgerB", 99)]);
        let resp = assemble_response(outcomes, &snap, false, 5)
            .into_response(ByteLimit::NONE)
            .unwrap();
        assert_eq!(
            resp.snapshot.as_of.as_deref(),
            Some("2024-01-01T00:00:00.000Z")
        );
        assert_eq!(resp.snapshot.ledgers["ledgerA"], 42);
        assert_eq!(resp.snapshot.ledgers["ledgerB"], 99);
    }

    #[test]
    fn snapshot_ledgers_are_sorted_for_determinism() {
        let outcomes = vec![success("a", serde_json::json!([]))];
        let snap = snapshot_with(&[("ledgerC", 3), ("ledgerA", 1), ("ledgerB", 2)]);
        let resp = assemble_response(outcomes, &snap, false, 5)
            .into_response(ByteLimit::NONE)
            .unwrap();
        let keys: Vec<&String> = resp.snapshot.ledgers.keys().collect();
        assert_eq!(keys, vec!["ledgerA", "ledgerB", "ledgerC"]);
    }

    #[test]
    fn response_size_cap_aborts_with_alias_attribution() {
        let big = serde_json::Value::String("x".repeat(2_000));
        let outcomes = || {
            vec![
                success("a", big.clone()),
                success("b", big.clone()),
                success("c", big.clone()),
            ]
        };
        let snap = snapshot_with(&[("ledgerA", 42)]);
        let limit = ByteLimit::new(Some(2_500));
        let check = |err: ResponseAssemblyError| match err {
            ResponseAssemblyError::ResponseSizeExceeded {
                alias,
                actual,
                limit,
            } => {
                assert_eq!(limit, 2_500);
                assert!(actual > 2_500);
                // The first entry (a) fits under the cap; the second (b)
                // pushes the running total over.
                assert_eq!(alias, "b");
            }
            other => panic!("expected a size error, got {other}"),
        };
        check(
            assemble_response(outcomes(), &snap, false, 5)
                .into_parts(limit)
                .unwrap_err(),
        );
        check(
            assemble_response(outcomes(), &snap, false, 5)
                .into_response(limit)
                .unwrap_err(),
        );
    }

    #[test]
    fn written_envelope_is_the_response_as_serde_writes_it() {
        let outcomes = || {
            vec![
                success("a", serde_json::json!([{"x": 1}, {"y": "z\"q"}])),
                err("b", "api_error", "boom"),
                success_with_tally(
                    "c",
                    serde_json::json!({"head": {"vars": []}}),
                    TrackingTally {
                        time: Some("2ms".into()),
                        fuel: Some(3.0),
                        policy: None,
                        policy_enforcement: None,
                        reasoning: None,
                        sql: None,
                        sql_elided: None,
                    },
                ),
                timeout("d", 7),
            ]
        };
        let snap = snapshot_with(&[("ledgerA", 42), ("ledgerB", 7)]);
        let value = assemble_response(outcomes(), &snap, true, 9)
            .into_response(ByteLimit::NONE)
            .unwrap();
        let parts = assemble_response(outcomes(), &snap, true, 9)
            .into_parts(ByteLimit::NONE)
            .unwrap();
        let expected = serde_json::to_string(&value).unwrap();
        assert_eq!(parts.len(), expected.len());
        assert_eq!(String::from_utf8(parts.concat()).unwrap(), expected);

        // Exactly at the limit is allowed; one byte under is not.
        let at = ByteLimit::new(Some(expected.len()));
        assert!(assemble_response(outcomes(), &snap, true, 9)
            .into_parts(at)
            .is_ok());
        let under = ByteLimit::new(Some(expected.len() - 1));
        assert!(assemble_response(outcomes(), &snap, true, 9)
            .into_parts(under)
            .is_err());
        assert!(assemble_response(outcomes(), &snap, true, 9)
            .into_response(under)
            .is_err());
    }

    #[test]
    fn meta_included_when_requested_with_envelope_elapsed() {
        let outcomes = vec![AliasOutcome {
            alias: "a".into(),
            kind: AliasOutcomeKind::Success {
                text: "[]".to_string(),
                tally: Some(Box::new(TrackingTally {
                    time: Some("3ms".into()),
                    fuel: Some(123.0),
                    policy: None,
                    policy_enforcement: None,
                    reasoning: None,
                    sql: None,
                    sql_elided: None,
                })),
            },
        }];
        let snap = snapshot_with(&[("ledgerA", 42)]);
        let resp = assemble_response(outcomes, &snap, true, 10)
            .into_response(ByteLimit::NONE)
            .unwrap();
        let meta = resp.meta.unwrap();
        assert_eq!(meta.elapsed_ms, Some(10));
        assert_eq!(meta.fuel_total, Some(123.0));
    }

    #[test]
    fn meta_omitted_when_not_requested() {
        let outcomes = vec![success("a", serde_json::json!([]))];
        let snap = snapshot_with(&[("ledgerA", 42)]);
        let resp = assemble_response(outcomes, &snap, false, 5)
            .into_response(ByteLimit::NONE)
            .unwrap();
        assert!(resp.meta.is_none());
    }

    fn success_with_tally(alias: &str, data: JsonValue, tally: TrackingTally) -> AliasOutcome {
        AliasOutcome {
            alias: alias.to_string(),
            kind: AliasOutcomeKind::Success {
                text: data.to_string(),
                tally: Some(Box::new(tally)),
            },
        }
    }

    #[test]
    fn per_alias_tracking_populated_when_sub_query_has_tally() {
        let outcomes = vec![
            success_with_tally(
                "alice",
                serde_json::json!([]),
                TrackingTally {
                    time: Some("5ms".into()),
                    fuel: Some(12.3),
                    policy: None,
                    policy_enforcement: None,
                    reasoning: None,
                    sql: None,
                    sql_elided: None,
                },
            ),
            success_with_tally(
                "brian",
                serde_json::json!([]),
                TrackingTally {
                    time: Some("3ms".into()),
                    fuel: Some(8.1),
                    policy: None,
                    policy_enforcement: None,
                    reasoning: None,
                    sql: None,
                    sql_elided: None,
                },
            ),
        ];
        let snap = snapshot_with(&[("ledgerA", 42)]);
        let resp = assemble_response(outcomes, &snap, true, 87)
            .into_response(ByteLimit::NONE)
            .unwrap();
        assert_eq!(resp.tracking.len(), 2);
        let alice = &resp.tracking["alice"];
        assert_eq!(alice.time.as_deref(), Some("5ms"));
        assert_eq!(alice.fuel, Some(12.3));
        let brian = &resp.tracking["brian"];
        assert_eq!(brian.fuel, Some(8.1));
        // Envelope-level rollup still works alongside per-alias.
        let meta = resp.meta.unwrap();
        assert!(
            (meta.fuel_total.unwrap() - 20.4).abs() < 1e-9,
            "fuel_total should sum per-alias fuel"
        );
        assert_eq!(meta.elapsed_ms, Some(87));
    }

    #[test]
    fn per_alias_tracking_only_includes_aliases_that_tracked() {
        // 'alice' tracked, 'brian' did not. Tracking map has only alice.
        let outcomes = vec![
            success_with_tally(
                "alice",
                serde_json::json!([]),
                TrackingTally {
                    time: Some("5ms".into()),
                    fuel: Some(10.0),
                    policy: None,
                    policy_enforcement: None,
                    reasoning: None,
                    sql: None,
                    sql_elided: None,
                },
            ),
            success("brian", serde_json::json!([])),
        ];
        let snap = snapshot_with(&[("ledgerA", 42)]);
        let resp = assemble_response(outcomes, &snap, false, 5)
            .into_response(ByteLimit::NONE)
            .unwrap();
        assert_eq!(resp.tracking.len(), 1);
        assert!(resp.tracking.contains_key("alice"));
        assert!(!resp.tracking.contains_key("brian"));
    }

    #[test]
    fn per_alias_tracking_preserves_submission_order() {
        let outcomes = vec![
            success_with_tally(
                "zulu",
                serde_json::json!([]),
                TrackingTally {
                    time: None,
                    fuel: Some(1.0),
                    policy: None,
                    policy_enforcement: None,
                    reasoning: None,
                    sql: None,
                    sql_elided: None,
                },
            ),
            success_with_tally(
                "alpha",
                serde_json::json!([]),
                TrackingTally {
                    time: None,
                    fuel: Some(2.0),
                    policy: None,
                    policy_enforcement: None,
                    reasoning: None,
                    sql: None,
                    sql_elided: None,
                },
            ),
        ];
        let snap = snapshot_with(&[("ledgerA", 42)]);
        let resp = assemble_response(outcomes, &snap, false, 5)
            .into_response(ByteLimit::NONE)
            .unwrap();
        let keys: Vec<&String> = resp.tracking.keys().collect();
        assert_eq!(keys, vec!["zulu", "alpha"]);
    }

    #[test]
    fn per_alias_tracking_empty_when_no_sub_query_tracked() {
        let outcomes = vec![
            success("a", serde_json::json!([])),
            success("b", serde_json::json!([])),
        ];
        let snap = snapshot_with(&[("ledgerA", 42)]);
        let resp = assemble_response(outcomes, &snap, false, 5)
            .into_response(ByteLimit::NONE)
            .unwrap();
        assert!(resp.tracking.is_empty());
    }
}
