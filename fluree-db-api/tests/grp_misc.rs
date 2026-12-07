#[path = "support/mod.rs"]
mod support;

#[path = "it_annotation_delete_named_graph.rs"]
mod it_annotation_delete_named_graph;
#[path = "it_annotation_filter_pushdown.rs"]
mod it_annotation_filter_pushdown;
#[path = "it_compile_breakdown.rs"]
mod it_compile_breakdown;
#[path = "it_count_distinct_objects.rs"]
mod it_count_distinct_objects;
#[path = "it_debug_graph_ids.rs"]
mod it_debug_graph_ids;
#[path = "it_decimal_exactness.rs"]
mod it_decimal_exactness;
#[path = "it_edge_annotations.rs"]
mod it_edge_annotations;
#[path = "it_edge_annotations_indexed.rs"]
mod it_edge_annotations_indexed;
#[path = "it_edge_annotations_parse.rs"]
mod it_edge_annotations_parse;
#[path = "it_fast_group_count.rs"]
mod it_fast_group_count;
#[path = "it_file_backed.rs"]
mod it_file_backed;
#[path = "it_file_startup_recovery.rs"]
mod it_file_startup_recovery;
#[path = "it_file_storage_jsonld.rs"]
mod it_file_storage_jsonld;
#[path = "it_fuel_floor.rs"]
mod it_fuel_floor;
#[path = "it_historical_uses_index.rs"]
mod it_historical_uses_index;
#[path = "it_host_plus_n_e2e.rs"]
mod it_host_plus_n_e2e;
#[path = "it_hydration_predicate_gating.rs"]
mod it_hydration_predicate_gating;
#[path = "it_join_batched_overlay.rs"]
mod it_join_batched_overlay;
#[path = "it_named_local_split.rs"]
mod it_named_local_split;
#[path = "it_turtle_star_write_paths.rs"]
mod it_turtle_star_write_paths;
// it_minmax_fast_path_fired is a standalone `[[test]]` bin; see its header.
#[path = "it_read_state_caches.rs"]
mod it_read_state_caches;

// GraphQL is behind a feature flag (async-graphql is a heavy dependency), so
// this module only compiles when it is on.
#[cfg(feature = "graphql")]
#[path = "it_graphql.rs"]
mod it_graphql;
#[cfg(feature = "graphql")]
#[path = "it_graphql_curated.rs"]
mod it_graphql_curated;
#[cfg(feature = "graphql")]
#[path = "it_graphql_limits.rs"]
mod it_graphql_limits;
#[cfg(feature = "graphql")]
#[path = "it_graphql_mutations.rs"]
mod it_graphql_mutations;
#[cfg(feature = "graphql")]
#[path = "it_graphql_policy.rs"]
mod it_graphql_policy;
#[cfg(feature = "graphql")]
#[path = "it_graphql_polish.rs"]
mod it_graphql_polish;
#[cfg(feature = "graphql")]
#[path = "it_graphql_shapes.rs"]
mod it_graphql_shapes;
#[path = "it_minmax_string_fast_path.rs"]
mod it_minmax_string_fast_path;
#[path = "it_mixed_representation.rs"]
mod it_mixed_representation;
#[path = "it_multi_ledger_formatting.rs"]
mod it_multi_ledger_formatting;
#[path = "it_multi_query.rs"]
mod it_multi_query;
#[path = "it_novelty_dictionary_decode.rs"]
mod it_novelty_dictionary_decode;
#[path = "it_novelty_encoded_equality.rs"]
mod it_novelty_encoded_equality;
#[path = "it_order_by_imported_strings.rs"]
mod it_order_by_imported_strings;
#[path = "it_scaling_bench.rs"]
mod it_scaling_bench;
#[path = "it_select_star_novelty.rs"]
mod it_select_star_novelty;
#[path = "it_select_star_novelty_retract.rs"]
mod it_select_star_novelty_retract;
#[path = "it_storage_encrypted.rs"]
mod it_storage_encrypted;
#[path = "it_stream_query.rs"]
mod it_stream_query;
#[path = "it_string_fold_fast_path.rs"]
mod it_string_fold_fast_path;
#[path = "it_tracing_spans.rs"]
mod it_tracing_spans;
#[path = "it_tutorial_end_to_end.rs"]
mod it_tutorial_end_to_end;
#[path = "it_values_type_deleted_repro.rs"]
mod it_values_type_deleted_repro;
#[path = "it_vector_corruption_repro.rs"]
mod it_vector_corruption_repro;
