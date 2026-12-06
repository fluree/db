#[path = "support/mod.rs"]
mod support;

#[path = "it_cached_handle_cow_cancel.rs"]
mod it_cached_handle_cow_cancel;
#[path = "it_cached_handle_cow_recovery.rs"]
mod it_cached_handle_cow_recovery;
#[path = "it_concurrent_update_reconcile.rs"]
mod it_concurrent_update_reconcile;
#[path = "it_cypher_txn.rs"]
mod it_cypher_txn;
#[path = "it_default_graph_name.rs"]
mod it_default_graph_name;
#[path = "it_delete_point_reads.rs"]
mod it_delete_point_reads;
#[path = "it_delete_stored_facts.rs"]
mod it_delete_stored_facts;
#[path = "it_enforce_unique_upsert_indexed.rs"]
mod it_enforce_unique_upsert_indexed;
#[path = "it_export_lists.rs"]
mod it_export_lists;
#[path = "it_ill_typed_json_reads.rs"]
mod it_ill_typed_json_reads;
#[path = "it_ill_typed_literals.rs"]
mod it_ill_typed_literals;
#[path = "it_jsonld_empty_list.rs"]
mod it_jsonld_empty_list;
#[path = "it_jsonld_number_by_value.rs"]
mod it_jsonld_number_by_value;
#[path = "it_jsonld_scoped_term_vocab.rs"]
mod it_jsonld_scoped_term_vocab;
#[path = "it_jsonld_value_object_coercion.rs"]
mod it_jsonld_value_object_coercion;
#[path = "it_jsonld_vocab_as_written.rs"]
mod it_jsonld_vocab_as_written;
#[path = "it_list_identity.rs"]
mod it_list_identity;
#[path = "it_list_storage.rs"]
mod it_list_storage;
mod it_nested_lists;
#[path = "it_numeric_storage_canonical.rs"]
mod it_numeric_storage_canonical;
#[path = "it_overflow_iri_delete_index.rs"]
mod it_overflow_iri_delete_index;
#[path = "it_projection_lists.rs"]
mod it_projection_lists;
#[path = "it_raw_txn_parallel_upload.rs"]
mod it_raw_txn_parallel_upload;
#[path = "it_rdf_text_parity.rs"]
mod it_rdf_text_parity;
#[path = "it_reserved_graph_writes.rs"]
mod it_reserved_graph_writes;
#[path = "it_stable_blank_nodes.rs"]
mod it_stable_blank_nodes;
#[path = "it_staging_compacts_novelty.rs"]
mod it_staging_compacts_novelty;
#[path = "it_temporal_storage_precision.rs"]
mod it_temporal_storage_precision;
#[path = "it_transact.rs"]
mod it_transact;
#[path = "it_transact_conditional.rs"]
mod it_transact_conditional;
#[path = "it_transact_datatype_cancellation.rs"]
mod it_transact_datatype_cancellation;
#[path = "it_transact_growth_slope.rs"]
mod it_transact_growth_slope;
#[path = "it_transact_list_container.rs"]
mod it_transact_list_container;
#[path = "it_transact_list_retract.rs"]
mod it_transact_list_retract;
#[path = "it_transact_object_var.rs"]
mod it_transact_object_var;
#[path = "it_transact_pure_delete_dedup.rs"]
mod it_transact_pure_delete_dedup;
#[path = "it_transact_update.rs"]
mod it_transact_update;
#[path = "it_transact_update_indexed.rs"]
mod it_transact_update_indexed;
#[path = "it_transact_upsert.rs"]
mod it_transact_upsert;
#[path = "it_transact_upsert_indexed.rs"]
mod it_transact_upsert_indexed;
#[path = "it_transaction.rs"]
mod it_transaction;
#[path = "it_trig_insert.rs"]
mod it_trig_insert;
#[path = "it_turtle_empty_collection.rs"]
mod it_turtle_empty_collection;
#[path = "it_txn_meta.rs"]
mod it_txn_meta;
#[path = "it_update_where_novelty_subject.rs"]
mod it_update_where_novelty_subject;
#[path = "it_update_wildcard_delete_indexed.rs"]
mod it_update_wildcard_delete_indexed;
#[path = "it_upsert_duplicate_ids_repro.rs"]
mod it_upsert_duplicate_ids_repro;
#[path = "it_upsert_stored_retractions.rs"]
mod it_upsert_stored_retractions;
