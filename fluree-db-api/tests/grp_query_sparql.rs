#[path = "support/mod.rs"]
mod support;

#[path = "it_query_aggregate_distinct.rs"]
mod it_query_aggregate_distinct;

#[path = "it_query_join_count.rs"]
mod it_query_join_count;

#[path = "it_limit_stops_work.rs"]
mod it_limit_stops_work;
#[path = "it_scan_value_range.rs"]
mod it_scan_value_range;

#[path = "it_graph_scope_streams.rs"]
mod it_graph_scope_streams;

#[path = "it_novelty_subject_iri_formats.rs"]
mod it_novelty_subject_iri_formats;

#[path = "it_node_iri_rendering.rs"]
mod it_node_iri_rendering;

#[path = "it_sparql_xml_repeated_values.rs"]
mod it_sparql_xml_repeated_values;

#[path = "it_overflow_iri_bound_lookups.rs"]
mod it_overflow_iri_bound_lookups;

#[path = "it_correlated_store_ids.rs"]
mod it_correlated_store_ids;

#[path = "it_subject_lookup_misses.rs"]
mod it_subject_lookup_misses;

#[path = "it_novelty_string_lookups.rs"]
mod it_novelty_string_lookups;

#[path = "it_issue_1721_repro.rs"]
mod it_issue_1721_repro;
#[path = "it_issue_1723_sameterm_fold.rs"]
mod it_issue_1723_sameterm_fold;
#[path = "it_issue_1738_scan_narrowing.rs"]
mod it_issue_1738_scan_narrowing;
#[path = "it_issue_2385_filter_const_per_branch.rs"]
mod it_issue_2385_filter_const_per_branch;
#[path = "it_property_join_filters.rs"]
mod it_property_join_filters;
#[path = "it_query_ask.rs"]
mod it_query_ask;
#[path = "it_query_bi_q4.rs"]
mod it_query_bi_q4;
#[path = "it_query_collect.rs"]
mod it_query_collect;
#[path = "it_query_construct.rs"]
mod it_query_construct;
#[path = "it_query_negation.rs"]
mod it_query_negation;
#[path = "it_query_sparql.rs"]
mod it_query_sparql;
#[path = "it_query_sparql_agg_over_group_key.rs"]
mod it_query_sparql_agg_over_group_key;
#[path = "it_query_sparql_annotations.rs"]
mod it_query_sparql_annotations;
#[path = "it_query_sparql_count_distinct_star.rs"]
mod it_query_sparql_count_distinct_star;
#[path = "it_query_sparql_group_concat_iri.rs"]
mod it_query_sparql_group_concat_iri;
#[path = "it_query_sparql_grouped_projection.rs"]
mod it_query_sparql_grouped_projection;
#[path = "it_query_sparql_parse_errors.rs"]
mod it_query_sparql_parse_errors;
#[path = "it_query_sparql_path_literal_object.rs"]
mod it_query_sparql_path_literal_object;
#[path = "it_query_sparql_setop_subselect.rs"]
mod it_query_sparql_setop_subselect;
#[path = "it_query_subquery.rs"]
mod it_query_subquery;
#[path = "it_query_subquery_unbound.rs"]
mod it_query_subquery_unbound;
#[path = "it_query_subselect_correlation.rs"]
mod it_query_subselect_correlation;
#[path = "it_query_ti3.rs"]
mod it_query_ti3;
#[path = "it_query_unwind.rs"]
mod it_query_unwind;
#[path = "it_query_values.rs"]
mod it_query_values;
#[path = "it_values_undef_placement.rs"]
mod it_values_undef_placement;
#[path = "it_w3c_result_formats.rs"]
mod it_w3c_result_formats;

#[path = "it_query_subquery_streaming.rs"]
mod it_query_subquery_streaming;

#[path = "it_union_default_graph.rs"]
mod it_union_default_graph;

#[path = "it_sparql_params.rs"]
mod it_sparql_params;

#[path = "it_query_sparql_vector_constant.rs"]
mod it_query_sparql_vector_constant;

#[path = "it_sparql_list_members.rs"]
mod it_sparql_list_members;
#[path = "it_sparql_lists.rs"]
mod it_sparql_lists;
