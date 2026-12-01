//! A ledger's list storage (`f:dataModel` / `f:listStorage`): set when the
//! ledger is created, by its first transaction, and fixed after.

use fluree_db_api::{CreateLedgerOptions, FlureeBuilder, ListStorage};

const PREFIX: &str = "PREFIX f: <https://ns.flur.ee/db#>\nPREFIX ex: <http://example.org/>\n";

fn rdf_lists() -> CreateLedgerOptions {
    CreateLedgerOptions {
        list_storage: ListStorage::Rdf,
    }
}

/// The SPARQL update `body` on `id`, and the error it is refused with.
async fn sparql(fluree: &fluree_db_api::Fluree, id: &str, body: &str) -> Result<(), String> {
    fluree
        .graph(id)
        .transact()
        .sparql_update(&format!("{PREFIX}{body}"))
        .commit()
        .await
        .map(|_| ())
        .map_err(|e| e.to_string())
}

/// `dataModel.listStorage` in `id`'s ledger info.
async fn list_storage(fluree: &fluree_db_api::Fluree, id: &str) -> String {
    let info = fluree.ledger_info(id).execute().await.expect("ledger info");
    info["dataModel"]["listStorage"]
        .as_str()
        .unwrap_or_else(|| panic!("listStorage in {info}"))
        .to_string()
}

/// The config graph, the config subject and the data model group of `id`,
/// as `ListStorage`'s first transaction names them.
fn names(id: &str) -> (String, String, String) {
    (
        format!("<urn:fluree:{id}#config>"),
        format!("<urn:fluree:{id}:config:ledger>"),
        format!("<urn:fluree:{id}:config:dataModel>"),
    )
}

/// The data model `fields` (on the group) in `id`'s config.
fn data_model(id: &str, fields: &str) -> String {
    let (config, subject, model) = names(id);
    format!(
        "GRAPH {config} {{ {subject} a f:LedgerConfig ; f:dataModel {model} . {model} {fields} }}"
    )
}

/// A ledger created storing RDF lists records that by its first
/// transaction; one created with the defaults stores compact lists and
/// writes nothing.
#[tokio::test]
async fn create_records_the_list_storage() {
    let fluree = FlureeBuilder::memory().build_memory();
    let rdf = fluree
        .create_ledger_with("it/list-storage/rdf:main", rdf_lists())
        .await
        .expect("create");
    assert_eq!(rdf.t(), 1);
    assert_eq!(
        list_storage(&fluree, "it/list-storage/rdf:main").await,
        "rdf"
    );

    let compact = fluree
        .create_ledger_with(
            "it/list-storage/compact:main",
            CreateLedgerOptions::default(),
        )
        .await
        .expect("create");
    assert_eq!(compact.t(), 0);
    assert_eq!(
        list_storage(&fluree, "it/list-storage/compact:main").await,
        "compact"
    );
}

/// Past a ledger's first transaction its list storage does not change: not
/// by setting it, retracting it, or retracting the config subject holding
/// it. Restating it, or stating the default on a ledger of compact lists,
/// changes nothing and is accepted.
#[tokio::test]
async fn the_list_storage_is_fixed_after_the_first_transaction() {
    let fluree = FlureeBuilder::memory().build_memory();
    let id = "it/list-storage/fixed:main";
    fluree.create_ledger_with(id, rdf_lists()).await.unwrap();
    let (config, subject, model) = names(id);
    let fixed = |err: String| {
        assert!(
            err.contains("fixed when the ledger is created")
                && err.contains("RDF lists (f:RdfLists)"),
            "{err}"
        );
    };
    fixed(
        sparql(
            &fluree,
            id,
            &format!(
                "DELETE DATA {{ GRAPH {config} {{ {model} f:listStorage f:RdfLists }} }} ;\n\
                 INSERT DATA {{ GRAPH {config} {{ {model} f:listStorage f:CompactLists }} }}"
            ),
        )
        .await
        .expect_err("switching to compact lists"),
    );
    fixed(
        sparql(
            &fluree,
            id,
            &format!("DELETE DATA {{ GRAPH {config} {{ {model} f:listStorage f:RdfLists }} }}"),
        )
        .await
        .expect_err("retracting the list storage"),
    );
    fixed(
        sparql(
            &fluree,
            id,
            &format!("DELETE DATA {{ GRAPH {config} {{ {subject} a f:LedgerConfig }} }}"),
        )
        .await
        .expect_err("retracting the config subject"),
    );
    sparql(
        &fluree,
        id,
        &format!("INSERT DATA {{ GRAPH {config} {{ {model} f:listStorage f:RdfLists }} }}"),
    )
    .await
    .expect("restating it");
    assert_eq!(list_storage(&fluree, id).await, "rdf");

    let id = "it/list-storage/fixed-compact:main";
    fluree.create_ledger(id).await.unwrap();
    sparql(&fluree, id, "INSERT DATA { ex:s ex:p 1 }")
        .await
        .unwrap();
    let err = sparql(
        &fluree,
        id,
        &format!(
            "INSERT DATA {{ {} }}",
            data_model(id, "f:listStorage f:RdfLists")
        ),
    )
    .await
    .expect_err("RDF lists after the first transaction");
    assert!(
        err.contains("fixed when the ledger is created")
            && err.contains("compact lists (f:CompactLists)"),
        "{err}"
    );
    sparql(
        &fluree,
        id,
        &format!(
            "INSERT DATA {{ {} }}",
            data_model(id, "f:listStorage f:CompactLists")
        ),
    )
    .await
    .expect("stating the default");
    assert_eq!(list_storage(&fluree, id).await, "compact");
}

/// The first transaction sets the list storage only when it writes nothing
/// but config: data beside it would be stored under the config before it.
#[tokio::test]
async fn the_first_transaction_sets_the_list_storage_alone() {
    let fluree = FlureeBuilder::memory().build_memory();
    let id = "it/list-storage/first:main";
    fluree.create_ledger(id).await.unwrap();
    let setting = data_model(id, "f:listStorage f:RdfLists");
    let err = sparql(
        &fluree,
        id,
        &format!("INSERT DATA {{ ex:s ex:p 1 . {setting} }}"),
    )
    .await
    .expect_err("the setting with data");
    assert!(err.contains("a transaction of its own"), "{err}");
    assert_eq!(list_storage(&fluree, id).await, "compact");

    sparql(&fluree, id, &format!("INSERT DATA {{ {setting} }}"))
        .await
        .expect("the setting alone");
    assert_eq!(list_storage(&fluree, id).await, "rdf");
}

/// A data model holds one field, `f:listStorage`, valued `f:CompactLists`
/// or `f:RdfLists`, and sits on the `f:LedgerConfig`. Anything else is
/// refused, `f:overrideControl` included.
#[tokio::test]
async fn a_data_model_holds_only_its_list_storage() {
    let fluree = FlureeBuilder::memory().build_memory();
    for (name, fields) in [
        (
            "override",
            "f:listStorage f:RdfLists ; f:overrideControl f:OverrideNone",
        ),
        ("field", "f:listStorage f:RdfLists ; f:otherSetting true"),
        ("value", "f:listStorage f:SharedLists"),
        ("string", "f:listStorage \"RdfLists\""),
    ] {
        let id = format!("it/list-storage/holds-{name}:main");
        fluree.create_ledger(&id).await.unwrap();
        let err = sparql(
            &fluree,
            &id,
            &format!("INSERT DATA {{ {} }}", data_model(&id, fields)),
        )
        .await
        .expect_err(name);
        assert!(err.contains("f:dataModel has one field"), "{name}: {err}");
    }

    let id = "it/list-storage/holds-graph:main";
    fluree.create_ledger(id).await.unwrap();
    let (config, subject, model) = names(id);
    let err = sparql(
        &fluree,
        id,
        &format!(
            "INSERT DATA {{ GRAPH {config} {{ {subject} a f:LedgerConfig ; \
             f:graphOverrides <urn:g1> . <urn:g1> a f:GraphConfig ; f:targetGraph ex:g ; \
             f:dataModel {model} . {model} f:listStorage f:RdfLists }} }}"
        ),
    )
    .await
    .expect_err("a data model on a graph override");
    assert!(
        err.contains("belongs on the ledger's f:LedgerConfig"),
        "{err}"
    );
}

/// A branch reads the list storage its ledger was created with.
#[tokio::test]
async fn a_branch_keeps_the_list_storage() {
    let fluree = FlureeBuilder::memory().build_memory();
    fluree
        .create_ledger_with("it/list-storage/branch:main", rdf_lists())
        .await
        .unwrap();
    fluree
        .create_branch("it/list-storage/branch", "dev", None, None)
        .await
        .unwrap();
    assert_eq!(
        list_storage(&fluree, "it/list-storage/branch:dev").await,
        "rdf"
    );
}

// ---------------------------------------------------------------------------
// Writing to a ledger of RDF lists
// ---------------------------------------------------------------------------

/// A ledger of RDF lists named `name`.
async fn rdf_ledger(fluree: &fluree_db_api::Fluree, name: &str) -> String {
    let id = format!("it/list-storage/{name}:main");
    fluree.create_ledger_with(&id, rdf_lists()).await.unwrap();
    id
}

/// The rows of a SPARQL `query` on `id`, sorted, each its values; a blank
/// node is `"_:"`.
async fn rows(fluree: &fluree_db_api::Fluree, id: &str, query: &str) -> Vec<Vec<String>> {
    let ledger = fluree.ledger(id).await.expect("load");
    let text =
        format!("{PREFIX}PREFIX rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#>\n{query}");
    let result = crate::support::query_sparql(fluree, &ledger, &text)
        .await
        .unwrap_or_else(|e| panic!("query: {e}\n{text}"))
        .to_jsonld(&ledger.snapshot)
        .expect("to_jsonld");
    let value = |v: &serde_json::Value| {
        let id = v
            .as_str()
            .or_else(|| v.get("@id").and_then(|id| id.as_str()));
        match id {
            Some(id) if id.starts_with("_:") => "_:".to_string(),
            _ => match v {
                serde_json::Value::String(s) => s.clone(),
                other => other.to_string(),
            },
        }
    };
    let mut rows: Vec<Vec<String>> = crate::support::normalize_rows(&result)
        .iter()
        .map(|row| match row {
            serde_json::Value::Array(values) => values.iter().map(value).collect(),
            other => vec![value(other)],
        })
        .collect();
    rows.sort();
    rows
}

/// The number of `rdf:first` cells `id` stores.
async fn cells(fluree: &fluree_db_api::Fluree, id: &str) -> usize {
    rows(fluree, id, "SELECT ?c WHERE { ?c rdf:first ?f }")
        .await
        .len()
}

/// `ex:s ex:p`'s value in a JSON-LD crawl of `id`.
async fn crawl(fluree: &fluree_db_api::Fluree, id: &str) -> serde_json::Value {
    let ledger = fluree.ledger(id).await.expect("load");
    let query = serde_json::json!({
        "@context": {"ex": "http://example.org/"},
        "select": {"ex:s": ["*"]}
    });
    let out = crate::support::query_jsonld_formatted(fluree, &ledger, &query)
        .await
        .unwrap_or_else(|e| panic!("crawl: {e}"));
    out[0]["ex:p"].clone()
}

/// Every way of writing a list, a list of lists included, stores the cells
/// RDF defines: `ex:s ex:p ?o` binds the head cell, a walk reaches the
/// members, and a JSON-LD crawl reads the list. Before and after indexing.
#[tokio::test]
async fn every_syntax_stores_rdf_lists_as_their_cells() {
    let fluree = FlureeBuilder::memory().build_memory();
    let writes: [(&str, &str); 5] = [
        ("jsonld", ""),
        ("turtle", "ex:s ex:p ( 1 2 3 ) ."),
        ("sparql", "INSERT DATA { ex:s ex:p ( 1 2 3 ) }"),
        (
            "spelled",
            "@prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .\n\
             ex:s ex:p _:a . _:a rdf:first 1 ; rdf:rest _:b . _:b rdf:first 2 ; rdf:rest _:c .\n\
             _:c rdf:first 3 ; rdf:rest rdf:nil .",
        ),
        ("nested", "ex:s ex:p ( ( 1 2 ) 3 ) ."),
    ];
    for (name, write) in writes {
        let id = rdf_ledger(&fluree, &format!("syntax-{name}")).await;
        match name {
            "jsonld" => {
                fluree
                    .graph(&id)
                    .transact()
                    .insert(&serde_json::json!({
                        "@context": {"ex": "http://example.org/"},
                        "@id": "ex:s", "ex:p": {"@list": [1, 2, 3]}
                    }))
                    .commit()
                    .await
                    .unwrap();
            }
            "sparql" => sparql(&fluree, &id, write).await.unwrap(),
            _ => {
                fluree
                    .graph(&id)
                    .transact()
                    .insert_turtle(&format!("@prefix ex: <http://example.org/> .\n{write}"))
                    .commit()
                    .await
                    .unwrap_or_else(|e| panic!("{name}: {e}"));
            }
        }
        let (members, crawled, cell_count) = match name {
            "nested" => (
                vec![vec!["3".to_string()], vec!["_:".to_string()]],
                serde_json::json!({"@list": [{"@list": [1, 2]}, 3]}),
                4,
            ),
            _ => (
                vec![vec!["1".into()], vec!["2".into()], vec!["3".into()]],
                serde_json::json!({"@list": [1, 2, 3]}),
                3,
            ),
        };
        for pass in ["novelty", "index"] {
            if pass == "index" {
                crate::support::rebuild_and_publish_index(&fluree, &id).await;
            }
            assert_eq!(
                rows(&fluree, &id, "SELECT ?o WHERE { ex:s ex:p ?o }").await,
                vec![vec!["_:".to_string()]],
                "{name} ({pass}): the owner holds the head cell"
            );
            assert_eq!(cells(&fluree, &id).await, cell_count, "{name} ({pass})");
            assert_eq!(
                rows(
                    &fluree,
                    &id,
                    "SELECT ?v WHERE { ex:s ex:p/rdf:rest*/rdf:first ?v }"
                )
                .await,
                members,
                "{name} ({pass}): the walk"
            );
            assert_eq!(
                crawl(&fluree, &id).await,
                crawled,
                "{name} ({pass}): the crawl"
            );
        }
    }
}

/// Writing the same list again writes a second list, as RDF has it: each
/// `( … )` is fresh blank nodes. A `DELETE WHERE` collection deletes the
/// cells it matches.
#[tokio::test]
async fn rdf_lists_are_written_and_deleted_as_triples() {
    let fluree = FlureeBuilder::memory().build_memory();
    let id = rdf_ledger(&fluree, "again").await;
    for _ in 0..2 {
        sparql(&fluree, &id, "INSERT DATA { ex:s ex:p ( 1 2 ) }")
            .await
            .unwrap();
    }
    assert_eq!(cells(&fluree, &id).await, 4, "two lists");
    assert_eq!(
        rows(&fluree, &id, "SELECT ?o WHERE { ex:s ex:p ?o }")
            .await
            .len(),
        2
    );
    sparql(&fluree, &id, "DELETE WHERE { ex:s ex:p ( 1 2 ) }")
        .await
        .unwrap();
    assert_eq!(cells(&fluree, &id).await, 0, "both lists' cells deleted");
    assert!(rows(&fluree, &id, "SELECT ?o WHERE { ex:s ex:p ?o }")
        .await
        .is_empty());
}

/// A `@list` in a JSON-LD delete names a compact list by its members; a
/// ledger of RDF lists refuses it rather than deleting nothing.
#[tokio::test]
async fn a_jsonld_list_delete_is_refused_for_rdf_lists() {
    let fluree = FlureeBuilder::memory().build_memory();
    let id = rdf_ledger(&fluree, "jsonld-delete").await;
    sparql(&fluree, &id, "INSERT DATA { ex:s ex:p ( 1 2 ) }")
        .await
        .unwrap();
    let err = fluree
        .graph(&id)
        .transact()
        .update(&serde_json::json!({
            "@context": {"ex": "http://example.org/"},
            "delete": {"@id": "ex:s", "ex:p": {"@list": [1, 2]}}
        }))
        .commit()
        .await
        .expect_err("a @list delete");
    assert!(err.to_string().contains("stores RDF lists"), "{err}");
    assert_eq!(cells(&fluree, &id).await, 2);
}

/// The operations of one request store lists as the ledger did before the
/// request: one that retracts the setting, and one that restates it after,
/// do not make the operation between them store compact lists.
#[tokio::test]
async fn a_request_stores_lists_as_the_ledger_did_before_it() {
    let fluree = FlureeBuilder::memory().build_memory();
    let id = rdf_ledger(&fluree, "request").await;
    let (config, _, model) = names(&id);
    let setting = format!("GRAPH {config} {{ {model} f:listStorage f:RdfLists }}");
    sparql(
        &fluree,
        &id,
        &format!(
            "DELETE DATA {{ {setting} }} ;\nINSERT DATA {{ ex:s ex:p ( 1 2 ) }} ;\n\
             INSERT DATA {{ {setting} }}"
        ),
    )
    .await
    .expect("the request");
    assert_eq!(list_storage(&fluree, &id).await, "rdf");
    assert_eq!(cells(&fluree, &id).await, 2);
}

/// A data model that is not a node is not skipped as no data model: the
/// first transaction is refused rather than setting compact lists for good.
#[tokio::test]
async fn a_data_model_that_is_not_a_node_is_refused() {
    let fluree = FlureeBuilder::memory().build_memory();
    let id = "it/list-storage/literal-model:main";
    fluree.create_ledger(id).await.unwrap();
    let (config, subject, _) = names(id);
    let err = sparql(
        &fluree,
        id,
        &format!(
            "INSERT DATA {{ GRAPH {config} {{ {subject} a f:LedgerConfig ; f:dataModel 42 }} }}"
        ),
    )
    .await
    .expect_err("a literal data model");
    assert!(err.contains("not a node"), "{err}");
    sparql(
        &fluree,
        id,
        &format!(
            "INSERT DATA {{ {} }}",
            data_model(id, "f:listStorage f:RdfLists")
        ),
    )
    .await
    .expect("the setting after");
    assert_eq!(list_storage(&fluree, id).await, "rdf");
}

/// An import into a named graph of a ledger of RDF lists stores each list
/// as its cells.
#[tokio::test]
async fn an_import_into_a_graph_stores_rdf_lists_as_their_cells() {
    let fluree = FlureeBuilder::memory().build_memory();
    let id = rdf_ledger(&fluree, "graph-import").await;
    let source = tempfile::tempdir().unwrap();
    std::fs::write(
        source.path().join("lists.ttl"),
        "@prefix ex: <http://example.org/> .\nex:s ex:p ( ( 1 2 ) 3 ) .\n",
    )
    .unwrap();
    fluree
        .import_into_graph(&id, "http://example.org/g")
        .import(source.path())
        .threads(1)
        .memory_budget_mb(256)
        .execute()
        .await
        .expect("import");
    assert_eq!(
        rows(
            &fluree,
            &id,
            "SELECT ?o WHERE { GRAPH ex:g { ex:s ex:p ?o } }"
        )
        .await,
        vec![vec!["_:".to_string()]]
    );
    assert_eq!(
        rows(
            &fluree,
            &id,
            "SELECT ?c WHERE { GRAPH ex:g { ?c rdf:first ?f } }"
        )
        .await
        .len(),
        4
    );
    assert_eq!(
        rows(
            &fluree,
            &id,
            "SELECT ?v WHERE { GRAPH ex:g { ex:s ex:p/rdf:rest*/rdf:first/rdf:rest*/rdf:first ?v } }"
        )
        .await,
        vec![vec!["1".to_string()], vec!["2".to_string()]]
    );
}

// ---------------------------------------------------------------------------
// Pushing to a ledger of RDF lists
// ---------------------------------------------------------------------------

/// `id`'s commits, oldest first, and the txn blobs they reference.
async fn commits_of(
    fluree: &fluree_db_api::Fluree,
    id: &str,
) -> (
    Vec<fluree_db_core::Commit>,
    std::collections::HashMap<String, fluree_db_api::Base64Bytes>,
) {
    let handle = fluree.ledger_cached(id).await.expect("handle");
    let export = fluree
        .export_commit_range(
            &handle,
            &fluree_db_api::ExportCommitsRequest {
                limit: Some(10),
                ..Default::default()
            },
        )
        .await
        .expect("export");
    let commits = export
        .commits
        .iter()
        .rev()
        .map(|c| fluree_db_core::commit::codec::read_commit(&c.0).expect("decode"))
        .collect();
    (commits, export.blobs)
}

/// Push `commits` to a new ledger named `name`.
async fn push_to_new(
    fluree: &fluree_db_api::Fluree,
    name: &str,
    commits: &[fluree_db_core::Commit],
    blobs: &std::collections::HashMap<String, fluree_db_api::Base64Bytes>,
) -> Result<String, String> {
    let id = format!("it/list-storage/push-{name}:main");
    fluree.create_ledger(&id).await.unwrap();
    let request = fluree_db_api::PushCommitsRequest {
        commits: commits
            .iter()
            .map(|c| {
                fluree_db_api::Base64Bytes(
                    fluree_db_core::commit::codec::write_commit(c, false, None)
                        .expect("encode")
                        .bytes,
                )
            })
            .collect(),
        blobs: blobs.clone(),
        ..Default::default()
    };
    fluree
        .push_commits(
            &id,
            request,
            &fluree_db_api::GovernanceOptions::default(),
            &fluree_db_api::IndexConfig {
                reindex_min_bytes: 100_000,
                reindex_max_bytes: 1_000_000_000,
            },
        )
        .await
        .map(|_| id)
        .map_err(|e| e.to_string())
}

/// A push carries a ledger of RDF lists over, its first commit setting the
/// list storage. It may not set the storage with data beside it, change it
/// after, or place list members by position in a ledger of RDF lists.
#[tokio::test]
async fn a_push_keeps_the_list_storage_fixed() {
    use fluree_db_core::{Flake, FlakeMeta, FlakeValue};
    let fluree = FlureeBuilder::memory().build_memory();
    let source = rdf_ledger(&fluree, "push-source").await;
    sparql(&fluree, &source, "INSERT DATA { ex:s ex:p ( 1 2 ) }")
        .await
        .unwrap();
    let (commits, blobs) = commits_of(&fluree, &source).await;
    let [setting, list]: [fluree_db_core::Commit; 2] = commits.try_into().expect("two commits");

    let id = push_to_new(&fluree, "carried", &[setting.clone(), list.clone()], &blobs)
        .await
        .expect("the source's commits");
    assert_eq!(list_storage(&fluree, &id).await, "rdf");
    assert_eq!(cells(&fluree, &id).await, 2);

    // The setting with data beside it.
    let mut with_data = setting.clone();
    let typed = with_data
        .flakes
        .iter()
        .find(|f| f.p.name_str() == "type")
        .expect("the config subject's type")
        .clone();
    with_data.flakes.push(Flake::new(
        typed.s, typed.p, typed.o, typed.dt, typed.t, true, None,
    ));
    let err = push_to_new(&fluree, "with-data", &[with_data], &blobs)
        .await
        .expect_err("the setting with data");
    assert!(err.contains("a transaction of its own"), "{err}");

    // A later commit retracting the setting.
    let mut retracts = list.clone();
    let mut stored = setting
        .flakes
        .iter()
        .find(|f| f.p.name_str() == "listStorage")
        .expect("the setting")
        .clone();
    stored.t = retracts.t;
    stored.op = false;
    retracts.flakes.push(stored);
    let err = push_to_new(&fluree, "retracts", &[setting.clone(), retracts], &blobs)
        .await
        .expect_err("retracting the setting");
    assert!(err.contains("fixed when the ledger is created"), "{err}");

    // The list's members placed by position, as compact storage holds them.
    let mut placed = list.clone();
    let owner = placed
        .flakes
        .iter()
        .find(|f| f.p.name_str() == "p")
        .expect("the owner's statement")
        .clone();
    let first = placed
        .flakes
        .iter()
        .find(|f| f.p.name_str() == "first")
        .expect("a cell")
        .clone();
    placed.flakes = (0..2)
        .map(|i| {
            Flake::new(
                owner.s.clone(),
                owner.p.clone(),
                FlakeValue::Long(i64::from(i) + 1),
                first.dt.clone(),
                owner.t,
                true,
                Some(FlakeMeta::with_index(i)),
            )
        })
        .collect();
    let err = push_to_new(&fluree, "placed", &[setting, placed], &blobs)
        .await
        .expect_err("placed members");
    assert!(err.contains("stores list members by position"), "{err}");
}

// ---------------------------------------------------------------------------
// A data model this release does not know
// ---------------------------------------------------------------------------

/// Commit `flakes`, built over `id`'s head, through the low-level commit
/// path, which runs no config checks: as a later release might write.
async fn commit_unchecked(
    fluree: &fluree_db_api::Fluree,
    id: &str,
    flakes: impl FnOnce(&fluree_db_api::LedgerState) -> Vec<fluree_db_core::Flake>,
) {
    use fluree_db_core::CONFIG_GRAPH_ID;
    let base = fluree.ledger(id).await.unwrap();
    let ns = fluree_db_transact::NamespaceRegistry::from_db(&base.snapshot);
    let flakes = flakes(&base);
    let routing: std::collections::HashMap<_, _> = flakes
        .iter()
        .filter_map(|f| f.g.clone())
        .map(|g| (g, CONFIG_GRAPH_ID))
        .collect();
    let view = fluree_db_transact::stage_flakes(
        base,
        flakes,
        fluree_db_transact::StageOptions::default().with_graph_ids(&routing),
    )
    .await
    .unwrap();
    fluree
        .commit_staged(
            view,
            ns,
            &fluree_db_api::IndexConfig {
                reindex_min_bytes: 100_000,
                reindex_max_bytes: 1_000_000_000,
            },
            Default::default(),
        )
        .await
        .unwrap();
    fluree.disconnect_ledger(id).await;
}

/// `id`'s data model gains a field this release does not know.
async fn add_unknown_field(fluree: &fluree_db_api::Fluree, id: &str) {
    use fluree_db_core::{Flake, FlakeValue, Sid};
    use fluree_vocab::namespaces::{FLUREE_DB, XSD};
    commit_unchecked(fluree, id, |base| {
        let sid = |iri: String| base.snapshot.encode_iri(&iri).unwrap();
        vec![Flake::new_in_graph(
            sid(format!("urn:fluree:{id}#config")),
            sid(format!("urn:fluree:{id}:config:dataModel")),
            Sid::new(FLUREE_DB, "futureSetting"),
            FlakeValue::Boolean(true),
            Sid::new(XSD, "boolean"),
            base.t() + 1,
            true,
            None,
        )]
    })
    .await;
    assert_eq!(list_storage(fluree, id).await, "unknown");
}

fn refused_unknown(what: &str, result: Result<impl std::fmt::Debug, impl std::fmt::Display>) {
    match result {
        Ok(ok) => panic!("{what} was accepted: {ok:?}"),
        Err(e) => assert!(
            e.to_string().contains("which this release does not know"),
            "{what}: {e}"
        ),
    }
}

/// A ledger whose data model holds what this release does not know takes no
/// write from it: no transaction, merge, fast-forward, revert or rebase.
#[tokio::test]
async fn an_unknown_data_model_refuses_every_branch_operation() {
    use fluree_db_api::{CommitRef, ConflictStrategy};
    let fluree = FlureeBuilder::memory().build_memory();
    let name = "it/list-storage/unknown";
    let id = rdf_ledger(&fluree, "unknown").await;
    let branch = |b: &str| format!("{name}:{b}");
    sparql(&fluree, &id, "INSERT DATA { ex:s ex:p 1 }")
        .await
        .unwrap();
    let written = fluree
        .ledger(&id)
        .await
        .unwrap()
        .head_commit_id
        .clone()
        .unwrap();
    fluree
        .create_branch(name, "ahead", None, None)
        .await
        .unwrap();
    sparql(&fluree, &branch("ahead"), "INSERT DATA { ex:s ex:q 2 }")
        .await
        .unwrap();
    fluree
        .create_branch(name, "behind", None, None)
        .await
        .unwrap();
    add_unknown_field(&fluree, &id).await;
    fluree
        .create_branch(name, "after", None, None)
        .await
        .unwrap();
    commit_unchecked(&fluree, &branch("after"), |base| {
        let sid = |iri: &str| base.snapshot.encode_iri(iri).unwrap();
        vec![fluree_db_core::Flake::new(
            sid("http://example.org/s"),
            sid("http://example.org/r"),
            fluree_db_core::FlakeValue::Long(3),
            sid("http://www.w3.org/2001/XMLSchema#integer"),
            base.t() + 1,
            true,
            None,
        )]
    })
    .await;

    refused_unknown(
        "an insert",
        sparql(&fluree, &id, "INSERT DATA { ex:s ex:q 4 }").await,
    );
    refused_unknown(
        "a revert",
        fluree
            .revert_commit(
                name,
                "main",
                CommitRef::Exact(written),
                ConflictStrategy::TakeSource,
            )
            .await,
    );
    refused_unknown(
        "a merge",
        fluree
            .merge_branch(name, "ahead", None, ConflictStrategy::TakeSource)
            .await,
    );
    refused_unknown(
        "a fast-forward merge",
        fluree
            .merge_branch(name, "after", None, ConflictStrategy::TakeSource)
            .await,
    );
    refused_unknown(
        "a rebase",
        fluree
            .rebase_branch(name, "ahead", ConflictStrategy::TakeSource)
            .await,
    );
    refused_unknown(
        "a fast-forward rebase",
        fluree
            .rebase_branch(name, "behind", ConflictStrategy::TakeSource)
            .await,
    );
    assert_eq!(
        rows(&fluree, &id, "SELECT ?p ?o WHERE { ex:s ?p ?o }").await,
        vec![vec!["ex:p".to_string(), "1".to_string()]]
    );
    assert_eq!(
        rows(
            &fluree,
            &branch("behind"),
            "SELECT ?p ?o WHERE { ex:s ?p ?o }"
        )
        .await,
        vec![vec!["ex:p".to_string(), "1".to_string()]]
    );
}

/// An erasure on a ledger whose data model holds what this release does not
/// know is refused: it cannot tell that it erases everything it should.
#[tokio::test]
async fn an_unknown_data_model_refuses_an_erasure() {
    use fluree_db_api::retention::erasure::{ErasureConfig, ErasureRequest, Verifier};
    use fluree_db_api::retention::FactSelector;
    let dir = tempfile::tempdir().unwrap();
    let fluree = FlureeBuilder::file(dir.path().to_string_lossy().to_string())
        .without_indexing()
        .with_erasure(ErasureConfig {
            prover: std::sync::Arc::new(fluree_db_erasure::testing::NativeProver::default()),
            verifier: std::sync::Arc::new(Verifier::accepting_dev_receipts()),
            retry_ms: 10,
        })
        .build()
        .unwrap();
    let id = rdf_ledger(&fluree, "unknown-erasure").await;
    sparql(&fluree, &id, "INSERT DATA { ex:s ex:p 1 }")
        .await
        .unwrap();
    add_unknown_field(&fluree, &id).await;
    let request = ErasureRequest {
        matching: vec![FactSelector {
            subject: "http://example.org/s".into(),
            predicate: "http://example.org/p".into(),
            graph: None,
            object: Some(serde_json::json!(1)),
        }],
        ..Default::default()
    };
    refused_unknown(
        "an erasure",
        fluree.erase_occurrences(&id, request, None).await,
    );
    assert_eq!(
        rows(&fluree, &id, "SELECT ?o WHERE { ex:s ex:p ?o }").await,
        vec![vec!["1".to_string()]]
    );
}

/// A removal or an erasure of the setting is refused: neither changes a
/// ledger's list storage, as no transaction does.
#[tokio::test]
async fn a_removal_or_erasure_keeps_the_list_storage() {
    use fluree_db_api::retention::erasure::{ErasureConfig, ErasureRequest, Verifier};
    use fluree_db_api::retention::{FactSelector, RemovalRequest};
    let dir = tempfile::tempdir().unwrap();
    let fluree = FlureeBuilder::file(dir.path().to_string_lossy().to_string())
        .without_indexing()
        .with_erasure(ErasureConfig {
            prover: std::sync::Arc::new(fluree_db_erasure::testing::NativeProver::default()),
            verifier: std::sync::Arc::new(Verifier::accepting_dev_receipts()),
            retry_ms: 10,
        })
        .build()
        .unwrap();
    let id = rdf_ledger(&fluree, "removal").await;
    let (config, _, model) = names(&id);
    let setting = || FactSelector {
        subject: model.trim_matches(['<', '>']).to_string(),
        predicate: "https://ns.flur.ee/db#listStorage".into(),
        graph: Some(config.trim_matches(['<', '>']).to_string()),
        object: Some(serde_json::json!({"@id": "https://ns.flur.ee/db#RdfLists"})),
    };
    let removal = fluree
        .remove_occurrences(
            &id,
            RemovalRequest {
                occurrences: vec![],
                matching: vec![setting()],
            },
        )
        .await
        .expect_err("a removal changed the list storage");
    assert!(removal.to_string().contains("fixed"), "{removal}");
    let erasure = fluree
        .erase_occurrences(
            &id,
            ErasureRequest {
                matching: vec![setting()],
                ..Default::default()
            },
            None,
        )
        .await
        .expect_err("an erasure changed the list storage");
    assert!(erasure.to_string().contains("fixed"), "{erasure}");
    assert_eq!(list_storage(&fluree, &id).await, "rdf");
}

/// A ledger of RDF lists stores them so after its index is rebuilt, which
/// starts the novelty's config-write marker again.
#[tokio::test]
async fn rdf_lists_hold_across_a_reindex() {
    let fluree = FlureeBuilder::memory().build_memory();
    let id = rdf_ledger(&fluree, "reindex").await;
    crate::support::rebuild_and_publish_index(&fluree, &id).await;
    sparql(&fluree, &id, "INSERT DATA { ex:s ex:p (1 2) }")
        .await
        .unwrap();
    assert_eq!(cells(&fluree, &id).await, 2);
}

/// The documented way to replace a list in a ledger of RDF lists deletes
/// the old list's cells and leaves only the new one's.
#[tokio::test]
async fn replacing_an_rdf_list_deletes_its_cells() {
    let fluree = FlureeBuilder::memory().build_memory();
    let id = rdf_ledger(&fluree, "replace").await;
    sparql(
        &fluree,
        &id,
        r#"INSERT DATA { ex:s ex:p ( "chop" "fry" "serve" ) }"#,
    )
    .await
    .unwrap();
    sparql(
        &fluree,
        &id,
        r#"PREFIX rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#>
        DELETE { ex:s ex:p ?head . ?cell rdf:first ?first ; rdf:rest ?rest }
        WHERE  { ex:s ex:p ?head . ?head rdf:rest* ?cell . ?cell rdf:first ?first ; rdf:rest ?rest } ;
        INSERT DATA { ex:s ex:p ( "chop" "fry" ) }"#,
    )
    .await
    .unwrap();
    assert_eq!(cells(&fluree, &id).await, 2);
    assert_eq!(
        crawl(&fluree, &id).await,
        serde_json::json!({"@list": ["chop", "fry"]})
    );
}
