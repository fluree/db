//! ImportSink — a `GraphSink` that streams triples directly to a `StreamingCommitWriter`.
//!
//! Like [`FlakeSink`](crate::flake_sink::FlakeSink), this resolves parser events
//! (IRIs, blank nodes, literals) into `Flake` components. But instead of
//! accumulating `Vec<Flake>`, each flake is immediately pushed to a
//! [`StreamingCommitWriter`](crate::commit_v2::StreamingCommitWriter) which
//! encodes the op and spools it through zstd compression to a tempfile.
//!
//! This eliminates the intermediate flake buffer entirely, keeping memory
//! bounded regardless of how large the input is.
//!
//! ## Spool integration (Tier 2)
//!
//! When a [`SpoolContext`] is attached, each triple is also written as a 44-byte
//! [`RunRecord`](fluree_db_binary_index::RunRecord) to a spool file.
//! Subject and string IDs are **chunk-local** sequential counters assigned by
//! per-chunk dictionaries ([`ChunkSubjectDict`], [`ChunkStringDict`]). After all
//! chunks are parsed, a merge pass deduplicates across chunks and builds remap
//! tables. Parallel remap threads then convert chunk-local IDs to global IDs
//! and produce sorted run files for the index builder.
//!
//! Predicates, datatypes, and graphs use **globally-assigned IDs** via
//! [`SharedDictAllocator`] worker caches — no remap needed for those domains.

mod inner {
    use crate::commit_v2::StreamingCommitWriter;
    use crate::datatype_limit::MAX_NON_RESERVED_DATATYPES;
    use crate::error::TransactError;
    use crate::generate::{infer_datatype, DT_ID, DT_JSON, DT_STRING};
    use crate::namespace::{NamespaceRegistry, NsAllocator, SharedNamespaceAllocator, WorkerCache};
    use crate::value_convert::{convert_native_literal, convert_string_literal, LiteralCheck};
    use fluree_db_binary_index::format::run_record::LIST_INDEX_NONE;
    use fluree_db_binary_index::RunRecord;
    use fluree_db_core::commit::codec::CommitCodecError;
    use fluree_db_core::ledger_config::ListStorage;
    use fluree_db_core::subject_id::SubjectId;
    use fluree_db_core::value_id::{ObjKey, ObjKind};
    use fluree_db_core::vector::VectorError;
    use fluree_db_core::DatatypeConstraint;
    use fluree_db_core::{DatatypeDictId, Flake, FlakeMeta, FlakeValue, GraphId, Sid};
    use fluree_db_indexer::run_index::chunk_dict::{ChunkStringDict, ChunkSubjectDict};
    use fluree_db_indexer::run_index::global_dict::{DictWorkerCache, SharedDictAllocator};
    use fluree_db_indexer::run_index::shared_pool::{SharedNumBigPool, SharedVectorArenaPool};
    use fluree_db_indexer::run_index::spool::{SpoolFileInfo, SpoolWriter};
    use fluree_graph_ir::syntax::reserved_blank_label;
    use fluree_graph_ir::{Datatype, GraphSink, LiteralValue, SinkError, SinkResult, TermId};
    use rayon::prelude::*;
    use rustc_hash::FxHashMap;
    use std::collections::{HashMap, HashSet};
    use std::sync::Arc;

    /// An import sink's deferred failure as the import reports it: a value
    /// the ledger refuses (an `Invalid vector`, the datatype limit) keeps the
    /// type a transaction's refusal has; anything else failed to encode.
    pub fn encode_failure(error: TransactError) -> TransactError {
        match error {
            TransactError::CommitCodec(e) => {
                TransactError::Parse(format!("flake encode error: {e}"))
            }
            refused => refused,
        }
    }

    // -----------------------------------------------------------------------
    // ResolvedTerm — local term representation (same shape as FlakeSink's)
    // -----------------------------------------------------------------------

    /// A term resolved to its Flake-ready form.
    enum ResolvedTerm {
        /// IRI (already resolved to a Sid)
        Sid(Sid),
        /// Blank node: its Sid, and its index in [`ImportSink::cells`].
        Blank { sid: Sid, cell: u32 },
        /// Literal value with datatype constraint
        Literal {
            value: FlakeValue,
            dtc: DatatypeConstraint,
        },
    }

    /// What a chunk knows of one of its blank nodes as a possible cell of a
    /// list written out as `rdf:first` / `rdf:rest` triples
    /// ([`crate::lists::chain_lists`]).
    #[derive(Clone, Copy)]
    struct Cell {
        /// Anonymous: nothing outside its statement can name it.
        anon: bool,
        /// No cell: it says more than its `rdf:first` and `rdf:rest`, a
        /// triple written straight away names it, or two held triples do.
        out: bool,
        /// A held triple names it.
        named: bool,
        /// The held edge naming it, by index in [`ImportSink::held`], until
        /// that edge is written.
        edge: u32,
    }

    const NO_EDGE: u32 = u32::MAX;
    const NO_GRAPH: u32 = u32::MAX;

    /// A triple held until the chunk ends, by its terms: a cell's
    /// `rdf:first` or `rdf:rest`, or an edge to a blank node that may head a
    /// list.
    #[derive(Clone, Copy)]
    struct Held {
        s: TermId,
        p: TermId,
        o: TermId,
        /// Its `named_graphs` slot, or [`NO_GRAPH`].
        graph: u32,
        /// Not yet written.
        live: bool,
    }

    /// A list a `( … )` began: its members, compact, the label its chain's
    /// cells would be minted under, and the members' terms that are blank
    /// nodes.
    struct BegunList {
        members: Vec<Flake>,
        cells: String,
        blanks: Vec<TermId>,
    }

    /// What a chunk of a document cut into several hands on for lists: the
    /// triples that may yet form one, and the lists naming blank nodes that
    /// may head one, which only the whole document decides
    /// ([`decide_carried_lists`]). Every chunk hands one on, holding nothing
    /// or not: its subject dictionary may rule out another chunk's cells.
    pub struct ListCarry {
        /// The document's skolem base: its blank nodes are
        /// `fdb-{skolem_base}-…`.
        skolem_base: String,
        /// The chunk's index, which names its subject dictionary.
        chunk_idx: usize,
        /// The cells' `rdf:first` and `rdf:rest`, or every triple of a
        /// rebuilt batch.
        flakes: Vec<Flake>,
        lists: Vec<crate::lists::PendingList>,
        /// The chunk's other held triples, edges to blank nodes it does not
        /// describe, which may wait on disk ([`Self::spill`]).
        edges: CarriedEdges,
    }

    impl ListCarry {
        /// A chunk of the document `skolem_base` holding nothing back, whose
        /// subject dictionary still rules out cells.
        pub fn of_chunk(skolem_base: String, chunk_idx: usize) -> Self {
            Self::rebuilt(skolem_base, chunk_idx, Vec::new())
        }

        /// The triples of a held-back batch's lists, stored as triples after
        /// all ([`rebuild_candidates`]), as chunk `chunk_idx` of the document
        /// `skolem_base` holds them back.
        pub fn rebuilt(skolem_base: String, chunk_idx: usize, flakes: Vec<Flake>) -> Self {
            Self {
                skolem_base,
                chunk_idx,
                flakes,
                lists: Vec::new(),
                edges: CarriedEdges::Held(Vec::new()),
            }
        }

        /// Whether the chunk held nothing back.
        pub fn is_empty(&self) -> bool {
            self.flakes.is_empty() && self.lists.is_empty() && self.edges.is_empty()
        }

        /// Write the chunk's edges out to `dir`: they are not read again
        /// until every chunk is in, and in a document whose blank nodes are
        /// described apart from their edges there is one for nearly every
        /// blank node.
        pub fn spill(&mut self, dir: &std::path::Path) -> std::io::Result<()> {
            let CarriedEdges::Held(edges) = &self.edges else {
                return Ok(());
            };
            if edges.is_empty() {
                return Ok(());
            }
            let bytes = fluree_db_core::commit::codec::encode_flake_batch(edges)
                .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
            let path = dir.join(format!("chunk_{}.carry", self.chunk_idx));
            std::fs::write(&path, bytes)?;
            self.edges = CarriedEdges::Spilled {
                path,
                count: edges.len(),
            };
            Ok(())
        }
    }

    /// A chunk's carried edges, held or written out ([`ListCarry::spill`]).
    enum CarriedEdges {
        Held(Vec<Flake>),
        Spilled {
            path: std::path::PathBuf,
            count: usize,
        },
    }

    impl CarriedEdges {
        fn len(&self) -> usize {
            match self {
                Self::Held(edges) => edges.len(),
                Self::Spilled { count, .. } => *count,
            }
        }

        fn is_empty(&self) -> bool {
            self.len() == 0
        }

        /// Call `each` with every edge, by its index.
        fn for_each(&self, mut each: impl FnMut(usize, &Flake)) -> std::io::Result<()> {
            match self {
                Self::Held(edges) => edges.iter().enumerate().for_each(|(i, f)| each(i, f)),
                Self::Spilled { .. } => {
                    for (i, f) in self.read()?.iter().enumerate() {
                        each(i, f);
                    }
                }
            }
            Ok(())
        }

        fn read(&self) -> std::io::Result<Vec<Flake>> {
            match self {
                Self::Held(edges) => Ok(edges.clone()),
                Self::Spilled { path, count } => {
                    let invalid =
                        |what: String| std::io::Error::new(std::io::ErrorKind::InvalidData, what);
                    let edges =
                        fluree_db_core::commit::codec::decode_flake_batch(&std::fs::read(path)?)
                            .map_err(|e| invalid(format!("carried edges: {e}")))?;
                    if edges.len() != *count {
                        return Err(invalid(format!(
                            "carried edges: {} read back of {count}",
                            edges.len()
                        )));
                    }
                    Ok(edges)
                }
            }
        }

        fn into_flakes(self) -> std::io::Result<Vec<Flake>> {
            match self {
                Self::Held(edges) => Ok(edges),
                spilled @ Self::Spilled { .. } => {
                    let edges = spilled.read()?;
                    spilled.remove();
                    Ok(edges)
                }
            }
        }

        /// Remove the file; a leftover goes with the import's run directory.
        fn remove(&self) {
            if let Self::Spilled { path, .. } = self {
                let _ = std::fs::remove_file(path);
            }
        }
    }

    /// Carried edges no list takes in, stored as they are
    /// ([`DecidedLists::plain`]): a chunk's, but those at `taken`, its
    /// indexes of edges decided with the cells.
    pub struct PlainEdges {
        edges: CarriedEdges,
        taken: Vec<u32>,
    }

    impl PlainEdges {
        /// How many edges are stored.
        pub fn len(&self) -> usize {
            self.edges.len() - self.taken.len()
        }

        pub fn is_empty(&self) -> bool {
            self.len() == 0
        }

        /// The edges, read back and their file removed.
        pub fn into_flakes(self) -> std::io::Result<Vec<Flake>> {
            let edges = self.edges.into_flakes()?;
            if self.taken.is_empty() {
                return Ok(edges);
            }
            let mut taken = self.taken.iter().copied().peekable();
            Ok(edges
                .into_iter()
                .enumerate()
                .filter(|&(i, _)| taken.next_if_eq(&(i as u32)).is_none())
                .map(|(_, f)| f)
                .collect())
        }
    }

    /// What [`decide_carried_lists`] stores.
    pub struct DecidedLists {
        pub flakes: Vec<Flake>,
        pub lists: Vec<crate::lists::PendingList>,
        /// The carried edges that name no blank node that may still be a
        /// cell, by chunk, stored as they are: a document whose blank nodes
        /// are described apart from their edges may carry one for nearly
        /// every blank node, so they need not be stored at once.
        pub plain: Vec<PlainEdges>,
    }

    /// The lists a chunk of a split document folded from cells that include
    /// labeled blank nodes: another chunk may still name one, so they are
    /// stored ahead of the document's end in a batch of their own, kept back
    /// until [`dirty_candidates`] finds no other part of the document names
    /// their cells.
    pub struct ListCandidates {
        /// The document's skolem base.
        pub skolem_base: String,
        /// The chunk that folded them.
        pub chunk_idx: usize,
        pub lists: Vec<crate::lists::PendingList>,
        pub cells: CandidateCells,
    }

    /// The cells candidate lists were folded from, by name without the
    /// document's `fdb-{skolem_base}-`, each list's in the order
    /// [`crate::lists::chain_with_cells`] takes them.
    pub struct CandidateCells {
        prefix: String,
        names: Vec<u8>,
        ends: Vec<u32>,
        /// Each list's member count and cell count.
        lists: Vec<(u32, u32)>,
    }

    impl CandidateCells {
        fn new(skolem_base: &str) -> Self {
            Self {
                prefix: format!("{}-{skolem_base}-", crate::namespace::BLANK_NODE_ID_PREFIX),
                names: Vec::new(),
                ends: Vec::new(),
                lists: Vec::new(),
            }
        }

        /// Add a list of `members` members folded from `cells`. False, and
        /// nothing added, when a cell is no blank node of the document.
        fn push(&mut self, members: usize, cells: &[&Sid]) -> bool {
            let ours = |c: &&Sid| {
                c.namespace_code == fluree_vocab::namespaces::BLANK_NODE
                    && c.name.starts_with(self.prefix.as_str())
            };
            if !cells.iter().all(ours) {
                return false;
            }
            for cell in cells {
                self.names
                    .extend_from_slice(&cell.name.as_bytes()[self.prefix.len()..]);
                self.ends.push(self.names.len() as u32);
            }
            self.lists.push((members as u32, cells.len() as u32));
            true
        }

        /// The members the lists hold, together.
        pub fn members(&self) -> usize {
            self.lists.iter().map(|&(m, _)| m as usize).sum()
        }

        fn names(&self) -> impl Iterator<Item = &[u8]> {
            let mut start = 0;
            self.ends.iter().map(move |&end| {
                let name = &self.names[start..end as usize];
                start = end as usize;
                name
            })
        }
    }

    fn name_hash(name: &[u8]) -> u64 {
        xxhash_rust::xxh3::xxh3_64(name)
    }

    /// The blank nodes held triples are about that no chunk of their document
    /// has ruled out as cells ([`decide_carried_lists`]).
    struct OpenNodes {
        names: crate::dense_ids::DenseIds<Arc<str>>,
        open: Vec<bool>,
    }

    impl OpenNodes {
        fn of(flakes: &[Flake]) -> Self {
            use fluree_vocab::namespaces::BLANK_NODE;
            let held = crate::dense_ids::for_ranges(flakes.len(), |range| {
                flakes[range]
                    .iter()
                    .filter(|f| f.s.namespace_code == BLANK_NODE)
                    .map(|f| (name_hash(f.s.name.as_bytes()), &f.s.name))
                    .collect::<Vec<_>>()
            })
            .into_iter()
            .flatten()
            .collect();
            let names = crate::dense_ids::DenseIds::new(
                held,
                |k: &Arc<str>, t: &&Arc<str>| k == *t,
                |t| Arc::clone(t),
            );
            let open = vec![true; names.len()];
            Self { names, open }
        }

        fn is_empty(&self) -> bool {
            self.open.is_empty()
        }

        fn any_open(&self) -> bool {
            self.open.contains(&true)
        }

        fn close(&mut self, name: &[u8]) {
            if let Some(id) = self.names.get(name_hash(name), |k| k.as_bytes() == name) {
                self.open[id as usize] = false;
            }
        }

        fn holds(&self, name: &str) -> bool {
            self.names
                .get(name_hash(name.as_bytes()), |k| **k == *name)
                .is_some_and(|id| self.open[id as usize])
        }
    }

    /// Call `named` with every blank node `flake` names: its subject, its
    /// object, and those of the triple terms it holds.
    fn blank_mentions(flake: &Flake, named: &mut impl FnMut(&Sid)) {
        fn value(o: &FlakeValue, named: &mut impl FnMut(&Sid)) {
            match o {
                FlakeValue::Ref(o) => named(o),
                FlakeValue::TripleTerm(term) => {
                    named(&term.s);
                    value(&term.o, named);
                }
                _ => {}
            }
        }
        named(&flake.s);
        value(&flake.o, named);
    }

    /// Which held-back batches another part of their document names a cell
    /// of. `batches` gives each batch's document skolem base, cells, and
    /// subject dictionary. The other parts are:
    ///
    /// - the document's chunks' subject dictionaries, which `written` reads
    ///   out, calling back with each blank node's name in chunk `chunk_idx`'s;
    /// - the triples and lists `carries` hold;
    /// - the batches' own dictionaries;
    /// - the other batches' cells.
    ///
    /// A list whose cell another part names is no list a transaction of the
    /// whole document would store, so such a batch is stored as triples after
    /// all ([`rebuild_candidates`]). Names are compared by hash, and a
    /// collision only marks a batch too.
    pub fn dirty_candidates<E: From<std::io::Error>>(
        batches: &[(&str, &CandidateCells, Option<&ChunkSubjectDict>)],
        carries: &[ListCarry],
        mut written: impl FnMut(usize, &mut dyn FnMut(&[u8])) -> Result<(), E>,
    ) -> Result<HashSet<usize>, E> {
        use fluree_vocab::namespaces::BLANK_NODE;
        let mut dirty = HashSet::new();
        let mut bases: Vec<&str> = batches.iter().map(|b| b.0).collect();
        bases.sort_unstable();
        bases.dedup();
        for base in bases {
            let prefix = format!("{}-{base}-", crate::namespace::BLANK_NODE_ID_PREFIX);
            let mut cells: FxHashMap<u64, usize> = FxHashMap::default();
            for (i, (_, batch_cells, _)) in batches.iter().enumerate().filter(|(_, b)| b.0 == base)
            {
                for name in batch_cells.names() {
                    if let Some(other) = cells.insert(name_hash(name), i) {
                        dirty.extend([other, i]);
                    }
                }
            }
            let mut probe = |name: &[u8]| {
                if let Some(suffix) = name.strip_prefix(prefix.as_bytes()) {
                    if let Some(&i) = cells.get(&name_hash(suffix)) {
                        dirty.insert(i);
                    }
                }
            };
            for carry in carries.iter().filter(|c| c.skolem_base == base) {
                written(carry.chunk_idx, &mut probe)?;
                let members = carry
                    .lists
                    .iter()
                    .flat_map(crate::lists::PendingList::members);
                let mut mentions = |flake: &Flake| {
                    blank_mentions(flake, &mut |sid| {
                        if sid.namespace_code == BLANK_NODE {
                            probe(sid.name.as_bytes());
                        }
                    });
                };
                carry.flakes.iter().chain(members).for_each(&mut mentions);
                carry.edges.for_each(|_, flake| mentions(flake))?;
            }
            for (_, _, dict) in batches.iter().filter(|b| b.0 == base) {
                for (ns, name) in dict.iter().flat_map(|d| d.forward_entries()) {
                    if *ns == BLANK_NODE {
                        probe(name);
                    }
                }
            }
        }
        Ok(dirty)
    }

    /// The triples a held-back batch's lists were folded from: `stored`, the
    /// flakes the batch's commit holds, each list's members in turn, and
    /// `cells`, the lists' cells.
    pub fn rebuild_candidates(
        stored: Vec<Flake>,
        cells: &CandidateCells,
    ) -> Result<Vec<Flake>, String> {
        use fluree_db_core::list_index::NESTED;
        let mut names = cells.names().map(|name| {
            let name = String::from_utf8_lossy(name);
            Sid::new(
                fluree_vocab::namespaces::BLANK_NODE,
                format!("{}{name}", cells.prefix),
            )
        });
        let mut stored = stored.into_iter();
        let mut out = Vec::new();
        for &(members, cell_count) in &cells.lists {
            let members: Vec<Flake> = stored.by_ref().take(members as usize).collect();
            let list = |f: &Flake| {
                let m = f.m.as_ref().filter(|m| m.i.is_some())?;
                Some((f.g.clone(), f.s.clone(), f.p.clone(), m.list & !NESTED))
            };
            let first = members.first().and_then(list);
            if first.is_none() || members.iter().any(|f| list(f) != first) {
                return Err("a held-back list is not stored as one compact list".to_string());
            }
            let mut these = names.by_ref().take(cell_count as usize);
            let triples = crate::lists::chain_with_cells(members, &mut these)
                .filter(|_| these.next().is_none())
                .ok_or_else(|| "a held-back list does not fit its cells".to_string())?;
            out.extend(triples);
        }
        if stored.next().is_some() {
            return Err("a held-back batch holds more than its lists".to_string());
        }
        Ok(out)
    }

    /// What stores what `carries` hold, the chunks of documents cut into
    /// several: each document's lists decided as a transaction of the whole
    /// document decides them.
    ///
    /// A chunk holds back a blank node's triples only while nothing it writes
    /// names the node, so a chunk whose subject dictionary holds the node
    /// wrote something that rules it out as a cell. `written` calls its
    /// second argument with the name of every blank node in chunk
    /// `chunk_idx`'s subject dictionary.
    ///
    /// Only a node holding an `rdf:first` is a cell, and every carried
    /// `rdf:first` is held in memory, so an edge naming none of those nodes
    /// that is still open is stored as it is, and read back only to store it
    /// ([`DecidedLists::plain`]).
    pub fn decide_carried_lists<E: From<std::io::Error>>(
        carries: Vec<ListCarry>,
        mut written: impl FnMut(usize, &mut dyn FnMut(&[u8])) -> Result<(), E>,
    ) -> Result<DecidedLists, E> {
        use fluree_vocab::namespaces::BLANK_NODE;
        let mut docs: Vec<(String, Vec<ListCarry>)> = Vec::new();
        let mut doc_of: HashMap<String, usize> = HashMap::new();
        for carry in carries {
            match doc_of.get(&carry.skolem_base) {
                Some(&doc) => docs[doc].1.push(carry),
                None => {
                    doc_of.insert(carry.skolem_base.clone(), docs.len());
                    docs.push((carry.skolem_base.clone(), vec![carry]));
                }
            }
        }
        let mut out = DecidedLists {
            flakes: Vec::new(),
            lists: Vec::new(),
            plain: Vec::new(),
        };
        for (base, doc) in docs {
            let chunks: Vec<usize> = doc.iter().map(|c| c.chunk_idx).collect();
            let mut flakes = Vec::with_capacity(doc.iter().map(|c| c.flakes.len()).sum());
            let mut lists = Vec::new();
            let mut edges = Vec::new();
            for carry in doc {
                flakes.extend(carry.flakes);
                lists.extend(carry.lists);
                edges.extend(Some(carry.edges).filter(|e| !e.is_empty()));
            }
            let mut open = OpenNodes::of(&flakes);
            if !open.is_empty() {
                for chunk in chunks {
                    written(chunk, &mut |name| open.close(name))?;
                }
            }
            let names_open = |flake: &Flake| {
                let mut named = false;
                blank_mentions(flake, &mut |sid| {
                    named |= sid.namespace_code == BLANK_NODE && open.holds(&sid.name);
                });
                named
            };
            let taken: Vec<(Vec<u32>, Vec<Flake>)> = if open.any_open() {
                edges
                    .par_iter()
                    .map(|edges| {
                        let mut taken = (Vec::new(), Vec::new());
                        edges.for_each(|i, flake| {
                            if names_open(flake) {
                                taken.0.push(i as u32);
                                taken.1.push(flake.clone());
                            }
                        })?;
                        Ok(taken)
                    })
                    .collect::<std::io::Result<_>>()?
            } else {
                edges.iter().map(|_| Default::default()).collect()
            };
            for (edges, (taken, decided)) in edges.into_iter().zip(taken) {
                flakes.extend(decided);
                let plain = PlainEdges { edges, taken };
                if plain.is_empty() {
                    plain.edges.remove();
                } else {
                    out.plain.push(plain);
                }
            }
            let is_cell = |sid: &Sid| sid.namespace_code == BLANK_NODE && open.holds(&sid.name);
            let (flakes, chained) = crate::lists::chain_lists(flakes, is_cell);
            lists.par_extend(chained.into_par_iter().enumerate().map(|(i, members)| {
                crate::lists::PendingList::new(members, format!("{base}--y{i}-"))
            }));
            let (flakes, lists) = crate::lists::nest_lists(lists, flakes, is_cell);
            out.flakes.extend(flakes);
            out.lists.extend(lists);
        }
        Ok(out)
    }

    /// The per-flake fields a spool [`RunRecord`] is built from, bundled so the
    /// write path takes one argument instead of seven (keeps it readable and off
    /// clippy's `too_many_arguments` list). All fields borrow the source data.
    pub struct FlakeRecord<'a> {
        pub s: &'a Sid,
        pub p: &'a Sid,
        pub o: &'a FlakeValue,
        pub dt: &'a Sid,
        pub lang: Option<&'a str>,
        /// The list and position of a list member (`FlakeMeta::place`).
        pub place: Option<(u32, i32)>,
        pub t: i64,
    }

    // -----------------------------------------------------------------------
    // SpoolContext — per-chunk context for writing spool records (Phase B)
    // -----------------------------------------------------------------------

    /// Configuration for creating a [`SpoolContext`] — bundles all shared
    /// allocators needed by the parallel import pipeline. All fields are `Arc`, so
    /// `Clone` is cheap (a handle bump) — the materialize worker pool hands each
    /// worker its own clone.
    #[derive(Clone)]
    pub struct SpoolConfig {
        /// Shared predicate allocator (global IDs, no remap).
        pub predicate_alloc: Arc<SharedDictAllocator>,
        /// Shared datatype allocator (global IDs, no remap).
        pub datatype_alloc: Arc<SharedDictAllocator>,
        /// Shared graph allocator (global IDs, no remap).
        pub graph_alloc: Arc<SharedDictAllocator>,
        /// Shared numbig pool (global handles, no remap).
        pub numbig_pool: Arc<SharedNumBigPool>,
        /// Shared vector pool (global handles, no remap).
        pub vector_pool: Arc<SharedVectorArenaPool>,
        /// Shared namespace allocator (for prefix lookup).
        pub ns_alloc: Arc<SharedNamespaceAllocator>,
        /// Decimal-encoding policy for the index this import builds. Must match
        /// the version of the root written for the import (same source) so inline
        /// decimals and the root format agree.
        pub decimal_encoding: fluree_db_core::DecimalEncoding,
        /// Sticky: some record written through this config carried an RDF-list
        /// position. Set once per chunk at [`SpoolContext::finish`] /
        /// [`SpoolContext::finish_buffered`] from a plain per-chunk bool, so
        /// the per-record path stays free of atomic traffic. Read at root
        /// assembly to fill `IndexRoot.has_list_meta` exactly instead of
        /// leaving it untracked — that is what lets filtered-DELETE staging
        /// skip list-meta hydration on bulk-imported ledgers.
        ///
        /// Only ever set to `true`; the caller starts it `false` per import.
        pub saw_list_meta: Arc<std::sync::atomic::AtomicBool>,
        /// The next list id of each owner some chunk has stored a list on,
        /// so a second list on one property, in any chunk, takes an id of
        /// its own (see [`crate::lists`]).
        pub list_owners: crate::lists::ClaimedOwners,
        /// The named graph a chunk writes its default-graph statements into
        /// instead, when the import fills one graph of an existing ledger
        /// (see [`ImportSink::set_target_graph`]).
        pub target_graph: Option<Arc<str>>,
        /// How the ledger stores lists (see [`ImportSink::set_list_storage`]).
        pub list_storage: ListStorage,
        /// The pool a chunk's list passes split across, sized by the import's
        /// parallelism. `None` splits them on rayon's global pool.
        pub list_pool: Option<Arc<ListPassPool>>,
    }

    /// A thread pool for an import's list passes, sized by the import's
    /// parallelism rather than by the machine. Built the first time a pass
    /// has enough items to split ([`crate::dense_ids::for_ranges`]).
    pub struct ListPassPool {
        threads: usize,
        pool: std::sync::OnceLock<Option<rayon::ThreadPool>>,
    }

    impl ListPassPool {
        pub fn new(threads: usize) -> Self {
            Self {
                threads: threads.max(1),
                pool: std::sync::OnceLock::new(),
            }
        }

        /// How many threads the pool runs.
        pub fn threads(&self) -> usize {
            self.threads
        }

        /// `work`, on this pool when its passes go over enough items (`len`)
        /// to split, else on the calling thread.
        pub fn run<R: Send>(&self, len: usize, work: impl FnOnce() -> R + Send) -> R {
            if len < crate::dense_ids::PARALLEL_FROM {
                return work();
            }
            self.install(work)
        }

        /// `work`, with every pass it splits run on this pool's threads.
        pub fn install<R: Send>(&self, work: impl FnOnce() -> R + Send) -> R {
            let pool = self.pool.get_or_init(|| {
                rayon::ThreadPoolBuilder::new()
                    .num_threads(self.threads)
                    .thread_name(|i| format!("import-lists-{i}"))
                    .build()
                    .map_err(|e| {
                        tracing::warn!(error = %e, "no pool for the import's list passes; using rayon's global pool");
                    })
                    .ok()
            });
            match pool {
                Some(pool) => pool.install(work),
                None => work(),
            }
        }
    }

    /// `work` on `pool` (see [`ListPassPool::run`]), or here without one.
    fn in_list_pool<R: Send>(
        pool: Option<&ListPassPool>,
        len: usize,
        work: impl FnOnce() -> R + Send,
    ) -> R {
        match pool {
            Some(pool) => pool.run(len, work),
            None => work(),
        }
    }

    /// Result of finishing a [`SpoolContext`] via [`SpoolContext::finish`] —
    /// contains the spool file info and the chunk-local dictionaries needed for
    /// the merge phase.
    pub struct SpoolResult {
        /// Spool file metadata (path, record count).
        pub spool_info: SpoolFileInfo,
        /// Chunk-local subject dictionary (chunk-local ID → ns_code + name).
        pub subjects: ChunkSubjectDict,
        /// Chunk-local string dictionary (chunk-local ID → string bytes).
        pub strings: ChunkStringDict,
        /// Triple-term table: one pseudo-record per reified base edge, in
        /// ordinal order (see [`SpoolContext::write_term_record`]).
        pub terms: Vec<RunRecord>,
    }

    /// Result of finishing a [`SpoolContext`] via [`SpoolContext::finish_buffered`] —
    /// returns the buffered records in memory (no spool file written) along with
    /// chunk-local dictionaries and language map.
    pub struct BufferedSpoolResult {
        /// All buffered RunRecords (insertion-order, chunk-local IDs).
        pub records: Vec<RunRecord>,
        /// Chunk-local subject dictionary (chunk-local ID → ns_code + name).
        pub subjects: ChunkSubjectDict,
        /// Chunk-local string dictionary (chunk-local ID → string bytes).
        pub strings: ChunkStringDict,
        /// Per-chunk language tags (tag string → chunk-local lang_id).
        pub languages: rustc_hash::FxHashMap<String, u16>,
        /// Chunk index (for deterministic ordering in merge phase).
        pub chunk_idx: usize,
        /// Triple-term table: one pseudo-record per reified base edge, in
        /// ordinal order (see [`SpoolContext::write_term_record`]).
        pub terms: Vec<RunRecord>,
    }

    /// Per-chunk context for writing spool records during parse (Phase B).
    ///
    /// **Subjects and strings** get chunk-local sequential IDs via
    /// [`ChunkSubjectDict`] / [`ChunkStringDict`]. These are remapped to
    /// global IDs after a merge pass.
    ///
    /// **Predicates, datatypes, and graphs** get globally unique IDs via
    /// [`DictWorkerCache`] backed by [`SharedDictAllocator`]. No remap needed.
    ///
    /// **BigInt/Decimal and vectors** get global handles via shared pools.
    /// No remap needed.
    pub struct SpoolContext {
        /// Buffered records (insertion-order, chunk-local IDs).
        records: Vec<RunRecord>,
        /// Reified base edges as pseudo-records, indexed by the ordinal a
        /// link record's `o_key` carries until the build interns them.
        terms: Vec<RunRecord>,
        /// Global predicate id of `rdf:reifies`, assigned on first link.
        rdf_reifies_pid: Option<u32>,
        /// Global datatype id of `f:tripleTerm`, assigned on first link.
        triple_term_dt: Option<u16>,
        /// Path for writing spool file (used by `finish()` backward-compat path).
        spool_path: std::path::PathBuf,
        chunk_idx: usize,
        // Chunk-local dicts (need remap after merge)
        subjects: ChunkSubjectDict,
        strings: ChunkStringDict,
        // Shared global allocators (no remap needed)
        predicates: DictWorkerCache,
        datatypes: DictWorkerCache,
        // Graph IRI → dict_id allocator (shared). Used by `graph_g_id_for_iri`
        // to assign named-graph g_ids consistently with the index `graphs.dict`.
        graphs: DictWorkerCache,
        // Shared global pools (no remap needed)
        numbig_pool: Arc<SharedNumBigPool>,
        vector_pool: Arc<SharedVectorArenaPool>,
        // Namespace prefix cache (ns_code → prefix string)
        ns_alloc: Arc<SharedNamespaceAllocator>,
        ns_prefix_cache: FxHashMap<u16, String>,
        // Per-chunk language tags (remapped at run-write time)
        languages: FxHashMap<String, u16>,
        next_lang_id: u16,
        /// Graph ID for all records in this chunk (0 = default).
        g_id: GraphId,
        /// Decimal-encoding policy (from `SpoolConfig`): under `InlineWhenFits`,
        /// small exact decimals encode inline instead of via the numbig pool.
        decimal_encoding: fluree_db_core::DecimalEncoding,
        /// Per-chunk mirror of `SpoolConfig::saw_list_meta` — a plain bool so
        /// `write_record` never touches the shared atomic. Folded in at
        /// finish.
        saw_list_meta: bool,
        /// The shared sticky bit this chunk folds into at finish.
        saw_list_meta_shared: Arc<std::sync::atomic::AtomicBool>,
        /// `SpoolConfig::list_owners`.
        list_owners: crate::lists::ClaimedOwners,
        /// `SpoolConfig::target_graph`, applied by the sink it is attached to.
        target_graph: Option<Arc<str>>,
        /// `SpoolConfig::list_storage`, applied by the sink it is attached to.
        list_storage: ListStorage,
        /// `SpoolConfig::list_pool`, which the sink it is attached to folds
        /// lists in.
        list_pool: Option<Arc<ListPassPool>>,
    }

    impl SpoolContext {
        /// Create a new spool context with shared allocators.
        ///
        /// `chunk_idx` identifies this chunk (0-based) for deterministic merge ordering.
        /// `g_id` is the graph ID for all records (0 = default graph).
        pub fn new(
            spool_path: impl Into<std::path::PathBuf>,
            chunk_idx: usize,
            g_id: GraphId,
            config: &SpoolConfig,
        ) -> std::io::Result<Self> {
            Ok(Self {
                records: Vec::new(),
                terms: Vec::new(),
                rdf_reifies_pid: None,
                triple_term_dt: None,
                spool_path: spool_path.into(),
                chunk_idx,
                subjects: ChunkSubjectDict::new(),
                strings: ChunkStringDict::new(),
                predicates: DictWorkerCache::new(Arc::clone(&config.predicate_alloc)),
                datatypes: DictWorkerCache::new(Arc::clone(&config.datatype_alloc)),
                graphs: DictWorkerCache::new(Arc::clone(&config.graph_alloc)),
                numbig_pool: Arc::clone(&config.numbig_pool),
                vector_pool: Arc::clone(&config.vector_pool),
                ns_alloc: Arc::clone(&config.ns_alloc),
                ns_prefix_cache: FxHashMap::default(),
                languages: FxHashMap::default(),
                decimal_encoding: config.decimal_encoding,
                next_lang_id: 1, // 0 = no language tag
                g_id,
                saw_list_meta: false,
                saw_list_meta_shared: Arc::clone(&config.saw_list_meta),
                list_owners: Arc::clone(&config.list_owners),
                target_graph: config.target_graph.clone(),
                list_storage: config.list_storage,
                list_pool: config.list_pool.clone(),
            })
        }

        /// Number of records buffered so far.
        pub fn record_count(&self) -> u64 {
            self.records.len() as u64
        }

        /// Finish the spool context by writing buffered records to a spool file.
        ///
        /// Returns [`SpoolResult`] containing the spool file info and chunk-local
        /// dictionaries for the merge phase. This is the backward-compatible path
        /// used by the existing import pipeline.
        pub fn finish(self) -> Result<SpoolResult, std::io::Error> {
            self.publish_list_meta();
            let mut writer = SpoolWriter::new(&self.spool_path, self.chunk_idx)?;
            for record in &self.records {
                writer.push(record)?;
            }
            let spool_info = writer.finish()?;
            Ok(SpoolResult {
                spool_info,
                subjects: self.subjects,
                strings: self.strings,
                terms: self.terms,
            })
        }

        /// Finish the spool context, returning buffered records in memory.
        ///
        /// No spool file is written. The returned [`BufferedSpoolResult`]
        /// contains all records with chunk-local IDs ready for post-parse
        /// sorting and sorted commit file writing.
        pub fn finish_buffered(self) -> BufferedSpoolResult {
            self.publish_list_meta();
            BufferedSpoolResult {
                records: self.records,
                subjects: self.subjects,
                strings: self.strings,
                languages: self.languages,
                chunk_idx: self.chunk_idx,
                terms: self.terms,
            }
        }

        /// Fold this chunk's list-position observation into the shared sticky
        /// bit. Called from both finish paths.
        ///
        /// A context can also be dropped without finishing: every call site
        /// has a `?` on the parse and on `into_parts()` between construction
        /// and finish, and either one drops the sink with the context still
        /// inside it. What makes a `Some(false)` root safe is therefore NOT
        /// "every context finishes" but "a context that doesn't finish means
        /// no root": both of those errors propagate a `TransactError` that
        /// aborts the whole import, so there is no root assembled to record a
        /// wrong flag into. A future change that tolerates per-chunk failures
        /// would break that and has to publish the bit some other way — a
        /// wrongly-`false` root silently skips list-meta hydration.
        ///
        /// Relaxed is enough: the store happens-before the join that collects
        /// the chunk results, and the root-assembly read happens after every
        /// worker has been joined.
        fn publish_list_meta(&self) {
            if self.saw_list_meta {
                self.saw_list_meta_shared
                    .store(true, std::sync::atomic::Ordering::Relaxed);
            }
        }

        // -- ID assignment helpers --

        /// Assign a chunk-local subject ID. Uses `ChunkSubjectDict` with
        /// xxh3_128 hashing of `(ns_code, name_bytes)`.
        fn assign_subject_id(&mut self, sid: &Sid) -> u64 {
            self.subjects
                .get_or_insert(sid.namespace_code, sid.name.as_bytes())
        }

        /// Resolve a namespace code to its prefix via the shared allocator,
        /// caching the result.
        ///
        /// A miss for a real (non-OVERFLOW) code means an importer allocated
        /// the code outside the shared allocator — the dict entry would then
        /// permanently store a suffix-only string ("name" instead of
        /// "http://schema.org/name"), silently breaking bound-predicate
        /// lookups on the imported ledger. Panic in debug so tests catch it;
        /// warn in release. (OVERFLOW Sids legitimately carry the full IRI in
        /// `name`, so an empty prefix is correct for them.)
        fn cache_prefix(&mut self, code: u16) {
            if self.ns_prefix_cache.contains_key(&code) {
                return;
            }
            let prefix = match self.ns_alloc.get_prefix(code) {
                Some(p) => p,
                None => {
                    debug_assert!(
                        code >= fluree_vocab::namespaces::OVERFLOW,
                        "namespace code {code} not registered in the shared allocator — \
                         the spool dict would store a suffix-only string; allocate import \
                         codes through the SpoolConfig's ns_alloc (see import_commit)"
                    );
                    #[cfg(not(debug_assertions))]
                    if code < fluree_vocab::namespaces::OVERFLOW {
                        tracing::warn!(
                            code,
                            "namespace code missing from shared allocator; spool dict entry \
                             will store a bare suffix and bound lookups on it will miss"
                        );
                    }
                    String::new()
                }
            };
            self.ns_prefix_cache.insert(code, prefix);
        }

        /// Assign a global predicate ID via `DictWorkerCache`.
        fn assign_predicate_id(&mut self, sid: &Sid) -> u32 {
            // Look up the namespace prefix, then use parts-based insertion
            // to get a global predicate ID.
            //
            // Important: avoid returning a `&str` from a `&mut self` helper here,
            // because that would borrow the whole `SpoolContext` mutably and
            // prevent a simultaneous mutable borrow of `self.predicates`.
            let code = sid.namespace_code;
            self.cache_prefix(code);
            let prefix = self
                .ns_prefix_cache
                .get(&code)
                .map(std::string::String::as_str)
                .unwrap_or("");
            self.predicates.get_or_insert_parts(prefix, &sid.name)
        }

        /// Assign a global datatype ID via `DictWorkerCache`.
        ///
        /// Fails once the import holds more non-reserved datatypes than a
        /// ledger can, so no record carries an ID the index cannot store.
        fn assign_datatype_id(&mut self, sid: &Sid) -> Result<u16, TransactError> {
            let code = sid.namespace_code;
            self.cache_prefix(code);
            let prefix = self
                .ns_prefix_cache
                .get(&code)
                .map(std::string::String::as_str)
                .unwrap_or("");
            let id = self.datatypes.get_or_insert_parts(prefix, &sid.name);
            DatatypeDictId::try_from_dict_id(id)
                .map(DatatypeDictId::as_u16)
                .ok_or({
                    let max = MAX_NON_RESERVED_DATATYPES;
                    TransactError::DatatypeLimitExceeded {
                        used: max,
                        adding: 1,
                        max,
                    }
                })
        }

        /// Assign a chunk-local string ID via `ChunkStringDict`.
        fn assign_string_id(&mut self, s: &str) -> u32 {
            self.strings.get_or_insert(s.as_bytes())
        }

        fn assign_lang_id(&mut self, lang: &str) -> u16 {
            if let Some(&id) = self.languages.get(lang) {
                return id;
            }
            let id = self.next_lang_id;
            self.next_lang_id += 1;
            self.languages.insert(lang.to_string(), id);
            id
        }

        /// Convert a FlakeValue to (ObjKind, o_key).
        ///
        /// Uses the same encoders as `CommitResolver` in the indexer for inline
        /// types. For subjects and strings, assigns chunk-local IDs (remapped
        /// during merge). For BigInt/Decimal/Vector, uses shared global pools.
        ///
        /// Fails when the shared vector pool cannot store a vector, which stops
        /// the import. `None` for a value with no spool encoding.
        fn resolve_object_value(
            &mut self,
            value: &FlakeValue,
            p_id: u32,
        ) -> Result<Option<(u8, u64)>, VectorError> {
            Ok(Some(match value {
                FlakeValue::Ref(sid) => {
                    let local_id = self.assign_subject_id(sid);
                    (ObjKind::REF_ID.as_u8(), local_id)
                }
                FlakeValue::String(s) => {
                    let id = self.assign_string_id(s);
                    (ObjKind::LEX_ID.as_u8(), ObjKey::encode_u32_id(id).as_u64())
                }
                FlakeValue::Long(v) => (ObjKind::NUM_INT.as_u8(), ObjKey::encode_i64(*v).as_u64()),
                FlakeValue::Double(v) => {
                    // NOTE: Do not optimize integral doubles to NUM_INT here.
                    // The decode path uses the property's datatype to select
                    // DecodeKind::F64, which would reinterpret integer-encoded
                    // bits as IEEE 754 floats, producing garbage. (fluree/db-r#142)
                    // Every double, ±INF and NaN included, is stored as the
                    // number it is, as the transaction path stores it.
                    (ObjKind::NUM_F64.as_u8(), ObjKey::encode_f64(*v).as_u64())
                }
                FlakeValue::Boolean(b) => (ObjKind::BOOL.as_u8(), ObjKey::encode_bool(*b).as_u64()),
                FlakeValue::Null => (ObjKind::NULL.as_u8(), 0),
                FlakeValue::DateTime(dt) => (
                    ObjKind::DATE_TIME.as_u8(),
                    ObjKey::encode_datetime(dt.epoch_micros()).as_u64(),
                ),
                FlakeValue::Date(d) => (
                    ObjKind::DATE.as_u8(),
                    ObjKey::encode_date(d.days_since_epoch()).as_u64(),
                ),
                FlakeValue::Time(t) => (
                    ObjKind::TIME.as_u8(),
                    ObjKey::encode_time(t.micros_since_midnight()).as_u64(),
                ),
                FlakeValue::GYear(y) => (
                    ObjKind::G_YEAR.as_u8(),
                    ObjKey::encode_g_year(y.year()).as_u64(),
                ),
                FlakeValue::GYearMonth(ym) => (
                    ObjKind::G_YEAR_MONTH.as_u8(),
                    ObjKey::encode_g_year_month(ym.year(), ym.month()).as_u64(),
                ),
                FlakeValue::GMonth(m) => (
                    ObjKind::G_MONTH.as_u8(),
                    ObjKey::encode_g_month(m.month()).as_u64(),
                ),
                FlakeValue::GDay(d) => (
                    ObjKind::G_DAY.as_u8(),
                    ObjKey::encode_g_day(d.day()).as_u64(),
                ),
                FlakeValue::GMonthDay(md) => (
                    ObjKind::G_MONTH_DAY.as_u8(),
                    ObjKey::encode_g_month_day(md.month(), md.day()).as_u64(),
                ),
                FlakeValue::YearMonthDuration(ymd) => (
                    ObjKind::YEAR_MONTH_DUR.as_u8(),
                    ObjKey::encode_year_month_dur(ymd.months()).as_u64(),
                ),
                FlakeValue::DayTimeDuration(dtd) => (
                    ObjKind::DAY_TIME_DUR.as_u8(),
                    ObjKey::encode_day_time_dur(dtd.micros()).as_u64(),
                ),
                FlakeValue::Duration(dur) => {
                    let id = self.assign_string_id(dur.original());
                    (ObjKind::LEX_ID.as_u8(), ObjKey::encode_u32_id(id).as_u64())
                }
                FlakeValue::Json(json_str) => {
                    let id = self.assign_string_id(json_str);
                    (ObjKind::JSON_ID.as_u8(), ObjKey::encode_u32_id(id).as_u64())
                }
                FlakeValue::GeoPoint(bits) => (ObjKind::GEO_POINT.as_u8(), bits.0),
                // Only the link path produces term objects, through the
                // chunk's term table; a materialized term here has no encoding.
                FlakeValue::TripleTerm(_) => return Ok(None),
                FlakeValue::BigInt(bi) => {
                    use num_bigint::BigInt;
                    use std::convert::TryFrom;
                    if let Ok(v) = i64::try_from(bi.as_ref() as &BigInt) {
                        (ObjKind::NUM_INT.as_u8(), ObjKey::encode_i64(v).as_u64())
                    } else {
                        // Overflow: use shared numbig pool for global handle.
                        let handle =
                            self.numbig_pool
                                .get_or_insert_bigint(self.g_id, p_id, bi.as_ref());
                        (
                            ObjKind::NUM_BIG.as_u8(),
                            ObjKey::encode_u32_id(handle).as_u64(),
                        )
                    }
                }
                FlakeValue::Decimal(dec) => {
                    // Under InlineWhenFits, a small exact decimal encodes inline —
                    // no numbig-pool handle, avoiding the shared-pool insert on the
                    // import hot path. Large/high-precision decimals (and every
                    // decimal under ArenaOnly) fall back to the pool.
                    let inline = self
                        .decimal_encoding
                        .inlines()
                        .then(|| ObjKey::encode_decimal(dec.as_ref()))
                        .flatten();
                    match inline {
                        Some(key) => (ObjKind::NUM_DEC.as_u8(), key.as_u64()),
                        None => {
                            let handle = self.numbig_pool.get_or_insert_bigdec(
                                self.g_id,
                                p_id,
                                dec.as_ref(),
                            );
                            (
                                ObjKind::NUM_BIG.as_u8(),
                                ObjKey::encode_u32_id(handle).as_u64(),
                            )
                        }
                    }
                }
                FlakeValue::Vector(v) => {
                    // Use shared vector pool for global handle.
                    let handle = self.vector_pool.insert_f64(self.g_id, p_id, v)?;
                    (
                        ObjKind::VECTOR_ID.as_u8(),
                        ObjKey::encode_u32_id(handle).as_u64(),
                    )
                }
            }))
        }

        /// Write a spool record for one default-graph flake.
        ///
        /// Fails if the flake's datatype would pass the datatype limit, or its
        /// vector is one the ledger cannot store: the refusals a transaction
        /// gets for the same data.
        fn write_record(&mut self, rec: FlakeRecord) -> Result<(), TransactError> {
            self.write_record_in(rec, None)
        }

        /// [`Self::write_record`] for a flake of the named graph `graph`, or
        /// the default graph.
        fn write_record_in(
            &mut self,
            rec: FlakeRecord,
            graph: Option<&str>,
        ) -> Result<(), TransactError> {
            let FlakeRecord {
                s,
                p,
                o,
                dt,
                lang,
                place,
                t,
            } = rec;
            crate::ttl_input::refuse_imported_lifetime(p.namespace_code, &p.name)?;
            let s_id = self.assign_subject_id(s);
            let p_id = self.assign_predicate_id(p);
            let dt_id = self.assign_datatype_id(dt)?;
            let Some((o_kind, o_key)) = self
                .resolve_object_value(o, p_id)
                .map_err(|e| self.invalid_vector(p, graph, &e))?
            else {
                return Ok(()); // a triple term is spooled through the term table
            };
            let lang_id = lang.map(|l| self.assign_lang_id(l)).unwrap_or(0);
            let i = place
                .map(|(list, idx)| {
                    debug_assert!(idx >= 0, "negative list index {idx} in import data");
                    if idx < 0 {
                        LIST_INDEX_NONE
                    } else {
                        fluree_db_core::list_index::pack(list, idx)
                    }
                })
                .unwrap_or(LIST_INDEX_NONE);
            // Observe the position on the branch that actually records one:
            // an out-of-range position coerces to the sentinel above and is
            // not a list row in the index, so gate on `i`, not on
            // `place.is_some()`.
            self.saw_list_meta |= i != LIST_INDEX_NONE;

            let record = RunRecord {
                g_id: self.g_id,
                s_id: SubjectId::from_u64(s_id),
                p_id,
                dt: dt_id,
                o_kind,
                op: 1, // always assert during import
                o_key,
                t: t as u32,
                lang_id,
                i,
            };

            self.records.push(record);
            Ok(())
        }

        /// A term's term-table entry, written after its inner term's when it
        /// nests one (whose ordinal is then its object): the entry's ordinal,
        /// or `None` when its object has no spool encoding.
        fn spool_term(
            &mut self,
            term: &fluree_db_core::TripleTermValue,
            t: i64,
        ) -> Result<Option<u64>, TransactError> {
            let s_id = self.assign_subject_id(&term.s);
            let p_id = self.assign_predicate_id(&term.p);
            let dt_id = self.assign_datatype_id(&term.dt)?;
            // An arena handle names a value only within one graph and
            // predicate; a term keys the object by its canonical form.
            let resolved = if let FlakeValue::TripleTerm(inner) = &term.o {
                self.spool_term(inner, t)?
                    .map(|ordinal| (ObjKind::TRIPLE_TERM.as_u8(), ordinal))
            } else if let Some((o_type, form)) =
                fluree_db_core::triple_term::lexical_term_object(&term.o, &term.dt)
            {
                let o_kind = if o_type == fluree_db_core::o_type::OType::VECTOR {
                    ObjKind::VECTOR_ID
                } else {
                    ObjKind::NUM_BIG
                };
                let id = self.assign_string_id(&form);
                Some((o_kind.as_u8(), ObjKey::encode_u32_id(id).as_u64()))
            } else {
                self.resolve_object_value(&term.o, p_id)
                    .map_err(|e| self.invalid_vector(&term.p, None, &e))?
            };
            let Some((o_kind, o_key)) = resolved else {
                return Ok(None);
            };
            let lang_id = term
                .lang
                .as_deref()
                .map(|l| self.assign_lang_id(l))
                .unwrap_or(0);
            let ordinal = self.terms.len() as u64;
            self.terms.push(RunRecord {
                g_id: self.g_id,
                s_id: SubjectId::from_u64(s_id),
                p_id,
                dt: dt_id,
                o_kind,
                op: 1,
                o_key,
                t: t as u32,
                lang_id,
                i: LIST_INDEX_NONE,
            });
            Ok(Some(ordinal))
        }

        /// Spool `s p <<( … )>>`, an RDF 1.2 link when `p` is `rdf:reifies`
        /// (or `None`).
        ///
        /// The term becomes a pseudo-record in the chunk's term table,
        /// resolved as the base triple's own record would be, except that a
        /// decimal, big-integer or vector object holds the string id of its
        /// canonical form. The statement's `o_key` is that entry's ordinal;
        /// the build remaps the entry to global ids and interns it, replacing
        /// the ordinal with the term handle.
        fn write_term_record(
            &mut self,
            s: &Sid,
            p: Option<&Sid>,
            term: &fluree_db_core::TripleTermValue,
            t: i64,
        ) -> Result<(), TransactError> {
            let Some(ordinal) = self.spool_term(term, t)? else {
                return Ok(());
            };
            let link_p = match (p, self.rdf_reifies_pid) {
                (Some(p), _) => self.assign_predicate_id(p),
                (None, Some(p)) => p,
                (None, None) => {
                    let p = self.assign_predicate_id(fluree_db_core::rdf_reifies_sid());
                    self.rdf_reifies_pid = Some(p);
                    p
                }
            };
            let link_dt = match self.triple_term_dt {
                Some(d) => d,
                None => {
                    let d = self.assign_datatype_id(fluree_db_core::triple_term_datatype_sid())?;
                    self.triple_term_dt = Some(d);
                    d
                }
            };
            let stmt_s_id = self.assign_subject_id(s);
            self.records.push(RunRecord {
                g_id: self.g_id,
                s_id: SubjectId::from_u64(stmt_s_id),
                p_id: link_p,
                dt: link_dt,
                o_kind: ObjKind::TRIPLE_TERM.as_u8(),
                op: 1,
                o_key: ordinal,
                t: t as u32,
                lang_id: 0,
                i: LIST_INDEX_NONE,
            });
            Ok(())
        }

        /// The refusal of a vector of `p` the ledger cannot store.
        /// `assign_predicate_id` has cached `p`'s prefix.
        fn invalid_vector(
            &self,
            p: &Sid,
            graph: Option<&str>,
            error: &VectorError,
        ) -> TransactError {
            let prefix = self
                .ns_prefix_cache
                .get(&p.namespace_code)
                .map_or("", String::as_str);
            crate::vector_dims::invalid_vector(&format!("{prefix}{}", p.name), graph, error)
        }

        /// Allocate (or look up) the `g_id` for a named-graph IRI via the shared
        /// graph allocator.
        ///
        /// Applies the allocator convention `dict_id + 1 = g_id` (default graph
        /// is g_id 0 and not in the dict; txn-meta is dict_id 0 → g_id 1) so the
        /// returned g_id matches the index's `graphs.dict` and the query-time
        /// graph registry, so the commit envelope's `graph_delta` and the
        /// index agree on the same g_id.
        pub fn graph_g_id_for_iri(&mut self, iri: &str) -> GraphId {
            let dict_id = self.graphs.get_or_insert(iri);
            (dict_id + 1) as GraphId
        }

        /// Spool one flake belonging to an explicit named graph (`g_id`).
        ///
        /// The default-graph fast path writes records under the per-chunk `g_id`
        /// fixed at construction; named-graph flakes go through here so
        /// they enter the Tier-2 index (and the `named_graphs` routing) exactly
        /// like default-graph triples. Only invoked when an import contains named
        /// graphs — the single-graph hot path never touches this.
        pub fn push_named_graph_record(
            &mut self,
            g_id: GraphId,
            graph_iri: &str,
            rec: FlakeRecord,
        ) -> Result<(), TransactError> {
            let saved = self.g_id;
            self.g_id = g_id;
            let result = self.write_record_in(rec, Some(graph_iri));
            self.g_id = saved;
            result
        }

        /// Spool `s p <<( … )>>` in an explicit named graph (`g_id`); see
        /// [`Self::write_term_record`].
        pub fn push_named_graph_term(
            &mut self,
            g_id: GraphId,
            s: &Sid,
            p: Option<&Sid>,
            term: &fluree_db_core::TripleTermValue,
            t: i64,
        ) -> Result<(), TransactError> {
            let saved = self.g_id;
            self.g_id = g_id;
            let result = self.write_term_record(s, p, term, t);
            self.g_id = saved;
            result
        }
    }

    // -----------------------------------------------------------------------
    // ImportSink
    // -----------------------------------------------------------------------

    /// A `GraphSink` that streams parsed triples directly to a commit-v2 writer.
    ///
    /// Optionally also writes spool records via an attached [`SpoolContext`].
    ///
    /// # Example
    ///
    /// ```ignore
    /// let mut sink = ImportSink::new(&mut ns, t, skolem_base, 0, true)?;
    /// fluree_graph_turtle::parse(ttl, &mut sink)?;
    /// let writer = sink.into_parts();
    /// let result = writer.finish(&envelope)?;
    /// ```
    pub struct ImportSink<'a> {
        terms: Vec<ResolvedTerm>,
        blank_labels: HashMap<String, TermId>,
        blank_counter: u32,
        ns: NsAllocator<'a>,
        t: i64,
        /// Blank-node skolemization key for the RDF *document* being parsed.
        ///
        /// Every labeled blank node in the document resolves to
        /// `fdb-{skolem_base}-{label}`, so this value must be identical for
        /// every chunk cut from one source document and distinct between
        /// documents. It is deliberately NOT the commit id: bulk import splits
        /// one document across many commits. Built by
        /// `fluree_db_core::skolem::skolem_base`.
        skolem_base: String,
        /// Index of this chunk within its source document, from 0.
        ///
        /// Separates *anonymous* nodes, which `skolem_base` alone cannot — see
        /// `term_blank`.
        sub_chunk: u32,
        writer: StreamingCommitWriter,
        /// First encoding error encountered (checked after parse): a value the
        /// ledger refuses, typed as a transaction's refusal, or else a
        /// `CommitCodec` failure.
        encode_error: Option<TransactError>,
        /// Refuse a statement whose predicate is `rdf:reifies` or one of the
        /// `f:reifies*` predicates (see [`Self::refuse_reserved_predicates`]).
        refuse_reserved: bool,
        /// Turtle @prefix short names: IRI → short prefix (e.g., "http://example.org/" → "ex").
        /// Captured from `on_prefix()` calls during parse.
        prefix_map: HashMap<String, String>,
        /// Optional spool context for Tier 2 parallel pipeline.
        spool_ctx: Option<SpoolContext>,
        /// Lists in the order begun. Written when the chunk ends
        /// ([`Self::into_output`]).
        lists: Vec<BegunList>,
        /// The list each graph, subject and predicate is adding items to.
        open_lists: HashMap<crate::lists::Owner, usize>,
        /// Each blank node the chunk names, as a possible list cell.
        cells: Vec<Cell>,
        /// The triples that may store a list, written out as its cells,
        /// compactly: each cell's `rdf:first` and `rdf:rest`, and an edge to
        /// a blank node while nothing else names it. Held until the chunk
        /// ends, when the lists among them are folded as a transaction folds
        /// them ([`crate::lists::chain_lists`], [`crate::lists::nest_lists`]).
        /// An edge is written as soon as its node is no cell.
        held: Vec<Held>,
        /// The chunk is one of several cut from its document, whose other
        /// chunks may name its labeled blank nodes: what it holds of them goes
        /// on in a [`ListCarry`] (see [`Self::set_split_document`]).
        split_document: bool,
        /// The owners whose list another chunk of the import has stored
        /// compactly, when not the spool context's.
        list_owners: Option<crate::lists::ClaimedOwners>,
        /// How the ledger stores lists: under [`ListStorage::Rdf`] each list
        /// is written as its cells.
        list_storage: ListStorage,
        /// Each reifier's `f:reifies*` slots seen so far, when its triple
        /// arrives as slots (see [`Self::absorb_slot`]).
        pending_links: HashMap<Sid, PendingLink>,
        /// The named graphs this sink wrote statements to, in first-use
        /// order, and the graph SID of each.
        named_graphs: Vec<(Sid, NamedGraphUse)>,
        /// Graph SID -> index into `named_graphs`.
        named_graph_slots: HashMap<Sid, usize>,
        /// The graph term the last quad named, and its slot: a producer names
        /// one graph for a run of statements.
        last_graph: Option<(TermId, usize)>,
        /// The `named_graphs` slot default-graph statements go to instead
        /// (see [`Self::set_target_graph`]).
        target_graph: Option<usize>,
    }

    /// A reifier's slots, collected until all three are in, and the
    /// `named_graphs` slot of the graph they were written to.
    #[derive(Default)]
    struct PendingLink {
        s: Option<Sid>,
        p: Option<Sid>,
        o: Option<(FlakeValue, DatatypeConstraint)>,
        graph: Option<usize>,
    }

    /// A named graph an [`ImportSink`] wrote statements to (a TriG or
    /// N-Quads graph, or JSON-LD `@graph` scoping), through
    /// [`GraphSink::emit_quad`].
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct NamedGraphUse {
        /// The graph IRI.
        pub iri: String,
        /// Its `g_id` from the spool's shared graph allocator, when a spool
        /// context is attached. Without one, the serial finalizer assigns it.
        pub g_id: Option<GraphId>,
    }

    /// What an [`ImportSink`] produced: see [`ImportSink::into_output`].
    pub struct ImportSinkOutput {
        /// The commit writer, holding every flake the sink encoded.
        pub writer: StreamingCommitWriter,
        /// Turtle `@prefix` short names: IRI -> short prefix.
        pub prefix_map: HashMap<String, String>,
        /// The spool context, if one was attached.
        pub spool_ctx: Option<SpoolContext>,
        /// The named graphs the sink wrote, in first-use order. Each one
        /// new to the import belongs in its commit's `graph_delta`.
        pub named_graphs: Vec<NamedGraphUse>,
        /// For a chunk of a split document, what it holds for lists until
        /// the whole document is in (see [`ImportSink::set_split_document`]).
        pub list_carry: Option<ListCarry>,
        /// For a chunk of a split document, the lists it stores ahead of the
        /// document's end in a batch of their own (see [`ListCandidates`]).
        pub list_candidates: Option<ListCandidates>,
    }

    impl<'a> ImportSink<'a> {
        /// Create an ImportSink for serial paths (chunk 0, TriG, small files).
        ///
        /// # Arguments
        /// * `ns_registry` — namespace registry (seeded from predefined codes)
        /// * `t` — transaction time
        /// * `skolem_base` — document-scoped blank-node skolemization key
        /// * `sub_chunk` — index of this chunk within its source document
        /// * `compress` — whether to zstd-compress the ops stream
        pub fn new(
            ns_registry: &'a mut NamespaceRegistry,
            t: i64,
            skolem_base: String,
            sub_chunk: u32,
            compress: bool,
        ) -> Result<Self, CommitCodecError> {
            Ok(Self {
                terms: Vec::new(),
                blank_labels: HashMap::new(),
                blank_counter: 0,
                ns: NsAllocator::Exclusive(ns_registry),
                t,
                skolem_base,
                sub_chunk,
                writer: StreamingCommitWriter::new(compress)?,
                encode_error: None,
                refuse_reserved: false,
                prefix_map: HashMap::new(),
                spool_ctx: None,
                lists: Vec::new(),
                open_lists: HashMap::new(),
                cells: Vec::new(),
                held: Vec::new(),
                split_document: false,
                list_owners: None,
                list_storage: ListStorage::Compact,
                pending_links: HashMap::new(),
                named_graphs: Vec::new(),
                named_graph_slots: HashMap::new(),
                last_graph: None,
                target_graph: None,
            })
        }

        /// Create an ImportSink for parallel import workers.
        pub fn new_cached(
            worker_cache: &'a mut WorkerCache,
            t: i64,
            skolem_base: String,
            sub_chunk: u32,
            compress: bool,
        ) -> Result<Self, CommitCodecError> {
            Ok(Self {
                terms: Vec::new(),
                blank_labels: HashMap::new(),
                blank_counter: 0,
                ns: NsAllocator::Cached(worker_cache),
                t,
                skolem_base,
                sub_chunk,
                writer: StreamingCommitWriter::new(compress)?,
                encode_error: None,
                refuse_reserved: false,
                prefix_map: HashMap::new(),
                spool_ctx: None,
                lists: Vec::new(),
                open_lists: HashMap::new(),
                cells: Vec::new(),
                held: Vec::new(),
                split_document: false,
                list_owners: None,
                list_storage: ListStorage::Compact,
                pending_links: HashMap::new(),
                named_graphs: Vec::new(),
                named_graph_slots: HashMap::new(),
                last_graph: None,
                target_graph: None,
            })
        }

        /// Attach a spool context for writing spool records during parse,
        /// and the target graph its config names, if any.
        pub fn set_spool_context(&mut self, ctx: SpoolContext) {
            if let Some(iri) = ctx.target_graph.clone() {
                self.set_target_graph(&iri);
            }
            self.list_storage = ctx.list_storage;
            self.spool_ctx = Some(ctx);
        }

        /// Store lists as `list_storage` says, for a chunk that does not
        /// spool (a spooled chunk takes its spool config's).
        pub fn set_list_storage(&mut self, list_storage: ListStorage) {
            self.list_storage = list_storage;
        }

        /// This chunk is one of several cut from one document. A list
        /// written out as triples may span its chunks, so the chunk does not
        /// fold one whose cells its other chunks may name: it hands on what
        /// it holds ([`ImportSinkOutput::list_carry`]) for
        /// [`decide_carried_lists`]. Needs a spool context, whose subject
        /// dictionary records what the chunk wrote.
        pub fn set_split_document(&mut self) {
            self.split_document = true;
        }

        /// Refuse a statement whose predicate is `rdf:reifies` or one of the
        /// `f:reifies*` predicates, as a JSON-LD transaction refuses a key
        /// that resolves to one: for a JSON-LD document no annotation
        /// lowering wrote. Each
        /// statement's predicate is tested by its Sid, so the check makes no
        /// pass of its own. A lowered document writes those predicates
        /// itself, and a Turtle import carries them as exported.
        pub fn refuse_reserved_predicates(&mut self) {
            self.refuse_reserved = true;
        }

        /// Write every default-graph statement into the named graph `iri`
        /// instead: an import that fills one graph of an existing ledger.
        /// A statement the source puts in a named graph of its own is then
        /// refused, since the import targets that one graph only.
        pub fn set_target_graph(&mut self, iri: &str) {
            let sid = self.ns.sid_for_iri(iri);
            let slot = self.named_graphs.len();
            self.named_graphs.push((
                sid.clone(),
                NamedGraphUse {
                    iri: iri.to_string(),
                    g_id: None,
                },
            ));
            self.named_graph_slots.insert(sid, slot);
            self.target_graph = Some(slot);
        }

        /// The term of the named graph `iri`, for [`GraphSink::emit_quad`]:
        /// the graph is one this sink wrote from here on, statements or not
        /// (an empty TriG block names a graph too), under its `g_id` from
        /// the spool's graph allocator when a spool context is attached.
        pub fn named_graph_term(&mut self, iri: &str) -> Result<TermId, TransactError> {
            let term = self.term_iri(iri);
            let slot = self
                .named_graph_slot(term)
                .map_err(|e| TransactError::Parse(e.to_string()))?;
            if let Some(ctx) = self.spool_ctx.as_mut() {
                let graph = &mut self.named_graphs[slot].1;
                if graph.g_id.is_none() {
                    graph.g_id = Some(ctx.graph_g_id_for_iri(&graph.iri));
                }
            }
            Ok(term)
        }

        /// Intern a predicate IRI, returning its `(namespace_code, local_name)`.
        /// Like [`GraphSink::term_iri`], this allocates + tracks the namespace code
        /// so it is published in this chunk's `namespace_delta` — required when the
        /// code names a `txn_meta` predicate (the materialize completion stamp),
        /// whose namespace code must resolve when the commit is read back. Emits no
        /// flake; only the code allocation is a side effect.
        pub fn intern_meta_predicate(&mut self, iri: &str) -> (u16, String) {
            let sid = self.ns.sid_for_iri(iri);
            (sid.namespace_code, sid.name.to_string())
        }

        /// Consume the sink and return the writer for finalization.
        ///
        /// Returns an error if any flake failed to encode during parsing (see
        /// [`encode_failure`]).
        ///
        /// Distinct from the protocol's [`GraphSink::finish`] (flush /
        /// finalize): this is the sink's *product*. Deferred-error semantics
        /// are unchanged by the fallible protocol — `emit_*` still records the
        /// first encode failure and keeps going, and this method is where it
        /// becomes a hard error.
        ///
        /// Refuses a sink that wrote to a named graph: its caller has no way
        /// to record the graph in the commit's `graph_delta`, so the graph
        /// would be lost. Such a caller uses [`Self::into_output`].
        #[allow(clippy::type_complexity)]
        pub fn into_parts(
            self,
        ) -> Result<
            (
                StreamingCommitWriter,
                HashMap<String, String>,
                Option<SpoolContext>,
            ),
            TransactError,
        > {
            let output = self.into_output()?;
            if output.list_carry.is_some() || output.list_candidates.is_some() {
                return Err(TransactError::CommitCodec(CommitCodecError::InvalidOp(
                    "a chunk of a split document hands on lists this import path cannot \
                     carry"
                        .to_string(),
                )));
            }
            if let Some(graph) = output.named_graphs.first() {
                return Err(TransactError::CommitCodec(CommitCodecError::InvalidOp(
                    format!(
                        "the import wrote the named graph <{}>, which this import path \
                         cannot record",
                        graph.iri
                    ),
                )));
            }
            Ok((output.writer, output.prefix_map, output.spool_ctx))
        }

        /// Consume the sink and return everything it produced, the named
        /// graphs it wrote included. Writes the lists the chunk began first.
        ///
        /// Returns an error if any flake failed to encode during parsing (see
        /// [`encode_failure`]).
        pub fn into_output(self) -> Result<ImportSinkOutput, TransactError> {
            let mut sink = self;
            let begun = std::mem::take(&mut sink.lists);
            if sink.list_storage == ListStorage::Rdf {
                // A ledger of RDF lists holds nothing back.
                for flake in begun
                    .into_iter()
                    .flat_map(|l| crate::lists::PendingList::new(l.members, l.cells).into_chain())
                {
                    sink.write_flake(&flake);
                }
                return sink.finish_output(None, None);
            }
            if sink.split_document {
                return sink.carry_output(begun);
            }
            let (flakes, open) = sink.take_held(&begun);
            let pool = sink.list_pool();
            let cells = format!("{}--x{}-", sink.skolem_base, sink.sub_chunk);
            let (flakes, lists) = in_list_pool(pool.as_deref(), flakes.len(), || {
                let is_cell = |sid: &Sid| open.contains_key(sid);
                let (flakes, chained) = crate::lists::chain_lists(flakes, is_cell);
                let mut lists: Vec<_> = begun
                    .into_iter()
                    .map(|l| crate::lists::PendingList::new(l.members, l.cells))
                    .collect();
                lists.extend(chained.into_iter().enumerate().map(|(i, members)| {
                    crate::lists::PendingList::new(members, format!("{cells}{i}-"))
                }));
                crate::lists::nest_lists(lists, flakes, is_cell)
            });
            for flake in &flakes {
                sink.write_flake(flake);
            }
            sink.store_lists(lists);
            sink.finish_output(None, None)
        }

        /// [`Self::into_output`] for a chunk of a split document. A `( … )`
        /// is stored here, its inner lists folded, unless it names a labeled
        /// blank node that may still head a list; that list goes on in the
        /// [`ListCarry`]. The chains among the held triples are folded as
        /// [`Self::chain_held`] says, and every held triple left goes on in
        /// the carry too.
        fn carry_output(
            mut self,
            begun: Vec<BegunList>,
        ) -> Result<ImportSinkOutput, TransactError> {
            let Some(chunk_idx) = self.spool_ctx.as_ref().map(|c| c.chunk_idx) else {
                return Err(TransactError::CommitCodec(CommitCodecError::InvalidOp(
                    "a chunk of a split document needs a spool context".to_string(),
                )));
            };
            let reaching = self.reaching_labeled(&begun);
            let (flakes, open) = self.take_held(&begun);
            let mut local = Vec::new();
            let mut carried = Vec::new();
            for (list, reaches) in begun.into_iter().zip(reaching) {
                let list = crate::lists::PendingList::new(list.members, list.cells);
                if reaches {
                    carried.push(list);
                } else {
                    local.push(list);
                }
            }
            let pool = self.list_pool();
            let (flakes, candidates) = in_list_pool(pool.as_deref(), flakes.len(), || {
                let anon_cell = |sid: &Sid| open.get(sid) == Some(&true);
                let (flakes, local) = crate::lists::nest_lists(local, flakes, anon_cell);
                self.store_lists(local);
                self.chain_held(flakes, &open, chunk_idx)
            });
            let (first, rest) = (
                Sid::new(
                    fluree_vocab::namespaces::RDF,
                    fluree_vocab::predicates::RDF_FIRST,
                ),
                Sid::new(
                    fluree_vocab::namespaces::RDF,
                    fluree_vocab::predicates::RDF_REST,
                ),
            );
            let (cells, edges) = flakes
                .into_iter()
                .partition(|f| f.p == first || f.p == rest);
            let carry = ListCarry {
                skolem_base: self.skolem_base.clone(),
                chunk_idx,
                flakes: cells,
                lists: carried,
                edges: CarriedEdges::Held(edges),
            };
            self.finish_output(Some(carry), candidates)
        }

        /// The chains among `flakes`, held triples of a chunk of a split
        /// document whose blank nodes `open` may be cells, folded as a
        /// transaction folds them, and the triples left.
        ///
        /// - A list folded from anonymous cells only is stored here.
        /// - A list folded from cells that include labeled ones becomes a
        ///   candidate ([`ListCandidates`]): it stands unless another chunk
        ///   names one of its cells.
        /// - A list holding a labeled node that may still head a list, whose
        ///   cells another chunk may describe, goes back among the triples
        ///   left, as the triples it was folded from.
        fn chain_held(
            &mut self,
            flakes: Vec<Flake>,
            open: &HashMap<Sid, bool>,
            chunk_idx: usize,
        ) -> (Vec<Flake>, Option<ListCandidates>) {
            let is_cell = |sid: &Sid| open.contains_key(sid);
            let (flakes, chained) = crate::lists::chain_lists_traced(flakes, is_cell);
            if chained.is_empty() {
                return (flakes, None);
            }
            let (lists, chains): (Vec<_>, Vec<_>) = chained
                .into_iter()
                .enumerate()
                .map(|(i, chained)| {
                    let cells = format!("{}--x{}-{i}-", self.skolem_base, self.sub_chunk);
                    let list = crate::lists::PendingList::new(chained.members, cells);
                    (list, chained.triples)
                })
                .unzip();
            let (mut flakes, nested) = crate::lists::nest_lists_traced(lists, flakes, is_cell);
            let labeled = |sid: &Sid| open.get(sid) == Some(&false);
            let rdf_first = Sid::new(
                fluree_vocab::namespaces::RDF,
                fluree_vocab::predicates::RDF_FIRST,
            );
            let mut stored = Vec::new();
            let mut candidates = Vec::new();
            let mut cells = CandidateCells::new(&self.skolem_base);
            for ((list, inner), chain) in nested.into_iter().zip(chains) {
                // The edge, then each cell's two triples, each followed by
                // those of the list its `rdf:first` heads.
                let mut triples = Vec::with_capacity(chain.len());
                let mut chain = chain.into_iter();
                triples.extend(chain.next());
                let mut inner = inner.into_iter();
                while let (Some(first), Some(rest)) = (chain.next(), chain.next()) {
                    triples.extend([first, rest]);
                    triples.extend(inner.next().into_iter().flatten());
                }
                let reaches = list
                    .members()
                    .iter()
                    .any(|m| matches!(&m.o, FlakeValue::Ref(o) if labeled(o)));
                if reaches {
                    flakes.extend(triples);
                    continue;
                }
                let folded: Vec<&Sid> = triples
                    .iter()
                    .filter(|f| f.p == rdf_first)
                    .map(|f| &f.s)
                    .collect();
                if !folded.iter().any(|cell| labeled(cell)) {
                    stored.push(list);
                } else if cells.push(list.members().len(), &folded) {
                    candidates.push(list);
                } else {
                    flakes.extend(triples);
                }
            }
            self.store_lists(stored);
            let candidates = (!candidates.is_empty()).then(|| ListCandidates {
                skolem_base: self.skolem_base.clone(),
                chunk_idx,
                lists: candidates,
                cells,
            });
            (flakes, candidates)
        }

        /// The pool this chunk's list passes split across, if its spool
        /// context names one.
        fn list_pool(&self) -> Option<Arc<ListPassPool>> {
            self.spool_ctx.as_ref().and_then(|c| c.list_pool.clone())
        }

        /// For each list begun, whether it names a labeled blank node that
        /// may still be a cell, itself or through a nested `( … )`'s
        /// anonymous cells: a node another chunk of the document may
        /// describe.
        fn reaching_labeled(&self, begun: &[BegunList]) -> Vec<bool> {
            if begun.iter().all(|l| l.blanks.is_empty()) {
                return vec![false; begun.len()];
            }
            let mut objects: HashMap<usize, Vec<TermId>> = HashMap::new();
            for h in self.held.iter().filter(|h| h.live) {
                if let Some(c) = self.cell_of(h.s) {
                    if self.cells[c].anon && !self.cells[c].out {
                        objects.entry(c).or_default().push(h.o);
                    }
                }
            }
            begun
                .iter()
                .map(|list| {
                    let mut stack = list.blanks.clone();
                    let mut seen = HashSet::new();
                    while let Some(term) = stack.pop() {
                        let Some(c) = self.cell_of(term) else {
                            continue;
                        };
                        if self.cells[c].out || !seen.insert(c) {
                            continue;
                        }
                        if !self.cells[c].anon {
                            return true;
                        }
                        if let Some(next) = objects.get(&c) {
                            stack.extend(next);
                        }
                    }
                    false
                })
                .collect()
        }

        /// The held triples not yet written, as flakes, and the blank nodes
        /// among them and among `begun`'s members that may still be cells,
        /// each with whether it is anonymous.
        fn take_held(&mut self, begun: &[BegunList]) -> (Vec<Flake>, HashMap<Sid, bool>) {
            let held = std::mem::take(&mut self.held);
            let mut open = HashMap::new();
            let mut flakes = Vec::with_capacity(held.len());
            let mut note = |sink: &Self, term: TermId| {
                if let ResolvedTerm::Blank { sid, cell } = &sink.terms[term.index() as usize] {
                    let cell = sink.cells[*cell as usize];
                    if !cell.out {
                        open.insert(sid.clone(), cell.anon);
                    }
                }
            };
            for h in held.iter().filter(|h| h.live) {
                note(self, h.s);
                note(self, h.o);
                flakes.push(self.held_flake(h));
            }
            for term in begun.iter().flat_map(|l| l.blanks.iter()) {
                note(self, *term);
            }
            (flakes, open)
        }

        /// Store `lists` compactly, each under its owner's next list id
        /// across the import's chunks, at this chunk's `t`.
        fn store_lists(&mut self, lists: Vec<crate::lists::PendingList>) {
            if lists.is_empty() {
                return;
            }
            let owners = self
                .list_owners
                .clone()
                .or_else(|| self.spool_ctx.as_ref().map(|c| Arc::clone(&c.list_owners)))
                .unwrap_or_default();
            for mut flake in crate::lists::store_lists_claiming(lists, &owners) {
                flake.t = self.t;
                self.write_flake(&flake);
            }
        }

        /// Write `flakes` and store `lists`, decided by
        /// [`decide_carried_lists`], as this chunk's, at its `t`.
        pub fn write_decided(
            &mut self,
            flakes: Vec<Flake>,
            lists: Vec<crate::lists::PendingList>,
        ) -> Result<(), TransactError> {
            let graphs = flakes
                .iter()
                .chain(lists.iter().flat_map(crate::lists::PendingList::members))
                .filter_map(|f| f.g.clone());
            for graph in graphs {
                if self.named_graph_slots.contains_key(&graph) {
                    continue;
                }
                let iri = self.ns.iri_for_sid(&graph).ok_or_else(|| {
                    TransactError::CommitCodec(CommitCodecError::InvalidOp(format!(
                        "graph name {graph:?} uses a namespace code with no prefix"
                    )))
                })?;
                self.named_graph_slots
                    .insert(graph.clone(), self.named_graphs.len());
                self.named_graphs
                    .push((graph, NamedGraphUse { iri, g_id: None }));
            }
            for mut flake in flakes {
                flake.t = self.t;
                self.write_flake(&flake);
            }
            self.store_lists(lists);
            Ok(())
        }

        fn finish_output(
            self,
            list_carry: Option<ListCarry>,
            list_candidates: Option<ListCandidates>,
        ) -> Result<ImportSinkOutput, TransactError> {
            if let Some(err) = self.encode_error {
                return Err(err);
            }
            Ok(ImportSinkOutput {
                writer: self.writer,
                prefix_map: self.prefix_map,
                spool_ctx: self.spool_ctx,
                named_graphs: self.named_graphs.into_iter().map(|(_, g)| g).collect(),
                list_carry,
                list_candidates,
            })
        }

        /// Share `owners` — the owners whose list another chunk of this
        /// import has stored compactly — with this chunk. A spooled chunk
        /// shares its spool config's.
        pub fn set_list_owners(&mut self, owners: crate::lists::ClaimedOwners) {
            self.list_owners = Some(owners);
        }

        // -- helpers ---------------------------------------------------------

        fn add_term(&mut self, term: ResolvedTerm) -> TermId {
            let id = TermId::new(self.terms.len() as u32);
            self.terms.push(term);
            id
        }

        /// The term of a blank node new to the chunk, with its cell.
        fn add_blank(&mut self, sid: Sid, anon: bool) -> TermId {
            let cell = self.cells.len() as u32;
            self.cells.push(Cell {
                anon,
                out: false,
                named: false,
                edge: NO_EDGE,
            });
            self.add_term(ResolvedTerm::Blank { sid, cell })
        }

        fn skolemize(&mut self, local: &str) -> Sid {
            let unique_id = format!("{}-{}", self.skolem_base, local);
            self.ns.blank_node_sid(&unique_id)
        }

        fn resolve_sid(&self, id: TermId) -> Option<Sid> {
            match &self.terms[id.index() as usize] {
                ResolvedTerm::Sid(sid) | ResolvedTerm::Blank { sid, .. } => Some(sid.clone()),
                ResolvedTerm::Literal { .. } => None,
            }
        }

        fn resolve_object(&self, id: TermId) -> Option<(FlakeValue, DatatypeConstraint)> {
            match &self.terms[id.index() as usize] {
                ResolvedTerm::Sid(sid) | ResolvedTerm::Blank { sid, .. } => Some((
                    FlakeValue::Ref(sid.clone()),
                    DatatypeConstraint::Explicit(DT_ID.clone()),
                )),
                ResolvedTerm::Literal { value, dtc } => Some((value.clone(), dtc.clone())),
            }
        }

        /// The [`Self::cells`] index of `id`, when it is a blank node.
        fn cell_of(&self, id: TermId) -> Option<usize> {
            match &self.terms[id.index() as usize] {
                ResolvedTerm::Blank { cell, .. } => Some(*cell as usize),
                _ => None,
            }
        }

        /// Whether `triple`, which names a blank node, waits for the chunk's
        /// end as a possible part of a list, and what it tells of the blank
        /// nodes it names. A cell holds one `rdf:first` and one `rdf:rest`,
        /// named once, by an edge from a subject that is no blank node or by
        /// another cell ([`crate::lists::chain_lists`]): any other triple
        /// about a node, or a triple written straight away that names it,
        /// rules it out.
        fn holds(&mut self, subject: TermId, p: &Sid, object: TermId) -> bool {
            if self.list_storage == ListStorage::Rdf {
                return false;
            }
            let s = self.cell_of(subject);
            let o = self.cell_of(object);
            if s.is_none() && o.is_none() {
                return false;
            }
            let on_list = p.namespace_code == fluree_vocab::namespaces::RDF
                && matches!(
                    p.name.as_ref(),
                    fluree_vocab::predicates::RDF_FIRST | fluree_vocab::predicates::RDF_REST
                );
            if let Some(s) = s {
                if on_list && !self.cells[s].out {
                    if let Some(o) = o {
                        if self.cells[o].named {
                            self.rule_out(o);
                        } else {
                            self.cells[o].named = true;
                        }
                    }
                    return true;
                }
                self.rule_out(s);
                if let Some(o) = o {
                    self.rule_out(o);
                }
                return false;
            }
            let o = o.expect("subject or object is a blank node");
            if on_list || self.cells[o].out || self.cells[o].named {
                self.rule_out(o);
                return false;
            }
            self.cells[o].named = true;
            self.cells[o].edge = self.held.len() as u32;
            true
        }

        /// Rule out the blank node `id` names, if any, as a cell.
        fn rule_out_term(&mut self, id: TermId) {
            if let Some(cell) = self.cell_of(id) {
                self.rule_out(cell);
            }
        }

        /// Rule out `cell` as a list's cell, writing the edge held for it.
        fn rule_out(&mut self, cell: usize) {
            let cell = &mut self.cells[cell];
            if cell.out {
                return;
            }
            cell.out = true;
            let edge = std::mem::replace(&mut cell.edge, NO_EDGE);
            if edge != NO_EDGE {
                let held = &mut self.held[edge as usize];
                held.live = false;
                let held = *held;
                let flake = self.held_flake(&held);
                self.write_flake(&flake);
            }
        }

        /// The flake of a held triple.
        fn held_flake(&self, held: &Held) -> Flake {
            let s = self.resolve_sid(held.s).expect("a held subject is a node");
            let p = self
                .resolve_sid(held.p)
                .expect("a held predicate is an IRI");
            let (o, dtc) = self.resolve_object(held.o).expect("a held object resolves");
            let graph = (held.graph != NO_GRAPH).then_some(held.graph as usize);
            self.flake(s, p, o, &dtc, graph, None)
        }

        /// A flake of the chunk: in the default graph, or the named graph of
        /// `named_graphs` slot `graph`.
        fn flake(
            &self,
            s: Sid,
            p: Sid,
            o: FlakeValue,
            dtc: &DatatypeConstraint,
            graph: Option<usize>,
            list_index: Option<i32>,
        ) -> Flake {
            let dt = dtc.datatype().clone();
            let meta = FlakeMeta::from_parts(dtc.lang_tag(), list_index);
            match graph {
                None => Flake::new(s, p, o, dt, self.t, true, meta),
                Some(slot) => Flake::new_in_graph(
                    self.named_graphs[slot].0.clone(),
                    s,
                    p,
                    o,
                    dt,
                    self.t,
                    true,
                    meta,
                ),
            }
        }

        /// The `named_graphs` slot of the graph `graph` names, registered on
        /// first use.
        fn named_graph_slot(&mut self, graph: TermId) -> Result<usize, SinkError> {
            if let Some(slot) = self.target_graph {
                return Err(SinkError::rejected(format!(
                    "the source names a graph of its own, but this import writes \
                     everything into <{}>",
                    self.named_graphs[slot].1.iri
                )));
            }
            if let Some((last, slot)) = self.last_graph {
                if last == graph {
                    return Ok(slot);
                }
            }
            let Some(sid) = self.resolve_sid(graph) else {
                return Err(SinkError::rejected("a graph name must be an IRI"));
            };
            if let Some(&slot) = self.named_graph_slots.get(&sid) {
                self.last_graph = Some((graph, slot));
                return Ok(slot);
            }
            let iri = self.ns.iri_for_sid(&sid).ok_or_else(|| {
                SinkError::rejected(format!(
                    "graph name {sid:?} uses a namespace code with no prefix"
                ))
            })?;
            let slot = self.named_graphs.len();
            self.named_graphs
                .push((sid.clone(), NamedGraphUse { iri, g_id: None }));
            self.named_graph_slots.insert(sid, slot);
            self.last_graph = Some((graph, slot));
            Ok(slot)
        }

        /// One statement: in the default graph (`graph` is `None`), or in a
        /// named graph by its `named_graphs` slot.
        fn push_triple(
            &mut self,
            subject: TermId,
            predicate: TermId,
            object: TermId,
            list_index: Option<i32>,
            graph: Option<usize>,
        ) {
            let Some(s) = self.resolve_sid(subject) else {
                return;
            };
            let Some(p) = self.resolve_sid(predicate) else {
                return;
            };
            if self.refuse_reserved && fluree_db_core::is_annotation_predicate(&p) {
                if self.encode_error.is_none() {
                    self.encode_error =
                        crate::parse::edge_annotations::refuse_reserved_predicate(&self.ns.iri(&p))
                            .err();
                }
                return;
            }
            let Some((o, dtc)) = self.resolve_object(object) else {
                return;
            };
            let graph = graph.or(self.target_graph);

            if fluree_db_core::is_reserved_reifies_predicate(&p) {
                // A reifier's slot: the reifier says more than a cell would,
                // and the link's triple term names the slot's node.
                self.rule_out_term(subject);
                self.rule_out_term(object);
                self.absorb_slot(s, &p, o, dtc, graph);
                return;
            }

            // `rdf:reifies` names a triple term; the reified-triple forms
            // arrive through `emit_reified_triple`, so an ordinary object
            // here is a data error the link lowering would read as a
            // reifier of nothing. Same rule as the transactional sink.
            if fluree_db_core::is_rdf_reifies(&p) && !matches!(o, FlakeValue::TripleTerm(_)) {
                if self.encode_error.is_none() {
                    let msg = "'rdf:reifies' takes a triple term as its object; write the \
                               reified-triple form (`<< s p o >>` or `~ <reifier>`) rather \
                               than an ordinary object"
                        .to_string();
                    tracing::error!("ImportSink: {msg}");
                    self.encode_error =
                        Some(TransactError::CommitCodec(CommitCodecError::InvalidOp(msg)));
                }
                return;
            }

            // Late hard guard: reject (FlakeValue, datatype) shapes that would
            // produce corrupt flakes (e.g. scalar object key with VECTOR_ID
            // datatype). Surface as the sink's encode error so the import fails
            // loudly rather than silently dropping/storing bad records.
            if let Err(e) = crate::generate::flakes::validate_value_dt_pair(&o, dtc.datatype()) {
                if self.encode_error.is_none() {
                    // A vector no ledger can store is refused as a write of
                    // it is, naming its property and graph.
                    let graph_iri = graph.map(|slot| self.named_graphs[slot].1.iri.as_str());
                    let refusal = match &o {
                        FlakeValue::Vector(v) => fluree_db_core::vector::check_vector_f64(None, v)
                            .err()
                            .map(|ve| {
                                crate::vector_dims::invalid_vector(&self.ns.iri(&p), graph_iri, &ve)
                            }),
                        _ => None,
                    }
                    .unwrap_or_else(|| {
                        TransactError::CommitCodec(CommitCodecError::InvalidOp(format!(
                            "invariant violation: {e}"
                        )))
                    });
                    tracing::error!("ImportSink: {refusal}");
                    self.encode_error = Some(refusal);
                }
                return;
            }

            if list_index.is_none() {
                if self.holds(subject, &p, object) {
                    self.held.push(Held {
                        s: subject,
                        p: predicate,
                        o: object,
                        graph: graph.map_or(NO_GRAPH, |slot| slot as u32),
                        live: true,
                    });
                } else {
                    let flake = self.flake(s, p, o, &dtc, graph, None);
                    self.write_flake(&flake);
                }
                return;
            }
            let flake = self.flake(s, p, o, &dtc, graph, list_index);
            let owner = (flake.g.clone(), flake.s.clone(), flake.p.clone());
            let list = match self.open_lists.get(&owner) {
                Some(&list) if list_index != Some(0) => list,
                _ => {
                    let cells = format!(
                        "{}--l{}-{}-",
                        self.skolem_base,
                        self.sub_chunk,
                        self.lists.len()
                    );
                    self.lists.push(BegunList {
                        members: Vec::new(),
                        cells,
                        blanks: Vec::new(),
                    });
                    let list = self.lists.len() - 1;
                    self.open_lists.insert(owner, list);
                    list
                }
            };
            if self.cell_of(object).is_some() {
                self.lists[list].blanks.push(object);
            }
            self.lists[list].members.push(flake);
        }

        /// Write `flake` to the commit, and to the spool once encoded.
        fn write_flake(&mut self, flake: &Flake) {
            if let Err(e) = self.writer.push_flake(flake) {
                if self.encode_error.is_none() {
                    tracing::error!("ImportSink: flake encode failed: {}", e);
                    self.encode_error = Some(TransactError::CommitCodec(e));
                }
                return; // Don't spool a flake that failed to encode
            }

            // Write spool record only after commit encoding succeeded
            if let Some(ctx) = &mut self.spool_ctx {
                if let FlakeValue::TripleTerm(term) = &flake.o {
                    let written = match &flake.g {
                        None => ctx.write_term_record(&flake.s, Some(&flake.p), term, flake.t),
                        Some(graph) => match named_graph_g_id(
                            &mut self.named_graphs,
                            &self.named_graph_slots,
                            ctx,
                            graph,
                        ) {
                            Ok((g_id, _)) => ctx.push_named_graph_term(
                                g_id,
                                &flake.s,
                                Some(&flake.p),
                                term,
                                flake.t,
                            ),
                            Err(e) => Err(e),
                        },
                    };
                    if let Err(e) = written {
                        self.encode_error.get_or_insert(e);
                    }
                    return;
                }
                let meta = flake.m.as_ref();
                let record = FlakeRecord {
                    s: &flake.s,
                    p: &flake.p,
                    o: &flake.o,
                    dt: &flake.dt,
                    lang: meta.and_then(|m| m.lang.as_deref()),
                    place: meta.and_then(FlakeMeta::place),
                    t: flake.t,
                };
                let written = match &flake.g {
                    None => ctx.write_record(record),
                    Some(graph) => match named_graph_g_id(
                        &mut self.named_graphs,
                        &self.named_graph_slots,
                        ctx,
                        graph,
                    ) {
                        Ok((g_id, iri)) => ctx.push_named_graph_record(g_id, &iri, record),
                        Err(e) => Err(e),
                    },
                };
                if let Err(e) = written {
                    self.encode_error.get_or_insert(e);
                }
            }
        }

        /// The JSON-LD annotation lowering, and exports written before
        /// links, describe a reified triple by its `f:reifies*` slots; a
        /// reifier's slots become its `rdf:reifies` link once its subject,
        /// predicate and object are in. The object slot carries the
        /// triple's datatype and tag, so the other slots add nothing. The
        /// link goes to the graph the slots were written to.
        fn absorb_slot(
            &mut self,
            ann: Sid,
            slot: &Sid,
            o: FlakeValue,
            dtc: DatatypeConstraint,
            graph: Option<usize>,
        ) {
            use fluree_vocab::db;
            let entry = self.pending_links.entry(ann.clone()).or_default();
            entry.graph = graph;
            match (slot.name.as_ref(), o) {
                (db::REIFIES_SUBJECT, FlakeValue::Ref(s)) => entry.s = Some(s),
                (db::REIFIES_PREDICATE, FlakeValue::Ref(p)) => entry.p = Some(p),
                (db::REIFIES_OBJECT, o) => entry.o = Some((o, dtc)),
                _ => return,
            }
            if entry.s.is_none() || entry.p.is_none() || entry.o.is_none() {
                return;
            }
            let Some(PendingLink {
                s: Some(s),
                p: Some(p),
                o: Some((o, dtc)),
                graph,
            }) = self.pending_links.remove(&ann)
            else {
                unreachable!("all three slots checked above");
            };
            self.push_link(s, p, o, &dtc, &ann, graph);
        }

        /// Write `ann rdf:reifies <<( s p o )>>` to the commit and the spool,
        /// in the graph of `named_graphs` slot `graph`, or the default graph.
        fn push_link(
            &mut self,
            s: Sid,
            p: Sid,
            o: FlakeValue,
            dtc: &DatatypeConstraint,
            ann: &Sid,
            graph: Option<usize>,
        ) {
            let g = graph.map(|slot| self.named_graphs[slot].0.clone());
            let link =
                match crate::generate::flakes::reified_triple_link(g, s, p, o, dtc, ann, self.t) {
                    Ok(link) => link,
                    Err(e) => {
                        if self.encode_error.is_none() {
                            let msg = format!("invariant violation in reified triple: {e}");
                            tracing::error!("ImportSink: {msg}");
                            self.encode_error =
                                Some(TransactError::CommitCodec(CommitCodecError::InvalidOp(msg)));
                        }
                        return;
                    }
                };
            self.write_flake(&link);
        }
    }

    impl GraphSink for ImportSink<'_> {
        fn on_base(&mut self, _base_iri: &str) {
            // No-op — parser resolves relative IRIs before calling term_iri
        }

        fn on_prefix(&mut self, prefix: &str, namespace_iri: &str) {
            self.ns.get_or_allocate(namespace_iri);
            if !prefix.is_empty() {
                self.prefix_map
                    .insert(namespace_iri.to_string(), prefix.to_string());
            }
        }

        fn term_iri(&mut self, iri: &str) -> TermId {
            let sid = self.ns.sid_for_iri(iri);
            self.add_term(ResolvedTerm::Sid(sid))
        }

        fn term_blank(&mut self, label: Option<&str>) -> TermId {
            match label {
                Some(l) => {
                    if let Some(&id) = self.blank_labels.get(l) {
                        return id;
                    }
                    let sid = self.skolemize(l);
                    let id = self.add_blank(sid, false);
                    self.blank_labels.insert(l.to_string(), id);
                    id
                }
                None => {
                    // Anonymous mint: a reserved label,
                    // `fdb-{skolem_base}--b{sub_chunk}-{N}` once skolemized.
                    //
                    // `sub_chunk` is in the label because the counter alone is
                    // NOT enough: it restarts at 0 in every sink (one per
                    // chunk) while `skolem_base` is deliberately shared by all
                    // chunks of a document, so `-b{N}` alone would make
                    // chunk 0's Nth anonymous node and chunk 1's Nth the same
                    // subject. Being statement-local means nothing can
                    // *reference* an anonymous node from elsewhere; it does
                    // not stop two of them from colliding on an id.
                    //
                    // The three parts are jointly unique: `skolem_base` per
                    // document, `sub_chunk` per chunk within a document, `N`
                    // per anonymous node within a chunk. It is deliberately
                    // NOT the commit ordinal — that is a property of the whole
                    // import, so adding one file to the front of a directory
                    // would renumber every anonymous node behind it.
                    self.blank_counter += 1;
                    let label = reserved_blank_label(
                        "b",
                        format_args!("{}-{}", self.sub_chunk, self.blank_counter),
                    );
                    let sid = self.skolemize(&label);
                    self.add_blank(sid, true)
                }
            }
        }

        fn term_literal(
            &mut self,
            value: &str,
            datatype: Datatype,
            language: Option<&str>,
        ) -> TermId {
            let dt_iri = datatype.as_iri();
            let (flake_value, dt_sid) =
                match convert_string_literal(value, dt_iri, &mut self.ns, LiteralCheck::Lenient) {
                    Ok(converted) => converted,
                    // An ill-typed literal fails the import; the placeholder term
                    // is never committed, since `into_output` returns the error.
                    Err(e) => {
                        self.encode_error.get_or_insert(e);
                        (FlakeValue::String(value.to_string()), DT_STRING.clone())
                    }
                };

            let dtc = match language {
                Some(lang) => DatatypeConstraint::LangTag(Arc::from(lang)),
                None => DatatypeConstraint::Explicit(dt_sid),
            };

            self.add_term(ResolvedTerm::Literal {
                value: flake_value,
                dtc,
            })
        }

        fn term_literal_value(&mut self, value: LiteralValue, datatype: Datatype) -> TermId {
            let flake_value = convert_native_literal(&value);
            let dt_sid = if datatype.is_json() {
                DT_JSON.clone()
            } else {
                infer_datatype(&flake_value)
            };

            self.add_term(ResolvedTerm::Literal {
                value: flake_value,
                dtc: DatatypeConstraint::Explicit(dt_sid),
            })
        }

        fn emit_triple(
            &mut self,
            subject: TermId,
            predicate: TermId,
            object: TermId,
        ) -> SinkResult {
            self.push_triple(subject, predicate, object, None, None);
            Ok(())
        }

        fn emit_list_item(
            &mut self,
            subject: TermId,
            predicate: TermId,
            object: TermId,
            index: i32,
        ) -> SinkResult {
            self.push_triple(subject, predicate, object, Some(index), None);
            Ok(())
        }

        fn supports_quads(&self) -> bool {
            true
        }

        /// A statement in a named graph: the flake carries the graph in the
        /// commit, and its spool record the graph's `g_id`. The caller
        /// records the graph in the commit's `graph_delta` from
        /// [`Self::into_output`].
        fn emit_quad(
            &mut self,
            subject: TermId,
            predicate: TermId,
            object: TermId,
            graph: TermId,
        ) -> SinkResult {
            let slot = self.named_graph_slot(graph)?;
            self.push_triple(subject, predicate, object, None, Some(slot));
            Ok(())
        }

        fn emit_quad_list_item(
            &mut self,
            subject: TermId,
            predicate: TermId,
            object: TermId,
            graph: TermId,
            index: i32,
        ) -> SinkResult {
            let slot = self.named_graph_slot(graph)?;
            self.push_triple(subject, predicate, object, Some(index), Some(slot));
            Ok(())
        }

        fn supports_reified_triples(&self) -> bool {
            true
        }

        fn supports_triple_terms(&self) -> bool {
            true
        }

        fn term_triple(
            &mut self,
            subject: TermId,
            predicate: TermId,
            object: TermId,
        ) -> Result<TermId, SinkError> {
            let term = crate::flake_sink::triple_term_value(
                self.resolve_sid(subject),
                self.resolve_sid(predicate),
                self.resolve_object(object),
            )?;
            // A triple term names its nodes, as no cell is named.
            self.rule_out_term(subject);
            self.rule_out_term(object);
            Ok(self.add_term(ResolvedTerm::Literal {
                value: term,
                dtc: DatatypeConstraint::Explicit(
                    fluree_db_core::triple_term_datatype_sid().clone(),
                ),
            }))
        }

        /// The reified triple's link, written to the commit and the spool
        /// like any triple; the parser has already emitted the base triple
        /// through `emit_triple`.
        fn emit_reified_triple(
            &mut self,
            subject: TermId,
            predicate: TermId,
            object: TermId,
            reifier: TermId,
        ) -> SinkResult {
            let Some(s) = self.resolve_sid(subject) else {
                return Ok(());
            };
            let Some(p) = self.resolve_sid(predicate) else {
                return Ok(());
            };
            let Some((o, dtc)) = self.resolve_object(object) else {
                return Ok(());
            };
            let Some(ann) = self.resolve_sid(reifier) else {
                return Ok(());
            };

            for term in [subject, object, reifier] {
                self.rule_out_term(term);
            }
            self.push_link(s, p, o, &dtc, &ann, self.target_graph);
            Ok(())
        }

        /// [`Self::emit_reified_triple`] with the link in the named graph
        /// `graph`.
        fn emit_quad_reified_triple(
            &mut self,
            subject: TermId,
            predicate: TermId,
            object: TermId,
            reifier: TermId,
            graph: TermId,
        ) -> SinkResult {
            let slot = self.named_graph_slot(graph)?;
            let Some(s) = self.resolve_sid(subject) else {
                return Ok(());
            };
            let Some(p) = self.resolve_sid(predicate) else {
                return Ok(());
            };
            let Some((o, dtc)) = self.resolve_object(object) else {
                return Ok(());
            };
            let Some(ann) = self.resolve_sid(reifier) else {
                return Ok(());
            };

            for term in [subject, object, reifier] {
                self.rule_out_term(term);
            }
            self.push_link(s, p, o, &dtc, &ann, Some(slot));
            Ok(())
        }
    }

    /// The spool `g_id` and IRI of the named graph `graph`, which a flake
    /// names: its `g_id` from the shared graph allocator, as TriG's
    /// named-graph flakes have, assigned on first use.
    fn named_graph_g_id(
        named_graphs: &mut [(Sid, NamedGraphUse)],
        slots: &HashMap<Sid, usize>,
        ctx: &mut SpoolContext,
        graph: &Sid,
    ) -> Result<(GraphId, String), TransactError> {
        let Some(&slot) = slots.get(graph) else {
            return Err(TransactError::CommitCodec(CommitCodecError::InvalidOp(
                format!("a flake names the graph {graph:?}, which this sink never opened"),
            )));
        };
        let graph = &mut named_graphs[slot].1;
        let g_id = match graph.g_id {
            Some(g_id) => g_id,
            None => {
                let g_id = ctx.graph_g_id_for_iri(&graph.iri);
                graph.g_id = Some(g_id);
                g_id
            }
        };
        Ok((g_id, graph.iri.clone()))
    }

    // -----------------------------------------------------------------------
    // Tests
    // -----------------------------------------------------------------------

    #[cfg(test)]
    mod tests {
        use super::*;
        use fluree_db_core::commit::codec::read_commit;
        use fluree_db_indexer::run_index::global_dict::PredicateDict;

        fn make_sink_and_parse(
            ns: &mut NamespaceRegistry,
            t: i64,
        ) -> Result<ImportSink<'_>, CommitCodecError> {
            ImportSink::new(ns, t, "test-txn".to_string(), 0, true)
        }

        fn make_envelope(t: i64) -> crate::commit_v2::CodecEnvelope {
            crate::commit_v2::CodecEnvelope {
                t,
                parents: Vec::new(),
                namespace_delta: HashMap::new(),
                txn: None,
                time: None,
                txn_signature: None,
                txn_meta: Vec::new(),
                graph_delta: HashMap::new(),
                ns_split_mode: None,
                graph_drops: Vec::new(),
            }
        }

        /// Create a test SpoolConfig with empty shared allocators.
        fn make_spool_config(ns: &NamespaceRegistry) -> SpoolConfig {
            SpoolConfig {
                predicate_alloc: Arc::new(SharedDictAllocator::from_predicate_dict(
                    &PredicateDict::new(),
                )),
                datatype_alloc: Arc::new(SharedDictAllocator::from_predicate_dict(
                    &PredicateDict::new(),
                )),
                graph_alloc: Arc::new(SharedDictAllocator::from_predicate_dict(
                    &PredicateDict::new(),
                )),
                numbig_pool: Arc::new(SharedNumBigPool::new()),
                vector_pool: Arc::new(SharedVectorArenaPool::new()),
                ns_alloc: Arc::new(SharedNamespaceAllocator::from_registry(ns)),
                decimal_encoding: fluree_db_core::DecimalEncoding::InlineWhenFits,
                saw_list_meta: Arc::new(std::sync::atomic::AtomicBool::new(false)),
                list_owners: Default::default(),
                target_graph: None,
                list_storage: ListStorage::Compact,
                list_pool: None,
            }
        }

        /// A pass large enough to split runs on as many threads as the
        /// import's parallelism; a small one stays on the calling thread.
        #[test]
        fn list_passes_split_across_the_imports_threads() {
            let pool = ListPassPool::new(3);
            let large = crate::dense_ids::PARALLEL_FROM;
            assert_eq!(pool.run(large, rayon::current_num_threads), 3);
            assert!(pool.run(large, || rayon::current_thread_index().is_some()));
            assert_eq!(pool.run(large - 1, rayon::current_thread_index), None);
        }

        /// A held-back batch waits for its document's end with its spool
        /// records and strings on disk, and is committed with all of them.
        #[test]
        fn a_held_back_batch_waits_on_disk() {
            use std::fmt::Write;
            let rdf = "http://www.w3.org/1999/02/22-rdf-syntax-ns#";
            let mut text = String::new();
            for i in 0..3 {
                writeln!(
                    text,
                    "<http://ex.org/s{i}> <http://ex.org/items> _:l{i}c0 ."
                )
                .unwrap();
                for k in 0..2 {
                    writeln!(text, "_:l{i}c{k} <{rdf}first> \"m{i}-{k}\" .").unwrap();
                    let next = if k == 0 {
                        format!("_:l{i}c1")
                    } else {
                        format!("<{rdf}nil>")
                    };
                    writeln!(text, "_:l{i}c{k} <{rdf}rest> {next} .").unwrap();
                }
            }
            let ns = NamespaceRegistry::new();
            let config = make_spool_config(&ns);
            let dir = tempfile::tempdir().unwrap();
            let chunk = crate::import::parse_chunk(
                &text,
                &config.ns_alloc,
                1,
                "doc",
                0,
                true,
                true,
                Some(dir.path()),
                Some(&config),
                0,
            )
            .unwrap();
            let side = chunk.side.expect("the chunk holds its lists back");
            let files = [
                dir.path().join("chunk_0.lists.spool"),
                dir.path().join("chunk_0.lists.strings"),
            ];
            assert!(
                files.iter().all(|f| f.exists()),
                "held in memory, not on disk"
            );

            let committed = side.into_chunk(5, 7).unwrap();
            assert!(files.iter().all(|f| !f.exists()));
            let spool = committed.spool_result.unwrap();
            assert_eq!(spool.chunk_idx, 7);
            assert_eq!(spool.records.len(), committed.op_count as usize);
            assert_eq!(spool.records.len(), 6);
            assert!(spool.records.iter().all(|r| r.t == 5));
            let mut strings: Vec<_> = spool.strings.forward_entries().to_vec();
            strings.sort();
            let mut members: Vec<Vec<u8>> = (0..3)
                .flat_map(|i| (0..2).map(move |k| format!("m{i}-{k}").into_bytes()))
                .collect();
            members.sort();
            assert_eq!(strings, members);
        }

        /// A namespace code the shared allocator has never seen must fail
        /// loudly (debug builds) instead of silently writing a suffix-only
        /// string into the spool's predicate dict. Regression pin for the
        /// serial-TriG-import bug where codes were allocated only in
        /// `state.ns_registry` and bound-predicate lookups matched nothing.
        #[test]
        #[cfg(debug_assertions)]
        #[should_panic(expected = "not registered in the shared allocator")]
        fn spool_prefix_miss_panics_in_debug() {
            let ns = NamespaceRegistry::new();
            let config = make_spool_config(&ns);
            let path = std::env::temp_dir().join(format!(
                "fluree-spool-prefix-miss-{}.spool",
                std::process::id()
            ));
            let mut ctx = SpoolContext::new(&path, 0, 0, &config).unwrap();
            // A user-range code allocated outside the shared allocator.
            let rogue = Sid::new(fluree_vocab::namespaces::USER_START, "name");
            let _ = ctx.assign_predicate_id(&rogue);
        }

        /// A record whose datatype would take an ID past `DatatypeDictId::MAX`
        /// is refused, so no spooled record carries an ID the index cannot
        /// store.
        #[test]
        fn spool_record_past_datatype_limit_is_refused() {
            let ns = NamespaceRegistry::new();
            let mut config = make_spool_config(&ns);
            let mut full = PredicateDict::new();
            for i in 0..DatatypeDictId::MAX {
                full.get_or_insert(&format!("urn:dt:{i}"));
            }
            full.get_or_insert(fluree_vocab::xsd::STRING);
            config.datatype_alloc = Arc::new(SharedDictAllocator::from_predicate_dict(&full));

            let path = std::env::temp_dir().join(format!(
                "fluree-spool-datatype-limit-{}.spool",
                std::process::id()
            ));
            let mut ctx = SpoolContext::new(&path, 0, 0, &config).unwrap();
            let s = Sid::new(fluree_vocab::namespaces::RDF, "subject");
            let p = Sid::new(fluree_vocab::namespaces::RDF, "pred");
            let o = FlakeValue::String("v".to_string());
            let rec = |dt| FlakeRecord {
                s: &s,
                p: &p,
                o: &o,
                dt,
                lang: None,
                place: None,
                t: 1,
            };

            let known = Sid::new(fluree_vocab::namespaces::XSD, "string");
            ctx.write_record(rec(&known))
                .expect("a datatype the dictionary holds is accepted");
            assert_eq!(ctx.records[0].dt, DatatypeDictId::MAX);

            let new = Sid::new(fluree_vocab::namespaces::XSD, "int");
            let err = ctx.write_record(rec(&new)).unwrap_err();
            assert!(
                matches!(err, TransactError::DatatypeLimitExceeded { .. }),
                "unexpected error: {err}"
            );
            assert_eq!(ctx.record_count(), 1, "the refused record is not spooled");
        }

        /// The sticky list-position bit is per-import, not per-chunk: a chunk
        /// with no list rows must leave it alone, and a single list row in any
        /// later chunk must flip it. Root assembly reads it to write
        /// `IndexRoot.has_list_meta` — a wrongly-`false` root would let
        /// filtered-DELETE staging skip position hydration and silently drop
        /// list retractions.
        #[test]
        fn spool_context_tracks_list_positions_across_chunks() {
            use std::sync::atomic::Ordering;

            let ns = NamespaceRegistry::new();
            let config = make_spool_config(&ns);
            let dir = std::env::temp_dir();

            let s = Sid::new(fluree_vocab::namespaces::RDF, "subject");
            let p = Sid::new(fluree_vocab::namespaces::RDF, "pred");
            let dt = Sid::new(fluree_vocab::namespaces::XSD, "string");
            let o = FlakeValue::String("v".to_string());
            let rec = |place| FlakeRecord {
                s: &s,
                p: &p,
                o: &o,
                dt: &dt,
                lang: None,
                place,
                t: 1,
            };

            let mut ctx = SpoolContext::new(dir.join("fluree-list-meta-a.spool"), 0, 0, &config)
                .expect("spool ctx");
            ctx.write_record(rec(None)).unwrap();
            let _ = ctx.finish_buffered();
            assert!(
                !config.saw_list_meta.load(Ordering::Relaxed),
                "a chunk without list rows must not set the bit"
            );

            let mut ctx = SpoolContext::new(dir.join("fluree-list-meta-b.spool"), 1, 0, &config)
                .expect("spool ctx");
            ctx.write_record(rec(Some((0, 0)))).unwrap();
            let _ = ctx.finish_buffered();
            assert!(
                config.saw_list_meta.load(Ordering::Relaxed),
                "one list row in any chunk sets the bit"
            );

            // Sticky: a later list-free chunk must not clear it.
            let mut ctx = SpoolContext::new(dir.join("fluree-list-meta-c.spool"), 2, 0, &config)
                .expect("spool ctx");
            ctx.write_record(rec(None)).unwrap();
            let _ = ctx.finish_buffered();
            assert!(config.saw_list_meta.load(Ordering::Relaxed));
        }

        /// A statement in a named graph carries its graph into the commit,
        /// a list member its position too, and the sink reports the graph
        /// for the commit's `graph_delta`.
        #[test]
        fn a_named_graph_statement_carries_its_graph_into_the_commit() {
            let mut ns = NamespaceRegistry::new();
            let mut sink = make_sink_and_parse(&mut ns, 1).unwrap();
            assert!(sink.supports_quads());
            let s = sink.term_iri("http://example.org/a");
            let p = sink.term_iri("http://example.org/q");
            let o = sink.term_literal("v", Datatype::xsd_string(), None);
            let g = sink.term_iri("http://example.org/g");
            sink.emit_quad(s, p, o, g).unwrap();
            let items = sink.term_iri("http://example.org/items");
            let b = sink.term_iri("http://example.org/b");
            let g_again = sink.term_iri("http://example.org/g");
            sink.emit_quad_list_item(s, items, b, g_again, 0).unwrap();
            sink.emit_triple(s, p, o).unwrap();

            let output = sink.into_output().unwrap();
            assert_eq!(
                output.named_graphs,
                [NamedGraphUse {
                    iri: "http://example.org/g".to_string(),
                    g_id: None
                }]
            );
            let result = output.writer.finish(&make_envelope(1)).unwrap();
            let flakes = read_commit(&result.bytes).unwrap().flakes;
            let g = ns.lookup_sid_for_iri("http://example.org/g");
            // (graph, predicate name, list position), in no particular order:
            // list members are written when the chunk ends.
            let mut seen: Vec<_> = flakes
                .iter()
                .map(|f| {
                    (
                        f.g.clone(),
                        f.p.name.to_string(),
                        f.m.as_ref().and_then(|m| m.i),
                    )
                })
                .collect();
            seen.sort();
            let mut expected = vec![
                (None, "q".to_string(), None),
                (g.clone(), "q".to_string(), None),
                (g, "items".to_string(), Some(0)),
            ];
            expected.sort();
            assert_eq!(seen, expected);
        }

        /// A list belongs to its graph, subject and predicate: a list on one
        /// property in the default graph and another in a named graph are
        /// each that property's only list there, so both stay compact rather
        /// than one becoming an `rdf:first`/`rdf:rest` chain.
        #[test]
        fn a_list_in_a_named_graph_is_its_own_property_list() {
            let mut ns = NamespaceRegistry::new();
            let mut sink = make_sink_and_parse(&mut ns, 1).unwrap();
            let s = sink.term_iri("http://example.org/a");
            let items = sink.term_iri("http://example.org/items");
            let b = sink.term_iri("http://example.org/b");
            let g = sink.term_iri("http://example.org/g");
            sink.emit_list_item(s, items, b, 0).unwrap();
            sink.emit_quad_list_item(s, items, b, g, 0).unwrap();

            let output = sink.into_output().unwrap();
            let result = output.writer.finish(&make_envelope(1)).unwrap();
            let flakes = read_commit(&result.bytes).unwrap().flakes;
            let g = ns.lookup_sid_for_iri("http://example.org/g");
            let mut seen: Vec<_> = flakes
                .iter()
                .map(|f| {
                    (
                        f.g.clone(),
                        f.p.name.to_string(),
                        f.m.as_ref().and_then(|m| m.i),
                    )
                })
                .collect();
            seen.sort();
            let mut expected = vec![
                (None, "items".to_string(), Some(0)),
                (g, "items".to_string(), Some(0)),
            ];
            expected.sort();
            assert_eq!(seen, expected, "no rdf:first/rdf:rest chain: {flakes:#?}");
        }

        /// With a spool, a named-graph record goes under the graph's `g_id`
        /// from the shared graph allocator, which the sink reports.
        #[test]
        fn a_named_graph_record_spools_under_its_g_id() {
            let ns = NamespaceRegistry::new();
            let config = make_spool_config(&ns);
            let mut cache = WorkerCache::new(Arc::clone(&config.ns_alloc));
            let mut sink =
                ImportSink::new_cached(&mut cache, 1, "test-txn".to_string(), 0, true).unwrap();
            let path = std::env::temp_dir().join(format!(
                "fluree-spool-named-graph-{}.spool",
                std::process::id()
            ));
            sink.set_spool_context(SpoolContext::new(&path, 0, 0, &config).unwrap());
            let s = sink.term_iri("http://example.org/a");
            let p = sink.term_iri("http://example.org/q");
            let o = sink.term_literal("v", Datatype::xsd_string(), None);
            let g = sink.term_iri("http://example.org/g");
            sink.emit_quad(s, p, o, g).unwrap();
            sink.emit_triple(s, p, o).unwrap();

            let output = sink.into_output().unwrap();
            let g_id = output.named_graphs[0]
                .g_id
                .expect("a spooled graph has a g_id");
            assert_eq!(
                config.graph_alloc.get_or_insert("http://example.org/g") + 1,
                g_id
            );
            let spool = output.spool_ctx.expect("spool");
            let g_ids: Vec<_> = spool.records.iter().map(|r| r.g_id).collect();
            assert_eq!(g_ids, [g_id, 0]);
        }

        /// With a target graph, every default-graph statement — a list's
        /// members and a reifier's bundle included — lands in that graph, in
        /// the commit and the spool alike.
        #[test]
        fn a_target_graph_takes_every_default_graph_statement() {
            let ns = NamespaceRegistry::new();
            let config = SpoolConfig {
                target_graph: Some(Arc::from("http://example.org/g")),
                ..make_spool_config(&ns)
            };
            let mut cache = WorkerCache::new(Arc::clone(&config.ns_alloc));
            let mut sink =
                ImportSink::new_cached(&mut cache, 1, "test-txn".to_string(), 0, true).unwrap();
            let path = std::env::temp_dir().join(format!(
                "fluree-spool-target-graph-{}.spool",
                std::process::id()
            ));
            sink.set_spool_context(SpoolContext::new(&path, 0, 0, &config).unwrap());
            let s = sink.term_iri("http://example.org/a");
            let p = sink.term_iri("http://example.org/q");
            let o = sink.term_iri("http://example.org/b");
            sink.emit_triple(s, p, o).unwrap();
            let items = sink.term_iri("http://example.org/items");
            sink.emit_list_item(s, items, o, 0).unwrap();
            let r = sink.term_iri("http://example.org/reifier");
            sink.emit_reified_triple(s, p, o, r).unwrap();

            let output = sink.into_output().unwrap();
            let g_id = config.graph_alloc.get_or_insert("http://example.org/g") + 1;
            assert_eq!(
                output.named_graphs,
                [NamedGraphUse {
                    iri: "http://example.org/g".to_string(),
                    g_id: Some(g_id as GraphId),
                }]
            );
            let spool = output.spool_ctx.as_ref().expect("spool");
            assert!(spool.records.iter().all(|r| r.g_id == g_id));
            let result = output.writer.finish(&make_envelope(1)).unwrap();
            let flakes = read_commit(&result.bytes).unwrap().flakes;
            assert_eq!(flakes.len(), spool.records.len());
            let graphs: Vec<String> = flakes
                .iter()
                .map(|f| {
                    let g = f.g.as_ref().expect("every flake is in the target graph");
                    let code = std::iter::once(g.namespace_code).collect();
                    let prefix = &config.ns_alloc.lookup_codes(&code)[&g.namespace_code];
                    format!("{prefix}{}", g.name)
                })
                .collect();
            assert!(
                graphs.iter().all(|g| g == "http://example.org/g"),
                "{graphs:?}"
            );
        }

        /// A source that names its own graphs cannot be imported into one.
        #[test]
        fn a_target_graph_refuses_a_named_graph_of_the_source() {
            let mut ns = NamespaceRegistry::new();
            let mut sink = make_sink_and_parse(&mut ns, 1).unwrap();
            sink.set_target_graph("http://example.org/g");
            let s = sink.term_iri("http://example.org/a");
            let p = sink.term_iri("http://example.org/q");
            let g = sink.term_iri("http://example.org/other");
            let err = sink.emit_quad(s, p, s, g).unwrap_err();
            assert!(err.to_string().contains("http://example.org/g"), "{err}");
        }

        /// A caller that cannot record a named graph does not get a writer
        /// that silently holds one.
        #[test]
        fn into_parts_refuses_a_sink_that_wrote_a_named_graph() {
            let mut ns = NamespaceRegistry::new();
            let mut sink = make_sink_and_parse(&mut ns, 1).unwrap();
            let s = sink.term_iri("http://example.org/a");
            let p = sink.term_iri("http://example.org/q");
            let g = sink.term_iri("http://example.org/g");
            sink.emit_quad(s, p, s, g).unwrap();
            let err = sink.into_parts().err().expect("refused");
            assert!(err.to_string().contains("<http://example.org/g>"), "{err}");
        }

        #[test]
        fn test_basic_iri_triple() {
            let mut ns = NamespaceRegistry::new();
            let mut sink = make_sink_and_parse(&mut ns, 1).unwrap();

            let s = sink.term_iri("http://example.org/alice");
            let p = sink.term_iri("http://example.org/name");
            let o = sink.term_literal("Alice", Datatype::xsd_string(), None);
            sink.emit_triple(s, p, o).unwrap();

            let (writer, _prefix_map, _spool) = sink.into_parts().unwrap();
            assert_eq!(writer.op_count(), 1);

            let result = writer.finish(&make_envelope(1)).unwrap();
            let decoded = read_commit(&result.bytes).unwrap();
            assert_eq!(decoded.flakes.len(), 1);
            assert!(decoded.flakes[0].op);
            assert!(matches!(&decoded.flakes[0].o, FlakeValue::String(s) if s == "Alice"));
        }

        #[test]
        fn test_all_value_types() {
            let mut ns = NamespaceRegistry::new();
            let mut sink = make_sink_and_parse(&mut ns, 1).unwrap();

            let s = sink.term_iri("http://example.org/x");

            // String
            let p = sink.term_iri("http://example.org/str");
            let o = sink.term_literal("hello", Datatype::xsd_string(), None);
            sink.emit_triple(s, p, o).unwrap();

            // Integer
            let p = sink.term_iri("http://example.org/num");
            let o = sink.term_literal_value(LiteralValue::Integer(42), Datatype::xsd_integer());
            sink.emit_triple(s, p, o).unwrap();

            // Double
            let p = sink.term_iri("http://example.org/dbl");
            let o = sink.term_literal_value(LiteralValue::Double(3.13), Datatype::xsd_double());
            sink.emit_triple(s, p, o).unwrap();

            // Boolean
            let p = sink.term_iri("http://example.org/flag");
            let o = sink.term_literal_value(LiteralValue::Boolean(true), Datatype::xsd_boolean());
            sink.emit_triple(s, p, o).unwrap();

            // Ref (IRI in object position)
            let p = sink.term_iri("http://example.org/knows");
            let o = sink.term_iri("http://example.org/bob");
            sink.emit_triple(s, p, o).unwrap();

            let (writer, _prefix_map, _spool) = sink.into_parts().unwrap();
            assert_eq!(writer.op_count(), 5);

            let result = writer.finish(&make_envelope(1)).unwrap();
            let decoded = read_commit(&result.bytes).unwrap();
            assert_eq!(decoded.flakes.len(), 5);
            assert!(matches!(&decoded.flakes[0].o, FlakeValue::String(s) if s == "hello"));
            assert!(matches!(&decoded.flakes[1].o, FlakeValue::Long(42)));
            assert!(matches!(&decoded.flakes[2].o, FlakeValue::Double(_)));
            assert!(matches!(&decoded.flakes[3].o, FlakeValue::Boolean(true)));
            assert!(matches!(&decoded.flakes[4].o, FlakeValue::Ref(_)));
        }

        #[test]
        fn test_language_tagged_literal() {
            let mut ns = NamespaceRegistry::new();
            let mut sink = make_sink_and_parse(&mut ns, 1).unwrap();

            let s = sink.term_iri("http://example.org/alice");
            let p = sink.term_iri("http://example.org/name");
            let o = sink.term_literal("Alice", Datatype::rdf_lang_string(), Some("en"));
            sink.emit_triple(s, p, o).unwrap();

            let (writer, _prefix_map, _spool) = sink.into_parts().unwrap();
            let result = writer.finish(&make_envelope(1)).unwrap();
            let decoded = read_commit(&result.bytes).unwrap();

            assert_eq!(decoded.flakes.len(), 1);
            let f = &decoded.flakes[0];
            assert_eq!(f.dt, Sid::new(fluree_vocab::namespaces::RDF, "langString"));
            let meta = f.m.as_ref().expect("should have meta");
            assert_eq!(meta.lang.as_deref(), Some("en"));
        }

        #[test]
        fn test_reified_triple_streams_its_link() {
            // Import writes the same record as the transactional FlakeSink:
            // the base triple plus `r rdf:reifies <<( s p o )>>`.
            use fluree_db_core::FlakeValue;

            let mut ns = NamespaceRegistry::new();
            let mut sink = make_sink_and_parse(&mut ns, 1).unwrap();

            let s = sink.term_iri("http://example.org/alice");
            let p = sink.term_iri("http://example.org/worksFor");
            let o = sink.term_iri("http://example.org/acme");
            let r = sink.term_iri("http://example.org/reifier");
            sink.emit_triple(s, p, o).unwrap();
            sink.emit_reified_triple(s, p, o, r).unwrap();

            let (writer, _prefix_map, _spool) = sink.into_parts().unwrap();
            assert_eq!(writer.op_count(), 2, "base + link");

            let result = writer.finish(&make_envelope(1)).unwrap();
            let decoded = read_commit(&result.bytes).unwrap();
            let [base, link] = decoded.flakes.as_slice() else {
                panic!("expected base + link: {:?}", decoded.flakes);
            };
            assert!(fluree_db_core::is_rdf_reifies(&link.p));
            let FlakeValue::TripleTerm(term) = &link.o else {
                panic!("link object is not a triple term: {link:?}");
            };
            assert_eq!(
                (&term.s, &term.p, &term.o),
                (&base.s, &base.p, &base.o),
                "the link names the base edge"
            );
        }

        #[test]
        fn test_blank_node_consistency() {
            let mut ns = NamespaceRegistry::new();
            let mut sink = make_sink_and_parse(&mut ns, 1).unwrap();

            let b1 = sink.term_blank(Some("foo"));
            let b2 = sink.term_blank(Some("foo"));
            let b3 = sink.term_blank(Some("bar"));
            let b4 = sink.term_blank(None);

            assert_eq!(b1, b2);
            assert_ne!(b1, b3);
            assert_ne!(b3, b4);
        }

        /// An anonymous node's id is part of its document's import: a later
        /// import of the same file agrees with an earlier one only while this
        /// spelling holds, so it is pinned exactly.
        #[test]
        fn anonymous_nodes_mint_the_ids_a_reimport_agrees_on() {
            let mut ns = NamespaceRegistry::new();
            let mut sink = ImportSink::new(&mut ns, 1, "doc".to_string(), 3, true).unwrap();
            let ids: Vec<String> = [sink.term_blank(None), sink.term_blank(None)]
                .into_iter()
                .map(|t| sink.resolve_sid(t).unwrap().name_str().to_string())
                .collect();
            assert_eq!(ids, ["fdb-doc--b3-1", "fdb-doc--b3-2"]);
        }

        #[test]
        fn test_list_items() {
            let mut ns = NamespaceRegistry::new();
            let mut sink = make_sink_and_parse(&mut ns, 1).unwrap();

            let s = sink.term_iri("http://example.org/alice");
            let p = sink.term_iri("http://example.org/scores");
            let o0 = sink.term_literal_value(LiteralValue::Integer(10), Datatype::xsd_integer());
            let o1 = sink.term_literal_value(LiteralValue::Integer(20), Datatype::xsd_integer());
            let o2 = sink.term_literal_value(LiteralValue::Integer(30), Datatype::xsd_integer());
            sink.emit_list_item(s, p, o0, 0).unwrap();
            sink.emit_list_item(s, p, o1, 1).unwrap();
            sink.emit_list_item(s, p, o2, 2).unwrap();

            let (writer, _prefix_map, _spool) = sink.into_parts().unwrap();
            assert_eq!(writer.op_count(), 3);

            let result = writer.finish(&make_envelope(1)).unwrap();
            let decoded = read_commit(&result.bytes).unwrap();
            assert_eq!(decoded.flakes.len(), 3);
            for (i, f) in decoded.flakes.iter().enumerate() {
                let meta = f.m.as_ref().expect("list items should have meta");
                assert_eq!(meta.i, Some(i as i32));
            }
        }

        #[test]
        fn test_spool_integration_basic() {
            let dir = std::env::temp_dir().join("fluree_test_spool_sink");
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir).unwrap();

            let ns = NamespaceRegistry::new();
            let config = make_spool_config(&ns);
            // Allocate through the config's shared allocator (production
            // wiring) so spool prefix lookups resolve mid-parse.
            let mut cache = WorkerCache::new(Arc::clone(&config.ns_alloc));
            let mut sink =
                ImportSink::new_cached(&mut cache, 1, "test-txn".to_string(), 0, true).unwrap();

            // Attach spool context
            let spool_path = dir.join("chunk_0.spool");
            let spool_ctx = SpoolContext::new(&spool_path, 0, 0, &config).unwrap();
            sink.set_spool_context(spool_ctx);

            // Emit triples — both commit and spool should get records
            let s = sink.term_iri("http://example.org/alice");
            let p_name = sink.term_iri("http://example.org/name");
            let p_age = sink.term_iri("http://example.org/age");
            let p_knows = sink.term_iri("http://example.org/knows");
            let o_name = sink.term_literal("Alice", Datatype::xsd_string(), None);
            let o_age = sink.term_literal_value(LiteralValue::Integer(30), Datatype::xsd_integer());
            let bob = sink.term_iri("http://example.org/bob");
            sink.emit_triple(s, p_name, o_name).unwrap();
            sink.emit_triple(s, p_age, o_age).unwrap();
            sink.emit_triple(s, p_knows, bob).unwrap();

            let (writer, _prefix_map, spool_ctx) = sink.into_parts().unwrap();
            assert_eq!(writer.op_count(), 3);

            // Verify spool recorded the same number of records
            let spool_ctx = spool_ctx.expect("spool context should be returned");
            assert_eq!(spool_ctx.record_count(), 3);
            let result = spool_ctx.finish().unwrap();
            assert_eq!(result.spool_info.record_count, 3);

            // Read back and verify structure
            use fluree_db_indexer::run_index::spool::SpoolReader;
            let reader =
                SpoolReader::open(&result.spool_info.path, result.spool_info.record_count).unwrap();
            let records: Vec<_> = reader.map(|r| r.unwrap()).collect();
            assert_eq!(records.len(), 3);

            // First record: "Alice" (string) → should be LEX_ID
            assert_eq!(records[0].o_kind, ObjKind::LEX_ID.as_u8());
            // Second record: 30 (integer) → should be NUM_INT
            assert_eq!(records[1].o_kind, ObjKind::NUM_INT.as_u8());
            // Third record: bob (IRI ref) → should be REF_ID
            assert_eq!(records[2].o_kind, ObjKind::REF_ID.as_u8());

            // All should have same subject (alice) — same s_id
            assert_eq!(records[0].s_id, records[1].s_id);
            assert_eq!(records[1].s_id, records[2].s_id);

            // All should have op=1 (assert) and t=1
            for r in &records {
                assert_eq!(r.op, 1);
                assert_eq!(r.t, 1);
                assert_eq!(r.g_id, 0);
            }

            // Different predicates → different p_ids
            assert_ne!(records[0].p_id, records[1].p_id);
            assert_ne!(records[1].p_id, records[2].p_id);

            let _ = std::fs::remove_dir_all(&dir);
        }

        #[test]
        fn test_spool_with_language_and_list_index() {
            let dir = std::env::temp_dir().join("fluree_test_spool_lang_list");
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir).unwrap();

            let ns = NamespaceRegistry::new();
            let config = make_spool_config(&ns);
            // Allocate through the config's shared allocator (production
            // wiring) so spool prefix lookups resolve mid-parse.
            let mut cache = WorkerCache::new(Arc::clone(&config.ns_alloc));
            let mut sink =
                ImportSink::new_cached(&mut cache, 1, "test-txn".to_string(), 0, true).unwrap();

            let spool_path = dir.join("chunk_0.spool");
            let spool_ctx = SpoolContext::new(&spool_path, 0, 0, &config).unwrap();
            sink.set_spool_context(spool_ctx);

            let s = sink.term_iri("http://example.org/alice");

            // Language-tagged string
            let p = sink.term_iri("http://example.org/name");
            let o = sink.term_literal("Alice", Datatype::rdf_lang_string(), Some("en"));
            sink.emit_triple(s, p, o).unwrap();

            // List items
            let p = sink.term_iri("http://example.org/scores");
            let o0 = sink.term_literal_value(LiteralValue::Integer(10), Datatype::xsd_integer());
            let o1 = sink.term_literal_value(LiteralValue::Integer(20), Datatype::xsd_integer());
            sink.emit_list_item(s, p, o0, 0).unwrap();
            sink.emit_list_item(s, p, o1, 1).unwrap();

            let (_writer, _prefix_map, spool_ctx) = sink.into_parts().unwrap();
            let spool_ctx = spool_ctx.unwrap();
            assert_eq!(spool_ctx.record_count(), 3);
            let result = spool_ctx.finish().unwrap();

            use fluree_db_indexer::run_index::spool::SpoolReader;
            let reader =
                SpoolReader::open(&result.spool_info.path, result.spool_info.record_count).unwrap();
            let records: Vec<_> = reader.map(|r| r.unwrap()).collect();

            // First: language-tagged string → lang_id > 0
            assert_ne!(records[0].lang_id, 0);

            // Second and third: list items → i = 0, 1
            assert_eq!(records[1].i, 0);
            assert_eq!(records[2].i, 1);

            let _ = std::fs::remove_dir_all(&dir);
        }

        #[test]
        fn test_spool_ref_dedup() {
            let dir = std::env::temp_dir().join("fluree_test_spool_dedup");
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir).unwrap();

            let ns = NamespaceRegistry::new();
            let config = make_spool_config(&ns);
            // Allocate through the config's shared allocator (production
            // wiring) so spool prefix lookups resolve mid-parse.
            let mut cache = WorkerCache::new(Arc::clone(&config.ns_alloc));
            let mut sink =
                ImportSink::new_cached(&mut cache, 1, "test-txn".to_string(), 0, true).unwrap();

            let spool_path = dir.join("chunk_0.spool");
            let spool_ctx = SpoolContext::new(&spool_path, 0, 0, &config).unwrap();
            sink.set_spool_context(spool_ctx);

            // Same subject used twice, same object ref used twice
            let alice = sink.term_iri("http://example.org/alice");
            let bob = sink.term_iri("http://example.org/bob");
            let p1 = sink.term_iri("http://example.org/knows");
            let p2 = sink.term_iri("http://example.org/likes");
            sink.emit_triple(alice, p1, bob).unwrap();
            sink.emit_triple(alice, p2, bob).unwrap();

            let (_writer, _prefix_map, spool_ctx) = sink.into_parts().unwrap();
            let spool_ctx = spool_ctx.unwrap();
            let result = spool_ctx.finish().unwrap();

            use fluree_db_indexer::run_index::spool::SpoolReader;
            let reader =
                SpoolReader::open(&result.spool_info.path, result.spool_info.record_count).unwrap();
            let records: Vec<_> = reader.map(|r| r.unwrap()).collect();
            assert_eq!(records.len(), 2);

            // Same subject → same s_id
            assert_eq!(records[0].s_id, records[1].s_id);
            // Bob as object ref → same o_key (deduped)
            assert_eq!(records[0].o_kind, ObjKind::REF_ID.as_u8());
            assert_eq!(records[1].o_kind, ObjKind::REF_ID.as_u8());
            assert_eq!(records[0].o_key, records[1].o_key);

            let _ = std::fs::remove_dir_all(&dir);
        }

        // -- lists written out as triples ------------------------------------

        const PREFIXES: &str = "@prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .\n\
                                @prefix ex: <http://example.org/> .\n";

        /// A stored flake as the list tests compare them.
        fn shown(f: &Flake) -> String {
            let o = match &f.o {
                FlakeValue::Ref(o) => o.name.to_string(),
                o => format!("{o:?}"),
            };
            let m = f.m.as_ref().map(|m| (m.lang.clone(), m.list, m.i));
            format!("{} {} {o} {m:?}", f.s.name, f.p.name)
        }

        /// What a transaction of `lines` stores.
        fn transacted(lines: &[&str]) -> std::collections::BTreeSet<String> {
            let mut ns = NamespaceRegistry::new();
            let mut sink = crate::flake_sink::FlakeSink::new(&mut ns, 1, "doc".to_string());
            fluree_graph_turtle::parse(&format!("{PREFIXES}{}", lines.join("\n")), &mut sink)
                .unwrap();
            let (mut flakes, lists) = sink.into_flakes_and_lists().unwrap();
            flakes.extend(crate::lists::store_new_lists(lists));
            flakes.iter().map(shown).collect()
        }

        /// What a bulk import of `lines` stores, the document cut into chunks
        /// after each statement index in `cuts`; with none, one whole chunk.
        fn imported(lines: &[&str], cuts: &[usize]) -> std::collections::BTreeSet<String> {
            imported_by(lines, cuts).0
        }

        /// How many edges the chunks carried on disk, and how many of those
        /// were stored as they are rather than decided with the cells.
        #[derive(Debug, Default, PartialEq)]
        struct Carried {
            spilled: usize,
            plain: usize,
        }

        /// How many batches of lists the chunks held back, and how many of
        /// those another chunk named a cell of.
        #[derive(Debug, Default, PartialEq)]
        struct HeldBack {
            batches: usize,
            dirty: usize,
        }

        /// [`imported`], and how the held-back batches and carried edges
        /// went: as the import does, each chunk's candidate lists are encoded
        /// in a batch of their own, committed unless another chunk names a
        /// cell of theirs, and stored as triples otherwise; each chunk's
        /// carried edges wait on disk.
        fn imported_by(
            lines: &[&str],
            cuts: &[usize],
        ) -> (std::collections::BTreeSet<String>, HeldBack, Carried) {
            use fluree_vocab::namespaces::BLANK_NODE;
            let ns = NamespaceRegistry::new();
            let config = make_spool_config(&ns);
            let dir = tempfile::tempdir().unwrap();
            let mut bounds = vec![0];
            bounds.extend_from_slice(cuts);
            bounds.push(lines.len());
            let split = !cuts.is_empty();
            let mut stored = std::collections::BTreeSet::new();
            let mut carries = Vec::new();
            let mut candidates = Vec::new();
            let mut dicts = Vec::new();
            for (k, range) in bounds.windows(2).enumerate() {
                let ttl = format!("{PREFIXES}{}", lines[range[0]..range[1]].join("\n"));
                let mut cache = WorkerCache::new(Arc::clone(&config.ns_alloc));
                let mut sink =
                    ImportSink::new_cached(&mut cache, 1, "doc".to_string(), k as u32, false)
                        .unwrap();
                let path = dir.path().join(format!("chunk_{k}.spool"));
                sink.set_spool_context(SpoolContext::new(path, k, 0, &config).unwrap());
                if split {
                    sink.set_split_document();
                }
                fluree_graph_turtle::parse(&ttl, &mut sink).unwrap();
                let output = sink.into_output().unwrap();
                let commit = output.writer.finish(&make_envelope(1)).unwrap();
                stored.extend(read_commit(&commit.bytes).unwrap().flakes.iter().map(shown));
                let spool = output.spool_ctx.unwrap().finish_buffered();
                dicts.push(spool.subjects.into_forward_entries());
                carries.extend(output.list_carry.map(|mut carry| {
                    carry.spill(dir.path()).unwrap();
                    carry
                }));
                candidates.extend(output.list_candidates);
            }
            assert_eq!(
                split,
                !carries.is_empty(),
                "every chunk of a split document carries"
            );
            // Each chunk's candidates, in a batch of their own.
            let batches: Vec<_> = candidates
                .into_iter()
                .enumerate()
                .map(|(i, candidates)| {
                    let mut cache = WorkerCache::new(Arc::clone(&config.ns_alloc));
                    let mut sink =
                        ImportSink::new_cached(&mut cache, 1, String::new(), 0, false).unwrap();
                    let path = dir.path().join(format!("batch_{i}.spool"));
                    sink.set_spool_context(SpoolContext::new(path, 0, 0, &config).unwrap());
                    sink.write_decided(Vec::new(), candidates.lists).unwrap();
                    let output = sink.into_output().unwrap();
                    let commit = output.writer.finish(&make_envelope(1)).unwrap();
                    let flakes = read_commit(&commit.bytes).unwrap().flakes;
                    let dict = output.spool_ctx.unwrap().finish_buffered().subjects;
                    let ListCandidates {
                        skolem_base,
                        chunk_idx,
                        cells,
                        ..
                    } = candidates;
                    (skolem_base, chunk_idx, cells, flakes, dict)
                })
                .collect();
            let parts: Vec<_> = batches
                .iter()
                .map(|(base, _, cells, _, dict)| (base.as_str(), cells, Some(dict)))
                .collect();
            let dirty = dirty_candidates(&parts, &carries, |chunk, named| {
                for (ns, name) in &dicts[chunk] {
                    if *ns == BLANK_NODE {
                        named(name);
                    }
                }
                Ok::<_, std::io::Error>(())
            })
            .unwrap();
            let held_back = HeldBack {
                batches: batches.len(),
                dirty: dirty.len(),
            };
            for (i, (base, chunk, cells, flakes, dict)) in batches.into_iter().enumerate() {
                if dirty.contains(&i) {
                    let triples = rebuild_candidates(flakes, &cells).unwrap();
                    carries.push(ListCarry::rebuilt(base, chunk, triples));
                } else {
                    stored.extend(flakes.iter().map(shown));
                    carries.push(ListCarry::of_chunk(base, dicts.len()));
                    dicts.push(dict.into_forward_entries());
                }
            }
            let mut carried = Carried::default();
            for carry in &carries {
                if let CarriedEdges::Spilled { count, .. } = carry.edges {
                    carried.spilled += count;
                }
            }
            let decided = decide_carried_lists(carries, |chunk, named| {
                for (ns, name) in &dicts[chunk] {
                    if *ns == BLANK_NODE {
                        named(name);
                    }
                }
                Ok::<_, std::io::Error>(())
            })
            .unwrap();
            stored.extend(decided.flakes.iter().map(shown));
            for plain in decided.plain {
                carried.plain += plain.len();
                stored.extend(plain.into_flakes().unwrap().iter().map(shown));
            }
            let lists = crate::lists::store_lists_claiming(decided.lists, &config.list_owners);
            stored.extend(lists.iter().map(shown));
            let left = std::fs::read_dir(dir.path())
                .unwrap()
                .filter(|e| {
                    let path = e.as_ref().unwrap().path();
                    path.extension().is_some_and(|x| x == "carry")
                })
                .count();
            assert_eq!(left, 0, "every carried edge file is read and removed");
            (stored, held_back, carried)
        }

        /// A bulk import of `lines` stores what a transaction of them does,
        /// whole and cut into chunks at every statement boundary and between
        /// all of them.
        fn stored_as_transacted(lines: &[&str]) {
            let want = transacted(lines);
            assert_eq!(imported(lines, &[]), want, "one chunk");
            for cut in 1..lines.len() {
                assert_eq!(imported(lines, &[cut]), want, "cut after statement {cut}");
            }
            let every: Vec<usize> = (1..lines.len()).collect();
            assert_eq!(imported(lines, &every), want, "a chunk per statement");
        }

        fn holds_triples(stored: &std::collections::BTreeSet<String>) -> bool {
            stored
                .iter()
                .any(|f| f.contains(" first ") || f.contains(" rest "))
        }

        const CHAIN: [&str; 5] = [
            "ex:s ex:p _:l0 .",
            "_:l0 rdf:first \"a\" .",
            "_:l0 rdf:rest _:l1 .",
            "_:l1 rdf:first \"b\" .",
            "_:l1 rdf:rest rdf:nil .",
        ];

        #[test]
        fn a_spelled_out_list_is_stored_compactly() {
            assert!(
                !holds_triples(&transacted(&CHAIN)),
                "a transaction folds it"
            );
            stored_as_transacted(&CHAIN);
            let mut cells_first = CHAIN;
            cells_first.reverse();
            stored_as_transacted(&cells_first);
        }

        #[test]
        fn a_list_whose_cell_says_more_stays_triples() {
            let mut lines = CHAIN.to_vec();
            lines.push("_:l1 ex:q \"x\" .");
            assert!(holds_triples(&transacted(&lines)));
            stored_as_transacted(&lines);
        }

        #[test]
        fn a_list_named_twice_stays_triples() {
            for extra in [
                "ex:t ex:p _:l0 .",
                "ex:t ex:r _:l1 .",
                "ex:z rdf:first _:l1 .",
                "_:l0 rdf:first \"a\" .",
                "ex:x ex:src <<( _:l1 rdf:first \"b\" )>> .",
            ] {
                let mut lines = CHAIN.to_vec();
                lines.insert(2, extra);
                assert!(holds_triples(&transacted(&lines)), "{extra}");
                stored_as_transacted(&lines);
            }
        }

        #[test]
        fn a_list_holding_a_list_is_nested() {
            let mut lines = CHAIN.to_vec();
            lines[1] = "_:l0 rdf:first _:m0 .";
            lines.extend(["_:m0 rdf:first \"x\" .", "_:m0 rdf:rest rdf:nil ."]);
            assert!(!holds_triples(&transacted(&lines)));
            stored_as_transacted(&lines);
            stored_as_transacted(&[
                "ex:s ex:p ( \"a\" _:l0 ) .",
                "_:l0 rdf:first \"b\" .",
                "_:l0 rdf:rest rdf:nil .",
            ]);
        }

        #[test]
        fn blank_nodes_that_are_no_list_are_written_as_they_are() {
            stored_as_transacted(&[
                "ex:s ex:p _:b .",
                "_:b ex:q \"x\" .",
                "ex:s ex:r _:dangling .",
                "_:a ex:p _:l0 .",
                "_:l0 rdf:first \"a\" .",
                "_:l0 rdf:rest rdf:nil .",
                "ex:s ex:has _:a .",
            ]);
        }

        /// An edge to a blank node waits only until the node says something
        /// a cell would not; a list's triples wait for the chunk's end.
        #[test]
        fn an_edge_waits_only_until_its_node_is_no_cell() {
            let mut ns = NamespaceRegistry::new();
            let mut sink = ImportSink::new(&mut ns, 1, "doc".to_string(), 0, false).unwrap();
            let live = |sink: &ImportSink<'_>| sink.held.iter().filter(|h| h.live).count();
            let ex = |sink: &mut ImportSink<'_>, local: &str| {
                sink.term_iri(&format!("http://example.org/{local}"))
            };
            let rdf_first = fluree_vocab::rdf::FIRST;

            let (s, p, q) = (ex(&mut sink, "s"), ex(&mut sink, "p"), ex(&mut sink, "q"));
            let b = sink.term_blank(Some("b"));
            sink.emit_triple(s, p, b).unwrap();
            assert_eq!(live(&sink), 1, "the edge waits for its node");
            let x = sink.term_literal("x", Datatype::xsd_string(), None);
            sink.emit_triple(b, q, x).unwrap();
            assert_eq!(
                live(&sink),
                0,
                "the node is no cell, so its edge is written"
            );

            let l = sink.term_blank(Some("l"));
            sink.emit_triple(s, q, l).unwrap();
            let first = sink.term_iri(rdf_first);
            let a = sink.term_literal("a", Datatype::xsd_string(), None);
            sink.emit_triple(l, first, a).unwrap();
            assert_eq!(
                live(&sink),
                2,
                "a list's edge and cell wait for the chunk's end"
            );
        }

        /// `stored` with each list member's list id left out: a list takes
        /// its owner's next id in the order the import's parts claim them
        /// ([`crate::lists::store_lists_claiming`]).
        fn unnumbered(stored: &std::collections::BTreeSet<String>) -> Vec<String> {
            let mut out: Vec<String> = stored
                .iter()
                .map(|f| match f.rfind("Some((") {
                    Some(at) => {
                        let (head, meta) = f.split_at(at);
                        let mut parts: Vec<&str> = meta.splitn(3, ", ").collect();
                        if parts.len() == 3 {
                            parts[1] = "_";
                        }
                        format!("{head}{}", parts.join(", "))
                    }
                    None => f.clone(),
                })
                .collect();
            out.sort();
            out
        }

        /// In a split document, a chunk stores the lists it folds from
        /// labeled cells ahead of the document's end, unless another chunk
        /// names a cell: then they are decided with the whole document, as a
        /// transaction decides them.
        #[test]
        fn a_chunk_holds_back_its_lists_until_no_other_chunk_names_a_cell() {
            let ends_apart = |extra: &str| {
                let mut lines = CHAIN.to_vec();
                lines.push(extra);
                let (stored, held_back, _) = imported_by(&lines, &[CHAIN.len()]);
                assert_eq!(
                    unnumbered(&stored),
                    unnumbered(&transacted(&lines)),
                    "{extra}"
                );
                (stored, held_back)
            };
            let held = |batches, dirty| HeldBack { batches, dirty };
            let pad = "ex:z ex:q \"pad\" .";
            let (stored, held_back) = ends_apart(pad);
            assert_eq!(held_back, held(1, 0));
            let mut lines = CHAIN.to_vec();
            lines.push(pad);
            assert_eq!(stored, transacted(&lines), "a batch committed as it is");
            for named in [
                "ex:t ex:p _:l0 .",
                "_:l1 ex:q \"x\" .",
                "ex:t ex:p ( _:l1 ) .",
                "ex:x ex:src <<( _:l1 rdf:first \"b\" )>> .",
                "_:l0 rdf:first \"a\" .",
            ] {
                assert_eq!(ends_apart(named).1, held(1, 1), "{named}");
            }
            // A list holding a node whose cells another chunk holds waits
            // for the document's end instead.
            let lines = [
                "ex:s ex:p _:l0 .",
                "_:l0 rdf:first _:m0 .",
                "_:l0 rdf:rest rdf:nil .",
                "_:m0 rdf:first \"x\" .",
                "_:m0 rdf:rest rdf:nil .",
            ];
            let (stored, held_back, _) = imported_by(&lines, &[3]);
            assert_eq!(stored, transacted(&lines));
            assert!(!holds_triples(&stored));
            assert_eq!(held_back, held(0, 0));
        }

        /// An edge to a blank node another chunk describes waits on disk
        /// until the document is in. One naming a node that may still be a
        /// cell is decided with the cells; any other is stored as it is.
        #[test]
        fn a_carried_edge_waits_on_disk() {
            let described_first = ["_:b ex:name \"x\" .", "ex:s ex:p _:b ."];
            let (stored, _, carried) = imported_by(&described_first, &[1]);
            assert_eq!(stored, transacted(&described_first));
            assert_eq!(
                carried,
                Carried {
                    spilled: 1,
                    plain: 1
                }
            );
            let with_a_list = [
                "_:b ex:name \"x\" .",
                "_:l0 rdf:first \"a\" .",
                "_:l0 rdf:rest rdf:nil .",
                "ex:s ex:p _:b .",
                "ex:s ex:items _:l0 .",
            ];
            let (stored, _, carried) = imported_by(&with_a_list, &[3]);
            assert_eq!(stored, transacted(&with_a_list));
            assert!(!holds_triples(&stored));
            assert_eq!(
                carried,
                Carried {
                    spilled: 2,
                    plain: 1
                }
            );
            stored_as_transacted(&with_a_list);
        }

        /// Carried edges no list takes in are stored in groups no larger than
        /// the largest chunk's, small ones sharing a commit, the groups built
        /// together each at a `t` and chunk index of its own.
        #[test]
        fn plain_edges_are_stored_a_few_commits_at_a_time() {
            use fluree_vocab::namespaces::{BLANK_NODE, RDF};
            let ns = NamespaceRegistry::new();
            let config = make_spool_config(&ns);
            let dir = tempfile::tempdir().unwrap();
            let edges = |chunk: usize, n: usize| {
                let edges = (0..n)
                    .map(|i| {
                        Flake::new(
                            Sid::new(BLANK_NODE, format!("fdb-doc-s{chunk}-{i}")),
                            Sid::new(RDF, "value"),
                            FlakeValue::Ref(Sid::new(BLANK_NODE, format!("fdb-doc-o{chunk}-{i}"))),
                            fluree_db_core::id_datatype_sid(),
                            1,
                            true,
                            None,
                        )
                    })
                    .collect();
                PlainEdges {
                    edges: CarriedEdges::Held(edges),
                    taken: Vec::new(),
                }
            };
            let large = 40_000;
            let groups = crate::import::plain_edge_groups(vec![
                edges(0, large),
                edges(1, large),
                edges(2, 10),
            ]);
            let sizes: Vec<Vec<usize>> = groups
                .iter()
                .map(|g| g.iter().map(PlainEdges::len).collect())
                .collect();
            assert_eq!(sizes, [vec![large], vec![large, 10]]);
            let chunks = crate::import::plain_edge_chunks(
                groups,
                &config.ns_alloc,
                5,
                false,
                dir.path(),
                &config,
                7,
            )
            .unwrap();
            let stored: Vec<(usize, Vec<u32>, u32)> = chunks
                .iter()
                .map(|chunk| {
                    let spool = chunk.spool_result.as_ref().unwrap();
                    let mut ts: Vec<u32> = spool.records.iter().map(|r| r.t).collect();
                    ts.dedup();
                    (spool.chunk_idx, ts, chunk.op_count)
                })
                .collect();
            assert_eq!(
                stored,
                [(7, vec![5], large as u32), (8, vec![6], large as u32 + 10)]
            );
        }

        #[test]
        fn an_anonymous_spelled_out_list_is_stored_compactly() {
            let lines = [
                "ex:s ex:p [ rdf:first \"a\" ; rdf:rest [ rdf:first \"b\" ; rdf:rest rdf:nil ] ] .",
            ];
            assert!(!holds_triples(&transacted(&lines)));
            stored_as_transacted(&lines);
        }

        const VOCAB_NS: &str = "http://example.org/vocab#";

        fn vocab_triple(subject: &str) -> String {
            format!("<http://example.org/id/{subject}> <{VOCAB_NS}name> \"{subject}\" .\n")
        }

        /// A parallel import parses its chunks concurrently and publishes
        /// each new namespace in the first commit, in commit order, whose
        /// chunk reports it. Here the worker for the second chunk allocates
        /// the vocabulary namespace before the worker for the first chunk
        /// starts; the first commit still uses it, so it must publish it.
        #[test]
        fn parallel_chunks_publish_a_shared_namespace_in_the_first_commit_to_use_it() {
            let ns = NamespaceRegistry::new();
            let config = make_spool_config(&ns);
            let parse = |subject: &str, t: i64, idx: usize| {
                crate::import::parse_chunk(
                    &vocab_triple(subject),
                    &config.ns_alloc,
                    t,
                    "doc",
                    0,
                    false,
                    false,
                    None,
                    None,
                    idx,
                )
                .unwrap()
            };
            let second = parse("b", 2, 1);
            let first = parse("a", 1, 0);

            // Commit-order publication, as the import's serial finalizer
            // does it: each commit publishes what its chunk reports and no
            // earlier commit has.
            let mut published = ns.all_codes();
            let deltas: Vec<HashMap<u16, String>> = [&first, &second]
                .into_iter()
                .map(|chunk| {
                    let unpublished: rustc_hash::FxHashSet<u16> = chunk
                        .new_codes
                        .iter()
                        .copied()
                        .filter(|code| !published.contains(code))
                        .collect();
                    published.extend(&unpublished);
                    config.ns_alloc.lookup_codes(&unpublished)
                })
                .collect();

            assert!(
                deltas[0].values().any(|prefix| prefix == VOCAB_NS),
                "the first commit to use the namespace publishes it: {deltas:?}"
            );
            assert!(!deltas[1].values().any(|prefix| prefix == VOCAB_NS));
        }

        /// Serial commits share the import's allocator too: a namespace an
        /// earlier commit published is not published again.
        #[tokio::test]
        async fn serial_commits_publish_a_shared_namespace_once() {
            let mut state = crate::import::ImportState::new();
            let config = make_spool_config(&state.ns_registry);
            let storage = fluree_db_core::MemoryStorage::new();
            let ledger: fluree_db_core::LedgerId = "ns-once:main".parse().unwrap();
            let namespace = fluree_db_core::StorageNamespace::legacy(&ledger);

            let mut deltas = Vec::new();
            for (idx, subject) in ["a", "b"].into_iter().enumerate() {
                let result = crate::import::import_trig_commit(
                    &mut state,
                    &vocab_triple(subject),
                    &storage,
                    "ns-once:main",
                    &namespace,
                    "doc",
                    false,
                    None,
                    Some(&config),
                    idx,
                )
                .await
                .unwrap();
                let envelope =
                    fluree_db_core::commit::codec::read_commit_envelope(&result.commit_blob)
                        .unwrap();
                deltas.push(envelope.namespace_delta);
            }

            assert!(deltas[0].values().any(|prefix| prefix == VOCAB_NS));
            assert!(
                !deltas[1].values().any(|prefix| prefix == VOCAB_NS),
                "published again: {deltas:?}"
            );
        }
    }
}

pub use inner::decide_carried_lists;
pub use inner::dirty_candidates;
pub use inner::encode_failure;
pub use inner::rebuild_candidates;
pub use inner::BufferedSpoolResult;
pub use inner::CandidateCells;
pub use inner::FlakeRecord;
pub use inner::ImportSink;
pub use inner::ImportSinkOutput;
pub use inner::ListCandidates;
pub use inner::ListPassPool;
pub use inner::NamedGraphUse;
pub use inner::SpoolConfig;
pub use inner::SpoolContext;
pub use inner::SpoolResult;
pub use inner::{DecidedLists, ListCarry, PlainEdges};
