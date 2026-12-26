//! A response read as the flat tables a mapping's triples maps are over.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use fluree_db_r2rml::mapping::CompiledR2rmlMapping;
use fluree_db_r2rml::materialize::{enumerate_from_batches, NTriplesCollector};
use fluree_db_tabular::{BatchSchema, Column as BatchColumn, ColumnBatch, FieldInfo, FieldType};

use crate::compile::{ApiMapping, Convert, Field, From, List, Node, Source};
use crate::context::is_absolute_iri;
use crate::error::{HttpSourceError, Result, Withheld};
use crate::json::Json;
use crate::literal::typed;
use crate::lookup::made_iri;
use crate::path::{Hit, Path};
use crate::request::Values;
use crate::template::{Part, Template};

/// The rows one node of a mapping read, or one property that takes many
/// values. Every cell is a term's text, or `None` for no value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Table {
    /// The [`table_name`](fluree_db_r2rml::mapping::TriplesMap::table_name) of
    /// the triples maps over it.
    pub name: String,
    pub columns: Vec<String>,
    pub rows: Vec<Vec<Option<String>>>,
    /// The nodes that have no row, since a value of their `@id` is missing.
    pub skipped: Vec<Skipped>,
}

/// Nodes a response does not hold for want of a value in their `@id`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Skipped {
    /// The place of the node in the mapping.
    pub at: String,
    /// What the `@id` reads of each and does not find.
    pub path: Path,
    pub nodes: usize,
}

impl Table {
    fn skip(&mut self, at: &str, path: &Path) {
        match self.skipped.iter_mut().find(|s| s.path == *path) {
            Some(skipped) => skipped.nodes += 1,
            None => self.skipped.push(Skipped {
                at: at.to_owned(),
                path: path.clone(),
                nodes: 1,
            }),
        }
    }

    pub fn to_batch(&self) -> ColumnBatch {
        let fields = self
            .columns
            .iter()
            .enumerate()
            .map(|(i, name)| FieldInfo {
                name: name.clone(),
                field_type: FieldType::String,
                nullable: true,
                field_id: i as i32,
            })
            .collect();
        let columns = (0..self.columns.len())
            .map(|i| BatchColumn::String(self.rows.iter().map(|row| row[i].clone()).collect()))
            .collect();
        ColumnBatch {
            num_rows: self.rows.len(),
            schema: Arc::new(BatchSchema::new(fields)),
            columns,
        }
    }
}

impl ApiMapping {
    /// Read `response` into a table for each node, and for each property that
    /// takes many values. `values` are those its request was made with.
    pub fn read_response(&self, response: &Json, values: &Values) -> Result<Vec<Table>> {
        let parts = self.read(response, values, None, None, &mut Guard::default())?;
        Ok(parts.into_iter().next().unwrap_or_default())
    }

    /// [`Self::read_response`] for a query, which asked about `subjects` and
    /// reads `predicates` of them. Nothing else is read or checked: a fault in a
    /// property the query does not read is no fault of the query's.
    ///
    /// Each subject comes with its place among the parts returned, so that what
    /// the response says inside one can be told from what it says inside another.
    ///
    /// A root node that is none of `subjects` is left out, with what is nested
    /// in it. The API may list more than was asked for, and only the subjects
    /// have been checked against what the caller may see. `guard` says which
    /// nested nodes need a check of their own.
    pub fn read_answer(
        &self,
        response: &Json,
        values: &Values,
        predicates: &[&str],
        subjects: &HashMap<&str, usize>,
        guard: &mut Guard,
    ) -> Result<Vec<Vec<Table>>> {
        let wanted = self.columns_for(predicates);
        self.read(response, values, Some(&wanted), Some(subjects), guard)
    }

    fn read(
        &self,
        response: &Json,
        values: &Values,
        wanted: Wanted<'_>,
        subjects: Option<&HashMap<&str, usize>>,
        guard: &mut Guard,
    ) -> Result<Vec<Vec<Table>>> {
        for path in &self.failure {
            let reported = path.find(response, "$")?.into_iter().find_map(|hit| {
                let report = hit.value.filter(|report| !says_nothing(report))?;
                Some((hit.at, report))
            });
            if let Some((at, report)) = reported {
                return Err(HttpSourceError::Failed {
                    at,
                    report: Withheld(report.to_string()),
                });
            }
        }
        let mut tables = Vec::new();
        add_tables(&self.root, &mut tables);
        let last = subjects.and_then(|subjects| subjects.values().max());
        let mut parts = vec![tables; last.map_or(1, |last| last + 1)];
        let hits = self.root.from.find(response, "$")?;
        if let Some(missing) = hits.iter().find(|hit| hit.value.is_none()) {
            return Err(HttpSourceError::response(
                &missing.at,
                "is not there, and the mapping reads its nodes from it",
            ));
        }
        for hit in hits {
            check_builds(&self.root, &hit)?;
            let mut part = 0;
            if let Some(subjects) = subjects {
                let subject = root_keys(&self.root, &hit, values)?;
                let subject = subject.and_then(|keys| made_iri(&self.root.iri, &keys));
                match subject.and_then(|subject| subjects.get(&*subject)) {
                    Some(place) => part = *place,
                    None => continue,
                }
            }
            read_node(
                &self.root,
                &hit,
                &HashMap::new(),
                values,
                wanted,
                guard,
                &mut parts[part],
            )?;
        }
        Ok(parts)
    }

    /// The triples in tables that [`Self::read_response`] returned, as
    /// N-Triples, each once and in the mapping's order.
    pub fn triples(&self, tables: &[Table]) -> Result<Vec<String>> {
        let mut collector = NTriplesCollector::default();
        // One map at a time: together they would come out sorted by name.
        for map in self.triples_maps() {
            let Some(table) = tables.iter().find(|t| map.table_name() == Some(&t.name)) else {
                continue;
            };
            let batches = HashMap::from([(map.iri.clone(), vec![table.to_batch()])]);
            let alone = CompiledR2rmlMapping::new(vec![map.clone()]);
            enumerate_from_batches(&alone, &batches, &mut collector)
                .map_err(|e| HttpSourceError::response("$", e.to_string()))?;
        }
        let mut seen = HashSet::new();
        collector.lines.retain(|line| seen.insert(line.clone()));
        Ok(collector.lines)
    }
}

/// Nested nodes that are subjects themselves, such as a payee within another.
/// The check of the node they are in does not cover them: an answer about one
/// payee would show the caller another that the ledger hides from them.
#[derive(Debug, Default)]
pub struct Guard {
    /// The kinds, by their place in [`ApiMapping::kinds`], that need a check.
    pub kinds: HashSet<usize>,
    /// Those the caller may not ask about. They are left out, with what is nested
    /// in them and the edge to them.
    pub hidden: HashSet<String>,
    /// Those that were read.
    pub met: HashSet<String>,
}

/// Whether an API writes `json` where it has no failure to report.
fn says_nothing(json: &Json) -> bool {
    match json {
        Json::Null | Json::Bool(false) => true,
        Json::String(text) => text.is_empty(),
        Json::Array(items) => items.is_empty(),
        Json::Object(members) => members.is_empty(),
        Json::Bool(true) | Json::Number(_) => false,
    }
}

/// The columns to read, by table; `None` for all.
type Wanted<'a> = Option<&'a HashSet<(&'a str, &'a str)>>;

fn add_tables(node: &Node, tables: &mut Vec<Table>) {
    let table = |name: &str, columns: Vec<String>| Table {
        name: name.to_owned(),
        columns,
        rows: Vec::new(),
        skipped: Vec::new(),
    };
    let names = node.columns.iter().map(|c| c.name.clone()).collect();
    tables.push(table(&node.table, names));
    for list in &node.lists {
        let keys = node.columns.iter().filter(|c| c.key);
        let names = keys.map(|c| c.name.clone()).chain([list.column.clone()]);
        tables.push(table(&list.table, names.collect()));
    }
    for child in &node.children {
        add_tables(child, tables);
    }
}

fn push_row(tables: &mut [Table], name: &str, row: Vec<Option<String>>) {
    if let Some(table) = tables.iter_mut().find(|t| t.name == name) {
        table.rows.push(row);
    }
}

/// Refuse to build a node from what is no object. One that reads nothing of it
/// would be there however an API writes that it has none: `[]`, `false`, `""`.
fn check_builds(node: &Node, hit: &Hit<'_>) -> Result<()> {
    let refuse = |reason: String| Err(HttpSourceError::response(&hit.at, reason));
    match hit.present() {
        None | Some(Json::Object(_)) => Ok(()),
        // A row such as `["a", 1]`. Its IRI is made from it, since the path
        // reads many.
        Some(Json::Array(_)) if node.from.ends_in_each() => Ok(()),
        Some(Json::Array(_)) => refuse(
            "is an array, where the mapping builds one node; end the @from in `[*]` to build a \
             node from each element, or in `[0]` for the first"
                .into(),
        ),
        Some(_) if node.reads_itself() => Ok(()),
        Some(value) => refuse(format!(
            "is {}, where the mapping builds a node from an object",
            value.kind()
        )),
    }
}

/// What the root node's `@id` is made of, by column. `None` where a value of it
/// is missing.
fn root_keys(
    root: &Node,
    hit: &Hit<'_>,
    values: &Values,
) -> Result<Option<HashMap<String, Option<String>>>> {
    let Some(object) = hit.present() else {
        return Ok(None);
    };
    let mut keys = HashMap::new();
    for column in root.columns.iter().filter(|column| column.key) {
        let cell = read_cell(&column.source, object, &hit.at, None, values)?;
        if cell.is_none() {
            return Ok(None);
        }
        keys.insert(column.name.clone(), cell);
    }
    Ok(Some(keys))
}

/// Read one node from the object at `hit`, whose surrounding node has the key
/// columns `around`.
fn read_node(
    node: &Node,
    hit: &Hit<'_>,
    around: &HashMap<&str, String>,
    values: &Values,
    wanted: Wanted<'_>,
    guard: &mut Guard,
    tables: &mut Vec<Table>,
) -> Result<()> {
    let reads = |table: &str, column: &str| wanted.is_none_or(|w| w.contains(&(table, column)));
    let Some(object) = hit.present() else {
        return Ok(());
    };
    let mut row = Vec::with_capacity(node.columns.len());
    let mut keys = HashMap::new();
    for column in &node.columns {
        let cell = if column.key || reads(&node.table, &column.name) {
            let around = around.get(column.name.as_str());
            read_cell(&column.source, object, &hit.at, around, values)?
        } else {
            None
        };
        if column.key {
            // As in R2RML, no node without a value for its IRI.
            let Some(key) = &cell else {
                let table = tables.iter_mut().find(|t| t.name == node.table);
                if let (Some(table), Some(path)) = (table, column.source.path()) {
                    table.skip(&node.at, path);
                }
                return Ok(());
            };
            keys.insert(column.name.as_str(), key.clone());
        }
        row.push(cell);
    }
    if guard.kinds.contains(&node.kind) {
        let keys = keys.iter().map(|(k, v)| ((*k).to_owned(), Some(v.clone())));
        if let Some(iri) = made_iri(&node.iri, &keys.collect()) {
            if guard.hidden.contains(&iri) {
                return Ok(());
            }
            guard.met.insert(iri);
        }
    }
    let key_cells: Vec<Option<String>> = node
        .columns
        .iter()
        .zip(&row)
        .filter(|(column, _)| column.key)
        .map(|(_, cell)| cell.clone())
        .collect();
    push_row(tables, &node.table, row);
    let lists = node.lists.iter();
    for List { table, field, .. } in lists.filter(|list| reads(&list.table, &list.column)) {
        for value in read_field(field, object, &hit.at, values)? {
            let mut row = key_cells.clone();
            row.push(Some(value));
            push_row(tables, table, row);
        }
    }
    for child in &node.children {
        for hit in child.from.find(object, &hit.at)? {
            // `$` is what this node was built from.
            if !child.from.is_root() {
                check_builds(child, &hit)?;
            }
            read_node(child, &hit, &keys, values, wanted, guard, tables)?;
        }
    }
    Ok(())
}

/// The value of a column for the node at `at`. `around` is the same column's in
/// the node around it.
fn read_cell(
    source: &Source,
    object: &Json,
    at: &str,
    around: Option<&String>,
    values: &Values,
) -> Result<Option<String>> {
    Ok(match source {
        Source::Around => around.cloned(),
        Source::Input(name) => Some(values.get(name)?.to_owned()),
        Source::Text(path) => {
            let hits = path.find(object, at)?;
            hits.first().map(text_of).transpose()?.flatten()
        }
        Source::Field(field) => read_field(field, object, at, values)?.into_iter().next(),
    })
}

/// The text of the scalar at `hit`, or `None` when it is missing or `null`.
fn text_of(hit: &Hit<'_>) -> Result<Option<String>> {
    match hit.present() {
        None => Ok(None),
        Some(json) => scalar(json, &hit.at).map(|text| Some(text.to_owned())),
    }
}

fn scalar<'a>(json: &'a Json, at: &str) -> Result<&'a str> {
    json.scalar_text().ok_or_else(|| {
        let hint = match json {
            Json::Array(_) => "; end the path in `[*]` to read a value from each element",
            _ => "",
        };
        HttpSourceError::response(
            at,
            format!("is {}, where the mapping reads a value{hint}", json.kind()),
        )
    })
}

/// The values of a field for the node at `at`.
fn read_field(field: &Field, object: &Json, at: &str, values: &Values) -> Result<Vec<String>> {
    read_from(&field.from, &field.convert, object, at, values)
}

fn read_from(
    from: &From,
    convert: &Convert,
    object: &Json,
    at: &str,
    values: &Values,
) -> Result<Vec<String>> {
    match from {
        From::Path(path) => {
            let mut out = Vec::new();
            for hit in path.find(object, at)? {
                if let Some(json) = hit.present() {
                    out.extend(convert_json(convert, json, &hit.at)?);
                }
            }
            Ok(out)
        }
        From::Template(template) => {
            let Some(text) = fill(template, object, at, values)? else {
                return Ok(Vec::new());
            };
            Ok(convert_text(convert, &text, at)?.into_iter().collect())
        }
        From::First(each) => {
            for from in each {
                // An API that has nothing to say in a field may say it with "".
                if let From::Path(path) = from {
                    let hits = path.find(object, at)?;
                    let is_blank = |hit: &Hit<'_>| matches!(hit.present(), Some(Json::String(text)) if text.is_empty());
                    if hits.iter().any(is_blank) {
                        continue;
                    }
                }
                let read = read_from(from, convert, object, at, values)?;
                if !read.is_empty() {
                    return Ok(read);
                }
            }
            Ok(Vec::new())
        }
    }
}

/// The template's text, or `None` when a value it reads is missing.
fn fill(template: &Template, object: &Json, at: &str, values: &Values) -> Result<Option<String>> {
    let mut out = String::new();
    for part in &template.parts {
        match part {
            Part::Text(text) => out.push_str(text),
            Part::Input(name) => out.push_str(values.get(name)?),
            Part::Value(path) => {
                let hits = path.find(object, at)?;
                match hits.first().map(text_of).transpose()?.flatten() {
                    Some(text) => out.push_str(&text),
                    None => return Ok(None),
                }
            }
        }
    }
    Ok(Some(out))
}

/// [`convert_json`] of a string.
pub(crate) fn convert_text(convert: &Convert, text: &str, at: &str) -> Result<Option<String>> {
    convert_json(convert, &Json::String(text.to_owned()), at)
}

/// The text of the term `json` stands for; `None` for a code with no value.
fn convert_json(convert: &Convert, json: &Json, at: &str) -> Result<Option<String>> {
    let text = scalar(json, at)?;
    let refuse = |reason: String| Err(HttpSourceError::response(at, reason));
    match convert {
        Convert::String => match json {
            Json::String(_) => Ok(Some(text.to_owned())),
            other => refuse(format!(
                "is {}, and the mapping gives it no @type; name one, such as {}",
                other.kind(),
                match other {
                    Json::Bool(_) => "xsd:boolean",
                    _ => "xsd:decimal, or xsd:string for its text",
                }
            )),
        },
        Convert::Typed { datatype, written } => match typed(text, datatype) {
            Some(text) => Ok(Some(text)),
            None => refuse(format!("is {}, but not a valid {written}", json.kind())),
        },
        Convert::Iri if is_absolute_iri(text) => Ok(Some(text.to_owned())),
        Convert::Iri => refuse(format!("is {}, but not an absolute IRI", json.kind())),
        Convert::Date { format, written } => match format.convert(text) {
            Some(text) => Ok(Some(text)),
            None => refuse(format!("is not written as `{written}`")),
        },
        Convert::Codes { codes, default } => {
            match (codes.iter().find(|(code, _)| code == text), default) {
                (Some((_, term)), _) => Ok(Some(term.clone())),
                (None, Some(default)) => Ok(default.clone()),
                (None, None) => Err(HttpSourceError::UnknownCode {
                    at: at.to_owned(),
                    code: Withheld(text.to_owned()),
                }),
            }
        }
    }
}
