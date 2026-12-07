//! The best `k` rows of a table by one column, without reading all of it.
//!
//! A scan asked for them reads the files, and inside a file the row groups,
//! whose statistics allow the best values first. It remembers the k best
//! values it has passed on, and stops when the next thing it would read cannot
//! hold a better one. Rows that cannot be among the k best are not passed on
//! either. What reaches the consumer is every row that could be, ties
//! included; the consumer still sorts and cuts.
//!
//! A file's bound comes from the statistics its log entry records, a row
//! group's from its Parquet footer. Either may be missing; a file or row
//! group with none is always read.

use std::cmp::Ordering;
use std::collections::{BinaryHeap, VecDeque};
use std::sync::Mutex;

use fluree_db_iceberg::scan::TopKBound;
use fluree_db_iceberg::TypedValue;
use fluree_db_tabular::{Column, ColumnBatch, FieldType};

/// What a scan is asked for the best rows by.
#[derive(Debug, Clone)]
pub struct TopK {
    /// The column ordered by.
    pub column: String,
    /// How many rows the consumer will keep.
    pub k: usize,
    /// Least first when set, greatest first otherwise.
    pub ascending: bool,
    /// The columns a row must hold a value in to count towards `k`: the
    /// consumer drops a row that is null in any of them.
    pub required: Vec<String>,
}

/// The k best values one scan has passed on, shared by its readers.
pub(crate) struct Contenders {
    column: usize,
    required: Vec<usize>,
    ascending: bool,
    best: Mutex<TopKBound>,
}

impl Contenders {
    /// `column` and `required` are positions in the scan's batches.
    pub(crate) fn new(top: &TopK, column: usize, required: Vec<usize>) -> Self {
        Self {
            column,
            required,
            ascending: top.ascending,
            best: Mutex::new(TopKBound::new(top.k, top.ascending)),
        }
    }

    fn best(&self) -> std::sync::MutexGuard<'_, TopKBound> {
        self.best
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Whether nothing as good as `bound` at best can be among the k best.
    /// Never for an unknown bound, nor before k values have been seen.
    pub(crate) fn rules_out(&self, bound: Option<&TypedValue>) -> bool {
        self.best().can_stop(bound)
    }

    /// Count `batch`'s rows towards the k best, and return it without the rows
    /// that cannot be among them. A row with no value in the ordered column is
    /// kept: where it sorts is the consumer's to say.
    pub(crate) fn keep(&self, batch: ColumnBatch) -> ColumnBatch {
        let Some(values) = batch.columns.get(self.column).map(cells) else {
            return batch;
        };
        let counts = |row: usize| {
            self.required
                .iter()
                .all(|&c| batch.columns.get(c).is_some_and(|c| !c.is_null(row)))
        };
        let kth = {
            let mut best = self.best();
            for (row, value) in values.iter().enumerate() {
                let Some(value) = value else { continue };
                // A value no better than the k-th changes nothing.
                if best.kth().is_some_and(|kth| !self.better(value, kth)) || !counts(row) {
                    continue;
                }
                best.observe(value.clone());
            }
            best.kth().cloned()
        };
        let Some(kth) = kth else { return batch };
        let kept: Vec<usize> = (0..batch.num_rows)
            .filter(|&row| {
                values[row]
                    .as_ref()
                    .is_none_or(|value| !self.better(&kth, value))
            })
            .collect();
        if kept.len() == batch.num_rows {
            batch
        } else {
            batch.filter_by_indices(&kept)
        }
    }

    /// Whether `a` sorts strictly ahead of `b`. Values that cannot be ordered
    /// (a NaN) are neither ahead nor behind.
    fn better(&self, a: &TypedValue, b: &TypedValue) -> bool {
        let ahead = if self.ascending {
            Ordering::Less
        } else {
            Ordering::Greater
        };
        a.partial_cmp(b) == Some(ahead)
    }
}

fn cells(column: &Column) -> Vec<Option<TypedValue>> {
    macro_rules! each {
        ($values:expr, $variant:path) => {
            $values.iter().map(|v| v.clone().map($variant)).collect()
        };
    }
    match column {
        Column::Boolean(v) => each!(v, TypedValue::Boolean),
        Column::Int32(v) => each!(v, TypedValue::Int32),
        Column::Int64(v) => each!(v, TypedValue::Int64),
        Column::Float32(v) => each!(v, TypedValue::Float32),
        Column::Float64(v) => each!(v, TypedValue::Float64),
        Column::String(v) => each!(v, TypedValue::String),
        Column::Date(v) => each!(v, TypedValue::Date),
        Column::Timestamp(v) => each!(v, TypedValue::Timestamp),
        Column::TimestampTz(v) => each!(v, TypedValue::TimestampTz),
        Column::Decimal { values, scale, .. } => values
            .iter()
            .map(|v| {
                v.map(|unscaled| TypedValue::Decimal {
                    unscaled,
                    scale: *scale,
                })
            })
            .collect(),
        Column::Bytes(v) => vec![None; v.len()],
    }
}

/// The least (`least`) or greatest value of `column` in one data file, from
/// the statistics its log entry records (`stats`, as JSON), as the value a
/// batch of `as_type` holds for the column. `None` when none is recorded or
/// the type's recorded form is not read here; the file's footer may still
/// bound it.
pub(crate) fn logged_extreme(
    stats: &str,
    column: &str,
    as_type: FieldType,
    least: bool,
) -> Option<TypedValue> {
    let stats: serde_json::Value = serde_json::from_str(stats).ok()?;
    let value = stats
        .get(if least { "minValues" } else { "maxValues" })?
        .get(column)?;
    // The log records a timestamp to the millisecond: the true greatest may
    // be anything short of a millisecond later.
    let micros = |at: i64| if least { Some(at) } else { at.checked_add(999) };
    match as_type {
        FieldType::Int32 => i32::try_from(value.as_i64()?).ok().map(TypedValue::Int32),
        FieldType::Int64 => value.as_i64().map(TypedValue::Int64),
        FieldType::Date => {
            let date = chrono::NaiveDate::parse_from_str(value.as_str()?, "%Y-%m-%d").ok()?;
            let days = date
                .signed_duration_since(chrono::NaiveDate::default())
                .num_days();
            i32::try_from(days).ok().map(TypedValue::Date)
        }
        FieldType::TimestampTz => {
            let at = chrono::DateTime::parse_from_rfc3339(value.as_str()?).ok()?;
            micros(at.timestamp_micros()).map(TypedValue::TimestampTz)
        }
        FieldType::Timestamp => {
            let at = chrono::NaiveDateTime::parse_from_str(value.as_str()?, "%Y-%m-%dT%H:%M:%S%.f")
                .ok()?;
            micros(at.and_utc().timestamp_micros()).map(TypedValue::Timestamp)
        }
        FieldType::String => value.as_str().map(|s| TypedValue::String(s.to_string())),
        _ => None,
    }
}

/// Something to read, placed by the best value it can hold.
pub(crate) struct Candidate<T> {
    pub(crate) bound: Option<TypedValue>,
    pub(crate) what: T,
    /// Where it lies in the table: its file's place in the scan's listing,
    /// then its own in the file. Orders candidates of one bound, so that a
    /// scan reads the same things in the same order every time: first to
    /// last for the least, last to first for the greatest. Row groups with
    /// no statistics of their own share their file's bound, and a file
    /// written in rising order, as most are, then gives up its best rows in
    /// the first read.
    pub(crate) place: (usize, usize),
    ascending: bool,
}

/// Candidates, best first: those with no bound, which must be read whatever
/// the others hold, then by bound.
pub(crate) struct Candidates<T> {
    waiting: BinaryHeap<Candidate<T>>,
    ascending: bool,
}

impl<T> Candidates<T> {
    pub(crate) fn new(ascending: bool) -> Self {
        Self {
            waiting: BinaryHeap::new(),
            ascending,
        }
    }

    pub(crate) fn add(&mut self, bound: Option<TypedValue>, place: (usize, usize), what: T) {
        self.waiting.push(Candidate {
            bound,
            what,
            place,
            ascending: self.ascending,
        });
    }

    pub(crate) fn best(&self) -> Option<&Candidate<T>> {
        self.waiting.peek()
    }

    pub(crate) fn take_best(&mut self) -> Option<Candidate<T>> {
        self.waiting.pop()
    }

    pub(crate) fn clear(&mut self) {
        self.waiting.clear();
    }

    pub(crate) fn len(&self) -> usize {
        self.waiting.len()
    }
}

impl<T> Candidate<T> {
    /// `Greater` when this is read before `other`.
    fn against<U>(&self, other: &Candidate<U>) -> Ordering {
        let by_bound = match (&self.bound, &other.bound) {
            (None, None) => Ordering::Equal,
            (None, Some(_)) => Ordering::Greater,
            (Some(_), None) => Ordering::Less,
            (Some(a), Some(b)) => {
                let order = a.partial_cmp(b).unwrap_or(Ordering::Equal);
                if self.ascending {
                    order.reverse()
                } else {
                    order
                }
            }
        };
        by_bound.then(if self.ascending {
            other.place.cmp(&self.place)
        } else {
            self.place.cmp(&other.place)
        })
    }
}

impl<T> Ord for Candidate<T> {
    fn cmp(&self, other: &Self) -> Ordering {
        self.against(other)
    }
}

impl<T> PartialOrd for Candidate<T> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl<T> PartialEq for Candidate<T> {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl<T> Eq for Candidate<T> {}

/// What a scan reading best first has yet to read: the files it has not
/// opened, and the row groups of those it has.
///
/// The best of them is next, whichever it is, so the row groups come in one
/// order: by bound, then by place. Nothing else decides it — not how many
/// files are opened at a time, nor how many rows are asked for, which only
/// leave out row groups that hold none of them. A consumer that breaks ties
/// by the order rows reach it in relies on that.
///
/// A file the log does not bound may hold the best row of all, and is opened
/// ahead of the rest for its footer's bounds.
///
/// An opened file's footer is kept while those kept are within `footers`
/// bytes ([`Self::keeps`]). Past that a file's row groups are remembered by
/// their bounds alone, and the file is opened again to read one.
pub(crate) struct Unread<F, G> {
    files: Candidates<F>,
    /// Files with no bound, each with its place in the scan's listing.
    unbounded: VecDeque<(usize, F)>,
    groups: Candidates<G>,
    /// Footer bytes kept since no row group was unread.
    held: usize,
    footers: usize,
    /// How many unbounded files are opened together.
    together: usize,
    pub(crate) row_groups_read: usize,
    pub(crate) left_unread: usize,
}

/// What a scan reading best first does next.
pub(crate) enum Next<F, G> {
    /// Open these files (each with its place and the log's bound) and report
    /// what they hold with [`Unread::opened`].
    Open(Vec<(usize, F, Option<TypedValue>)>),
    Read(G),
    /// Nothing unread can hold a row among the best.
    Done,
}

impl<F, G> Unread<F, G> {
    /// `files` in the scan's listing order, each with the bound the log
    /// gives it.
    pub(crate) fn new(
        ascending: bool,
        files: impl IntoIterator<Item = (F, Option<TypedValue>)>,
        footers: usize,
        together: usize,
    ) -> Self {
        let mut unread = Self {
            files: Candidates::new(ascending),
            unbounded: VecDeque::new(),
            groups: Candidates::new(ascending),
            held: 0,
            footers,
            together: together.max(1),
            row_groups_read: 0,
            left_unread: 0,
        };
        for (place, (file, bound)) in files.into_iter().enumerate() {
            match bound {
                Some(_) => unread.files.add(bound, (place, 0), file),
                None => unread.unbounded.push_back((place, file)),
            }
        }
        unread
    }

    /// `room` is how many more row groups may be started, for how many files
    /// to open at once; `rules_out` says whether nothing bounded by a value
    /// can be among the best.
    pub(crate) fn next(
        &mut self,
        room: usize,
        rules_out: impl Fn(Option<&TypedValue>) -> bool,
    ) -> Next<F, G> {
        loop {
            if self.groups.len() == 0 {
                self.held = 0;
            }
            if !self.unbounded.is_empty() {
                let together = self.together.min(self.unbounded.len());
                return Next::Open(
                    self.unbounded
                        .drain(..together)
                        .map(|(place, file)| (place, file, None))
                        .collect(),
                );
            }
            if (self.groups.best()).is_some_and(|best| rules_out(best.bound.as_ref())) {
                self.left_unread += self.groups.len();
                self.groups.clear();
                continue;
            }
            if (self.files.best()).is_some_and(|best| rules_out(best.bound.as_ref())) {
                self.left_unread += self.files.len();
                self.files.clear();
            }
            if !self.a_file_is_next() {
                return match self.groups.take_best() {
                    Some(best) => {
                        self.row_groups_read += 1;
                        Next::Read(best.what)
                    }
                    None => Next::Done,
                };
            }
            let mut files = Vec::new();
            while files.len() < room.max(1) && self.a_file_is_next() {
                if let Some(best) = self.files.take_best() {
                    files.push((best.place.0, best.what, best.bound));
                }
            }
            return Next::Open(files);
        }
    }

    fn a_file_is_next(&self) -> bool {
        match (self.files.best(), self.groups.best()) {
            (Some(file), Some(group)) => file.against(group) == Ordering::Greater,
            (Some(_), None) => true,
            (None, _) => false,
        }
    }

    /// Whether a file just opened, whose footer takes `footer_bytes`, is to
    /// be kept open for its row groups' reads.
    pub(crate) fn keeps(&self, footer_bytes: usize) -> bool {
        self.held.saturating_add(footer_bytes) <= self.footers
    }

    /// A file [`Self::next`] said to open holds `groups`, each with its
    /// bound and its place. `kept_bytes` is its footer's size if it is kept
    /// open, and nothing otherwise.
    pub(crate) fn opened(
        &mut self,
        kept_bytes: usize,
        groups: impl IntoIterator<Item = (Option<TypedValue>, (usize, usize), G)>,
    ) {
        self.held += kept_bytes;
        for (bound, place, group) in groups {
            self.groups.add(bound, place, group);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use fluree_db_tabular::{BatchSchema, FieldInfo};

    use super::*;

    fn top(k: usize, ascending: bool) -> TopK {
        TopK {
            column: "v".to_string(),
            k,
            ascending,
            required: vec!["id".to_string()],
        }
    }

    /// Rows of (`id`, `v`).
    fn batch(rows: &[(Option<i64>, Option<i64>)]) -> ColumnBatch {
        let field = |name: &str, field_id| FieldInfo {
            name: name.to_string(),
            field_type: FieldType::Int64,
            nullable: true,
            field_id,
        };
        ColumnBatch::new(
            Arc::new(BatchSchema::new(vec![field("id", 1), field("v", 2)])),
            vec![
                Column::Int64(rows.iter().map(|r| r.0).collect()),
                Column::Int64(rows.iter().map(|r| r.1).collect()),
            ],
        )
        .unwrap()
    }

    fn values(batch: &ColumnBatch) -> Vec<Option<i64>> {
        match &batch.columns[1] {
            Column::Int64(v) => v.clone(),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn rows_that_cannot_be_among_the_k_best_are_left_out() {
        let greatest = Contenders::new(&top(2, false), 1, vec![0]);
        // Fewer than k seen: everything is kept.
        let first = greatest.keep(batch(&[(Some(1), Some(10))]));
        assert_eq!(values(&first), [Some(10)]);
        assert!(!greatest.rules_out(Some(&TypedValue::Int64(0))));

        // The two best are now 40 and 30. A tie with the second is kept, and
        // so is a row with no value.
        let second = greatest.keep(batch(&[
            (Some(2), Some(30)),
            (Some(3), Some(5)),
            (Some(4), Some(40)),
            (Some(5), None),
            (Some(6), Some(30)),
        ]));
        assert_eq!(values(&second), [Some(30), Some(40), None, Some(30)]);
        assert!(greatest.rules_out(Some(&TypedValue::Int64(29))));
        assert!(!greatest.rules_out(Some(&TypedValue::Int64(30))));
        assert!(!greatest.rules_out(None));

        let least = Contenders::new(&top(2, true), 1, vec![0]);
        let kept = least.keep(batch(&[
            (Some(1), Some(30)),
            (Some(2), Some(5)),
            (Some(3), Some(40)),
            (Some(4), Some(7)),
        ]));
        assert_eq!(values(&kept), [Some(5), Some(7)]);
        assert!(least.rules_out(Some(&TypedValue::Int64(8))));
        assert!(!least.rules_out(Some(&TypedValue::Int64(7))));
    }

    #[test]
    fn a_row_the_consumer_drops_does_not_count_towards_k() {
        let greatest = Contenders::new(&top(1, false), 1, vec![0]);
        // The row holding 99 has no `id`: it yields nothing downstream, so 10
        // is the best there is.
        let kept = greatest.keep(batch(&[(None, Some(99)), (Some(1), Some(10))]));
        assert_eq!(values(&kept), [Some(99), Some(10)]);
        assert!(!greatest.rules_out(Some(&TypedValue::Int64(50))));
        assert!(greatest.rules_out(Some(&TypedValue::Int64(9))));
    }

    #[test]
    fn candidates_come_unbounded_first_then_best_first() {
        let order = |ascending| {
            let mut candidates = Candidates::new(ascending);
            // Added out of place: where a candidate lies decides, not when
            // it was found.
            for (bound, place, name) in [
                (Some(5), (1, 2), "five again"),
                (None, (0, 0), "a"),
                (Some(9), (1, 0), "nine"),
                (None, (2, 0), "b"),
                (Some(5), (1, 1), "five"),
            ] {
                candidates.add(bound.map(TypedValue::Int64), place, name);
            }
            std::iter::from_fn(|| candidates.take_best().map(|c| c.what)).collect::<Vec<_>>()
        };
        assert_eq!(order(false), ["b", "a", "nine", "five again", "five"]);
        assert_eq!(order(true), ["a", "b", "five", "five again", "nine"]);
    }

    /// What a scan of `files` (name, the log's bound; each holding the row
    /// groups `inside` gives it, by bound, behind a footer of 100 bytes) does
    /// until done, ruling out whatever is bounded below `least_wanted`. A row
    /// group read from a file that was not kept open is marked `*`.
    fn steps(
        files: &[(&'static str, Option<i64>)],
        inside: fn(&str) -> Vec<i64>,
        footers: usize,
        least_wanted: i64,
    ) -> Vec<String> {
        let mut unread = Unread::<&str, String>::new(
            false,
            files
                .iter()
                .map(|(name, bound)| (*name, bound.map(TypedValue::Int64))),
            footers,
            2,
        );
        let mut steps = Vec::new();
        loop {
            let rules_out = |bound: Option<&TypedValue>| {
                bound.is_some_and(|b| *b < TypedValue::Int64(least_wanted))
            };
            match unread.next(2, rules_out) {
                Next::Done => return steps,
                Next::Read(group) => steps.push(group),
                Next::Open(opened) => {
                    let names: Vec<&str> = opened.iter().map(|(_, name, _)| *name).collect();
                    steps.push(format!("open {}", names.join(" ")));
                    for (place, name, _) in opened {
                        let kept = unread.keeps(100);
                        let shut = if kept { "" } else { "*" };
                        let groups = inside(name).into_iter().enumerate().map(|(nth, bound)| {
                            let group = format!("{name}{bound}{shut}");
                            (Some(TypedValue::Int64(bound)), (place, nth + 1), group)
                        });
                        unread.opened(if kept { 100 } else { 0 }, groups);
                    }
                }
            }
        }
    }

    #[test]
    fn files_and_row_groups_are_read_best_first() {
        let inside = |file: &str| match file {
            "a" => vec![10, 6],
            "b" => vec![9, 2],
            "c" => vec![7],
            _ => vec![8, 1],
        };
        let files = [("a", Some(10)), ("u", None), ("b", Some(9)), ("c", Some(7))];
        // The file with no bound first, then whatever is best: a file is
        // opened when it may hold better than any open row group. What is
        // bounded below 5 is never read, nor a file opened for it.
        let all_kept = [
            "open u", "open a b", "a10", "b9", "u8", "open c", "c7", "a6",
        ];
        assert_eq!(steps(&files, inside, usize::MAX, 5), all_kept);
        // The same row groups in the same order whatever room there is for
        // footers. With room for two, the third and fourth files opened are
        // opened again for each row group read of them.
        assert_eq!(
            steps(&files, inside, 200, 5),
            ["open u", "open a b", "a10", "b9*", "u8", "open c", "c7*", "a6"]
        );
        assert_eq!(
            steps(&files, inside, 0, 5),
            ["open u", "open a b", "a10*", "b9*", "u8*", "open c", "c7*", "a6*"]
        );
        // Wanting more rows reads more row groups, the others where they were.
        assert_eq!(
            steps(&files, inside, 0, 2),
            ["open u", "open a b", "a10*", "b9*", "u8*", "open c", "c7*", "a6*", "b2*"]
        );
    }

    #[test]
    fn a_files_bound_is_read_from_its_logged_statistics() {
        let stats = r#"{"numRecords":3,
            "minValues":{"n":-4,"d":"2022-01-01","at":"2022-10-01T15:28:06.000Z","wall":"2022-10-01T15:28:06.120","s":"abc","amount":0.5},
            "maxValues":{"n":7,"d":"2022-03-14","at":"2022-10-01T15:28:07.000+01:00","wall":"2022-10-01T15:28:07.000","s":"abd","amount":9.5},
            "nullCount":{"n":0}}"#;
        let read = |column, as_type, least| logged_extreme(stats, column, as_type, least);
        assert_eq!(
            read("n", FieldType::Int64, true),
            Some(TypedValue::Int64(-4))
        );
        assert_eq!(
            read("n", FieldType::Int32, false),
            Some(TypedValue::Int32(7))
        );
        assert_eq!(
            read("d", FieldType::Date, true),
            Some(TypedValue::Date(18993))
        );
        assert_eq!(
            read("at", FieldType::TimestampTz, true),
            Some(TypedValue::TimestampTz(1_664_638_086_000_000))
        );
        // An hour ahead of UTC, and the greatest may be up to a millisecond
        // past what is recorded.
        assert_eq!(
            read("at", FieldType::TimestampTz, false),
            Some(TypedValue::TimestampTz(1_664_634_487_000_999))
        );
        assert_eq!(
            read("wall", FieldType::Timestamp, true),
            Some(TypedValue::Timestamp(1_664_638_086_120_000))
        );
        assert_eq!(
            read("s", FieldType::String, false),
            Some(TypedValue::String("abd".to_string()))
        );
        // A decimal is recorded as a JSON number, which is not read exactly.
        let decimal = FieldType::Decimal {
            precision: 12,
            scale: 2,
        };
        assert_eq!(read("amount", decimal, false), None);
        assert_eq!(read("missing", FieldType::Int64, true), None);
        assert_eq!(read("d", FieldType::Int64, true), None);
        assert_eq!(
            logged_extreme("not json", "n", FieldType::Int64, true),
            None
        );
    }
}
