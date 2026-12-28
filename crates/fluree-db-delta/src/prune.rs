//! Which rows of a data file to decode.
//!
//! File skipping works from the log's per-file statistics. Inside a file that
//! is read, the Parquet footer's row-group statistics and its page index bound
//! each column again, at finer grain. A row group or page is left out only when
//! those bounds prove no row in it can pass a pushed filter; anything missing,
//! or of a type not compared here, keeps its rows.

use std::cmp::Ordering;

use delta_kernel::expressions::Scalar;
use delta_kernel::parquet::arrow::arrow_reader::{RowSelection, RowSelector};
use delta_kernel::parquet::basic::{LogicalType, TimeUnit, Type as PhysicalType};
use delta_kernel::parquet::file::metadata::{ParquetMetaData, RowGroupMetaData};
use delta_kernel::parquet::file::page_index::column_index::ColumnIndexMetaData;
use delta_kernel::parquet::file::statistics::Statistics;
use delta_kernel::parquet::schema::types::ColumnDescriptor;

use fluree_db_iceberg::TypedValue;
use fluree_db_tabular::FieldType;

use crate::filter::FilterOp;

/// One pushed filter, against a column by the name it has inside data files.
#[derive(Debug, Clone)]
pub(crate) struct Term {
    pub(crate) column: String,
    pub(crate) op: FilterOp,
    pub(crate) values: Vec<Scalar>,
}

/// A bound read from statistics, in the few shapes compared here.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Bound<'a> {
    Int(i64),
    Double(f64),
    Bytes(&'a [u8]),
    /// A decimal's unscaled value, at the scale its column is stored at.
    Decimal(i128),
}

/// A whole number from a column's statistics: an integer, or the unscaled
/// value of a decimal stored as one.
fn whole<'a>(descriptor: &ColumnDescriptor, value: i64) -> Bound<'a> {
    match descriptor.logical_type_ref() {
        Some(LogicalType::Decimal { .. }) => Bound::Decimal(value.into()),
        _ => Bound::Int(value),
    }
}

/// Bytes from a column's statistics: a string, or a decimal's unscaled value
/// in two's complement.
fn bytes<'a>(descriptor: &ColumnDescriptor, value: &'a [u8]) -> Option<Bound<'a>> {
    match descriptor.logical_type_ref() {
        Some(LogicalType::Decimal { .. }) => unscaled(value).map(Bound::Decimal),
        _ if descriptor.physical_type() == PhysicalType::BYTE_ARRAY => Some(Bound::Bytes(value)),
        _ => None,
    }
}

/// The row groups to read and, when the page index rules pages out within
/// them, the rows to read of those groups.
pub(crate) struct Plan {
    pub(crate) row_groups: Vec<usize>,
    pub(crate) rows: Option<RowSelection>,
}

pub(crate) fn plan(file: &ParquetMetaData, terms: &[Term]) -> Option<Plan> {
    let terms: Vec<(usize, &Term)> = terms
        .iter()
        .filter(|term| term.op != FilterOp::NotEq)
        .filter_map(|term| Some((leaf(file, &term.column)?, term)))
        .collect();
    if terms.is_empty() {
        return None;
    }
    let row_groups: Vec<usize> = file
        .row_groups()
        .iter()
        .enumerate()
        .filter(|(_, group)| {
            terms
                .iter()
                .all(|(leaf, term)| group_may_match(group, *leaf, term))
        })
        .map(|(ordinal, _)| ordinal)
        .collect();
    let rows = terms
        .iter()
        .filter_map(|(leaf, term)| page_selection(file, &row_groups, *leaf, term))
        .reduce(|a, b| a.intersection(&b));
    if row_groups.len() == file.num_row_groups() && rows.is_none() {
        return None;
    }
    Some(Plan { row_groups, rows })
}

/// The least (`least`) or greatest value of `column` in one row group, from
/// its footer statistics, as the value a batch of `as_type` holds for the
/// column. `None` when the statistics record none or the column is stored in
/// a form not read here; a value given is a bound, and may be looser than the
/// true extreme (writers truncate long strings).
pub(crate) fn extreme(
    file: &ParquetMetaData,
    row_group: usize,
    column: &str,
    as_type: FieldType,
    least: bool,
) -> Option<TypedValue> {
    let chunk = file.row_group(row_group).column(leaf(file, column)?);
    let stats = chunk.statistics().filter(|s| !s.is_min_max_deprecated())?;
    let logical = chunk.column_descr().logical_type_ref();
    macro_rules! pick {
        ($stats:expr) => {
            if least {
                $stats.min_opt()?
            } else {
                $stats.max_opt()?
            }
        };
    }
    let whole_number = matches!(logical, None | Some(LogicalType::Integer { .. }));
    let micros = matches!(
        logical,
        Some(LogicalType::Timestamp {
            unit: TimeUnit::MICROS,
            ..
        })
    );
    let decimal_of = |unscaled: i128, scale: i8| {
        matches!(logical, Some(LogicalType::Decimal { scale: stored, .. }) if *stored == i32::from(scale))
            .then_some(TypedValue::Decimal { unscaled, scale })
    };
    match (as_type, stats) {
        (FieldType::Int32, Statistics::Int32(s)) if whole_number => {
            Some(TypedValue::Int32(*pick!(s)))
        }
        // A column widened from `int` keeps its older files as they were.
        (FieldType::Int64, Statistics::Int32(s)) if whole_number => {
            Some(TypedValue::Int64((*pick!(s)).into()))
        }
        (FieldType::Int64, Statistics::Int64(s)) if whole_number => {
            Some(TypedValue::Int64(*pick!(s)))
        }
        (FieldType::Date, Statistics::Int32(s)) if matches!(logical, Some(LogicalType::Date)) => {
            Some(TypedValue::Date(*pick!(s)))
        }
        (FieldType::Timestamp, Statistics::Int64(s)) if micros => {
            Some(TypedValue::Timestamp(*pick!(s)))
        }
        (FieldType::TimestampTz, Statistics::Int64(s)) if micros => {
            Some(TypedValue::TimestampTz(*pick!(s)))
        }
        (FieldType::Decimal { scale, .. }, Statistics::Int32(s)) => {
            decimal_of((*pick!(s)).into(), scale)
        }
        (FieldType::Decimal { scale, .. }, Statistics::Int64(s)) => {
            decimal_of((*pick!(s)).into(), scale)
        }
        (FieldType::Decimal { scale, .. }, Statistics::FixedLenByteArray(s)) => {
            decimal_of(unscaled(pick!(s).data())?, scale)
        }
        (FieldType::Decimal { scale, .. }, Statistics::ByteArray(s)) => {
            decimal_of(unscaled(pick!(s).data())?, scale)
        }
        (FieldType::String, Statistics::ByteArray(s))
            if matches!(logical, Some(LogicalType::String)) =>
        {
            String::from_utf8(pick!(s).data().to_vec())
                .ok()
                .map(TypedValue::String)
        }
        _ => None,
    }
}

/// A decimal's unscaled value from its big-endian two's-complement bytes.
fn unscaled(bytes: &[u8]) -> Option<i128> {
    let first = *bytes.first()?;
    if bytes.len() > 16 {
        return None;
    }
    let mut wide = if first & 0x80 == 0 {
        [0u8; 16]
    } else {
        [0xff; 16]
    };
    wide[16 - bytes.len()..].copy_from_slice(bytes);
    Some(i128::from_be_bytes(wide))
}

/// The top-level primitive column called `name`.
pub(crate) fn leaf(file: &ParquetMetaData, name: &str) -> Option<usize> {
    file.file_metadata()
        .schema_descr()
        .columns()
        .iter()
        .position(|column| column.path().parts() == [name])
}

fn group_may_match(group: &RowGroupMetaData, leaf: usize, term: &Term) -> bool {
    let chunk = group.column(leaf);
    // Writers before PARQUET-686 (parquet-mr < 1.10) put string bounds in the
    // deprecated fields in signed byte order, which are not bounds under the
    // unsigned order compared here.
    let Some(stats) = chunk.statistics().filter(|s| !s.is_min_max_deprecated()) else {
        return true;
    };
    let descriptor = chunk.column_descr();
    let bounds = match stats {
        Statistics::Int32(s) => s.min_opt().zip(s.max_opt()).map(|(min, max)| {
            (
                whole(descriptor, (*min).into()),
                whole(descriptor, (*max).into()),
            )
        }),
        Statistics::Int64(s) => s
            .min_opt()
            .zip(s.max_opt())
            .map(|(min, max)| (whole(descriptor, *min), whole(descriptor, *max))),
        Statistics::Float(s) => s
            .min_opt()
            .zip(s.max_opt())
            .map(|(min, max)| (Bound::Double((*min).into()), Bound::Double((*max).into()))),
        Statistics::Double(s) => s
            .min_opt()
            .zip(s.max_opt())
            .map(|(min, max)| (Bound::Double(*min), Bound::Double(*max))),
        Statistics::ByteArray(s) => s.min_opt().zip(s.max_opt()).and_then(|(min, max)| {
            Some((
                bytes(descriptor, min.data())?,
                bytes(descriptor, max.data())?,
            ))
        }),
        Statistics::FixedLenByteArray(s) => s.min_opt().zip(s.max_opt()).and_then(|(min, max)| {
            Some((
                bytes(descriptor, min.data())?,
                bytes(descriptor, max.data())?,
            ))
        }),
        _ => None,
    };
    bounds.is_none_or(|(min, max)| may_match(descriptor, term, min, max))
}

/// The rows of `row_groups` whose pages may hold a match for `term`, or `None`
/// when the page index rules nothing out.
fn page_selection(
    file: &ParquetMetaData,
    row_groups: &[usize],
    leaf: usize,
    term: &Term,
) -> Option<RowSelection> {
    let column_index = file.column_index()?;
    let offset_index = file.offset_index()?;
    let mut selectors = Vec::new();
    let mut ruled_out = false;
    for &ordinal in row_groups {
        let group = file.row_group(ordinal);
        let rows = usize::try_from(group.num_rows()).ok()?;
        let keep = column_index
            .get(ordinal)
            .and_then(|columns| columns.get(leaf))
            .and_then(|index| pages_may_match(group.column(leaf).column_descr(), index, term));
        let starts: Option<Vec<usize>> = offset_index
            .get(ordinal)
            .and_then(|columns| columns.get(leaf))
            .map(|pages| {
                pages
                    .page_locations()
                    .iter()
                    .map(|page| usize::try_from(page.first_row_index).unwrap_or(usize::MAX))
                    .collect()
            });
        match (keep, starts) {
            (Some(keep), Some(starts))
                if keep.len() == starts.len()
                    && starts.first() == Some(&0)
                    && starts.windows(2).all(|w| w[0] < w[1])
                    && starts.last().is_some_and(|last| *last < rows) =>
            {
                for (page, kept) in keep.iter().enumerate() {
                    let end = starts.get(page + 1).copied().unwrap_or(rows);
                    let len = end - starts[page];
                    ruled_out |= !kept;
                    selectors.push(if *kept {
                        RowSelector::select(len)
                    } else {
                        RowSelector::skip(len)
                    });
                }
            }
            _ => selectors.push(RowSelector::select(rows)),
        }
    }
    ruled_out.then(|| RowSelection::from(selectors))
}

/// Per page, whether it may hold a match. `None` when the index carries no
/// bounds of a kind compared here.
fn pages_may_match(
    descriptor: &ColumnDescriptor,
    index: &ColumnIndexMetaData,
    term: &Term,
) -> Option<Vec<bool>> {
    fn each<'a>(
        pages: u64,
        bound: impl Fn(usize) -> Option<(Bound<'a>, Bound<'a>)>,
        all_null: impl Fn(usize) -> bool,
        descriptor: &ColumnDescriptor,
        term: &Term,
    ) -> Option<Vec<bool>> {
        let pages = usize::try_from(pages).ok()?;
        Some(
            (0..pages)
                .map(|page| {
                    // A comparison never matches a null.
                    !all_null(page)
                        && bound(page)
                            .is_none_or(|(min, max)| may_match(descriptor, term, min, max))
                })
                .collect(),
        )
    }
    match index {
        ColumnIndexMetaData::INT32(i) => each(
            i.num_pages(),
            |p| {
                Some((
                    whole(descriptor, (*i.min_value(p)?).into()),
                    whole(descriptor, (*i.max_value(p)?).into()),
                ))
            },
            |p| i.is_null_page(p),
            descriptor,
            term,
        ),
        ColumnIndexMetaData::INT64(i) => each(
            i.num_pages(),
            |p| {
                Some((
                    whole(descriptor, *i.min_value(p)?),
                    whole(descriptor, *i.max_value(p)?),
                ))
            },
            |p| i.is_null_page(p),
            descriptor,
            term,
        ),
        ColumnIndexMetaData::FLOAT(i) => each(
            i.num_pages(),
            |p| {
                Some((
                    Bound::Double((*i.min_value(p)?).into()),
                    Bound::Double((*i.max_value(p)?).into()),
                ))
            },
            |p| i.is_null_page(p),
            descriptor,
            term,
        ),
        ColumnIndexMetaData::DOUBLE(i) => each(
            i.num_pages(),
            |p| {
                Some((
                    Bound::Double(*i.min_value(p)?),
                    Bound::Double(*i.max_value(p)?),
                ))
            },
            |p| i.is_null_page(p),
            descriptor,
            term,
        ),
        ColumnIndexMetaData::BYTE_ARRAY(i) => each(
            i.num_pages(),
            |p| {
                Some((
                    bytes(descriptor, i.min_value(p)?)?,
                    bytes(descriptor, i.max_value(p)?)?,
                ))
            },
            |p| i.is_null_page(p),
            descriptor,
            term,
        ),
        ColumnIndexMetaData::FIXED_LEN_BYTE_ARRAY(i) => each(
            i.num_pages(),
            |p| {
                Some((
                    bytes(descriptor, i.min_value(p)?)?,
                    bytes(descriptor, i.max_value(p)?)?,
                ))
            },
            |p| i.is_null_page(p),
            descriptor,
            term,
        ),
        _ => None,
    }
}

/// Whether a value in `[min, max]` can pass `term`. Bounds may be looser than
/// the true extremes (writers truncate long strings), never tighter, so every
/// answer errs towards `true`.
fn may_match(descriptor: &ColumnDescriptor, term: &Term, min: Bound<'_>, max: Bound<'_>) -> bool {
    let mut values = term
        .values
        .iter()
        .map(|value| comparable(descriptor, value));
    match term.op {
        FilterOp::In => values.any(|value| value.is_none_or(|v| within(min, v, max))),
        FilterOp::NotEq => true,
        op => match values.next().flatten() {
            None => true,
            Some(v) => match op {
                FilterOp::Eq => within(min, v, max),
                FilterOp::Lt => !matches!(order(min, v), Some(Ordering::Equal | Ordering::Greater)),
                FilterOp::LtEq => order(min, v) != Some(Ordering::Greater),
                FilterOp::Gt => !matches!(order(max, v), Some(Ordering::Equal | Ordering::Less)),
                FilterOp::GtEq => order(max, v) != Some(Ordering::Less),
                FilterOp::In | FilterOp::NotEq => true,
            },
        },
    }
}

fn within(min: Bound<'_>, value: Bound<'_>, max: Bound<'_>) -> bool {
    order(min, value) != Some(Ordering::Greater) && order(max, value) != Some(Ordering::Less)
}

/// `None` when the two cannot be ordered: different kinds, or a NaN.
fn order(bound: Bound<'_>, value: Bound<'_>) -> Option<Ordering> {
    match (bound, value) {
        (Bound::Int(a), Bound::Int(b)) => Some(a.cmp(&b)),
        (Bound::Double(a), Bound::Double(b)) => a.partial_cmp(&b),
        // Parquet orders strings by unsigned byte, which is UTF-8 order.
        (Bound::Bytes(a), Bound::Bytes(b)) => Some(a.cmp(b)),
        (Bound::Decimal(a), Bound::Decimal(b)) => Some(a.cmp(&b)),
        _ => None,
    }
}

/// `value` in the form this column's statistics take, when the column stores
/// it the plain way: a timestamp only as INT64 microseconds (INT96 and other
/// units are left alone), a string only as a byte array, a decimal only at
/// the value's own scale (a file written before its column was widened to a
/// decimal holds integers).
fn comparable<'a>(descriptor: &ColumnDescriptor, value: &'a Scalar) -> Option<Bound<'a>> {
    let physical = descriptor.physical_type();
    let integer = matches!(physical, PhysicalType::INT32 | PhysicalType::INT64);
    match value {
        Scalar::Long(v) if integer => Some(Bound::Int(*v)),
        Scalar::Integer(v) | Scalar::Date(v) if integer => Some(Bound::Int((*v).into())),
        Scalar::Short(v) if integer => Some(Bound::Int((*v).into())),
        Scalar::Byte(v) if integer => Some(Bound::Int((*v).into())),
        Scalar::Timestamp(v) | Scalar::TimestampNtz(v)
            if physical == PhysicalType::INT64
                && matches!(
                    descriptor.logical_type_ref(),
                    Some(LogicalType::Timestamp {
                        unit: TimeUnit::MICROS,
                        ..
                    })
                ) =>
        {
            Some(Bound::Int(*v))
        }
        Scalar::Float(v) if physical == PhysicalType::FLOAT => Some(Bound::Double((*v).into())),
        Scalar::Double(v) if physical == PhysicalType::DOUBLE => Some(Bound::Double(*v)),
        Scalar::Decimal(v)
            if matches!(
                descriptor.logical_type_ref(),
                Some(LogicalType::Decimal { scale, .. }) if *scale == i32::from(v.scale())
            ) =>
        {
            Some(Bound::Decimal(v.bits()))
        }
        Scalar::String(v) if physical == PhysicalType::BYTE_ARRAY => {
            Some(Bound::Bytes(v.as_bytes()))
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use delta_kernel::arrow::array::{
        ArrayRef, Int64Array, RecordBatch, TimestampMillisecondArray,
    };
    use delta_kernel::parquet::arrow::ArrowWriter;
    use delta_kernel::parquet::file::metadata::{PageIndexPolicy, ParquetMetaDataReader};
    use delta_kernel::parquet::file::properties::{EnabledStatistics, WriterProperties};

    use super::*;

    /// Three row groups of 100 rows in pages of 10: `id` 0..300, `amount` ten
    /// times it, `at` the same as `id` in milliseconds.
    fn file(statistics: EnabledStatistics) -> ParquetMetaData {
        let batch = RecordBatch::try_from_iter([
            (
                "id",
                Arc::new(Int64Array::from_iter_values(0..300)) as ArrayRef,
            ),
            (
                "amount",
                Arc::new(Int64Array::from_iter_values((0..300).map(|id| id * 10))) as ArrayRef,
            ),
            (
                "at",
                Arc::new(TimestampMillisecondArray::from_iter_values(0..300)) as ArrayRef,
            ),
        ])
        .unwrap();
        let properties = WriterProperties::builder()
            .set_max_row_group_row_count(Some(100))
            .set_data_page_row_count_limit(10)
            .set_write_batch_size(10)
            .set_statistics_enabled(statistics)
            .build();
        let mut bytes = Vec::new();
        let mut writer =
            ArrowWriter::try_new(&mut bytes, batch.schema(), Some(properties)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        ParquetMetaDataReader::new()
            .with_page_index_policy(PageIndexPolicy::Optional)
            .parse_and_finish(&bytes::Bytes::from(bytes))
            .unwrap()
    }

    fn term(column: &str, op: FilterOp, value: Scalar) -> Term {
        Term {
            column: column.to_string(),
            op,
            values: vec![value],
        }
    }

    #[test]
    fn a_file_without_a_page_index_is_pruned_by_row_group() {
        let file = file(EnabledStatistics::Chunk);
        assert!(file
            .column_index()
            .into_iter()
            .flatten()
            .flatten()
            .all(|index| matches!(index, ColumnIndexMetaData::NONE)));
        let plan = plan(&file, &[term("id", FilterOp::Eq, Scalar::Long(150))]).expect("a plan");
        assert_eq!(plan.row_groups, [1]);
        assert!(plan.rows.is_none());
        let plan = plan_of(&file, FilterOp::Gt, 199);
        assert_eq!(plan.row_groups, [2]);
        let plan = plan_of(&file, FilterOp::LtEq, 100);
        assert_eq!(plan.row_groups, [0, 1]);
    }

    fn plan_of(file: &ParquetMetaData, op: FilterOp, id: i64) -> Plan {
        plan(file, &[term("id", op, Scalar::Long(id))]).expect("a plan")
    }

    /// Each filter rules out pages the other admits; only rows both admit are read.
    #[test]
    fn filters_on_two_columns_keep_the_pages_both_admit() {
        let file = file(EnabledStatistics::Page);
        let terms = [
            term("id", FilterOp::GtEq, Scalar::Long(130)),
            term("amount", FilterOp::LtEq, Scalar::Long(1590)),
        ];
        let plan = plan(&file, &terms).expect("a plan");
        assert_eq!(plan.row_groups, [1]);
        assert_eq!(
            plan.rows,
            Some(RowSelection::from(vec![
                RowSelector::skip(30),
                RowSelector::select(30),
                RowSelector::skip(40),
            ]))
        );
    }

    /// Statistics in another unit are numbers on another scale: 150 000 µs is
    /// inside this file, though no bound in milliseconds reaches it.
    #[test]
    fn a_timestamp_not_stored_as_microseconds_is_not_compared() {
        for statistics in [EnabledStatistics::Chunk, EnabledStatistics::Page] {
            let file = file(statistics);
            let instant = term("at", FilterOp::Eq, Scalar::Timestamp(150_000));
            assert!(plan(&file, &[instant]).is_none());
        }
    }

    /// Three row groups of 100 rows in pages of 10, row `n` holding `n` as a
    /// float and as decimals of scale 2 stored as INT32, INT64 and bytes.
    fn numbers(statistics: EnabledStatistics) -> ParquetMetaData {
        use delta_kernel::arrow::array::{Decimal128Array, Float32Array};
        let decimal = |precision| {
            Arc::new(
                Decimal128Array::from_iter_values((0..300).map(|n| n * 100))
                    .with_precision_and_scale(precision, 2)
                    .unwrap(),
            ) as ArrayRef
        };
        let batch = RecordBatch::try_from_iter([
            ("narrow", decimal(9)),
            ("medium", decimal(18)),
            ("wide", decimal(38)),
            (
                "approx",
                Arc::new(Float32Array::from_iter_values((0..300).map(|n| n as f32))) as ArrayRef,
            ),
        ])
        .unwrap();
        let properties = WriterProperties::builder()
            .set_max_row_group_row_count(Some(100))
            .set_data_page_row_count_limit(10)
            .set_write_batch_size(10)
            .set_statistics_enabled(statistics)
            .build();
        let mut bytes = Vec::new();
        let mut writer =
            ArrowWriter::try_new(&mut bytes, batch.schema(), Some(properties)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        ParquetMetaDataReader::new()
            .with_page_index_policy(PageIndexPolicy::Optional)
            .parse_and_finish(&bytes::Bytes::from(bytes))
            .unwrap()
    }

    fn decimal(unscaled: i128, precision: u8, scale: u8) -> Scalar {
        use delta_kernel::expressions::DecimalData;
        use delta_kernel::schema::DecimalType;
        let decimal = DecimalType::try_new(precision, scale).unwrap();
        Scalar::Decimal(DecimalData::try_new(unscaled, decimal).unwrap())
    }

    #[test]
    fn a_decimal_or_a_float_is_pruned_by_row_group_and_by_page() {
        use delta_kernel::parquet::basic::Type;
        let stored = |file: &ParquetMetaData| -> Vec<Type> {
            let schema = file.file_metadata().schema_descr();
            schema.columns().iter().map(|c| c.physical_type()).collect()
        };
        let terms = [
            ("narrow", decimal(15_000, 9, 2)),
            ("medium", decimal(15_000, 18, 2)),
            ("wide", decimal(15_000, 38, 2)),
            ("approx", Scalar::Float(150.0)),
        ];
        let by_group = numbers(EnabledStatistics::Chunk);
        assert_eq!(
            stored(&by_group),
            [
                Type::INT32,
                Type::INT64,
                Type::FIXED_LEN_BYTE_ARRAY,
                Type::FLOAT
            ]
        );
        let by_page = numbers(EnabledStatistics::Page);
        for (column, value) in terms {
            let equal = [term(column, FilterOp::Eq, value.clone())];
            let plan_of = |file| plan(file, &equal).unwrap_or_else(|| panic!("{column}: a plan"));
            let groups = plan_of(&by_group);
            assert_eq!(groups.row_groups, [1], "{column}");
            assert!(groups.rows.is_none(), "{column}");
            assert_eq!(
                plan_of(&by_page).rows,
                Some(RowSelection::from(vec![
                    RowSelector::skip(50),
                    RowSelector::select(10),
                    RowSelector::skip(40),
                ])),
                "{column}"
            );
            let above = [term(column, FilterOp::Gt, value)];
            assert_eq!(plan(&by_group, &above).expect("a plan").row_groups, [1, 2]);
        }
    }

    /// A file written before its column became `decimal(_, 4)` holds values
    /// at the scale it was written with: 150.00 there is the number 15000,
    /// which a bound of 1.5000 at scale 4 also is.
    #[test]
    fn a_decimal_stored_at_another_scale_is_not_compared() {
        for statistics in [EnabledStatistics::Chunk, EnabledStatistics::Page] {
            let file = numbers(statistics);
            for column in ["narrow", "medium", "wide"] {
                let rescaled = term(column, FilterOp::Eq, decimal(15_000, 38, 4));
                assert!(plan(&file, &[rescaled]).is_none(), "{column}");
            }
        }
    }

    #[test]
    fn a_column_the_file_lacks_rules_nothing_out() {
        let file = file(EnabledStatistics::Page);
        assert!(plan(&file, &[term("absent", FilterOp::Eq, Scalar::Long(1))]).is_none());
    }

    /// One row group of `label` in {"apple", "banana", "émile"}, its chunk
    /// statistics replaced by the given bounds.
    fn labels_with_bounds(min: &str, max: &str, deprecated: bool) -> ParquetMetaData {
        use delta_kernel::arrow::array::StringArray;
        use delta_kernel::parquet::data_type::ByteArray;

        let batch = RecordBatch::try_from_iter([(
            "label",
            Arc::new(StringArray::from(vec!["apple", "banana", "émile"])) as ArrayRef,
        )])
        .unwrap();
        let properties = WriterProperties::builder()
            .set_statistics_enabled(EnabledStatistics::Chunk)
            .build();
        let mut bytes = Vec::new();
        let mut writer =
            ArrowWriter::try_new(&mut bytes, batch.schema(), Some(properties)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let file = ParquetMetaDataReader::new()
            .parse_and_finish(&bytes::Bytes::from(bytes))
            .unwrap();

        let stats = Statistics::byte_array(
            Some(ByteArray::from(min)),
            Some(ByteArray::from(max)),
            None,
            Some(0),
            deprecated,
        );
        let mut group = file.row_group(0).clone().into_builder();
        let column = group.take_columns().remove(0);
        let column = column.into_builder().set_statistics(stats).build().unwrap();
        let group = group.set_column_metadata(vec![column]).build().unwrap();
        file.into_builder().set_row_groups(vec![group]).build()
    }

    /// A pre-PARQUET-686 writer ordered "émile" before "banana" (signed bytes),
    /// so its bounds exclude "apple", which the row group holds.
    #[test]
    fn deprecated_signed_order_string_bounds_rule_nothing_out() {
        let apple = [term("label", FilterOp::Eq, Scalar::String("apple".into()))];
        let legacy = labels_with_bounds("émile", "banana", true);
        assert!(plan(&legacy, &apple).is_none());

        // The same bounds, not marked deprecated, would be trusted.
        let trusted = labels_with_bounds("émile", "banana", false);
        assert_eq!(
            plan(&trusted, &apple).expect("a plan").row_groups,
            [] as [usize; 0]
        );
    }
}
