//! Column predicates pushed into a scan.
//!
//! They act three times. Kernel skips a file whose partition values or
//! min/max statistics prove no row can match (`to_predicate`), the footer of a
//! file that is read rules out row groups and pages the same way
//! (`file_terms`), and the rows that are decoded are filtered before they
//! leave the reader: on the filter's own column as the file holds it, ahead
//! of the columns a row is returned with (`cell_mask`), and on the rows as the
//! table presents them (`RowFilter`). All only ever remove rows the predicate
//! rejects, under one rule: a filter is used only when its value has the
//! column's own physical type, so the comparison made here is the one the
//! caller would make.
//!
//! Floating-point values compare by value at all three: -0.0 equals 0.0, and
//! a NaN passes no comparison but `!=`.

use std::sync::Arc;

use delta_kernel::arrow::array::{
    ArrayRef, ArrowPrimitiveType, AsArray as _, BooleanArray, Date32Array, Decimal128Array,
    Float32Array, Float64Array, Int16Array, Int32Array, Int64Array, Int8Array, LargeStringArray,
    PrimitiveArray, RecordBatch, Scalar as ArrowScalar, StringArray, StringViewArray,
    TimestampMicrosecondArray,
};
use delta_kernel::arrow::compute::kernels::cmp;
use delta_kernel::arrow::compute::{filter_record_batch, or};
use delta_kernel::arrow::datatypes::{
    DataType as ArrowType, Float32Type, Float64Type, Schema as ArrowSchema, TimeUnit,
};
use delta_kernel::arrow::error::ArrowError;
use delta_kernel::expressions::{DecimalData, Expression, Predicate, PredicateRef, Scalar};
use delta_kernel::schema::{DataType, MetadataValue, PrimitiveType, StructField, StructType};
use delta_kernel::table_features::ColumnMappingMode;

use crate::error::{DeltaError, Result};

/// Members beyond this make an `In` cheaper to ignore than to evaluate per file.
const MAX_IN_MEMBERS: usize = 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FilterOp {
    Eq,
    NotEq,
    Lt,
    LtEq,
    Gt,
    GtEq,
    /// Membership; the value is a [`FilterValue::Set`].
    In,
}

#[derive(Debug, Clone, PartialEq)]
pub enum FilterValue {
    Bool(bool),
    Int(i64),
    /// A `float` column's value.
    Float(f32),
    Double(f64),
    /// A `decimal` column's value, unscaled, at the column's own scale.
    Decimal(i128),
    Str(String),
    /// Days since 1970-01-01.
    Date(i32),
    /// Microseconds since the epoch; `tz` is whether the instant is
    /// zone-anchored (`timestamp`) or wall-clock (`timestamp_ntz`).
    Timestamp {
        micros: i64,
        tz: bool,
    },
    /// A column value in its textual form, to be read as the column's own type.
    Raw(String),
    Set(Vec<FilterValue>),
}

#[derive(Debug, Clone, PartialEq)]
pub struct ColumnFilter {
    pub column: String,
    pub op: FilterOp,
    pub value: FilterValue,
}

/// The conjunction of every filter that can be stated exactly against
/// `schema`. A filter on an unknown column, or whose value does not fit the
/// column's type, is left out rather than approximated.
///
/// So is one on a `float` or a `decimal` column: the log gives their bounds as
/// JSON numbers, which are the column's values only if the table's writer
/// printed every digit. So is one on a column whose type was widened, unless
/// from one integer type to another: a file written before logged its bounds
/// at the type the column had, and a `float`'s `0.1` is below the `double`
/// its rows widen to. The footers of the files hold the values themselves.
pub(crate) fn to_predicate(schema: &StructType, filters: &[ColumnFilter]) -> Option<PredicateRef> {
    let parts: Vec<Predicate> = filters.iter().filter_map(|f| one(schema, f)).collect();
    match parts.len() {
        0 => None,
        1 => parts.into_iter().next().map(Arc::new),
        _ => Some(Arc::new(Predicate::and_from(parts))),
    }
}

/// One filter against `schema`: the column, the operator, and its value(s) as
/// scalars of the column's type. `None` when it cannot be
/// stated exactly. A set resolves whole or not at all: a dropped member's rows
/// could otherwise be skipped.
pub(crate) fn resolve<'a>(
    schema: &'a StructType,
    filter: &ColumnFilter,
) -> Option<(&'a StructField, FilterOp, Vec<Scalar>)> {
    let field = crate::table::resolve_field(schema, &filter.column)?;
    let DataType::Primitive(kind) = field.data_type() else {
        return None;
    };
    let values = match (filter.op, &filter.value) {
        (FilterOp::In, FilterValue::Set(members)) => {
            if members.is_empty() || members.len() > MAX_IN_MEMBERS {
                return None;
            }
            members
                .iter()
                .map(|m| scalar(kind, m))
                .collect::<Option<Vec<_>>>()?
        }
        (FilterOp::In, _) | (_, FilterValue::Set(_)) => return None,
        (_, value) => vec![scalar(kind, value)?],
    };
    Some((field, filter.op, values))
}

fn one(schema: &StructType, filter: &ColumnFilter) -> Option<Predicate> {
    let (field, op, values) = resolve(schema, filter)?;
    if matches!(
        field.data_type(),
        DataType::Primitive(PrimitiveType::Float | PrimitiveType::Decimal(_))
    ) {
        return None;
    }
    if !logged_at_its_type(field) {
        return None;
    }
    // Kernel compares the log's statistics in Arrow's total order, where -0.0
    // sorts below 0.0, so a file whose logged max is -0.0 would fail `>= 0.0`.
    // A zero is left to the footers and the row filter, which compare by value.
    if values
        .iter()
        .any(|value| matches!(value, Scalar::Double(d) if *d == 0.0))
    {
        return None;
    }
    let column = || Expression::column([field.name().as_str()]);
    let mut literals = values.into_iter().map(Expression::literal);
    Some(match op {
        FilterOp::In => Predicate::or_from(literals.map(|l| Predicate::eq(column(), l))),
        FilterOp::Eq => Predicate::eq(column(), literals.next()?),
        FilterOp::NotEq => Predicate::ne(column(), literals.next()?),
        FilterOp::Lt => Predicate::lt(column(), literals.next()?),
        FilterOp::LtEq => Predicate::le(column(), literals.next()?),
        FilterOp::Gt => Predicate::gt(column(), literals.next()?),
        FilterOp::GtEq => Predicate::ge(column(), literals.next()?),
    })
}

/// Whether every file logged `field`'s bounds as values of the type it has
/// now: it was never widened, or only between integer types.
fn logged_at_its_type(field: &StructField) -> bool {
    let integer = |change: &serde_json::Value, end: &str| {
        matches!(
            change.get(end).and_then(serde_json::Value::as_str),
            Some("byte" | "short" | "integer" | "long")
        )
    };
    match field.metadata.get("delta.typeChanges") {
        None => true,
        Some(MetadataValue::Other(serde_json::Value::Array(changes))) => changes
            .iter()
            .all(|change| integer(change, "fromType") && integer(change, "toType")),
        Some(_) => false,
    }
}

/// The filters against columns as data files name them, for pruning inside a
/// file (see [`crate::prune`]). None against a partition column: its value
/// in a file is the log's, by which Kernel has already skipped files, and a
/// column of its name inside a data file is not what a scan returns.
pub(crate) fn file_terms(
    schema: &StructType,
    mapping: ColumnMappingMode,
    partition_columns: &[String],
    filters: &[ColumnFilter],
) -> Vec<crate::prune::Term> {
    filters
        .iter()
        .filter_map(|filter| {
            let (field, op, values) = resolve(schema, filter)?;
            if partition_columns.contains(field.name()) {
                return None;
            }
            Some(crate::prune::Term {
                column: field.physical_name(mapping).to_string(),
                op,
                values,
            })
        })
        .collect()
}

/// The filters as a row-level test over a scan's logical batches. A filter on
/// a column the scan does not project is not among them: it is applied where
/// the file's own column is decoded for it ([`cell_mask`]).
pub(crate) struct RowFilter {
    terms: Vec<(usize, FilterOp, Vec<Scalar>)>,
}

impl RowFilter {
    pub(crate) fn new(schema: &StructType, batch: &ArrowSchema, filters: &[ColumnFilter]) -> Self {
        let terms = filters
            .iter()
            .filter_map(|filter| {
                let (field, op, values) = resolve(schema, filter)?;
                Some((batch.index_of(field.name()).ok()?, op, values))
            })
            .collect();
        Self { terms }
    }

    /// Rows passing every term. A null compares as no match, as the absent
    /// triple it stands for would.
    pub(crate) fn apply(&self, mut batch: RecordBatch) -> Result<RecordBatch> {
        for (index, op, values) in &self.terms {
            if batch.num_rows() == 0 {
                break;
            }
            let Some(mask) = cell_mask(batch.column(*index), *op, values) else {
                continue;
            };
            let mask = mask.map_err(|e| DeltaError::Internal(format!("row filter: {e}")))?;
            // Most often every row passes: the file's decoder has applied the
            // term already.
            if mask.true_count() == batch.num_rows() {
                continue;
            }
            batch = filter_record_batch(&batch, &mask)
                .map_err(|e| DeltaError::Internal(format!("row filter: {e}")))?;
        }
        Ok(batch)
    }
}

/// The rows of `column` that pass `op` against `values`; a null passes none.
/// The values are typed against the decoded column, which may be a wider or
/// view form of the type they were resolved for, or the type a data file
/// written before the column was widened holds: `None` for a column decoded
/// as anything else, which is left unfiltered.
pub(crate) fn cell_mask(
    column: &ArrayRef,
    op: FilterOp,
    values: &[Scalar],
) -> Option<std::result::Result<BooleanArray, ArrowError>> {
    let literals = values
        .iter()
        .map(|v| literal(v, column.data_type()))
        .collect::<Option<Vec<_>>>()?;
    Some(term_mask(column, op, &literals))
}

fn term_mask(
    column: &ArrayRef,
    op: FilterOp,
    literals: &[ArrayRef],
) -> std::result::Result<BooleanArray, ArrowError> {
    let test = |literal: &ArrayRef| {
        if let Some(mask) = float_mask::<Float32Type>(column, op, literal)
            .or_else(|| float_mask::<Float64Type>(column, op, literal))
        {
            return Ok(mask);
        }
        let literal = ArrowScalar::new(literal.clone());
        match op {
            FilterOp::Eq | FilterOp::In => cmp::eq(column, &literal),
            FilterOp::NotEq => cmp::neq(column, &literal),
            FilterOp::Lt => cmp::lt(column, &literal),
            FilterOp::LtEq => cmp::lt_eq(column, &literal),
            FilterOp::Gt => cmp::gt(column, &literal),
            FilterOp::GtEq => cmp::gt_eq(column, &literal),
        }
    };
    let mut masks = literals.iter().map(test);
    let first = masks
        .next()
        .ok_or_else(|| ArrowError::ComputeError("filter without a value".into()))??;
    masks.try_fold(first, |any, next| or(&any, &next?))
}

/// A floating-point column against `literal` by value, as a footer's bounds
/// are compared. Arrow's kernels order floats totally, -0.0 below 0.0 and a
/// NaN above every number, so a row group its bounds ruled out would have held
/// rows they pass.
fn float_mask<T>(column: &ArrayRef, op: FilterOp, literal: &ArrayRef) -> Option<BooleanArray>
where
    T: ArrowPrimitiveType,
    T::Native: PartialOrd,
{
    let column: &PrimitiveArray<T> = column.as_primitive_opt()?;
    let literal = literal.as_primitive_opt::<T>()?.value(0);
    let passes: fn(&T::Native, &T::Native) -> bool = match op {
        FilterOp::Eq | FilterOp::In => |cell, literal| cell == literal,
        FilterOp::NotEq => |cell, literal| cell != literal,
        FilterOp::Lt => |cell, literal| cell < literal,
        FilterOp::LtEq => |cell, literal| cell <= literal,
        FilterOp::Gt => |cell, literal| cell > literal,
        FilterOp::GtEq => |cell, literal| cell >= literal,
    };
    Some(BooleanArray::from_unary(column, |cell| {
        passes(&cell, &literal)
    }))
}

/// `value` as a one-element array of exactly `data_type`, or `None` where the
/// decoded column is not the type the scalar was resolved for.
fn literal(value: &Scalar, data_type: &ArrowType) -> Option<ArrayRef> {
    Some(match (value, data_type) {
        (Scalar::Long(v), ArrowType::Int64) => Arc::new(Int64Array::from(vec![*v])),
        (Scalar::Integer(v), ArrowType::Int32) => Arc::new(Int32Array::from(vec![*v])),
        (Scalar::Short(v), ArrowType::Int16) => Arc::new(Int16Array::from(vec![*v])),
        (Scalar::Byte(v), ArrowType::Int8) => Arc::new(Int8Array::from(vec![*v])),
        (Scalar::Float(v), ArrowType::Float32) => Arc::new(Float32Array::from(vec![*v])),
        (Scalar::Double(v), ArrowType::Float64) => Arc::new(Float64Array::from(vec![*v])),
        (Scalar::Decimal(v), ArrowType::Decimal128(precision, scale))
            if i8::try_from(v.scale()) == Ok(*scale) =>
        {
            Arc::new(
                Decimal128Array::from(vec![v.bits()])
                    .with_precision_and_scale(*precision, *scale)
                    .ok()?,
            )
        }
        (Scalar::String(v), ArrowType::Utf8) => Arc::new(StringArray::from(vec![v.as_str()])),
        (Scalar::String(v), ArrowType::LargeUtf8) => {
            Arc::new(LargeStringArray::from(vec![v.as_str()]))
        }
        (Scalar::String(v), ArrowType::Utf8View) => {
            Arc::new(StringViewArray::from(vec![v.as_str()]))
        }
        (Scalar::Boolean(v), ArrowType::Boolean) => Arc::new(BooleanArray::from(vec![*v])),
        (Scalar::Date(v), ArrowType::Date32) => Arc::new(Date32Array::from(vec![*v])),
        (Scalar::Timestamp(v), ArrowType::Timestamp(TimeUnit::Microsecond, Some(zone))) => {
            Arc::new(TimestampMicrosecondArray::from(vec![*v]).with_timezone(zone.clone()))
        }
        (Scalar::TimestampNtz(v), ArrowType::Timestamp(TimeUnit::Microsecond, None)) => {
            Arc::new(TimestampMicrosecondArray::from(vec![*v]))
        }
        _ => return None,
    })
}

fn scalar(kind: &PrimitiveType, value: &FilterValue) -> Option<Scalar> {
    use PrimitiveType as P;
    Some(match (kind, value) {
        (P::Long, FilterValue::Int(n)) => Scalar::Long(*n),
        (P::Integer, FilterValue::Int(n)) => Scalar::Integer(i32::try_from(*n).ok()?),
        (P::Short, FilterValue::Int(n)) => Scalar::Short(i16::try_from(*n).ok()?),
        (P::Byte, FilterValue::Int(n)) => Scalar::Byte(i8::try_from(*n).ok()?),
        (P::Float, FilterValue::Float(f)) if !f.is_nan() => Scalar::Float(*f),
        (P::Double, FilterValue::Double(d)) if !d.is_nan() => Scalar::Double(*d),
        // One past the column's precision equals no value of the column.
        (P::Decimal(decimal), FilterValue::Decimal(unscaled)) => {
            Scalar::Decimal(DecimalData::try_new(*unscaled, *decimal).ok()?)
        }
        (P::String, FilterValue::Str(s)) => Scalar::String(s.clone()),
        (P::Boolean, FilterValue::Bool(b)) => Scalar::Boolean(*b),
        (P::Date, FilterValue::Date(days)) => Scalar::Date(*days),
        (P::Timestamp, FilterValue::Timestamp { micros, tz: true }) => Scalar::Timestamp(*micros),
        (P::TimestampNtz, FilterValue::Timestamp { micros, tz: false }) => {
            Scalar::TimestampNtz(*micros)
        }
        (P::String, FilterValue::Raw(s)) => Scalar::String(s.clone()),
        (P::Long | P::Integer | P::Short | P::Byte, FilterValue::Raw(s)) => {
            // Only the canonical rendering: "07" is a different key than "7".
            let n: i64 = s.parse().ok()?;
            if n.to_string() != *s {
                return None;
            }
            return scalar(kind, &FilterValue::Int(n));
        }
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use delta_kernel::schema::StructField;

    fn schema() -> StructType {
        StructType::try_new([
            StructField::nullable("id", DataType::LONG),
            StructField::nullable("small", DataType::SHORT),
            StructField::nullable("approx", DataType::FLOAT),
            StructField::nullable("label", DataType::STRING),
            StructField::nullable("at", DataType::TIMESTAMP),
            StructField::nullable("wall", DataType::TIMESTAMP_NTZ),
        ])
        .unwrap()
    }

    fn filter(column: &str, op: FilterOp, value: FilterValue) -> ColumnFilter {
        ColumnFilter {
            column: column.into(),
            op,
            value,
        }
    }

    #[test]
    fn a_value_that_does_not_fit_the_column_is_left_out() {
        let s = schema();
        let none = |f: ColumnFilter| assert!(to_predicate(&s, &[f]).is_none());
        none(filter("missing", FilterOp::Eq, FilterValue::Int(1)));
        none(filter("small", FilterOp::Eq, FilterValue::Int(70_000)));
        none(filter("approx", FilterOp::Gt, FilterValue::Double(1.5)));
        none(filter("label", FilterOp::Eq, FilterValue::Int(1)));
        none(filter("id", FilterOp::Eq, FilterValue::Raw("07".into())));
        // A zoned instant does not compare against a wall-clock column.
        let zoned = FilterValue::Timestamp {
            micros: 1,
            tz: true,
        };
        none(filter("wall", FilterOp::Lt, zoned.clone()));
        assert!(to_predicate(&s, &[filter("at", FilterOp::Lt, zoned)]).is_some());
    }

    #[test]
    fn a_set_is_pushed_whole_or_not_at_all() {
        let s = schema();
        let set = |members| filter("small", FilterOp::In, FilterValue::Set(members));
        assert!(to_predicate(&s, &[set(vec![FilterValue::Int(1), FilterValue::Int(2)])]).is_some());
        assert!(to_predicate(
            &s,
            &[set(vec![FilterValue::Int(1), FilterValue::Int(70_000)])]
        )
        .is_none());
        assert!(to_predicate(&s, &[set(vec![])]).is_none());
    }

    #[test]
    fn an_unusable_filter_does_not_discard_the_usable_ones() {
        let s = schema();
        let kept = to_predicate(
            &s,
            &[
                filter("missing", FilterOp::Eq, FilterValue::Int(1)),
                filter("id", FilterOp::Gt, FilterValue::Int(5)),
            ],
        )
        .expect("the id filter survives");
        assert_eq!(
            *kept,
            Predicate::gt(Expression::column(["id"]), Expression::literal(5i64))
        );
    }
}
