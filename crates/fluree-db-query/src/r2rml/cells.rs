//! A numeric FILTER comparison restated on a column's cells.
//!
//! The engine compares the terms a mapping makes of a column's cells, and a
//! term's value is not always its cell's: a float read as `xsd:double` is the
//! double nearest its shortest decimal form, and an integer past 2^24 read as
//! `xsd:float` is rounded. The same comparison made on the cells would keep
//! other rows. [`on_cells`] states which cells' terms pass a comparison as
//! tests on the cells themselves. A scan leaves out the rows that fail them,
//! and an aggregate folding a scan's rows applies them in place of building
//! a term for every row.
//!
//! Where a datatype rounds the cells (a decimal read as `xsd:double`, a
//! double as `xsd:float`) many cells make one term and the tests are not the
//! comparison: they are a range a little wider than the cells that pass, which
//! a scan can still leave rows and files out by.

use fluree_db_core::FlakeValue;
use fluree_db_tabular::{Column, FieldType};
use fluree_vocab::xsd;

use super::provider::{ScanCmpOp, ScanValue};

/// A value a cell is compared with, of the cell's own kind.
#[derive(Debug, Clone, PartialEq)]
pub enum CellValue {
    Int(i64),
    Float(f32),
    Double(f64),
    /// Unscaled, at the column's own scale.
    Decimal {
        unscaled: i128,
        scale: i8,
    },
    Set(Vec<CellValue>),
}

/// One comparison of a cell with a value, by value: a zero equals the other
/// zero and a NaN passes none.
#[derive(Debug, Clone, PartialEq)]
pub struct CellTest {
    pub op: ScanCmpOp,
    pub value: CellValue,
}

/// A comparison on a column's terms, as tests on its cells.
#[derive(Debug, Clone, PartialEq)]
pub struct OnCells {
    /// Every row the comparison keeps passes all of these.
    pub tests: Vec<CellTest>,
    /// And no other row does: the tests are the comparison.
    pub exact: bool,
}

/// `op value` on the terms a mapping with `datatype` makes of a `field_type`
/// column, restated on the cells. `None` when it is not stated: the column or
/// the value is no number, the datatype makes one term of many cells, or no
/// cell's term equals the value.
pub fn on_cells(
    field_type: FieldType,
    datatype: Option<&str>,
    op: ScanCmpOp,
    value: &ScanValue,
) -> Option<OnCells> {
    let exactly =
        |tests: Vec<CellTest>| (!tests.is_empty()).then_some(OnCells { tests, exact: true });
    match field_type {
        FieldType::Decimal { scale, .. } if datatype == Some(xsd::DECIMAL) => {
            exactly(decimal_bound(op, value, scale).into_iter().collect())
        }
        FieldType::Decimal { scale, .. } => {
            within(rounded_range(op, value, datatype?)?, |bound, side| {
                decimal_beyond(bound, side, scale)
            })
        }
        FieldType::Float64 if datatype == Some(xsd::FLOAT) => {
            within(rounded_range(op, value, xsd::FLOAT)?, |bound, _| {
                Some(CellValue::Double(bound))
            })
        }
        FieldType::Float32 => exactly(float_bounds::<f32>(op, value, datatype?)),
        FieldType::Float64 => exactly(float_bounds::<f64>(op, value, datatype?)),
        FieldType::Int32 | FieldType::Int64 => {
            let exact = integer_terms(field_type, value, datatype)?;
            Some(OnCells {
                tests: vec![CellTest {
                    op,
                    value: integer_value(value)?,
                }],
                exact,
            })
        }
        _ => None,
    }
}

/// Which end of a range a bound is.
#[derive(Clone, Copy, PartialEq)]
enum Side {
    From,
    UpTo,
}

/// A range every cell whose term passes lies in, as tests on the cells; each
/// end is stated where `cell` gives a value of the column's kind no nearer
/// than the bound.
fn within(
    (from, up_to): (Option<f64>, Option<f64>),
    cell: impl Fn(f64, Side) -> Option<CellValue>,
) -> Option<OnCells> {
    let end = |bound: Option<f64>, side, op| {
        Some(CellTest {
            op,
            value: cell(bound?, side)?,
        })
    };
    let tests: Vec<CellTest> = end(from, Side::From, ScanCmpOp::GtEq)
        .into_iter()
        .chain(end(up_to, Side::UpTo, ScanCmpOp::LtEq))
        .collect();
    (!tests.is_empty()).then_some(OnCells {
        tests,
        exact: false,
    })
}

/// How far past the float nearest a value a cell may be and still make a term
/// that passes: a cell is rounded to the float nearest it, half a step off at
/// most, and as `xsd:double` a float is read by its shortest decimal form,
/// which is within the same half step.
const STEPS_PAST_NEAREST: usize = 3;

/// The values between which every cell lies whose term under a rounding
/// `datatype` (`xsd:float`, `xsd:double`) passes `op value`, an end absent
/// where the cells have none. `None` when no range is stated.
///
/// Rounding keeps order: a cell above another makes a term no lower. So the
/// cells that pass end within a few floats of the value compared with.
fn rounded_range(
    op: ScanCmpOp,
    value: &ScanValue,
    datatype: &str,
) -> Option<(Option<f64>, Option<f64>)> {
    fn ends<F: FloatCell + Into<f64>>(value: &ScanValue) -> Option<(f64, f64)> {
        let (_, numeral) = numeric_literal(value)?;
        let near = F::nearest(&numeral)?;
        let (mut below, mut above) = (near, near);
        for _ in 0..STEPS_PAST_NEAREST {
            below = below.next_below();
            above = above.next_above();
        }
        Some((below.into(), above.into()))
    }
    let ends = |value: &ScanValue| match datatype {
        xsd::FLOAT => ends::<f32>(value),
        xsd::DOUBLE => ends::<f64>(value),
        _ => None,
    };
    let finite = |bound: f64| bound.is_finite().then_some(bound);
    let (from, up_to) = match (op, value) {
        (ScanCmpOp::In, ScanValue::Set(members)) => {
            let mut range: Option<(f64, f64)> = None;
            for member in members {
                let (below, above) = ends(member)?;
                range = Some(match range {
                    Some((from, up_to)) => (from.min(below), up_to.max(above)),
                    None => (below, above),
                });
            }
            let (from, up_to) = range?;
            (finite(from), finite(up_to))
        }
        (ScanCmpOp::In | ScanCmpOp::NotEq, _) | (_, ScanValue::Set(_)) => return None,
        (ScanCmpOp::Gt | ScanCmpOp::GtEq, value) => (finite(ends(value)?.0), None),
        (ScanCmpOp::Lt | ScanCmpOp::LtEq, value) => (None, finite(ends(value)?.1)),
        (ScanCmpOp::Eq, value) => {
            let (below, above) = ends(value)?;
            (finite(below), finite(above))
        }
    };
    (from.is_some() || up_to.is_some()).then_some((from, up_to))
}

/// A decimal cell of `scale` at `bound` or beyond it on `side`'s far side:
/// the bound's own digits are not all a decimal's, so the cell is taken a
/// little further out. `None` past what a decimal column holds.
fn decimal_beyond(bound: f64, side: Side, scale: i8) -> Option<CellValue> {
    let unscaled = bound * 10f64.powi(i32::from(scale));
    let slack = unscaled.abs() * 1e-12 + 1.0;
    let unscaled = match side {
        Side::From => (unscaled - slack).floor(),
        Side::UpTo => (unscaled + slack).ceil(),
    };
    (unscaled.abs() < 1e37).then_some(CellValue::Decimal {
        unscaled: unscaled as i128,
        scale,
    })
}

fn integer_value(value: &ScanValue) -> Option<CellValue> {
    match value {
        ScanValue::Int(n) => Some(CellValue::Int(*n)),
        ScanValue::Set(members) => members
            .iter()
            .map(integer_value)
            .collect::<Option<_>>()
            .map(CellValue::Set),
        _ => None,
    }
}

/// How an integer column's cells stand to their terms under `datatype`, for
/// a comparison with `value`: `Some(true)` when a cell passes exactly when
/// its term does, `Some(false)` when every cell whose term passes does, and
/// `None` when a cell may fail whose term passes.
///
/// As `xsd:float` or `xsd:double` a cell past 2^24 or 2^53 is the nearest
/// value the type holds, which can sit on the other side of a bound that far
/// out; one nearer zero has every cell on its own side. Under a datatype that
/// does not hold a cell's value (300 as `xsd:byte`, any number with none) the
/// term is no number, and passes no comparison a cell does.
fn integer_terms(field_type: FieldType, value: &ScanValue, datatype: Option<&str>) -> Option<bool> {
    let below = |limit: u64| {
        fn all(value: &ScanValue, limit: u64) -> bool {
            match value {
                ScanValue::Int(n) => n.unsigned_abs() < limit,
                ScanValue::Set(members) => members.iter().all(|member| all(member, limit)),
                _ => true,
            }
        }
        all(value, limit).then_some(true)
    };
    match (datatype, field_type) {
        (Some(xsd::FLOAT), _) => below(1 << 24),
        (Some(xsd::DOUBLE), _) => below(1 << 53),
        (Some(xsd::LONG | xsd::INTEGER | xsd::DECIMAL), _) | (Some(xsd::INT), FieldType::Int32) => {
            Some(true)
        }
        _ => Some(false),
    }
}

/// `value` against a decimal column of `scale`, as the column's unscaled
/// values: the same comparison, or for a value with digits past the scale,
/// the one that keeps the same cells (`> 1.005` is `> 1.00` at scale 2).
/// `None` for a value that is no decimal or integer, or that equals no cell.
fn decimal_bound(op: ScanCmpOp, value: &ScanValue, scale: i8) -> Option<CellTest> {
    if let (ScanCmpOp::In, ScanValue::Set(members)) = (op, value) {
        let members = members
            .iter()
            .map(|member| Some(decimal_bound(ScanCmpOp::Eq, member, scale)?.value))
            .collect::<Option<_>>()?;
        return Some(CellTest {
            op,
            value: CellValue::Set(members),
        });
    }
    let (unscaled, at) = match value {
        ScanValue::Int(n) => (i128::from(*n), 0),
        ScanValue::Decimal { unscaled, scale } => (*unscaled, *scale),
        _ => return None,
    };
    let of = |op, unscaled| CellTest {
        op,
        value: CellValue::Decimal { unscaled, scale },
    };
    let finer = i32::from(scale) - i32::from(at);
    let step = 10i128.checked_pow(finer.unsigned_abs())?;
    if finer >= 0 {
        return Some(of(op, unscaled.checked_mul(step)?));
    }
    let below = unscaled.div_euclid(step);
    let op = match op {
        _ if unscaled.rem_euclid(step) == 0 => op,
        ScanCmpOp::Gt | ScanCmpOp::GtEq => ScanCmpOp::Gt,
        ScanCmpOp::Lt | ScanCmpOp::LtEq => ScanCmpOp::LtEq,
        ScanCmpOp::Eq | ScanCmpOp::NotEq | ScanCmpOp::In => return None,
    };
    Some(of(op, below))
}

/// A floating-point cell, which the engine reads as a term of another value.
trait FloatCell: Copy + PartialEq {
    /// The cell nearest `text`, a decimal numeral.
    fn nearest(text: &str) -> Option<Self>;
    fn next_above(self) -> Self;
    fn next_below(self) -> Self;
    fn cell(self) -> CellValue;
    /// The value of the term a mapping with `datatype` makes of this cell, or
    /// `None` under a datatype whose terms are not the cells in their order.
    fn term(self, datatype: &str) -> Option<f64>;
}

impl FloatCell for f32 {
    fn nearest(text: &str) -> Option<Self> {
        text.parse().ok()
    }
    fn next_above(self) -> Self {
        self.next_up()
    }
    fn next_below(self) -> Self {
        self.next_down()
    }
    fn cell(self) -> CellValue {
        CellValue::Float(self)
    }
    fn term(self, datatype: &str) -> Option<f64> {
        match datatype {
            // A float term compares as the float it is.
            xsd::FLOAT => Some(self.into()),
            // The cell's shortest decimal form, read as a double: 0.1 where
            // the float is 0.100000001490116.
            xsd::DOUBLE if self.is_finite() => self.to_string().parse().ok(),
            xsd::DOUBLE => Some(self.into()),
            _ => None,
        }
    }
}

impl FloatCell for f64 {
    fn nearest(text: &str) -> Option<Self> {
        text.parse().ok()
    }
    fn next_above(self) -> Self {
        self.next_up()
    }
    fn next_below(self) -> Self {
        self.next_down()
    }
    fn cell(self) -> CellValue {
        CellValue::Double(self)
    }
    fn term(self, datatype: &str) -> Option<f64> {
        // As `xsd:float` a double is rounded, and many cells are one term.
        (datatype == xsd::DOUBLE).then_some(self)
    }
}

/// The cells of a floating-point column whose terms pass `op value`, as
/// bounds on the cells: empty when they are not stated (a NaN, a set with a
/// member no single cell equals, a datatype the cells are not read under).
///
/// A term's value rises with its cell's, so the cells that pass a comparison
/// are those from one cell up, or down, and that cell is within a step or two
/// of the value. Each candidate is tried with the engine's own comparison.
fn float_bounds<F: FloatCell>(op: ScanCmpOp, value: &ScanValue, datatype: &str) -> Vec<CellTest> {
    let of = |op, cell: F| CellTest {
        op,
        value: cell.cell(),
    };
    match (op, value) {
        (ScanCmpOp::In, ScanValue::Set(members)) => {
            // Each member as the one cell that equals it.
            let cells: Option<Vec<CellValue>> = members
                .iter()
                .map(
                    |member| match float_range::<F>(ScanCmpOp::Eq, member, datatype)? {
                        (Some(from), Some(up_to)) if from == up_to => Some(from.cell()),
                        _ => None,
                    },
                )
                .collect();
            cells
                .map(|cells| {
                    vec![CellTest {
                        op: ScanCmpOp::In,
                        value: CellValue::Set(cells),
                    }]
                })
                .unwrap_or_default()
        }
        (ScanCmpOp::In, _) | (_, ScanValue::Set(_)) => Vec::new(),
        _ => {
            let Some((from, up_to)) = float_range::<F>(op, value, datatype) else {
                return Vec::new();
            };
            from.map(|cell| of(ScanCmpOp::GtEq, cell))
                .into_iter()
                .chain(up_to.map(|cell| of(ScanCmpOp::LtEq, cell)))
                .collect()
        }
    }
}

/// The first and the last cell whose term passes `op value`, either absent
/// when the cells that pass have no end on that side.
fn float_range<F: FloatCell>(
    op: ScanCmpOp,
    value: &ScanValue,
    datatype: &str,
) -> Option<(Option<F>, Option<F>)> {
    use std::cmp::Ordering::{Equal, Greater, Less};
    let (literal, numeral) = numeric_literal(value)?;
    let near = F::nearest(&numeral)?;
    let passes = |wanted: &'static [std::cmp::Ordering]| {
        let literal = &literal;
        move |cell: F| {
            cell.term(datatype)
                .and_then(|term| FlakeValue::Double(term).numeric_cmp(literal))
                .is_some_and(|order| wanted.contains(&order))
        }
    };
    let from = |wanted| first_passing(near, F::next_above, F::next_below, passes(wanted));
    let up_to = |wanted| first_passing(near, F::next_below, F::next_above, passes(wanted));
    Some(match op {
        ScanCmpOp::Gt => (Some(from(&[Greater])?), None),
        ScanCmpOp::GtEq => (Some(from(&[Greater, Equal])?), None),
        ScanCmpOp::Lt => (None, Some(up_to(&[Less])?)),
        ScanCmpOp::LtEq => (None, Some(up_to(&[Less, Equal])?)),
        ScanCmpOp::Eq => (Some(from(&[Greater, Equal])?), Some(up_to(&[Less, Equal])?)),
        ScanCmpOp::NotEq | ScanCmpOp::In => return None,
    })
}

/// A number a FILTER compares with, as the engine holds it and as a numeral.
fn numeric_literal(value: &ScanValue) -> Option<(FlakeValue, String)> {
    match value {
        ScanValue::Int(n) => Some((FlakeValue::Long(*n), n.to_string())),
        ScanValue::Double(d) if !d.is_nan() => Some((FlakeValue::Double(*d), format!("{d:e}"))),
        ScanValue::Decimal { unscaled, scale } => {
            let digits = unscaled.unsigned_abs().to_string();
            let sign = if *unscaled < 0 { "-" } else { "" };
            let numeral = match usize::try_from(*scale) {
                Ok(places) => {
                    let digits = format!("{digits:0>width$}", width = places + 1);
                    let (whole, fraction) = digits.split_at(digits.len() - places);
                    format!("{sign}{whole}.{fraction}")
                }
                Err(_) => format!(
                    "{sign}{digits}{}",
                    "0".repeat(usize::from(scale.unsigned_abs()))
                ),
            };
            let decimal =
                fluree_db_core::coerce_value(FlakeValue::String(numeral.clone()), xsd::DECIMAL)
                    .ok()?;
            matches!(decimal, FlakeValue::Decimal(_)).then_some((decimal, numeral))
        }
        _ => None,
    }
}

/// Cells this far from the one nearest a value are not looked at: the first
/// cell to pass is the nearest or one beside it.
const STEPS_FROM_NEAREST: usize = 4;

/// The cell furthest `outward` that passes, where the cells that pass are
/// those from one cell `inward`. `None` when none near `near` is that cell.
fn first_passing<F: FloatCell>(
    near: F,
    inward: fn(F) -> F,
    outward: fn(F) -> F,
    passes: impl Fn(F) -> bool,
) -> Option<F> {
    let mut cell = near;
    let mut steps = 0;
    while !passes(cell) {
        cell = inward(cell);
        steps += 1;
        if steps > STEPS_FROM_NEAREST {
            return None;
        }
    }
    loop {
        let next = outward(cell);
        if next == cell || !passes(next) {
            return Some(cell);
        }
        cell = next;
        steps += 1;
        if steps > 2 * STEPS_FROM_NEAREST {
            return None;
        }
    }
}

impl CellTest {
    /// Whether row `row` of `column` passes; a null passes nothing. `None`
    /// when the column is not of the kind the test was stated for.
    pub fn passes(&self, column: &Column, row: usize) -> Option<bool> {
        fn by_value<T: PartialOrd>(cell: &T, op: ScanCmpOp, value: &T) -> bool {
            match op {
                ScanCmpOp::Eq | ScanCmpOp::In => cell == value,
                ScanCmpOp::NotEq => cell != value,
                ScanCmpOp::Lt => cell < value,
                ScanCmpOp::LtEq => cell <= value,
                ScanCmpOp::Gt => cell > value,
                ScanCmpOp::GtEq => cell >= value,
            }
        }
        fn one(column: &Column, row: usize, op: ScanCmpOp, value: &CellValue) -> Option<bool> {
            let test = |cell: Option<bool>| Some(cell.unwrap_or(false));
            match (column, value) {
                (Column::Int64(cells), CellValue::Int(value)) => {
                    test(cells.get(row)?.as_ref().map(|c| by_value(c, op, value)))
                }
                (Column::Int32(cells), CellValue::Int(value)) => {
                    test(cells.get(row)?.map(|c| by_value(&i64::from(c), op, value)))
                }
                (Column::Float32(cells), CellValue::Float(value)) => {
                    test(cells.get(row)?.as_ref().map(|c| by_value(c, op, value)))
                }
                (Column::Float64(cells), CellValue::Double(value)) => {
                    test(cells.get(row)?.as_ref().map(|c| by_value(c, op, value)))
                }
                (
                    Column::Decimal { values, scale, .. },
                    CellValue::Decimal {
                        unscaled,
                        scale: stated,
                    },
                ) if scale == stated => {
                    test(values.get(row)?.as_ref().map(|c| by_value(c, op, unscaled)))
                }
                _ => None,
            }
        }
        match (&self.op, &self.value) {
            (ScanCmpOp::In, CellValue::Set(members)) => {
                let mut any = false;
                for member in members {
                    any |= one(column, row, ScanCmpOp::Eq, member)?;
                }
                Some(any)
            }
            (ScanCmpOp::In, _) | (_, CellValue::Set(_)) => None,
            (op, value) => one(column, row, *op, value),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cmp::Ordering::{Equal, Greater, Less};

    fn stated(
        field_type: FieldType,
        datatype: &str,
        op: ScanCmpOp,
        value: ScanValue,
    ) -> Vec<(ScanCmpOp, CellValue)> {
        on_cells(field_type, Some(datatype), op, &value)
            .map(|on| on.tests)
            .unwrap_or_default()
            .into_iter()
            .map(|test| (test.op, test.value))
            .collect()
    }

    fn decimal(unscaled: i128, scale: i8) -> ScanValue {
        ScanValue::Decimal { unscaled, scale }
    }

    #[test]
    fn a_decimal_bound_is_stated_at_its_columns_scale() {
        let column = FieldType::Decimal {
            precision: 18,
            scale: 2,
        };
        let one = |op, value| stated(column, xsd::DECIMAL, op, value);
        let cell = |op, unscaled| vec![(op, CellValue::Decimal { unscaled, scale: 2 })];

        assert_eq!(
            one(ScanCmpOp::Gt, ScanValue::Int(15_000)),
            cell(ScanCmpOp::Gt, 1_500_000)
        );
        assert_eq!(one(ScanCmpOp::Lt, decimal(15, 1)), cell(ScanCmpOp::Lt, 150));
        assert_eq!(
            one(ScanCmpOp::Eq, decimal(2, -2)),
            cell(ScanCmpOp::Eq, 20_000)
        );

        // A value between two cells: the bound that keeps the same cells.
        assert_eq!(
            one(ScanCmpOp::Gt, decimal(1005, 3)),
            cell(ScanCmpOp::Gt, 100)
        );
        assert_eq!(
            one(ScanCmpOp::GtEq, decimal(1005, 3)),
            cell(ScanCmpOp::Gt, 100)
        );
        assert_eq!(
            one(ScanCmpOp::Lt, decimal(1005, 3)),
            cell(ScanCmpOp::LtEq, 100)
        );
        assert_eq!(
            one(ScanCmpOp::LtEq, decimal(1005, 3)),
            cell(ScanCmpOp::LtEq, 100)
        );
        assert_eq!(
            one(ScanCmpOp::Gt, decimal(-1005, 3)),
            cell(ScanCmpOp::Gt, -101)
        );
        assert_eq!(
            one(ScanCmpOp::Lt, decimal(-1005, 3)),
            cell(ScanCmpOp::LtEq, -101)
        );
        assert_eq!(one(ScanCmpOp::Eq, decimal(1005, 3)), vec![]);

        // A set is stated whole or not at all.
        assert_eq!(
            one(
                ScanCmpOp::In,
                ScanValue::Set(vec![ScanValue::Int(1), decimal(25, 1)])
            ),
            vec![(
                ScanCmpOp::In,
                CellValue::Set(vec![
                    CellValue::Decimal {
                        unscaled: 100,
                        scale: 2
                    },
                    CellValue::Decimal {
                        unscaled: 250,
                        scale: 2
                    },
                ])
            )]
        );
        assert_eq!(
            one(
                ScanCmpOp::In,
                ScanValue::Set(vec![ScanValue::Int(1), decimal(1005, 3)])
            ),
            vec![]
        );

        // Not a double, whose value a decimal bound would round, and not
        // past what 128 bits hold.
        assert_eq!(one(ScanCmpOp::Gt, ScanValue::Double(1.5)), vec![]);
        assert_eq!(one(ScanCmpOp::Gt, decimal(i128::MAX, 0)), vec![]);
    }

    /// Under a datatype that rounds the cells, a range a little wider than
    /// the cells whose terms pass, and never the comparison itself. That the
    /// range keeps every row the engine keeps is tested against the engine
    /// (`a_range_for_rounded_terms_keeps_every_row_the_filter_keeps`).
    #[test]
    fn a_rounding_datatype_is_a_range_a_little_wider_than_the_comparison() {
        let decimals = FieldType::Decimal {
            precision: 18,
            scale: 2,
        };
        let range = |field_type, datatype, op, value| {
            let on = on_cells(field_type, Some(datatype), op, &value)?;
            assert!(!on.exact);
            Some(on.tests)
        };
        let unscaled = |test: &CellTest| match test.value {
            CellValue::Decimal { unscaled, scale: 2 } => unscaled,
            _ => panic!("a decimal of the column's scale"),
        };
        for datatype in [xsd::DOUBLE, xsd::FLOAT] {
            let over = range(decimals, datatype, ScanCmpOp::Gt, ScanValue::Int(1)).unwrap();
            assert_eq!(over.len(), 1);
            assert_eq!(over[0].op, ScanCmpOp::GtEq);
            assert!((97..100).contains(&unscaled(&over[0])), "{over:?}");

            let under = range(decimals, datatype, ScanCmpOp::LtEq, decimal(-5, 2)).unwrap();
            assert_eq!(under.len(), 1);
            assert_eq!(under[0].op, ScanCmpOp::LtEq);
            assert!((-5..=-3).contains(&unscaled(&under[0])), "{under:?}");

            let equal = range(decimals, datatype, ScanCmpOp::Eq, ScanValue::Int(1)).unwrap();
            assert_eq!(
                equal.iter().map(|test| test.op).collect::<Vec<_>>(),
                [ScanCmpOp::GtEq, ScanCmpOp::LtEq]
            );
            assert!(unscaled(&equal[0]) < 100 && unscaled(&equal[1]) > 100);

            let among = range(
                decimals,
                datatype,
                ScanCmpOp::In,
                ScanValue::Set(vec![ScanValue::Int(7), ScanValue::Int(1)]),
            )
            .unwrap();
            assert!(unscaled(&among[0]) < 100 && unscaled(&among[1]) > 700);

            assert_eq!(
                range(decimals, datatype, ScanCmpOp::NotEq, ScanValue::Int(1)),
                None
            );
        }
        // A double as a float: the floats a few steps either side.
        let floats = range(
            FieldType::Float64,
            xsd::FLOAT,
            ScanCmpOp::Eq,
            ScanValue::Int(1),
        )
        .unwrap();
        let (CellValue::Double(from), CellValue::Double(up_to)) =
            (&floats[0].value, &floats[1].value)
        else {
            panic!("doubles");
        };
        assert!(*from < 1.0 && *from > 0.999_999 && *up_to > 1.0 && *up_to < 1.000_001);

        // Past what a float holds there is no cell to end at, and a term
        // that is no number passes nothing.
        assert_eq!(
            range(
                FieldType::Float64,
                xsd::FLOAT,
                ScanCmpOp::Lt,
                ScanValue::Double(1e39)
            ),
            None
        );
        for no_number in [xsd::STRING, xsd::INTEGER, xsd::DATE] {
            assert_eq!(
                range(decimals, no_number, ScanCmpOp::Gt, ScanValue::Int(1)),
                None
            );
        }
    }

    /// The cells near a bound, both zeros, and what is no number.
    fn cells_near<F: FloatCell>(value: &ScanValue) -> Vec<F> {
        let mut cells = vec![
            F::nearest("-0").unwrap(),
            F::nearest("0").unwrap(),
            F::nearest("NaN").unwrap(),
            F::nearest("inf").unwrap(),
            F::nearest("-inf").unwrap(),
        ];
        if let Some(near) = numeric_literal(value).and_then(|(_, numeral)| F::nearest(&numeral)) {
            let (mut below, mut above) = (near, near);
            cells.push(near);
            for _ in 0..3 {
                below = below.next_below();
                above = above.next_above();
                cells.extend([below, above]);
            }
        }
        cells
    }

    #[test]
    fn a_float_bound_keeps_the_cells_whose_terms_pass() {
        let values = [
            ScanValue::Int(99),
            ScanValue::Int(0),
            ScanValue::Int(16_777_217),
            ScanValue::Int(i64::MAX),
            decimal(991, 1),
            decimal(1, 1),
            decimal(0, 0),
            decimal(-5, 1),
            ScanValue::Double(99.1),
            ScanValue::Double(0.1),
            ScanValue::Double(-0.0),
            ScanValue::Double(7.038_531e-26),
            ScanValue::Double(f64::from(99.1_f32)),
            ScanValue::Double(1e39),
            ScanValue::Double(-1e39),
            ScanValue::Double(f64::INFINITY),
            ScanValue::Double(1e-320),
        ];
        let ops = [
            (ScanCmpOp::Lt, &[Less][..]),
            (ScanCmpOp::LtEq, &[Less, Equal]),
            (ScanCmpOp::Gt, &[Greater]),
            (ScanCmpOp::GtEq, &[Greater, Equal]),
            (ScanCmpOp::Eq, &[Equal]),
        ];
        // What the reader, or a fold, does with a cell.
        let kept = |column: &Column, tests: &Option<OnCells>| {
            let tests = tests.as_ref().expect("stated");
            assert!(tests.exact);
            tests
                .tests
                .iter()
                .all(|test| test.passes(column, 0).expect("the column's kind"))
        };
        let mut stated = 0;
        for value in &values {
            let literal = numeric_literal(value).expect("a number").0;
            for (op, wanted) in ops {
                // What the engine does with a cell's term: an `xsd:float`
                // term is the float, an `xsd:double` one the float's
                // shortest decimal form read as a double.
                let passes = |term: f64| {
                    FlakeValue::Double(term)
                        .numeric_cmp(&literal)
                        .is_some_and(|order| wanted.contains(&order))
                };
                let as_float = on_cells(FieldType::Float32, Some(xsd::FLOAT), op, value);
                let as_double = on_cells(FieldType::Float32, Some(xsd::DOUBLE), op, value);
                for cell in cells_near::<f32>(value) {
                    let column = Column::Float32(vec![Some(cell)]);
                    if as_float.is_some() {
                        stated += 1;
                        assert_eq!(
                            kept(&column, &as_float),
                            passes(f64::from(cell)),
                            "{cell:e} {op:?} {value:?} as xsd:float, by {as_float:?}"
                        );
                    }
                    if as_double.is_some() {
                        assert_eq!(
                            kept(&column, &as_double),
                            passes(cell.term(xsd::DOUBLE).unwrap()),
                            "{cell:e} {op:?} {value:?} as xsd:double, by {as_double:?}"
                        );
                    }
                }
                let of_double = on_cells(FieldType::Float64, Some(xsd::DOUBLE), op, value);
                for cell in cells_near::<f64>(value) {
                    let column = Column::Float64(vec![Some(cell)]);
                    if of_double.is_some() {
                        assert_eq!(
                            kept(&column, &of_double),
                            passes(cell),
                            "{cell:e} {op:?} {value:?} of a double, by {of_double:?}"
                        );
                    }
                }
            }
        }
        assert!(stated > 500, "{stated} bounds were stated");

        // A datatype that is no number is no order, and a NaN compares with
        // nothing.
        let none = |field_type, datatype, value| {
            assert_eq!(on_cells(field_type, datatype, ScanCmpOp::Gt, &value), None);
        };
        none(FieldType::Float32, Some(xsd::STRING), ScanValue::Int(1));
        none(FieldType::Float32, None, ScanValue::Int(1));
        none(
            FieldType::Float32,
            Some(xsd::FLOAT),
            ScanValue::Double(f64::NAN),
        );

        // A set, when each member is one cell's value: 0.5 and zero are, 0.1
        // as a decimal is no float.
        let set = |members: Vec<ScanValue>| {
            super::tests::stated(
                FieldType::Float32,
                xsd::FLOAT,
                ScanCmpOp::In,
                ScanValue::Set(members),
            )
        };
        assert_eq!(
            set(vec![decimal(5, 1), ScanValue::Int(3)]),
            vec![(
                ScanCmpOp::In,
                CellValue::Set(vec![CellValue::Float(0.5), CellValue::Float(3.0)])
            )]
        );
        assert_eq!(set(vec![decimal(5, 1), decimal(1, 1)]), vec![]);
        assert_eq!(
            set(vec![decimal(5, 1), ScanValue::Int(0)]),
            vec![(
                ScanCmpOp::In,
                CellValue::Set(vec![CellValue::Float(0.5), CellValue::Float(0.0)])
            )]
        );
    }

    #[test]
    fn an_integer_is_compared_as_its_term_where_the_datatype_holds_it() {
        let on = |field_type, datatype, n| {
            on_cells(field_type, datatype, ScanCmpOp::Lt, &ScanValue::Int(n))
                .map(|on| (on.tests, on.exact))
        };
        let test = |n| {
            vec![CellTest {
                op: ScanCmpOp::Lt,
                value: CellValue::Int(n),
            }]
        };
        let long = FieldType::Int64;
        assert_eq!(
            on(long, Some(xsd::INTEGER), 1 << 60),
            Some((test(1 << 60), true))
        );
        assert_eq!(on(long, Some(xsd::DECIMAL), 7), Some((test(7), true)));
        assert_eq!(
            on(FieldType::Int32, Some(xsd::INT), 7),
            Some((test(7), true))
        );

        // A cell past 2^24 is another value as a float: compared only with a
        // value every cell keeps its side of.
        assert_eq!(
            on(long, Some(xsd::FLOAT), (1 << 24) - 1),
            Some((test((1 << 24) - 1), true))
        );
        assert_eq!(on(long, Some(xsd::FLOAT), 1 << 24), None);
        assert_eq!(on(long, Some(xsd::FLOAT), -(1 << 24)), None);
        assert_eq!(
            on(long, Some(xsd::DOUBLE), 1 << 24),
            Some((test(1 << 24), true))
        );
        assert_eq!(on(long, Some(xsd::DOUBLE), 1 << 53), None);
        assert_eq!(
            on_cells(
                long,
                Some(xsd::FLOAT),
                ScanCmpOp::In,
                &ScanValue::Set(vec![ScanValue::Int(1), ScanValue::Int(1 << 24)])
            ),
            None
        );

        // A datatype that may not hold the cell makes a term that is no
        // number: the cells that pass are a superset of the terms that do.
        assert_eq!(on(long, Some(xsd::INT), 7), Some((test(7), false)));
        assert_eq!(on(long, Some(xsd::SHORT), 7), Some((test(7), false)));
        assert_eq!(on(long, None, 7), Some((test(7), false)));

        // Not against a fraction.
        assert_eq!(
            on_cells(long, Some(xsd::INTEGER), ScanCmpOp::Lt, &decimal(75, 1)),
            None
        );
    }

    #[test]
    fn a_test_reads_a_null_as_no_match_and_another_kind_as_not_its_own() {
        let test = CellTest {
            op: ScanCmpOp::GtEq,
            value: CellValue::Int(5),
        };
        let column = Column::Int32(vec![Some(4), Some(5), None]);
        assert_eq!(test.passes(&column, 0), Some(false));
        assert_eq!(test.passes(&column, 1), Some(true));
        assert_eq!(test.passes(&column, 2), Some(false));
        assert_eq!(test.passes(&Column::Float64(vec![Some(9.0)]), 0), None);
        let scaled = |scale| Column::Decimal {
            values: vec![Some(500)],
            precision: 9,
            scale,
        };
        let cents = CellTest {
            op: ScanCmpOp::Eq,
            value: CellValue::Decimal {
                unscaled: 500,
                scale: 2,
            },
        };
        assert_eq!(cents.passes(&scaled(2), 0), Some(true));
        assert_eq!(cents.passes(&scaled(3), 0), None);
        let any = CellTest {
            op: ScanCmpOp::In,
            value: CellValue::Set(vec![CellValue::Int(1), CellValue::Int(5)]),
        };
        assert_eq!(any.passes(&column, 1), Some(true));
        assert_eq!(any.passes(&column, 0), Some(false));
    }
}
