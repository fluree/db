use fluree_db_core::{temporal, FlakeValue};
use fluree_db_query::eval::ComparableValue;

fn check_str(value: FlakeValue, expected: &str) {
    let literal = ComparableValue::try_from(value).unwrap();
    assert_eq!(
        literal.into_string_value(),
        Some(ComparableValue::String(expected.into())),
        "missing lexical form for {expected}"
    );
}

#[test]
fn gregorian_literals_have_lexical_forms() {
    check_str(
        FlakeValue::GYear(Box::new(temporal::GYear::parse("2026").unwrap())),
        "2026",
    );
    check_str(
        FlakeValue::GYearMonth(Box::new(temporal::GYearMonth::parse("2026-01").unwrap())),
        "2026-01",
    );
    check_str(
        FlakeValue::GMonth(Box::new(temporal::GMonth::parse("--01").unwrap())),
        "--01",
    );
    check_str(
        FlakeValue::GDay(Box::new(temporal::GDay::parse("---15").unwrap())),
        "---15",
    );
    check_str(
        FlakeValue::GMonthDay(Box::new(temporal::GMonthDay::parse("--01-15").unwrap())),
        "--01-15",
    );
}

#[test]
fn duration_literals_have_lexical_forms() {
    check_str(
        FlakeValue::Duration(Box::new(temporal::Duration::parse("P1Y2DT3H").unwrap())),
        "P1Y2DT3H",
    );
    check_str(
        FlakeValue::DayTimeDuration(Box::new(
            temporal::DayTimeDuration::parse("P2DT3H").unwrap(),
        )),
        "P2DT3H",
    );
    check_str(
        FlakeValue::YearMonthDuration(Box::new(
            temporal::YearMonthDuration::parse("P1Y2M").unwrap(),
        )),
        "P1Y2M",
    );
}
