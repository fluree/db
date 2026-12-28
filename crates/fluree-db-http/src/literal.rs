//! What a literal's text may be: the same rules for a value of a response and
//! for one written out in a mapping.

use std::str::FromStr;

use bigdecimal::BigDecimal;
use fluree_db_core::coerce::coerce_string_value;
use fluree_graph_ir::syntax::is_lang_tag_body;
use fluree_vocab::xsd;

/// How far an exponent may move a decimal's point: `1e999999999` is a short
/// number with a very long decimal.
const MAX_EXPONENT: u64 = 400;

/// `text` as `datatype` writes it, when it is a value of it.
pub(crate) fn typed(text: &str, datatype: &str) -> Option<String> {
    let text = if xsd::is_integer_family(datatype) || datatype == xsd::DECIMAL {
        exact_number(text, datatype != xsd::DECIMAL)?
    } else {
        text.to_owned()
    };
    coerce_string_value(&text, datatype).ok()?;
    Some(text)
}

/// A number's text without an exponent, which neither `xsd:integer` nor
/// `xsd:decimal` has. A whole number loses its fraction for the first: some
/// APIs write every number as `5.0`.
fn exact_number(text: &str, whole: bool) -> Option<String> {
    // The parser also takes `1_000`.
    if text.contains('_') {
        return None;
    }
    let number = BigDecimal::from_str(text).ok()?;
    if number.fractional_digit_count().unsigned_abs() > MAX_EXPONENT {
        return None;
    }
    if whole {
        return number
            .is_integer()
            .then(|| number.with_scale(0).to_plain_string());
    }
    if text.contains(['e', 'E']) {
        return Some(number.to_plain_string());
    }
    Some(text.to_owned())
}

/// Whether `tag` is a language tag: RDF's form, with BCP 47's limit on a
/// subtag's length.
pub(crate) fn is_language_tag(tag: &str) -> bool {
    is_lang_tag_body(tag) && tag.split('-').all(|subtag| subtag.len() <= 8)
}
