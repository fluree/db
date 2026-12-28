//! A buffered answer: the form a formatted terminal writes it in, and the
//! limit on its size.
//!
//! A buffered answer is held whole before it is sent, so its size is the
//! memory it costs. [`ByteLimit`] caps it where it is written: every writer
//! of an answer checks the bytes it has written once per row (the string
//! formatters) or once per write (a tree serialized by `serde_json`), and
//! stops as soon as they pass the limit, rather than measuring a finished
//! answer.

use super::{FormatError, Result};
use serde_json::Value as JsonValue;

/// The most bytes a buffered answer may take, checked as it is written.
///
/// [`ByteLimit::NONE`] (no limit) is `usize::MAX`, so the check on the hot
/// path is one comparison whether or not a limit is set.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ByteLimit(usize);

impl ByteLimit {
    /// No limit.
    pub(crate) const NONE: Self = Self(usize::MAX);

    /// `limit` bytes, or no limit.
    pub(crate) fn new(limit: Option<usize>) -> Self {
        limit.map_or(Self::NONE, Self)
    }

    /// The limit, if there is one.
    pub(crate) fn get(self) -> Option<usize> {
        (self != Self::NONE).then_some(self.0)
    }

    /// The tighter of this limit and `other`.
    pub(crate) fn min(self, other: Self) -> Self {
        Self(self.0.min(other.0))
    }

    /// An error once `written` bytes pass the limit.
    #[inline]
    pub(crate) fn check(self, written: usize) -> Result<()> {
        if written > self.0 {
            Err(self.exceeded())
        } else {
            Ok(())
        }
    }

    /// The error for an answer that passed this limit.
    #[cold]
    pub(crate) fn exceeded(self) -> FormatError {
        FormatError::ResponseTooLarge { limit: self.0 }
    }

    /// `estimate` as a buffer's starting capacity: no more than the limit
    /// and a row's slack, since a writer stops once it passes the limit.
    pub(crate) fn capacity(self, estimate: usize) -> usize {
        estimate.min(self.0.saturating_add(4096))
    }
}

/// The form a formatted terminal writes an answer in.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum Render {
    /// The JSON value (`execute_formatted`, `execute_tracked`).
    #[default]
    Tree,
    /// The value's compact `serde_json` text, written without the value
    /// where the string formatter writes the same text
    /// (`execute_formatted_json_bytes`, `execute_tracked_json`).
    Json,
    /// The string formatter's text (`execute_formatted_string`,
    /// `execute_tracked_string`): any format, pretty-printed when asked.
    Text,
}

/// An answer as a [`Render`] wrote it.
#[derive(Debug)]
pub(crate) enum Rendered {
    Tree(JsonValue),
    Text(String),
}

impl Rendered {
    /// The answer as a value: a [`Rendered::Text`] is JSON text, parsed.
    pub(crate) fn into_tree(self) -> Result<JsonValue> {
        match self {
            Self::Tree(value) => Ok(value),
            Self::Text(text) => Ok(serde_json::from_str(&text)?),
        }
    }

    /// The answer as text: a [`Rendered::Tree`] is serialized compactly under
    /// `limit`. A [`Rendered::Text`] is returned as it is: its writer held it
    /// to the limit, and measuring it again here would hide one that did not.
    pub(crate) fn into_text(self, limit: ByteLimit) -> Result<String> {
        match self {
            Self::Tree(value) => tree_text(&value, false, limit),
            Self::Text(text) => Ok(text),
        }
    }
}

/// `value` as `serde_json` writes it (pretty when `pretty`), stopping as soon
/// as the text passes `limit`.
pub(crate) fn tree_text(value: &JsonValue, pretty: bool, limit: ByteLimit) -> Result<String> {
    if limit == ByteLimit::NONE {
        return Ok(if pretty {
            serde_json::to_string_pretty(value)?
        } else {
            serde_json::to_string(value)?
        });
    }
    let mut out = LimitedBuf {
        buf: Vec::new(),
        limit,
        exceeded: false,
    };
    let written = if pretty {
        serde_json::to_writer_pretty(&mut out, value)
    } else {
        serde_json::to_writer(&mut out, value)
    };
    match written {
        Ok(()) => String::from_utf8(out.buf)
            .map_err(|e| FormatError::InvalidBinding(format!("serialized JSON is not UTF-8: {e}"))),
        Err(_) if out.exceeded => Err(limit.exceeded()),
        Err(e) => Err(e.into()),
    }
}

/// A byte buffer that refuses a write that would take it past its limit.
struct LimitedBuf {
    buf: Vec<u8>,
    limit: ByteLimit,
    exceeded: bool,
}

impl std::io::Write for LimitedBuf {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if self.limit.check(self.buf.len() + bytes.len()).is_err() {
            self.exceeded = true;
            return Err(std::io::Error::other("response size limit"));
        }
        self.buf.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// A JSON document kept in the pieces it was written in, so the answers it
/// carries are sent as they were written rather than copied into one buffer:
/// a tracked response around its result, a multi-query envelope around its
/// sub-queries' results. Concatenated, the pieces are the document.
#[derive(Debug, Default)]
pub struct JsonParts {
    parts: Vec<Vec<u8>>,
    len: usize,
}

impl JsonParts {
    /// The document's length in bytes.
    pub fn len(&self) -> usize {
        self.len
    }

    /// Whether the document is empty.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// The pieces, in order.
    pub fn into_parts(self) -> Vec<Vec<u8>> {
        self.parts
    }

    /// The document in one buffer.
    pub fn concat(self) -> Vec<u8> {
        if self.parts.len() == 1 {
            return self.parts.into_iter().next().unwrap_or_default();
        }
        let mut out = Vec::with_capacity(self.len);
        for part in self.parts {
            out.extend_from_slice(&part);
        }
        out
    }
}

/// Writes a [`JsonParts`]: small pieces gather in one buffer, and each answer
/// becomes a piece of its own. The whole is checked against a limit as each
/// piece is added.
pub(crate) struct PartsWriter {
    parts: JsonParts,
    pending: String,
    limit: ByteLimit,
}

impl PartsWriter {
    pub(crate) fn new(limit: ByteLimit) -> Self {
        Self {
            parts: JsonParts::default(),
            pending: String::new(),
            limit,
        }
    }

    /// The bytes written so far.
    pub(crate) fn len(&self) -> usize {
        self.parts.len + self.pending.len()
    }

    /// Append `text`, which is small.
    pub(crate) fn push_str(&mut self, text: &str) -> Result<()> {
        self.pending.push_str(text);
        self.limit.check(self.len())
    }

    /// Append an answer's text as a piece of its own.
    pub(crate) fn push_answer(&mut self, answer: String) -> Result<()> {
        self.limit.check(self.len() + answer.len())?;
        self.flush_pending();
        self.parts.len += answer.len();
        self.parts.parts.push(answer.into_bytes());
        Ok(())
    }

    fn flush_pending(&mut self) {
        if !self.pending.is_empty() {
            let pending = std::mem::take(&mut self.pending);
            self.parts.len += pending.len();
            self.parts.parts.push(pending.into_bytes());
        }
    }

    /// The document.
    pub(crate) fn finish(mut self) -> JsonParts {
        self.flush_pending();
        self.parts
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn tree_text_matches_serde_under_and_without_a_limit() {
        let value = json!({"a": [1, 2.5, "x\"y"], "b": {"c": null}});
        let compact = serde_json::to_string(&value).unwrap();
        let pretty = serde_json::to_string_pretty(&value).unwrap();
        assert_eq!(tree_text(&value, false, ByteLimit::NONE).unwrap(), compact);
        assert_eq!(tree_text(&value, true, ByteLimit::NONE).unwrap(), pretty);
        let at = ByteLimit::new(Some(compact.len()));
        assert_eq!(tree_text(&value, false, at).unwrap(), compact);
    }

    #[test]
    fn tree_text_stops_once_past_the_limit() {
        let value = json!(["x".repeat(100), "y".repeat(100)]);
        let err = tree_text(&value, false, ByteLimit::new(Some(50))).unwrap_err();
        assert!(matches!(err, FormatError::ResponseTooLarge { limit: 50 }));
    }

    #[test]
    fn parts_writer_counts_every_piece_against_the_limit() {
        let mut w = PartsWriter::new(ByteLimit::new(Some(10)));
        w.push_str("{\"a\":").unwrap();
        w.push_answer("[1]".to_string()).unwrap();
        w.push_str("}").unwrap();
        assert_eq!(w.len(), 9);
        let parts = w.finish();
        assert_eq!(parts.len(), 9);
        assert_eq!(parts.concat(), b"{\"a\":[1]}".to_vec());

        let mut w = PartsWriter::new(ByteLimit::new(Some(10)));
        w.push_str("{\"a\":").unwrap();
        assert!(w.push_answer("[1,2,3]".to_string()).is_err());
    }
}
