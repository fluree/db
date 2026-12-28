//! Errors, each with the line and column it was found at.

use fluree_graph_ir::SinkError;

/// Why an RDF/XML document could not be read.
///
/// Every variant names the line and column (1-based; the column counts
/// characters) of the markup it was found at, so a malformed upload can be
/// fixed without bisecting it.
#[derive(Debug, thiserror::Error)]
pub enum RdfXmlError {
    /// The document is not well-formed XML, or not RDF/XML.
    #[error("RDF/XML syntax error at line {line}, column {column}: {message}")]
    Syntax {
        line: usize,
        column: usize,
        message: String,
    },

    /// Valid RDF/XML that the receiving sink cannot carry, such as an RDF 1.2
    /// annotation on a path that stores no reifications.
    #[error("RDF/XML at line {line}, column {column} is not supported here: {message}")]
    Unsupported {
        line: usize,
        column: usize,
        message: String,
    },

    /// The sink refused a triple, or its downstream writer failed.
    #[error("RDF/XML at line {line}, column {column}: {source}")]
    Sink {
        line: usize,
        column: usize,
        #[source]
        source: SinkError,
    },
}

impl RdfXmlError {
    /// The 1-based line the error was found on.
    pub fn line(&self) -> usize {
        match self {
            Self::Syntax { line, .. }
            | Self::Unsupported { line, .. }
            | Self::Sink { line, .. } => *line,
        }
    }

    /// The 1-based column (in characters) the error was found at.
    pub fn column(&self) -> usize {
        match self {
            Self::Syntax { column, .. }
            | Self::Unsupported { column, .. }
            | Self::Sink { column, .. } => *column,
        }
    }
}

/// Result alias for RDF/XML reading.
pub type Result<T> = std::result::Result<T, RdfXmlError>;

/// The 1-based line and character column of byte `offset` in `input`.
pub(crate) fn line_column(input: &str, offset: usize) -> (usize, usize) {
    let mut offset = offset.min(input.len());
    while !input.is_char_boundary(offset) {
        offset -= 1;
    }
    let before = &input[..offset];
    let line = before.bytes().filter(|&b| b == b'\n').count() + 1;
    let line_start = before.rfind('\n').map_or(0, |i| i + 1);
    let column = before[line_start..].chars().count() + 1;
    (line, column)
}

#[cfg(test)]
mod tests {
    use super::line_column;

    #[test]
    fn positions_are_one_based_and_count_characters() {
        let doc = "ab\ncä d";
        assert_eq!(line_column(doc, 0), (1, 1));
        assert_eq!(line_column(doc, 3), (2, 1));
        // 'ä' is two bytes; the column after it counts one character.
        assert_eq!(line_column(doc, 6), (2, 3));
        assert_eq!(line_column(doc, 99), (2, 5));
    }
}
