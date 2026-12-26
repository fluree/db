//! `@format`: dates an API writes in a form other than ISO 8601.

use chrono::{DateTime, FixedOffset, NaiveDate, NaiveDateTime, SecondsFormat, Utc};
use fluree_vocab::xsd;

use crate::literal::typed;

/// How a value's text becomes an `xsd:date` or `xsd:dateTime`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DateFormat {
    written: Written,
    /// For an `xsd:date`, which leaves out the time of what has one.
    date_only: bool,
}

/// How an API writes it.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Written {
    EpochSeconds,
    EpochMillis,
    /// As an `xsd:dateTime` is.
    IsoDateTime,
    Pattern {
        /// The pattern in `chrono`'s notation.
        chrono: String,
        with_time: bool,
        with_offset: bool,
    },
}

/// Each letter run a pattern may hold, and `chrono`'s name for it.
const FIELDS: [(&str, &str); 16] = [
    ("yyyy", "%Y"),
    ("MMMM", "%B"),
    ("MMM", "%b"),
    ("MM", "%m"),
    ("M", "%-m"),
    ("dd", "%d"),
    ("d", "%-d"),
    ("HH", "%H"),
    ("H", "%-H"),
    ("hh", "%I"),
    ("h", "%-I"),
    ("mm", "%M"),
    ("ss", "%S"),
    ("SSS", "%3f"),
    ("a", "%p"),
    ("XXX", "%:z"),
];

impl DateFormat {
    /// `date_only` for an `xsd:date`, and not for an `xsd:dateTime`.
    pub fn parse(pattern: &str, date_only: bool) -> Result<Self, String> {
        let written = match pattern {
            "epoch-seconds" => Written::EpochSeconds,
            "epoch-millis" => Written::EpochMillis,
            "iso-date-time" if date_only => Written::IsoDateTime,
            "iso-date-time" => {
                return Err(
                    "`iso-date-time` is how xsd:dateTime is written: leave out the @format".into(),
                )
            }
            _ => Written::parse(pattern, date_only)?,
        };
        Ok(Self { written, date_only })
    }

    /// `text` in ISO 8601, or `None` when it is not written in this format. The
    /// date of a time is the one it is written with, whatever its offset.
    pub fn convert(&self, text: &str) -> Option<String> {
        let iso = self.written.to_iso(text)?;
        match iso.split_once('T') {
            Some((date, _)) if self.date_only => Some(date.to_owned()),
            _ => Some(iso),
        }
    }
}

impl Written {
    fn parse(pattern: &str, date_only: bool) -> Result<Self, String> {
        let mut chrono = String::new();
        let mut fields: Vec<&str> = Vec::new();
        let mut rest = pattern;
        while let Some(c) = rest.chars().next() {
            if c == '\'' {
                let (text, after) = rest[1..]
                    .split_once('\'')
                    .ok_or_else(|| format!("a quote in `{pattern}` is never closed"))?;
                chrono.push_str(&text.replace('%', "%%"));
                rest = after;
                continue;
            }
            if !c.is_ascii_alphabetic() {
                chrono.push_str(if c == '%' {
                    "%%"
                } else {
                    &rest[..c.len_utf8()]
                });
                rest = &rest[c.len_utf8()..];
                continue;
            }
            let end = rest.find(|other| other != c).unwrap_or(rest.len());
            let (run, after) = rest.split_at(end);
            let Some((field, name)) = FIELDS.iter().find(|(field, _)| *field == run) else {
                return Err(format!(
                    "`{run}` is not a date field; there are {}, and other letters go in quotes",
                    FIELDS.map(|(field, _)| field).join(", ")
                ));
            };
            if *field == "XXX" && !after.is_empty() {
                return Err("an offset (`XXX`) must end the pattern".into());
            }
            fields.push(field);
            chrono.push_str(name);
            rest = after;
        }
        let has = |any: &[&str]| fields.iter().any(|f| any.contains(f));
        let hour = has(&["HH", "H"]) || (has(&["hh", "h"]) && has(&["a"]));
        if !has(&["yyyy"]) || !has(&["MMMM", "MMM", "MM", "M"]) || !has(&["dd", "d"]) {
            return Err(format!(
                "`{pattern}` must have a year (`yyyy`), a month and a day"
            ));
        }
        let with_time = !date_only || fields.iter().any(|f| !"yMd".contains(&f[..1]));
        if with_time && !(hour && has(&["mm"])) {
            return Err(format!(
                "`{pattern}` must have an hour (`HH`, or `hh` with `a`) and minutes{}",
                if date_only {
                    ", as it has a part of a time"
                } else {
                    " for xsd:dateTime"
                }
            ));
        }
        Ok(Self::Pattern {
            chrono,
            with_time,
            with_offset: has(&["XXX"]),
        })
    }

    fn to_iso(&self, text: &str) -> Option<String> {
        match self {
            Self::IsoDateTime => typed(text, xsd::DATE_TIME),
            Self::EpochSeconds => DateTime::from_timestamp(text.parse().ok()?, 0).map(instant),
            Self::EpochMillis => DateTime::from_timestamp_millis(text.parse().ok()?).map(instant),
            Self::Pattern {
                chrono,
                with_time: false,
                ..
            } => {
                let date = NaiveDate::parse_from_str(text, chrono).ok()?;
                // `chrono` reads `25` as the year 25: accept only what the
                // pattern would write.
                (date.format(chrono).to_string() == text).then(|| date.format("%F").to_string())
            }
            Self::Pattern {
                chrono,
                with_offset: true,
                ..
            } => {
                let text = match text.strip_suffix('Z') {
                    Some(rest) => format!("{rest}+00:00"),
                    None => text.to_owned(),
                };
                let time = DateTime::<FixedOffset>::parse_from_str(&text, chrono).ok()?;
                (time.format(chrono).to_string() == text)
                    .then(|| time.to_rfc3339_opts(SecondsFormat::AutoSi, true))
            }
            Self::Pattern { chrono, .. } => {
                let time = NaiveDateTime::parse_from_str(text, chrono).ok()?;
                (time.format(chrono).to_string() == text)
                    .then(|| time.format("%FT%T%.f").to_string())
            }
        }
    }
}

fn instant(time: DateTime<Utc>) -> String {
    time.to_rfc3339_opts(SecondsFormat::AutoSi, true)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dates_and_times_become_iso() {
        for (pattern, date_only, text, iso) in [
            ("MM/dd/yyyy", true, "03/14/2025", "2025-03-14"),
            ("d MMM yyyy", true, "4 Mar 2025", "2025-03-04"),
            ("yyyyMMdd", true, "20250314", "2025-03-14"),
            (
                "MM/dd/yyyy hh:mm a",
                false,
                "03/14/2025 02:05 PM",
                "2025-03-14T14:05:00",
            ),
            (
                "yyyy-MM-dd HH:mm:ss.SSS",
                false,
                "2025-03-14 01:02:03.450",
                "2025-03-14T01:02:03.450",
            ),
            (
                "yyyy-MM-dd 'at' HH:mm XXX",
                false,
                "2025-03-14 at 01:02 +05:30",
                "2025-03-14T01:02:00+05:30",
            ),
            (
                "yyyy-MM-dd HH:mmXXX",
                false,
                "2025-03-14 01:02Z",
                "2025-03-14T01:02:00Z",
            ),
            ("epoch-seconds", false, "1741917723", "2025-03-14T02:02:03Z"),
            (
                "epoch-millis",
                false,
                "1741917723450",
                "2025-03-14T02:02:03.450Z",
            ),
            // The date of a time.
            ("epoch-seconds", true, "1741917723", "2025-03-14"),
            ("epoch-millis", true, "1741917723450", "2025-03-14"),
            ("yyyy-MM-dd HH:mm", true, "2025-03-14 23:59", "2025-03-14"),
            (
                "yyyy-MM-dd HH:mmXXX",
                true,
                "2025-03-14 23:30-05:00",
                "2025-03-14",
            ),
            ("iso-date-time", true, "2025-03-14T02:02:03Z", "2025-03-14"),
            (
                "iso-date-time",
                true,
                "2025-03-14T23:30:00.123456-05:00",
                "2025-03-14",
            ),
            ("iso-date-time", true, "2025-03-14T02:02:03", "2025-03-14"),
        ] {
            let format = DateFormat::parse(pattern, date_only).unwrap();
            assert_eq!(format.convert(text).as_deref(), Some(iso), "{pattern}");
        }
    }

    #[test]
    fn text_in_another_form_is_not_guessed_at() {
        let us = DateFormat::parse("MM/dd/yyyy", true).unwrap();
        for text in [
            "03/14/25",
            "3/14/2025",
            "14/03/2025",
            "2025-03-14",
            "03/14/2025 ",
            "",
        ] {
            assert_eq!(us.convert(text), None, "{text}");
        }
        let seconds = DateFormat::parse("epoch-seconds", false).unwrap();
        assert_eq!(seconds.convert("1741917723.5"), None);
        let iso = DateFormat::parse("iso-date-time", true).unwrap();
        for text in ["2025-03-14", "2025-03-14T", "2025-02-30T00:00:00Z", "T", ""] {
            assert_eq!(iso.convert(text), None, "{text}");
        }
    }

    #[test]
    fn a_pattern_that_cannot_name_a_date_is_refused() {
        for (pattern, date_only, reason) in [
            ("MM/dd/yy", true, "`yy` is not a date field"),
            ("MM/dd", true, "must have a year"),
            ("MM/dd/yyyy", false, "must have an hour"),
            ("MM/dd/yyyy hh:mm", false, "`hh` with `a`"),
            ("yyyy-MM-dd HH", true, "must have an hour"),
            ("yyyy-MM-ddXXX", true, "must have an hour"),
            ("yyyy-MM-ddTHH:mm", false, "`T` is not a date field"),
            ("yyyy-MM-dd 'at", true, "never closed"),
            ("iso-date-time", false, "leave out the @format"),
        ] {
            let err = DateFormat::parse(pattern, date_only).unwrap_err();
            assert!(err.contains(reason), "{pattern}: {err}");
        }
    }
}
