//! `@format`: dates an API writes in a form other than ISO 8601.

use chrono::{DateTime, FixedOffset, NaiveDate, NaiveDateTime, SecondsFormat, Utc};

/// How a value's text becomes an `xsd:date` or `xsd:dateTime`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum DateFormat {
    EpochSeconds,
    EpochMillis,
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
    /// `with_time` for an `xsd:dateTime`.
    pub fn parse(pattern: &str, with_time: bool) -> Result<Self, String> {
        match pattern {
            "epoch-seconds" | "epoch-millis" if !with_time => {
                return Err(format!("`{pattern}` is an instant: use xsd:dateTime"))
            }
            "epoch-seconds" => return Ok(Self::EpochSeconds),
            "epoch-millis" => return Ok(Self::EpochMillis),
            _ => {}
        }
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
        if with_time && !(hour && has(&["mm"])) {
            return Err(format!(
                "`{pattern}` must have an hour (`HH`, or `hh` with `a`) and minutes for xsd:dateTime"
            ));
        }
        if !with_time && fields.iter().any(|f| !"yMd".contains(&f[..1])) {
            return Err(format!("`{pattern}` has a time: use xsd:dateTime"));
        }
        Ok(Self::Pattern {
            chrono,
            with_time,
            with_offset: has(&["XXX"]),
        })
    }

    /// `text` in ISO 8601, or `None` when it is not written in this format.
    pub fn convert(&self, text: &str) -> Option<String> {
        match self {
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
        for (pattern, with_time, text, iso) in [
            ("MM/dd/yyyy", false, "03/14/2025", "2025-03-14"),
            ("d MMM yyyy", false, "4 Mar 2025", "2025-03-04"),
            ("yyyyMMdd", false, "20250314", "2025-03-14"),
            (
                "MM/dd/yyyy hh:mm a",
                true,
                "03/14/2025 02:05 PM",
                "2025-03-14T14:05:00",
            ),
            (
                "yyyy-MM-dd HH:mm:ss.SSS",
                true,
                "2025-03-14 01:02:03.450",
                "2025-03-14T01:02:03.450",
            ),
            (
                "yyyy-MM-dd 'at' HH:mm XXX",
                true,
                "2025-03-14 at 01:02 +05:30",
                "2025-03-14T01:02:00+05:30",
            ),
            (
                "yyyy-MM-dd HH:mmXXX",
                true,
                "2025-03-14 01:02Z",
                "2025-03-14T01:02:00Z",
            ),
            ("epoch-seconds", true, "1741917723", "2025-03-14T02:02:03Z"),
            (
                "epoch-millis",
                true,
                "1741917723450",
                "2025-03-14T02:02:03.450Z",
            ),
        ] {
            let format = DateFormat::parse(pattern, with_time).unwrap();
            assert_eq!(format.convert(text).as_deref(), Some(iso), "{pattern}");
        }
    }

    #[test]
    fn text_in_another_form_is_not_guessed_at() {
        let us = DateFormat::parse("MM/dd/yyyy", false).unwrap();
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
        let seconds = DateFormat::parse("epoch-seconds", true).unwrap();
        assert_eq!(seconds.convert("1741917723.5"), None);
    }

    #[test]
    fn a_pattern_that_cannot_name_a_date_is_refused() {
        for (pattern, with_time, reason) in [
            ("MM/dd/yy", false, "`yy` is not a date field"),
            ("MM/dd", false, "must have a year"),
            ("MM/dd/yyyy", true, "must have an hour"),
            ("MM/dd/yyyy hh:mm", true, "`hh` with `a`"),
            ("yyyy-MM-dd HH:mm", false, "use xsd:dateTime"),
            ("yyyy-MM-ddTHH:mm", true, "`T` is not a date field"),
            ("yyyy-MM-dd 'at", false, "never closed"),
            ("epoch-millis", false, "use xsd:dateTime"),
        ] {
            let err = DateFormat::parse(pattern, with_time).unwrap_err();
            assert!(err.contains(reason), "{pattern}: {err}");
        }
    }
}
