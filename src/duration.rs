//! Duration strings such as `500ms`, `5m`, `1h30m` or `1.5s`, read the way Pingap reads
//! them (Pingap 0.17.0, `pingap-util` `parse_duration`), so a value that Pingap accepts in
//! its config or etcd URL is accepted here too, and one it rejects is rejected.
//!
//! A duration is one or more `<number>[.<fraction>]<unit>` items, with optional whitespace
//! between and inside them; a bare `0` is zero. Units: `ns`, `us`/`µs`, `ms`, `s`, `m`,
//! `h`, `d`, `w`, `M` (30.44 days), `y` (365.25 days), and their long forms (see [`unit`]).
//! A fraction must come out as whole nanoseconds (whole seconds for hours and longer).

use std::fmt;
use std::time::Duration;

const NANOS_PER_SEC: u128 = 1_000_000_000;

/// Why a duration string was rejected.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Error(String);

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Error {}

fn err<T>(msg: impl Into<String>) -> Result<T, Error> {
    Err(Error(msg.into()))
}

/// The length of a unit in nanoseconds, and the step its fraction must be a whole number
/// of (nanoseconds up to minutes, seconds from hours on, as in Pingap). `None`: unknown.
fn unit(name: &str) -> Option<(u128, u128)> {
    const S: u128 = NANOS_PER_SEC;
    Some(match name {
        "nanos" | "nsec" | "ns" => (1, 0),
        "usec" | "us" | "µs" => (1_000, 1),
        "millis" | "msec" | "ms" => (1_000_000, 1),
        "seconds" | "second" | "secs" | "sec" | "s" => (S, 1),
        "minutes" | "minute" | "min" | "mins" | "m" => (60 * S, 1),
        "hours" | "hour" | "hr" | "hrs" | "h" => (3_600 * S, S),
        "days" | "day" | "d" => (86_400 * S, S),
        "weeks" | "week" | "wk" | "wks" | "w" => (604_800 * S, S),
        "months" | "month" | "M" => (2_630_016 * S, S),
        "years" | "year" | "yr" | "yrs" | "y" => (31_557_600 * S, S),
        _ => return None,
    })
}

fn is_unit_char(c: char) -> bool {
    c.is_ascii_alphabetic() || c == 'µ'
}

/// Parses a duration string; see the module docs for the syntax.
pub fn parse(s: &str) -> Result<Duration, Error> {
    if s == "0" {
        return Ok(Duration::ZERO);
    }
    let mut rest = s.trim_start();
    if rest.is_empty() {
        return err("value was empty");
    }
    let mut total: u128 = 0;
    while !rest.is_empty() {
        let digits = rest
            .find(|c: char| !c.is_ascii_digit())
            .unwrap_or(rest.len());
        if digits == 0 {
            return err(format!("expected a number at {:?}", rest));
        }
        let whole: u128 = rest[..digits]
            .parse()
            .map_err(|_| Error("number is too large".into()))?;
        rest = &rest[digits..];
        let mut fraction = None;
        if let Some(after) = rest.strip_prefix('.') {
            let n = after
                .find(|c: char| !c.is_ascii_digit())
                .unwrap_or(after.len());
            if n == 0 {
                return err(format!("expected digits after the point in {s:?}"));
            }
            fraction = Some(&after[..n]);
            rest = &after[n..];
        }
        rest = rest.trim_start();
        let n = rest.find(|c: char| !is_unit_char(c)).unwrap_or(rest.len());
        let name = &rest[..n];
        rest = &rest[n..];
        if rest.starts_with(|c: char| !c.is_whitespace() && !c.is_ascii_digit()) {
            return err(format!("invalid character in {s:?}"));
        }
        rest = rest.trim_start();
        let shown = || fraction.map_or(whole.to_string(), |f| format!("{whole}.{f}"));
        let Some((len, step)) = unit(name) else {
            return if name.is_empty() {
                err(format!(
                    "time unit needed, for example {}s or {}ms",
                    shown(),
                    shown()
                ))
            } else {
                err(format!(
                    "unknown time unit {name:?}, supported units: ns, us/µs, ms, s, m, h, d, w, M, y (and long forms)"
                ))
            };
        };
        let mut nanos = whole.checked_mul(len).ok_or_else(too_large)?;
        if fraction.is_some() && step == 0 {
            return Err(too_fine());
        }
        if let Some(f) = fraction
            .map(|f| f.trim_end_matches('0'))
            .filter(|f| !f.is_empty())
        {
            let scale = u32::try_from(f.len())
                .ok()
                .and_then(|n| 10u128.checked_pow(n))
                .ok_or_else(too_fine)?;
            let num: u128 = f.parse().map_err(|_| too_fine())?;
            let part = num.checked_mul(len).ok_or_else(too_large)?;
            if part % scale != 0 || (part / scale) % step != 0 {
                return Err(too_fine());
            }
            nanos = nanos.checked_add(part / scale).ok_or_else(too_large)?;
        }
        total = total.checked_add(nanos).ok_or_else(too_large)?;
    }
    let secs = u64::try_from(total / NANOS_PER_SEC).map_err(|_| too_large())?;
    Ok(Duration::new(secs, (total % NANOS_PER_SEC) as u32))
}

fn too_large() -> Error {
    Error("number is too large".into())
}

fn too_fine() -> Error {
    Error(
        "the fraction is finer than the unit allows (below 1ns, or below 1s for hours and longer)"
            .into(),
    )
}

/// Formats a duration like `1m 30s 500ms` (zero: `0s`).
pub fn format(d: Duration) -> String {
    let mut secs = d.as_secs();
    let nanos = d.subsec_nanos();
    let mut parts = Vec::new();
    for (n, name) in [(86_400, "d"), (3_600, "h"), (60, "m"), (1, "s")] {
        if secs >= n {
            parts.push(format!("{}{name}", secs / n));
            secs %= n;
        }
    }
    for (n, name) in [(1_000_000, "ms"), (1_000, "us"), (1, "ns")] {
        let v = nanos / n % 1_000;
        if v > 0 {
            parts.push(format!("{v}{name}"));
        }
    }
    if parts.is_empty() {
        "0s".into()
    } else {
        parts.join(" ")
    }
}

/// `#[serde(with = "crate::duration::serde")]` for `Duration` fields, and
/// `#[serde(default, with = "crate::duration::serde::option")]` for `Option<Duration>`.
pub mod serde {
    use serde::{Deserialize, Deserializer, de::Error as _};
    use std::time::Duration;

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Duration, D::Error> {
        let s = String::deserialize(d)?;
        super::parse(&s).map_err(|e| D::Error::custom(format!("{s:?}: {e}")))
    }

    pub mod option {
        use serde::{Deserialize, Deserializer, de::Error as _};
        use std::time::Duration;

        pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Duration>, D::Error> {
            Option::<String>::deserialize(d)?
                .map(|s| {
                    super::super::parse(&s).map_err(|e| D::Error::custom(format!("{s:?}: {e}")))
                })
                .transpose()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ms(n: u64) -> Duration {
        Duration::from_millis(n)
    }

    #[test]
    fn parses_what_pingap_parses() {
        let s = |n| Duration::from_secs(n);
        for (input, want) in [
            ("0", Duration::ZERO),
            ("0s", Duration::ZERO),
            ("500ms", ms(500)),
            ("5m", s(300)),
            ("1h30m", s(5_400)),
            ("1h 30m", s(5_400)),
            ("2s500ms", ms(2_500)),
            ("1.5s", ms(1_500)),
            ("1.50s", ms(1_500)),
            ("0.5h", s(1_800)),
            ("5 m", s(300)),
            ("  10sec ", s(10)),
            ("3mins", s(180)),
            ("2hours", s(7_200)),
            ("1d", s(86_400)),
            ("7days", s(604_800)),
            ("1week", s(604_800)),
            ("1M", s(2_630_016)),
            ("1month", s(2_630_016)),
            ("1y", s(31_557_600)),
            ("100us", Duration::from_micros(100)),
            ("100µs", Duration::from_micros(100)),
            ("15ns", Duration::from_nanos(15)),
            ("1.000000001s", Duration::new(1, 1)),
        ] {
            assert_eq!(parse(input), Ok(want), "{input:?}");
        }
    }

    #[test]
    fn rejects_what_pingap_rejects() {
        for input in [
            "",
            " ",
            "s",
            "10",
            "1.5",
            "10S",
            "1H",
            "1x",
            "-1s",
            "1s-",
            "1,5s",
            "1.s",
            ".5s",
            "1.5ns",
            "1.0ns",
            "1.0000000001s",
            "1.0001h",
            "99999999999999999999999y",
        ] {
            assert!(
                parse(input).is_err(),
                "{input:?} parsed as {:?}",
                parse(input)
            );
        }
        assert_eq!(
            parse("10").unwrap_err().to_string(),
            "time unit needed, for example 10s or 10ms"
        );
    }

    #[test]
    fn formats_largest_units_first() {
        assert_eq!(format(Duration::ZERO), "0s");
        assert_eq!(format(ms(90_500)), "1m 30s 500ms");
        assert_eq!(format(Duration::from_secs(90_061)), "1d 1h 1m 1s");
        assert_eq!(format(Duration::new(0, 1_001_001)), "1ms 1us 1ns");
        for d in [ms(1), ms(90_500), Duration::new(3_725, 7)] {
            assert_eq!(parse(&format(d)), Ok(d), "{d:?}");
        }
    }
}
