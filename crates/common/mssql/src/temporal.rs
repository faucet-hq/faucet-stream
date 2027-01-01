//! The one decoder for SQL Server temporal columns, shared by the query and
//! CDC sources so a snapshot and its change stream spell a value alike.

use chrono::{FixedOffset, NaiveDate, NaiveDateTime, NaiveTime};
use faucet_core::FaucetError;
use serde_json::Value;
use tiberius::{ColumnData, Row};

/// Decode the temporal cell `data` at `idx` of `row`: `DATE` as
/// `YYYY-MM-DD`; `TIME`, `DATETIME2` and `DATETIMEOFFSET` with exactly the
/// column's scale in fraction digits (`0` to `7`, read from the value's own
/// metadata, so `datetime2(3)` always shows three) and `DATETIMEOFFSET` with
/// `Z` for UTC; `DATETIME` / `SMALLDATETIME` with whole milliseconds
/// ([`format_legacy_datetime`]). SQL `NULL` is `null`. `label` starts the
/// error text (`"MSSQL"`, `"mssql-cdc"`). A non-temporal `data` is an error.
pub fn decode_temporal(
    row: &Row,
    idx: usize,
    data: &ColumnData<'_>,
    label: &str,
) -> Result<Value, FaucetError> {
    let conv = |e: tiberius::error::Error| {
        FaucetError::Source(format!("{label} column {idx} temporal decode failed: {e}"))
    };
    let value = match data {
        ColumnData::Date(_) => row
            .try_get::<NaiveDate, _>(idx)
            .map_err(conv)?
            .map(|d| Value::String(d.to_string())),
        ColumnData::Time(meta) => {
            let scale = meta.map_or(7, |t| t.scale());
            row.try_get::<NaiveTime, _>(idx)
                .map_err(conv)?
                .map(|t| Value::String(format_time(t, scale)))
        }
        ColumnData::DateTime(_) | ColumnData::SmallDateTime(_) => row
            .try_get::<NaiveDateTime, _>(idx)
            .map_err(conv)?
            .map(|dt| Value::String(format_legacy_datetime(dt))),
        ColumnData::DateTime2(meta) => {
            let scale = meta.map_or(7, |d| d.time().scale());
            row.try_get::<NaiveDateTime, _>(idx)
                .map_err(conv)?
                .map(|dt| Value::String(format_datetime2(dt, scale)))
        }
        ColumnData::DateTimeOffset(meta) => {
            let scale = meta.map_or(7, |d| d.datetime2().time().scale());
            row.try_get::<chrono::DateTime<FixedOffset>, _>(idx)
                .map_err(conv)?
                .map(|dt| Value::String(format_offset_datetime(dt, scale)))
        }
        _ => {
            return Err(FaucetError::Source(format!(
                "{label} column {idx} is not a temporal column"
            )));
        }
    };
    Ok(value.unwrap_or(Value::Null))
}

/// Append the fraction of a second with exactly `scale` digits (`0` to `7`),
/// with its leading dot; nothing for scale `0`. Digits past the scale are zero
/// already (SQL Server stores no finer than its scale).
fn push_fraction(out: &mut String, nanos: u32, scale: u8) {
    use std::fmt::Write;
    let scale = u32::from(scale.min(7));
    if scale == 0 {
        return;
    }
    let digits = nanos / 10u32.pow(9 - scale);
    // Writing to a `String` cannot fail.
    let _ = write!(out, ".{digits:0w$}", w = scale as usize);
}

/// Append `HH:MM:SS`.
fn push_time(out: &mut String, t: NaiveTime) {
    use chrono::Timelike;
    use std::fmt::Write;
    let _ = write!(out, "{:02}:{:02}:{:02}", t.hour(), t.minute(), t.second());
}

/// Append `YYYY-MM-DDTHH:MM:SS`.
fn push_datetime(out: &mut String, dt: NaiveDateTime) {
    use chrono::Datelike;
    use std::fmt::Write;
    let _ = write!(out, "{:04}-{:02}-{:02}T", dt.year(), dt.month(), dt.day());
    push_time(out, dt.time());
}

/// `TIME(scale)` as `HH:MM:SS[.f…]`.
pub fn format_time(t: NaiveTime, scale: u8) -> String {
    use chrono::Timelike;
    let mut out = String::with_capacity(16);
    push_time(&mut out, t);
    push_fraction(&mut out, t.nanosecond().min(999_999_999), scale);
    out
}

/// `DATETIME2(scale)` as `YYYY-MM-DDTHH:MM:SS[.f…]` (no zone: it has none).
pub fn format_datetime2(dt: NaiveDateTime, scale: u8) -> String {
    use chrono::Timelike;
    let mut out = String::with_capacity(28);
    push_datetime(&mut out, dt);
    push_fraction(&mut out, dt.nanosecond().min(999_999_999), scale);
    out
}

/// `DATETIMEOFFSET(scale)` as RFC 3339: `Z` for a zero offset, else `±HH:MM`.
pub fn format_offset_datetime(dt: chrono::DateTime<FixedOffset>, scale: u8) -> String {
    use chrono::Timelike;
    use std::fmt::Write;
    let mut out = String::with_capacity(34);
    push_datetime(&mut out, dt.naive_local());
    push_fraction(&mut out, dt.nanosecond().min(999_999_999), scale);
    let offset = dt.offset().local_minus_utc();
    if offset == 0 {
        out.push('Z');
    } else {
        let sign = if offset < 0 { '-' } else { '+' };
        let abs = offset.abs();
        let _ = write!(out, "{sign}{:02}:{:02}", abs / 3600, (abs % 3600) / 60);
    }
    out
}

/// Whether `s` reads as the start of a temporal value an older release wrote:
/// `YYYY-MM-DD[T ]HH:MM:SS.` or `HH:MM:SS.` followed by digits. Anything else
/// (a varchar, a decimal rendered as text) is not ours to rewrite.
fn is_temporal_text(s: &str) -> bool {
    let b = s.as_bytes();
    let digits =
        |r: std::ops::Range<usize>| b.get(r).is_some_and(|x| x.iter().all(u8::is_ascii_digit));
    let time_at = |i: usize| {
        digits(i..i + 2)
            && b.get(i + 2) == Some(&b':')
            && digits(i + 3..i + 5)
            && b.get(i + 5) == Some(&b':')
            && digits(i + 6..i + 8)
            && b.get(i + 8) == Some(&b'.')
    };
    if time_at(0) {
        return true;
    }
    digits(0..4)
        && b.get(4) == Some(&b'-')
        && digits(5..7)
        && b.get(7) == Some(&b'-')
        && digits(8..10)
        && matches!(b.get(10), Some(b'T' | b' '))
        && time_at(11)
}

/// A stored cursor bookmark in the spelling an older release wrote (a chrono
/// fraction of 9 digits: `2024-02-22T02:00:00.123456700`) made acceptable to
/// SQL Server, which takes at most 7 fractional digits: digits past the seventh
/// are dropped when they are all zero (they always were), otherwise the text is
/// left as it is. Only text that reads as a date-time or time is touched; any
/// other value (a varchar, a decimal rendered as text) is returned unchanged. The boundary
/// fingerprints of the old spelling do not match the new one once, so rows at
/// the boundary are read again (duplicates, never loss).
pub fn accept_old_bookmark_spelling(v: &Value) -> Value {
    let Value::String(s) = v else {
        return v.clone();
    };
    if !is_temporal_text(s) {
        return v.clone();
    }
    let Some(dot) = s.find('.') else {
        return v.clone();
    };
    let frac_len = s[dot + 1..].bytes().take_while(u8::is_ascii_digit).count();
    if frac_len <= 7 {
        return v.clone();
    }
    let extra = &s[dot + 1 + 7..dot + 1 + frac_len];
    if !extra.bytes().all(|b| b == b'0') {
        return v.clone();
    }
    Value::String(format!("{}{}", &s[..dot + 1 + 7], &s[dot + 1 + frac_len..]))
}

/// Render a `DATETIME` / `SMALLDATETIME` value with millisecond precision, as
/// SQL Server itself displays it.
///
/// `DATETIME` stores 1/300-second ticks, which decode to nine-digit fractions
/// such as `.003333333`; SQL Server refuses to convert that string back to
/// `DATETIME`. The fraction is rounded to the nearest millisecond — never
/// past `.997`, the last tick of a second.
pub fn format_legacy_datetime(dt: NaiveDateTime) -> String {
    let ms = ((dt.and_utc().timestamp_subsec_nanos() + 500_000) / 1_000_000).min(999);
    format!("{}.{ms:03}", dt.format("%Y-%m-%dT%H:%M:%S"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    fn at(ns: u32) -> NaiveDateTime {
        NaiveDate::from_ymd_opt(2026, 3, 4)
            .unwrap()
            .and_hms_nano_opt(10, 0, 0, ns)
            .unwrap()
    }

    #[test]
    fn legacy_datetimes_render_whole_milliseconds() {
        assert_eq!(
            format_legacy_datetime(at(3_333_333)),
            "2026-03-04T10:00:00.003"
        );
        assert_eq!(
            format_legacy_datetime(at(6_666_667)),
            "2026-03-04T10:00:00.007"
        );
        assert_eq!(format_legacy_datetime(at(0)), "2026-03-04T10:00:00.000");
        assert_eq!(
            format_legacy_datetime(at(996_666_667)),
            "2026-03-04T10:00:00.997"
        );
        assert_eq!(
            format_legacy_datetime(at(999_900_000)),
            "2026-03-04T10:00:00.999"
        );
    }

    #[test]
    fn fractions_have_exactly_the_scale_digits() {
        let t = NaiveTime::from_hms_nano_opt(10, 11, 12, 123_456_700).unwrap();
        let expect = [
            "10:11:12",
            "10:11:12.1",
            "10:11:12.12",
            "10:11:12.123",
            "10:11:12.1234",
            "10:11:12.12345",
            "10:11:12.123456",
            "10:11:12.1234567",
        ];
        for (scale, want) in expect.iter().enumerate() {
            assert_eq!(format_time(t, scale as u8), *want, "scale {scale}");
        }
        // trailing zeros are kept: the width is the column's, not the value's
        let whole = NaiveTime::from_hms_opt(0, 0, 0).unwrap();
        assert_eq!(format_time(whole, 3), "00:00:00.000");
        assert_eq!(format_time(whole, 7), "00:00:00.0000000");
        assert_eq!(format_time(whole, 0), "00:00:00");
    }

    #[test]
    fn datetime2_and_offsets_render_fixed_widths_with_z_for_utc() {
        let dt = at(500_000_000);
        assert_eq!(format_datetime2(dt, 1), "2026-03-04T10:00:00.5");
        assert_eq!(format_datetime2(dt, 7), "2026-03-04T10:00:00.5000000");
        assert_eq!(format_datetime2(dt, 0), "2026-03-04T10:00:00");
        let utc = FixedOffset::east_opt(0).unwrap().from_utc_datetime(&dt);
        assert_eq!(format_offset_datetime(utc, 3), "2026-03-04T10:00:00.500Z");
        let plus = FixedOffset::east_opt(5 * 3600 + 30 * 60)
            .unwrap()
            .from_local_datetime(&dt)
            .unwrap();
        assert_eq!(format_offset_datetime(plus, 0), "2026-03-04T10:00:00+05:30");
        let minus = FixedOffset::west_opt(8 * 3600)
            .unwrap()
            .from_local_datetime(&dt)
            .unwrap();
        assert_eq!(
            format_offset_datetime(minus, 2),
            "2026-03-04T10:00:00.50-08:00"
        );
        // midnight and the last tick of the day
        let midnight = NaiveDate::from_ymd_opt(2026, 1, 1)
            .unwrap()
            .and_hms_opt(0, 0, 0)
            .unwrap();
        assert_eq!(format_datetime2(midnight, 0), "2026-01-01T00:00:00");
        let last = NaiveDate::from_ymd_opt(2026, 1, 1)
            .unwrap()
            .and_hms_nano_opt(23, 59, 59, 999_999_900)
            .unwrap();
        assert_eq!(format_datetime2(last, 7), "2026-01-01T23:59:59.9999999");
        // a leap-second nanosecond field (chrono encodes 60 s as 1e9+) is clamped, not overflowed
        let leap = NaiveDate::from_ymd_opt(2016, 12, 31)
            .unwrap()
            .and_hms_nano_opt(23, 59, 59, 1_500_000_000)
            .unwrap();
        assert_eq!(format_datetime2(leap, 7), "2016-12-31T23:59:59.9999999");
    }

    #[test]
    fn an_old_nine_digit_bookmark_is_accepted_and_nothing_else_is_touched() {
        use serde_json::json;
        assert_eq!(
            accept_old_bookmark_spelling(&json!("2024-02-22T02:00:00.123456700")),
            json!("2024-02-22T02:00:00.1234567")
        );
        assert_eq!(
            accept_old_bookmark_spelling(&json!("2024-02-22T02:00:00.123456700+00:00")),
            json!("2024-02-22T02:00:00.1234567+00:00")
        );
        assert_eq!(
            accept_old_bookmark_spelling(&json!("10:11:12.500000000")),
            json!("10:11:12.5000000")
        );
        // a real 8th digit is not ours to drop
        assert_eq!(
            accept_old_bookmark_spelling(&json!("2024-02-22T02:00:00.123456789")),
            json!("2024-02-22T02:00:00.123456789")
        );
        for unchanged in [
            json!(5),
            json!("2024-02-22"),
            json!("2024-02-22T02:00:00"),
            json!("2024-02-22T02:00:00.5"),
        ] {
            let expect = if unchanged == json!("x.0000000000") {
                json!("x.0000000")
            } else {
                unchanged.clone()
            };
            assert_eq!(accept_old_bookmark_spelling(&unchanged), expect);
        }
    }

    /// P11: the single-buffer renderers equal the chrono-based ones they replaced.
    #[test]
    fn the_formatters_match_the_chrono_rendering_for_every_scale() {
        use chrono::Timelike;
        let old_fraction = |nanos: u32, scale: u8| -> String {
            let scale = usize::from(scale.min(7));
            if scale == 0 {
                String::new()
            } else {
                format!(".{}", &format!("{nanos:09}")[..scale])
            }
        };
        for (y, mo, d, h, mi, sec, ns) in [
            (2026, 3, 4, 10, 11, 12, 123_456_700u32),
            (1, 1, 1, 0, 0, 0, 0),
            (9999, 12, 31, 23, 59, 59, 999_999_900),
        ] {
            let dt = NaiveDate::from_ymd_opt(y, mo, d)
                .unwrap()
                .and_hms_nano_opt(h, mi, sec, ns)
                .unwrap();
            for scale in 0..=7u8 {
                let frac = old_fraction(dt.nanosecond().min(999_999_999), scale);
                assert_eq!(
                    format_datetime2(dt, scale),
                    format!("{}{frac}", dt.format("%Y-%m-%dT%H:%M:%S"))
                );
                assert_eq!(
                    format_time(dt.time(), scale),
                    format!("{}{frac}", dt.time().format("%H:%M:%S"))
                );
                for off in [0, 19_800, -28_800] {
                    let z = FixedOffset::east_opt(off)
                        .unwrap()
                        .from_local_datetime(&dt)
                        .unwrap();
                    let zone = if off == 0 {
                        "Z".to_string()
                    } else {
                        let a: i32 = off.abs();
                        format!(
                            "{}{:02}:{:02}",
                            if off < 0 { '-' } else { '+' },
                            a / 3600,
                            (a % 3600) / 60
                        )
                    };
                    assert_eq!(
                        format_offset_datetime(z, scale),
                        format!("{}{frac}{zone}", dt.format("%Y-%m-%dT%H:%M:%S"))
                    );
                }
            }
        }
    }
}
