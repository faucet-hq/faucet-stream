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

/// The fraction of a second with exactly `scale` digits (`0` to `7`), with its
/// leading dot; empty for scale `0`. Digits past the scale are zero already
/// (SQL Server stores no finer than its scale).
fn fraction(nanos: u32, scale: u8) -> String {
    let scale = usize::from(scale.min(7));
    if scale == 0 {
        return String::new();
    }
    format!(".{}", &format!("{nanos:09}")[..scale])
}

/// `TIME(scale)` as `HH:MM:SS[.f…]`.
pub fn format_time(t: NaiveTime, scale: u8) -> String {
    use chrono::Timelike;
    format!(
        "{}{}",
        t.format("%H:%M:%S"),
        fraction(t.nanosecond().min(999_999_999), scale)
    )
}

/// `DATETIME2(scale)` as `YYYY-MM-DDTHH:MM:SS[.f…]` (no zone: it has none).
pub fn format_datetime2(dt: NaiveDateTime, scale: u8) -> String {
    use chrono::Timelike;
    format!(
        "{}{}",
        dt.format("%Y-%m-%dT%H:%M:%S"),
        fraction(dt.nanosecond().min(999_999_999), scale)
    )
}

/// `DATETIMEOFFSET(scale)` as RFC 3339: `Z` for a zero offset, else `±HH:MM`.
pub fn format_offset_datetime(dt: chrono::DateTime<FixedOffset>, scale: u8) -> String {
    use chrono::Timelike;
    let offset = dt.offset().local_minus_utc();
    let zone = if offset == 0 {
        "Z".to_string()
    } else {
        let sign = if offset < 0 { '-' } else { '+' };
        let abs = offset.abs();
        format!("{sign}{:02}:{:02}", abs / 3600, (abs % 3600) / 60)
    };
    format!(
        "{}{}{zone}",
        dt.format("%Y-%m-%dT%H:%M:%S"),
        fraction(dt.nanosecond().min(999_999_999), scale)
    )
}

/// A stored cursor bookmark in the spelling an older release wrote (a chrono
/// fraction of 9 digits: `2024-02-22T02:00:00.123456700`) made acceptable to
/// SQL Server, which takes at most 7 fractional digits: digits past the seventh
/// are dropped when they are all zero (they always were), otherwise the text is
/// left as it is. Any other value is returned unchanged. The boundary
/// fingerprints of the old spelling do not match the new one once, so rows at
/// the boundary are read again (duplicates, never loss).
pub fn accept_old_bookmark_spelling(v: &Value) -> Value {
    let Value::String(s) = v else {
        return v.clone();
    };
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
            json!("x.0000000000"),
        ] {
            let expect = if unchanged == json!("x.0000000000") {
                json!("x.0000000")
            } else {
                unchanged.clone()
            };
            assert_eq!(accept_old_bookmark_spelling(&unchanged), expect);
        }
    }
}
