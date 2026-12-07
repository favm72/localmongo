//! Minimal UTC calendar arithmetic for date expressions (no external time crate needed).

use bson::DateTime;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DateParts {
    pub year: i64,
    pub month: u32,
    pub day: u32,
    pub hour: u32,
    pub minute: u32,
    pub second: u32,
    pub millis: u32,
    /// 1 = Sunday ... 7 = Saturday (MongoDB `$dayOfWeek`).
    pub day_of_week: u32,
    /// 1-based day of the year.
    pub day_of_year: u32,
}

pub fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}

pub fn days_from_civil(y: i64, m: u32, d: u32) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = (y - era * 400) as u64;
    let mp = (m + 9) % 12;
    let doy = (153 * mp as u64 + 2) / 5 + d as u64 - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe as i64 - 719_468
}

pub fn is_leap(y: i64) -> bool {
    (y % 4 == 0 && y % 100 != 0) || y % 400 == 0
}

pub fn days_in_month(y: i64, m: u32) -> u32 {
    match m {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        _ => {
            if is_leap(y) {
                29
            } else {
                28
            }
        }
    }
}

pub fn parts(millis: i64) -> DateParts {
    let days = millis.div_euclid(86_400_000);
    let ms = millis.rem_euclid(86_400_000) as u32;
    let (year, month, day) = civil_from_days(days);
    let day_of_year = (days - days_from_civil(year, 1, 1)) as u32 + 1;
    DateParts {
        year,
        month,
        day,
        hour: ms / 3_600_000,
        minute: (ms / 60_000) % 60,
        second: (ms / 1000) % 60,
        millis: ms % 1000,
        day_of_week: ((days + 4).rem_euclid(7)) as u32 + 1,
        day_of_year,
    }
}

pub fn from_parts(year: i64, month: u32, day: u32, hour: u32, minute: u32, second: u32, millis: u32) -> i64 {
    days_from_civil(year, month, day) * 86_400_000
        + hour as i64 * 3_600_000
        + minute as i64 * 60_000
        + second as i64 * 1000
        + millis as i64
}

/// Adds calendar months, clamping the day to the target month's length (Jan 31 + 1 month = Feb 28/29).
pub fn add_months(millis: i64, months: i64) -> i64 {
    let p = parts(millis);
    let total = p.year * 12 + (p.month as i64 - 1) + months;
    let (y, m) = (total.div_euclid(12), (total.rem_euclid(12) + 1) as u32);
    let d = p.day.min(days_in_month(y, m));
    from_parts(y, m, d, p.hour, p.minute, p.second, p.millis)
}

/// `$dateToString` formatting (UTC). Supports the common specifiers.
pub fn format(millis: i64, fmt: &str) -> String {
    let p = parts(millis);
    let mut out = String::new();
    let mut chars = fmt.chars();
    while let Some(c) = chars.next() {
        if c != '%' {
            out.push(c);
            continue;
        }
        match chars.next() {
            Some('Y') => out.push_str(&format!("{:04}", p.year)),
            Some('m') => out.push_str(&format!("{:02}", p.month)),
            Some('d') => out.push_str(&format!("{:02}", p.day)),
            Some('H') => out.push_str(&format!("{:02}", p.hour)),
            Some('M') => out.push_str(&format!("{:02}", p.minute)),
            Some('S') => out.push_str(&format!("{:02}", p.second)),
            Some('L') => out.push_str(&format!("{:03}", p.millis)),
            Some('j') => out.push_str(&format!("{:03}", p.day_of_year)),
            Some('w') => out.push_str(&p.day_of_week.to_string()),
            Some('u') => out.push_str(&(if p.day_of_week == 1 { 7 } else { p.day_of_week - 1 }).to_string()),
            Some('U') => out.push_str(&format!("{:02}", week_of_year(&p))),
            Some('z') => out.push_str("+0000"),
            Some('Z') => out.push('0'),
            Some('%') => out.push('%'),
            Some(other) => {
                out.push('%');
                out.push(other);
            }
            None => out.push('%'),
        }
    }
    out
}

/// `$week`: weeks start on Sunday; days before the first Sunday are week 0.
pub fn week_of_year(p: &DateParts) -> u32 {
    let yday0 = p.day_of_year - 1;
    let wday0 = p.day_of_week - 1;
    (yday0 + 7 - wday0) / 7
}

/// Parses ISO-8601 forms: `YYYY-MM-DD`, `YYYY-MM-DDTHH:MM[:SS[.fff]][Z|±HH:MM]`.
pub fn parse_iso(s: &str) -> Option<i64> {
    let s = s.trim();
    let num = |t: &str| t.parse::<i64>().ok();
    if s.len() < 10 {
        return None;
    }
    let (date, rest) = s.split_at(10);
    let mut dp = date.split('-');
    let y = num(dp.next()?)?;
    let m = num(dp.next()?)? as u32;
    let d = num(dp.next()?)? as u32;
    if !(1..=12).contains(&m) || d == 0 || d > days_in_month(y, m) {
        return None;
    }
    let (mut h, mut mi, mut sec, mut ms, mut offset_min) = (0u32, 0u32, 0u32, 0u32, 0i64);
    let rest = rest.strip_prefix(['T', ' ']).unwrap_or(rest);
    if !rest.is_empty() {
        let (time, tz) = match rest.find(['Z', 'z', '+', '-']) {
            Some(i) => rest.split_at(i),
            None => (rest, ""),
        };
        let (hms, frac) = time.split_once('.').unwrap_or((time, ""));
        let mut tp = hms.split(':');
        h = num(tp.next()?)? as u32;
        mi = tp.next().and_then(num).unwrap_or(0) as u32;
        sec = tp.next().and_then(num).unwrap_or(0) as u32;
        if !frac.is_empty() {
            let f3: String = frac.chars().chain("000".chars()).take(3).collect();
            ms = num(&f3)? as u32;
        }
        if let Some(sign) = tz.chars().next().filter(|c| *c == '+' || *c == '-') {
            let body = tz[1..].replace(':', "");
            let hh = num(body.get(0..2)?)?;
            let mm = body.get(2..4).and_then(num).unwrap_or(0);
            offset_min = (hh * 60 + mm) * if sign == '+' { 1 } else { -1 };
        }
    }
    Some(from_parts(y, m, d, h, mi, sec, ms) - offset_min * 60_000)
}

pub fn now_millis() -> i64 {
    DateTime::now().timestamp_millis()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips_civil_dates() {
        for days in [-1_000_000i64, -1, 0, 1, 19_000, 1_000_000] {
            let (y, m, d) = civil_from_days(days);
            assert_eq!(days_from_civil(y, m, d), days);
        }
    }

    #[test]
    fn parts_and_format() {
        let ms = parse_iso("2024-02-29T13:45:30.123Z").unwrap();
        let p = parts(ms);
        assert_eq!((p.year, p.month, p.day, p.hour, p.minute, p.second, p.millis), (2024, 2, 29, 13, 45, 30, 123));
        assert_eq!(p.day_of_week, 5); // Thursday
        assert_eq!(format(ms, "%Y-%m-%d %H:%M:%S.%L"), "2024-02-29 13:45:30.123");
        assert_eq!(parse_iso("1970-01-01T01:00:00+01:00"), Some(0));
        assert_eq!(add_months(parse_iso("2024-01-31").unwrap(), 1), parse_iso("2024-02-29").unwrap());
    }
}
