//! Proleptic Gregorian arithmetic in wide integers, independent of timezone data.
//! Local seconds here are civil coordinates, never elapsed UTC durations.

pub(crate) fn days(year: i128, month: u8, day: u8) -> i128 {
    let year = year - i128::from(month <= 2);
    let era = year.div_euclid(400);
    let y = year - era * 400;
    let m = i128::from(month) + if month > 2 { -3 } else { 9 };
    era * 146097 + y * 365 + y / 4 - y / 100 + (153 * m + 2) / 5 + i128::from(day) - 1 - 719468
}

pub(crate) fn year_month(seconds: i64) -> (i128, u8) {
    let (year, month, _) = civil_date(seconds.div_euclid(86400));
    (year, month)
}

/// Gregorian day of month (1–31) for a civil day counted from 1970-01-01.
pub fn day_of_month(epoch_day: i64) -> u8 {
    civil_date(epoch_day).2
}

fn civil_date(epoch_day: i64) -> (i128, u8, u8) {
    let z = i128::from(epoch_day) + 719468;
    let era = z.div_euclid(146097);
    let day = z - era * 146097;
    let y = (day - day / 1460 + day / 36524 - day / 146096) / 365;
    let ordinal = day - (365 * y + y / 4 - y / 100);
    let month = (5 * ordinal + 2) / 153;
    (
        era * 400 + y + i128::from(month >= 10),
        (month + if month < 10 { 3 } else { -9 }) as u8,
        (ordinal - (153 * month + 2) / 5 + 1) as u8,
    )
}

/// Month index uses astronomical years (including year zero), with January zero
/// at index zero. i64 seconds/count inputs remain far inside i128 arithmetic.
pub(crate) fn month_start(index: i128) -> i128 {
    days(index.div_euclid(12), (index.rem_euclid(12) + 1) as u8, 1) * 86400
}
