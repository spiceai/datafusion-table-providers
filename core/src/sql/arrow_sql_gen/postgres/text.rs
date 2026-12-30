//! The text `PostgreSQL` writes for a value of a type that has no Arrow counterpart, read from
//! the binary format the value arrives in.
//!
//! The text is that of the type's output function, which `psql` shows, `format('%s', v)`
//! returns, and logical replication sends. `v::text` differs for `inet` only: it adds the
//! netmask to a host address. A server's settings for output do not apply: dates and times are
//! in the ISO `DateStyle`, and a float has all its digits whatever `extra_float_digits` is.

use std::fmt::Write;
use std::net::Ipv4Addr;
use std::str::FromStr;

use bigdecimal::BigDecimal;
use tokio_postgres::types::{FromSql, Kind, Type};

use super::decode_numeric_wire;

type BoxError = Box<dyn std::error::Error + Sync + Send>;
type Result<T, E = BoxError> = std::result::Result<T, E>;

/// A value as the text `PostgreSQL` writes for it.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct PgText(String);

impl AsRef<str> for PgText {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl<'a> FromSql<'a> for PgText {
    fn from_sql(ty: &Type, raw: &'a [u8]) -> Result<Self> {
        Reader(raw).read_all(|raw| render(ty, raw)).map(Self)
    }

    fn accepts(ty: &Type) -> bool {
        is_character_type(ty) || is_rendered_type(ty)
    }
}

/// Whether the value arrives as its text already.
fn is_character_type(ty: &Type) -> bool {
    matches!(
        *ty,
        Type::TEXT | Type::VARCHAR | Type::BPCHAR | Type::NAME | Type::XML | Type::JSON
    ) || ty.name() == "citext"
}

/// Whether a column of the type is read as text because Arrow has no type for it.
pub(super) fn is_rendered_type(ty: &Type) -> bool {
    match ty.kind() {
        Kind::Range(element) | Kind::Multirange(element) => is_range_element(element),
        _ => {
            matches!(
                *ty,
                Type::XML
                    | Type::JSONB
                    | Type::UUID
                    | Type::INET
                    | Type::CIDR
                    | Type::MACADDR
                    | Type::MACADDR8
                    | Type::BIT
                    | Type::VARBIT
                    | Type::BOX
                    | Type::CIRCLE
                    | Type::LINE
                    | Type::LSEG
                    | Type::PATH
                    | Type::POLYGON
                    | Type::PG_LSN
                    | Type::TIMETZ
                    | Type::TS_VECTOR
                    | Type::TSQUERY
            ) || ty.name() == "citext"
        }
    }
}

fn is_range_element(ty: &Type) -> bool {
    matches!(
        *ty,
        Type::INT4 | Type::INT8 | Type::NUMERIC | Type::DATE | Type::TIMESTAMP | Type::TIMESTAMPTZ
    )
}

/// Whether `ty` is an array whose elements are read as text.
pub(super) fn is_text_array(ty: &Type) -> bool {
    matches!(ty.kind(), Kind::Array(element) if PgText::accepts(element))
}

/// Reads big-endian values off the front of a wire value.
struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn bytes(&mut self, len: usize) -> Result<&'a [u8]> {
        if self.0.len() < len {
            return Err("the value on the wire ends early".into());
        }
        let (head, tail) = self.0.split_at(len);
        self.0 = tail;
        Ok(head)
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N]> {
        Ok(self.bytes(N)?.try_into()?)
    }

    fn u8(&mut self) -> Result<u8> {
        Ok(u8::from_be_bytes(self.array()?))
    }

    fn u16(&mut self) -> Result<u16> {
        Ok(u16::from_be_bytes(self.array()?))
    }

    fn i32(&mut self) -> Result<i32> {
        Ok(i32::from_be_bytes(self.array()?))
    }

    fn i64(&mut self) -> Result<i64> {
        Ok(i64::from_be_bytes(self.array()?))
    }

    fn f64(&mut self) -> Result<f64> {
        Ok(f64::from_be_bytes(self.array()?))
    }

    fn len(&mut self) -> Result<usize> {
        Ok(usize::try_from(self.i32()?)?)
    }

    /// What `read` makes of the bytes left, all of which it must read.
    fn read_all<T>(mut self, read: impl FnOnce(&mut Self) -> Result<T>) -> Result<T> {
        let value = read(&mut self)?;
        match self.0.len() {
            0 => Ok(value),
            left => Err(format!("{left} bytes follow the value on the wire").into()),
        }
    }

    /// A value preceded by its length.
    fn sized<T>(&mut self, read: impl FnOnce(&mut Self) -> Result<T>) -> Result<T> {
        let len = self.len()?;
        Reader(self.bytes(len)?).read_all(read)
    }

    fn rest(&mut self) -> &'a [u8] {
        std::mem::take(&mut self.0)
    }

    /// Text that ends with a zero byte.
    fn c_str(&mut self) -> Result<&'a str> {
        let len = self
            .0
            .iter()
            .position(|byte| *byte == 0)
            .ok_or("the text on the wire has no end")?;
        let text = std::str::from_utf8(self.bytes(len)?)?;
        self.u8()?;
        Ok(text)
    }
}

fn render(ty: &Type, raw: &mut Reader) -> Result<String> {
    if is_character_type(ty) {
        return Ok(std::str::from_utf8(raw.rest())?.to_string());
    }
    match ty.kind() {
        Kind::Range(element) => return range(element, raw),
        Kind::Multirange(element) => {
            let count = raw.len()?;
            let ranges = (0..count)
                .map(|_| raw.sized(|raw| range(element, raw)))
                .collect::<Result<Vec<_>>>()?;
            return Ok(format!("{{{}}}", ranges.join(",")));
        }
        _ => {}
    }
    match *ty {
        Type::JSONB => {
            if raw.u8()? != 1 {
                return Err("unsupported JSONB encoding version".into());
            }
            Ok(std::str::from_utf8(raw.rest())?.to_string())
        }
        Type::UUID => Ok(uuid::Uuid::from_bytes(raw.array()?).to_string()),
        Type::INET | Type::CIDR => network(*ty == Type::CIDR, raw),
        Type::MACADDR | Type::MACADDR8 => {
            let len = if *ty == Type::MACADDR { 6 } else { 8 };
            let octets = raw.bytes(len)?.iter().map(|octet| format!("{octet:02x}"));
            Ok(octets.collect::<Vec<_>>().join(":"))
        }
        Type::BIT | Type::VARBIT => {
            let bits = raw.len()?;
            let bytes = raw.bytes(bits.div_ceil(8))?;
            Ok((0..bits)
                .map(|bit| {
                    if bytes[bit / 8] & (0x80 >> (bit % 8)) == 0 {
                        '0'
                    } else {
                        '1'
                    }
                })
                .collect())
        }
        Type::BOX => points(2, raw),
        Type::LSEG => Ok(format!("[{}]", points(2, raw)?)),
        Type::CIRCLE => {
            let center = points(1, raw)?;
            Ok(format!("<{center},{}>", float(raw.f64()?)))
        }
        Type::LINE => {
            let (a, b, c) = (raw.f64()?, raw.f64()?, raw.f64()?);
            Ok(format!("{{{},{},{}}}", float(a), float(b), float(c)))
        }
        Type::PATH => {
            let closed = raw.u8()? != 0;
            let count = raw.len()?;
            let points = points(count, raw)?;
            Ok(if closed {
                format!("({points})")
            } else {
                format!("[{points}]")
            })
        }
        Type::POLYGON => {
            let count = raw.len()?;
            Ok(format!("({})", points(count, raw)?))
        }
        Type::PG_LSN => {
            let lsn = u64::from_be_bytes(raw.array()?);
            Ok(format!("{:X}/{:X}", lsn >> 32, lsn & 0xFFFF_FFFF))
        }
        Type::TIMETZ => {
            let micros = raw.i64()?;
            // Seconds west of Greenwich.
            let zone = raw.i32()?;
            let mut text = String::new();
            push_time(&mut text, micros)?;
            push_offset(&mut text, zone)?;
            Ok(text)
        }
        Type::TS_VECTOR => ts_vector(raw),
        Type::TSQUERY => ts_query(raw),
        _ => Err(format!("{ty} has no text form here").into()),
    }
}

/// `range_out`.
fn range(element: &Type, raw: &mut Reader) -> Result<String> {
    const EMPTY: u8 = 0x01;
    const LOWER_INCLUSIVE: u8 = 0x02;
    const UPPER_INCLUSIVE: u8 = 0x04;
    const LOWER_INFINITE: u8 = 0x08;
    const UPPER_INFINITE: u8 = 0x10;

    let flags = raw.u8()?;
    if flags & EMPTY != 0 {
        return Ok("empty".to_string());
    }
    let mut bound = |infinite: u8| -> Result<String> {
        if flags & infinite != 0 {
            return Ok(String::new());
        }
        let text = raw.sized(|raw| match *element {
            Type::INT4 => Ok(raw.i32()?.to_string()),
            Type::INT8 => Ok(raw.i64()?.to_string()),
            Type::NUMERIC => Ok(decode_numeric_wire(raw.rest())?.to_string()),
            Type::DATE => date(raw.i32()?),
            Type::TIMESTAMP => timestamp(raw.i64()?, ""),
            // The session's time zone is UTC.
            Type::TIMESTAMPTZ => timestamp(raw.i64()?, "+00"),
            _ => Err(format!("a range of {element} has no text form here").into()),
        })?;
        // Only a time has a character that a range quotes: the space after its date.
        Ok(if text.contains(' ') {
            format!("\"{text}\"")
        } else {
            text
        })
    };
    let lower = bound(LOWER_INFINITE)?;
    let upper = bound(UPPER_INFINITE)?;
    let open = if flags & LOWER_INCLUSIVE == 0 {
        '('
    } else {
        '['
    };
    let close = if flags & UPPER_INCLUSIVE == 0 {
        ')'
    } else {
        ']'
    };
    Ok(format!("{open}{lower},{upper}{close}"))
}

/// The year, month and day `days` after 2000-01-01, in the Gregorian calendar. Year 0 is 1 BC.
/// `PostgreSQL`'s range is wider than chrono's.
fn civil(days: i64) -> (i64, i64, i64) {
    // Days since 0000-03-01, in 400-year eras of 146,097 days.
    let days = days + 730_425;
    let era = days.div_euclid(146_097);
    let day_of_era = days.rem_euclid(146_097);
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month + 2) / 5 + 1;
    let month = if month < 10 { month + 3 } else { month - 9 };
    let year = era * 400 + year_of_era + i64::from(month <= 2);
    (year, month, day)
}

/// The date, and what follows the whole value when its year is before the common era.
fn civil_text(days: i64) -> (String, &'static str) {
    let (year, month, day) = civil(days);
    let (year, era) = if year > 0 {
        (year, "")
    } else {
        (1 - year, " BC")
    };
    (format!("{year:04}-{month:02}-{day:02}"), era)
}

/// `date_out`, for the days since 2000-01-01.
fn date(days: i32) -> Result<String> {
    Ok(match days {
        i32::MAX => "infinity".to_string(),
        i32::MIN => "-infinity".to_string(),
        _ => {
            let (date, era) = civil_text(i64::from(days));
            format!("{date}{era}")
        }
    })
}

/// `timestamp_out` and `timestamptz_out`, for the microseconds since 2000-01-01.
fn timestamp(micros: i64, offset: &str) -> Result<String> {
    const DAY: i64 = 86_400_000_000;
    match micros {
        i64::MAX => return Ok("infinity".to_string()),
        i64::MIN => return Ok("-infinity".to_string()),
        _ => {}
    }
    let (mut text, era) = civil_text(micros.div_euclid(DAY));
    text.push(' ');
    push_time(&mut text, micros.rem_euclid(DAY))?;
    text.push_str(offset);
    text.push_str(era);
    Ok(text)
}

/// A time of day, with the digits of its fraction up to the last that is not zero.
fn push_time(text: &mut String, micros: i64) -> Result<()> {
    let (seconds, fraction) = (micros / 1_000_000, micros % 1_000_000);
    let (hour, minute, second) = (seconds / 3_600, seconds / 60 % 60, seconds % 60);
    write!(text, "{hour:02}:{minute:02}:{second:02}")?;
    if fraction != 0 {
        let fraction = format!("{fraction:06}");
        write!(text, ".{}", fraction.trim_end_matches('0'))?;
    }
    Ok(())
}

/// A zone's offset from UTC, in the parts it needs.
fn push_offset(text: &mut String, seconds_west: i32) -> Result<()> {
    text.push(if seconds_west <= 0 { '+' } else { '-' });
    let seconds = seconds_west.unsigned_abs();
    let (hour, minute, second) = (seconds / 3_600, seconds / 60 % 60, seconds % 60);
    write!(text, "{hour:02}")?;
    if minute != 0 || second != 0 {
        write!(text, ":{minute:02}")?;
    }
    if second != 0 {
        write!(text, ":{second:02}")?;
    }
    Ok(())
}

/// `inet_out` and `cidr_out`. Only a `cidr` has its netmask when that covers the address.
fn network(is_cidr: bool, raw: &mut Reader) -> Result<String> {
    const FAMILY_IPV4: u8 = 2;
    const FAMILY_IPV6: u8 = 3;

    let family = raw.u8()?;
    let bits = raw.u8()?;
    let _is_cidr = raw.u8()?;
    let len = raw.u8()?;
    let (address, all_bits) = match (family, len) {
        (FAMILY_IPV4, 4) => (Ipv4Addr::from(raw.array::<4>()?).to_string(), 32),
        (FAMILY_IPV6, 16) => (ipv6(raw.array()?), 128),
        _ => {
            return Err(format!("an address of family {family} with {len} bytes").into());
        }
    };
    Ok(if is_cidr || bits != all_bits {
        format!("{address}/{bits}")
    } else {
        address
    })
}

/// `pg_inet_net_ntop` for an IPv6 address: the first longest run of two or more zero groups is
/// `::`, and an address that holds an IPv4 one ends with it. `std` writes fewer of those.
fn ipv6(octets: [u8; 16]) -> String {
    let groups = std::net::Ipv6Addr::from(octets).segments();

    let (mut start, mut len) = (0, 0);
    let mut index = 0;
    while index < 8 {
        let run = groups[index..]
            .iter()
            .take_while(|group| **group == 0)
            .count();
        if run > len {
            (start, len) = (index, run);
        }
        index += run + 1;
    }
    if len < 2 {
        (start, len) = (8, 0);
    }

    let holds_ipv4 = start == 0 && (len == 6 || (len == 5 && groups[5] == 0xffff));
    let mut text = String::new();
    let mut index = 0;
    while index < 8 {
        if len > 0 && index == start {
            text.push_str("::");
            index += len;
            continue;
        }
        if !text.is_empty() && !text.ends_with(':') {
            text.push(':');
        }
        if holds_ipv4 && index == 6 {
            let [.., a, b, c, d] = octets;
            text.push_str(&Ipv4Addr::new(a, b, c, d).to_string());
            break;
        }
        text.push_str(&format!("{:x}", groups[index]));
        index += 1;
    }
    text
}

fn points(count: usize, raw: &mut Reader) -> Result<String> {
    let points = (0..count)
        .map(|_| {
            let (x, y) = (raw.f64()?, raw.f64()?);
            Ok(format!("({},{})", float(x), float(y)))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(points.join(","))
}

/// The fewest digits that read back as `value`, in scientific notation. `PostgreSQL` differs
/// from `std` twice: a last digit that could go either way is even, and digits halfway to a
/// neighboring value, which read back only where ties round to even, are not enough.
fn shortest_digits(value: f64) -> String {
    /// Below it, a halfway point has more digits than any value needs.
    const FIRST_SHORT_HALFWAY_POINT: f64 = 4_503_599_627_370_496.0;
    const MAX_DECIMALS: usize = 16;

    let is_halfway = |text: &str| -> bool {
        let (Ok(text), Ok(exact)) = (BigDecimal::from_str(text), BigDecimal::try_from(value))
        else {
            return false;
        };
        let twice = text * 2;
        [value.next_up(), value.next_down()]
            .into_iter()
            .filter_map(|neighbor| BigDecimal::try_from(neighbor).ok())
            .any(|neighbor| twice == &exact + neighbor)
    };

    let is_enough = |text: &str| {
        text.parse() == Ok(value) && (value.abs() < FIRST_SHORT_HALFWAY_POINT || !is_halfway(text))
    };

    let shortest = format!("{value:e}");
    let digits = shortest.bytes().take_while(|byte| *byte != b'e');
    let decimals = digits.filter(u8::is_ascii_digit).count().saturating_sub(1);
    // A fixed number of digits rounds a tie to even, but next to a power of two it can round to
    // the digits of the value below.
    let rounded = |decimals: usize| format!("{value:.decimals$e}");
    std::iter::once(rounded(decimals))
        .chain([shortest])
        .chain((decimals + 1..MAX_DECIMALS).map(rounded))
        .find(|text| is_enough(text))
        .unwrap_or_else(|| rounded(MAX_DECIMALS))
}

/// The number `digits`, which has its point after the first digit, times ten to the `exponent`.
fn fixed_notation(digits: &str, exponent: i32) -> String {
    let (sign, digits) = match digits.strip_prefix('-') {
        Some(digits) => ("-", digits),
        None => ("", digits),
    };
    let digits = digits.replace('.', "");
    let zeros = "0".repeat(exponent.unsigned_abs() as usize);
    if exponent < 0 {
        let zeros = &zeros[1..];
        return format!("{sign}0.{zeros}{digits}");
    }
    let digits = format!("{digits}{zeros}");
    let (integer, fraction) = digits.split_at(exponent.unsigned_abs() as usize + 1);
    let fraction = fraction.trim_end_matches('0');
    if fraction.is_empty() {
        format!("{sign}{integer}")
    } else {
        format!("{sign}{integer}.{fraction}")
    }
}

/// `float8out`: the shortest digits that read back as the value, with an exponent below 1e-4
/// and from 1e15.
fn float(value: f64) -> String {
    if value.is_nan() {
        return "NaN".to_string();
    }
    if value.is_infinite() {
        return if value > 0.0 { "Infinity" } else { "-Infinity" }.to_string();
    }
    let scientific = shortest_digits(value);
    let Some((digits, exponent)) = scientific
        .split_once('e')
        .and_then(|(digits, exponent)| Some((digits, exponent.parse::<i32>().ok()?)))
    else {
        return scientific;
    };
    if (-4..15).contains(&exponent) {
        fixed_notation(digits, exponent)
    } else {
        let sign = if exponent < 0 { '-' } else { '+' };
        format!("{digits}e{sign}{:02}", exponent.unsigned_abs())
    }
}

/// A lexeme in quotes, with the quotes and backslashes in it doubled.
fn push_lexeme(text: &mut String, lexeme: &str) {
    text.push('\'');
    for character in lexeme.chars() {
        if matches!(character, '\'' | '\\') {
            text.push(character);
        }
        text.push(character);
    }
    text.push('\'');
}

/// `tsvectorout`.
fn ts_vector(raw: &mut Reader) -> Result<String> {
    let count = raw.len()?;
    let mut text = String::new();
    for index in 0..count {
        if index > 0 {
            text.push(' ');
        }
        push_lexeme(&mut text, raw.c_str()?);
        for position in 0..raw.u16()? {
            let entry = raw.u16()?;
            text.push(if position == 0 { ':' } else { ',' });
            write!(text, "{}", entry & 0x3FFF)?;
            match entry >> 14 {
                3 => text.push('A'),
                2 => text.push('B'),
                1 => text.push('C'),
                _ => {}
            }
        }
    }
    Ok(text)
}

/// `tsqueryout`. The items arrive with each operator before its right operand, and that before
/// its left one, so in reverse every operand is written before its operator needs it.
fn ts_query(raw: &mut Reader) -> Result<String> {
    enum Item {
        Operand(String),
        Not,
        Binary {
            priority: u8,
            symbol: String,
            is_phrase: bool,
        },
    }
    struct Written {
        text: String,
        priority: u8,
        is_phrase: bool,
    }
    impl Written {
        fn within(self, priority: u8, is_right_of_phrase: bool) -> String {
            if self.priority < priority || (self.is_phrase && is_right_of_phrase) {
                format!("( {} )", self.text)
            } else {
                self.text
            }
        }
    }
    const NOT_PRIORITY: u8 = 4;
    const OPERAND_PRIORITY: u8 = 5;

    let count = raw.len()?;
    let items = (0..count)
        .map(|_| {
            Ok(match raw.u8()? {
                1 => Item::Operand(ts_query_operand(raw)?),
                2 => {
                    let (priority, symbol, is_phrase) = match raw.u8()? {
                        1 => return Ok(Item::Not),
                        2 => (2, " & ".to_string(), false),
                        3 => (1, " | ".to_string(), false),
                        4 => match raw.u16()? {
                            1 => (3, " <-> ".to_string(), true),
                            distance => (3, format!(" <{distance}> "), true),
                        },
                        other => return Err(format!("a tsquery operator of kind {other}").into()),
                    };
                    Item::Binary {
                        priority,
                        symbol,
                        is_phrase,
                    }
                }
                other => return Err(format!("a tsquery item of kind {other}").into()),
            })
        })
        .collect::<Result<Vec<_>>>()?;

    let mut written: Vec<Written> = Vec::new();
    for item in items.into_iter().rev() {
        let mut operand = || {
            written
                .pop()
                .ok_or("a tsquery operator without its operand")
        };
        let next = match item {
            Item::Operand(text) => Written {
                text,
                priority: OPERAND_PRIORITY,
                is_phrase: false,
            },
            Item::Not => Written {
                text: format!("!{}", operand()?.within(NOT_PRIORITY, false)),
                priority: NOT_PRIORITY,
                is_phrase: false,
            },
            Item::Binary {
                priority,
                symbol,
                is_phrase,
            } => {
                let right = operand()?.within(priority, is_phrase);
                let mut text = operand()?.within(priority, false);
                text.push_str(&symbol);
                text.push_str(&right);
                Written {
                    text,
                    priority,
                    is_phrase,
                }
            }
        };
        written.push(next);
    }
    let query = written.pop().map(|query| query.text).unwrap_or_default();
    if written.is_empty() {
        Ok(query)
    } else {
        Err("a tsquery operand without its operator".into())
    }
}

/// A word, whether it is a prefix, and the weights it is limited to.
fn ts_query_operand(raw: &mut Reader) -> Result<String> {
    let weights = raw.u8()?;
    let is_prefix = raw.u8()? != 0;
    let mut text = String::new();
    push_lexeme(&mut text, raw.c_str()?);
    if weights != 0 || is_prefix {
        text.push(':');
    }
    if is_prefix {
        text.push('*');
    }
    for (bit, weight) in [(8, 'A'), (4, 'B'), (2, 'C'), (1, 'D')] {
        if weights & bit != 0 {
            text.push(weight);
        }
    }
    Ok(text)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The text itself is compared with a server's in `tests/postgres/text_types.rs`. A server
    /// does not send these: each would read as another value if it were not refused.
    #[test]
    fn a_malformed_value_is_refused() {
        let read = |ty: &Type, raw: &[u8]| PgText::from_sql(ty, raw).map(|text| text.0);
        let minus_one = (-1_i32).to_be_bytes();
        for ty in [
            Type::TS_VECTOR,
            Type::TSQUERY,
            Type::INT4MULTI_RANGE,
            Type::VARBIT,
        ] {
            read(&ty, &[0; 4]).unwrap_or_else(|e| panic!("{ty} of nothing: {e}"));
            assert!(read(&ty, &minus_one).is_err(), "{ty} of a negative length");
            assert!(read(&ty, &[0; 5]).is_err(), "{ty} with a byte left");
            assert!(read(&ty, &[0; 3]).is_err(), "{ty} that ends early");
        }
        assert_eq!(
            read(&Type::MACADDR, &[1; 6]).expect("six bytes"),
            "01:01:01:01:01:01"
        );
        for len in [5, 7, 8] {
            assert!(read(&Type::MACADDR, &vec![1; len]).is_err(), "{len} bytes");
        }
        // `[1,)`, then the same with a bound of five bytes.
        let bound = |len: u8| [&[0x12, 0, 0, 0, len][..], &[0, 0, 0, 1, 0][..len.into()]].concat();
        assert_eq!(read(&Type::INT4_RANGE, &bound(4)).expect("a bound"), "[1,)");
        assert!(read(&Type::INT4_RANGE, &bound(5)).is_err());
        // An operator without operands, and two operands without an operator.
        assert!(read(&Type::TSQUERY, &[0, 0, 0, 1, 2, 2]).is_err());
        let word = [1, 0, 0, b'a', 0];
        let two_words = [&[0, 0, 0, 2][..], &word, &word].concat();
        assert!(read(&Type::TSQUERY, &two_words).is_err());
    }
}
