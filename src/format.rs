use chrono::{DateTime, NaiveDate, TimeDelta};
use parquet::basic::{LogicalType, TimeUnit};
use parquet::schema::types::Type;

pub fn format_logical_type(lt: &LogicalType) -> String {
    match lt {
        LogicalType::String => "STRING".to_string(),
        LogicalType::Map => "MAP".to_string(),
        LogicalType::List => "LIST".to_string(),
        LogicalType::Enum => "ENUM".to_string(),
        LogicalType::Decimal { scale, precision } => format!("DECIMAL({},{})", precision, scale),
        LogicalType::Date => "DATE".to_string(),
        LogicalType::Time { is_adjusted_to_u_t_c, unit } => {
            let u = match unit {
                TimeUnit::MILLIS => "MILLIS",
                TimeUnit::MICROS => "MICROS",
                TimeUnit::NANOS => "NANOS",
            };
            let tz = if *is_adjusted_to_u_t_c { "UTC" } else { "LOCAL" };
            format!("TIME({},{})", u, tz)
        }
        LogicalType::Timestamp { is_adjusted_to_u_t_c, unit } => {
            let u = match unit {
                TimeUnit::MILLIS => "MILLIS",
                TimeUnit::MICROS => "MICROS",
                TimeUnit::NANOS => "NANOS",
            };
            let tz = if *is_adjusted_to_u_t_c { "UTC" } else { "LOCAL" };
            format!("TIMESTAMP({},{})", u, tz)
        }
        LogicalType::Integer { bit_width, is_signed } => {
            format!("INT({},{})", bit_width, if *is_signed { "signed" } else { "unsigned" })
        }
        LogicalType::Json => "JSON".to_string(),
        LogicalType::Bson => "BSON".to_string(),
        LogicalType::Uuid => "UUID".to_string(),
        LogicalType::Float16 => "FLOAT16".to_string(),
        LogicalType::Unknown => "UNKNOWN".to_string(),
        _ => "UNKNOWN".to_string(),
    }
}

pub fn format_field_type(field: &Type) -> String {
    let physical = field.get_physical_type().to_string();
    match field.get_basic_info().logical_type_ref() {
        Some(lt) => format!("{} [{}]", physical, format_logical_type(lt)),
        None => physical,
    }
}

/// Format a raw INT64 stat value as a human-readable string given the column's logical type.
pub fn format_int64_stat(raw: &str, logical_type: &LogicalType) -> String {
    let val: i64 = match raw.parse() {
        Ok(v) => v,
        Err(_) => return raw.to_string(),
    };
    match logical_type {
        LogicalType::Timestamp { unit, .. } => {
            let micros = match unit {
                TimeUnit::MILLIS => val * 1_000,
                TimeUnit::MICROS => val,
                TimeUnit::NANOS => val / 1_000,
            };
            match DateTime::from_timestamp_micros(micros) {
                Some(dt) => dt.format("%Y-%m-%d %H:%M:%S").to_string(),
                None => raw.to_string(),
            }
        }
        LogicalType::Date => {
            match NaiveDate::from_yo_opt(1970, 1)
                .and_then(|epoch| epoch.checked_add_signed(TimeDelta::days(val)))
            {
                Some(d) => d.format("%Y-%m-%d").to_string(),
                None => raw.to_string(),
            }
        }
        LogicalType::Time { unit, .. } => {
            let micros = match unit {
                TimeUnit::MILLIS => val * 1_000,
                TimeUnit::MICROS => val,
                TimeUnit::NANOS => val / 1_000,
            };
            let h = micros / 3_600_000_000;
            let m = (micros % 3_600_000_000) / 60_000_000;
            let s = (micros % 60_000_000) / 1_000_000;
            format!("{:02}:{:02}:{:02}", h, m, s)
        }
        _ => raw.to_string(),
    }
}
