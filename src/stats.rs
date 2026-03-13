use parquet::file::statistics::Statistics;

/// Aggregate statistics for a column across multiple row groups.
/// Returns (min_str, max_str, total_null_count, has_stats).
pub fn aggregate_stats(all_stats: &[Statistics]) -> (String, String, u64, bool) {
    if all_stats.is_empty() {
        return ("—".into(), "—".into(), 0, false);
    }

    let total_nulls: u64 = all_stats.iter().filter_map(|s| s.null_count_opt()).sum();

    match &all_stats[0] {
        Statistics::Boolean(_) => {
            let mins: Vec<bool> = all_stats.iter().filter_map(|s| {
                if let Statistics::Boolean(v) = s { v.min_opt().copied() } else { None }
            }).collect();
            let maxes: Vec<bool> = all_stats.iter().filter_map(|s| {
                if let Statistics::Boolean(v) = s { v.max_opt().copied() } else { None }
            }).collect();
            let min_str = mins.iter().min().map(|v| v.to_string()).unwrap_or_else(|| "—".into());
            let max_str = maxes.iter().max().map(|v| v.to_string()).unwrap_or_else(|| "—".into());
            (min_str, max_str, total_nulls, true)
        }
        Statistics::Int32(_) => {
            let mins: Vec<i32> = all_stats.iter().filter_map(|s| {
                if let Statistics::Int32(v) = s { v.min_opt().copied() } else { None }
            }).collect();
            let maxes: Vec<i32> = all_stats.iter().filter_map(|s| {
                if let Statistics::Int32(v) = s { v.max_opt().copied() } else { None }
            }).collect();
            let min_str = mins.iter().min().map(|v| v.to_string()).unwrap_or_else(|| "—".into());
            let max_str = maxes.iter().max().map(|v| v.to_string()).unwrap_or_else(|| "—".into());
            (min_str, max_str, total_nulls, true)
        }
        Statistics::Int64(_) => {
            let mins: Vec<i64> = all_stats.iter().filter_map(|s| {
                if let Statistics::Int64(v) = s { v.min_opt().copied() } else { None }
            }).collect();
            let maxes: Vec<i64> = all_stats.iter().filter_map(|s| {
                if let Statistics::Int64(v) = s { v.max_opt().copied() } else { None }
            }).collect();
            let min_str = mins.iter().min().map(|v| v.to_string()).unwrap_or_else(|| "—".into());
            let max_str = maxes.iter().max().map(|v| v.to_string()).unwrap_or_else(|| "—".into());
            (min_str, max_str, total_nulls, true)
        }
        Statistics::Float(_) => {
            let mins: Vec<f32> = all_stats.iter().filter_map(|s| {
                if let Statistics::Float(v) = s { v.min_opt().copied() } else { None }
            }).collect();
            let maxes: Vec<f32> = all_stats.iter().filter_map(|s| {
                if let Statistics::Float(v) = s { v.max_opt().copied() } else { None }
            }).collect();
            let min_str = mins.iter().copied().reduce(f32::min)
                .map(|v| v.to_string()).unwrap_or_else(|| "—".into());
            let max_str = maxes.iter().copied().reduce(f32::max)
                .map(|v| v.to_string()).unwrap_or_else(|| "—".into());
            (min_str, max_str, total_nulls, true)
        }
        Statistics::Double(_) => {
            let mins: Vec<f64> = all_stats.iter().filter_map(|s| {
                if let Statistics::Double(v) = s { v.min_opt().copied() } else { None }
            }).collect();
            let maxes: Vec<f64> = all_stats.iter().filter_map(|s| {
                if let Statistics::Double(v) = s { v.max_opt().copied() } else { None }
            }).collect();
            let min_str = mins.iter().copied().reduce(f64::min)
                .map(|v| v.to_string()).unwrap_or_else(|| "—".into());
            let max_str = maxes.iter().copied().reduce(f64::max)
                .map(|v| v.to_string()).unwrap_or_else(|| "—".into());
            (min_str, max_str, total_nulls, true)
        }
        Statistics::ByteArray(_) => {
            let mins: Vec<Vec<u8>> = all_stats.iter().filter_map(|s| {
                if let Statistics::ByteArray(v) = s { v.min_opt().map(|b| b.data().to_vec()) } else { None }
            }).collect();
            let maxes: Vec<Vec<u8>> = all_stats.iter().filter_map(|s| {
                if let Statistics::ByteArray(v) = s { v.max_opt().map(|b| b.data().to_vec()) } else { None }
            }).collect();
            let bytes_to_str = |v: &Vec<u8>| {
                std::str::from_utf8(v).map(|s| s.to_string())
                    .unwrap_or_else(|_| format!("[{} bytes]", v.len()))
            };
            let min_str = mins.iter().min().map(bytes_to_str).unwrap_or_else(|| "—".into());
            let max_str = maxes.iter().max().map(bytes_to_str).unwrap_or_else(|| "—".into());
            (min_str, max_str, total_nulls, true)
        }
        Statistics::FixedLenByteArray(_) => {
            let mins: Vec<Vec<u8>> = all_stats.iter().filter_map(|s| {
                if let Statistics::FixedLenByteArray(v) = s { v.min_opt().map(|b| b.data().to_vec()) } else { None }
            }).collect();
            let maxes: Vec<Vec<u8>> = all_stats.iter().filter_map(|s| {
                if let Statistics::FixedLenByteArray(v) = s { v.max_opt().map(|b| b.data().to_vec()) } else { None }
            }).collect();
            let bytes_to_str = |v: &Vec<u8>| {
                std::str::from_utf8(v).map(|s| s.to_string())
                    .unwrap_or_else(|_| format!("[{} bytes]", v.len()))
            };
            let min_str = mins.iter().min().map(bytes_to_str).unwrap_or_else(|| "—".into());
            let max_str = maxes.iter().max().map(bytes_to_str).unwrap_or_else(|| "—".into());
            (min_str, max_str, total_nulls, true)
        }
        Statistics::Int96(_) => {
            // Int96 is deprecated; just show first/last available
            let first_min = all_stats.iter().find_map(|s| {
                if let Statistics::Int96(v) = s { v.min_opt().map(|b| format!("{}", b)) } else { None }
            }).unwrap_or_else(|| "—".into());
            let last_max = all_stats.iter().find_map(|s| {
                if let Statistics::Int96(v) = s { v.max_opt().map(|b| format!("{}", b)) } else { None }
            }).unwrap_or_else(|| "—".into());
            (first_min, last_max, total_nulls, true)
        }
    }
}
