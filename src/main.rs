mod format;
mod stats;

use std::collections::HashSet;
use std::fs::File;
use std::path::PathBuf;

use arrow::util::display::{ArrayFormatter, FormatOptions};
use clap::Parser;
use humansize::{DECIMAL, format_size};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::basic::LogicalType;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::reader::{FileReader, SerializedFileReader};
use parquet::file::statistics::Statistics;
use serde_json::{json, Value};

use format::{format_field_type, format_int64_stat};
use stats::aggregate_stats;

#[derive(Parser)]
#[command(
    name = "pqinfo",
    about = "Display information about a Parquet file",
    after_help = "EXAMPLES:
    pqinfo data.parquet
    pqinfo data.parquet --sample 5
    pqinfo data.parquet --sample 5 --transpose
    pqinfo data.parquet --stats
    pqinfo data.parquet --stats col1,col2
    pqinfo data.parquet --json

NOTE: When filtering --stats columns, the file path must come before --stats,
otherwise the column names may be parsed as positional arguments."
)]
struct Args {
    /// Path to the Parquet file
    file: PathBuf,

    /// Print a sample of the data (number of rows to show)
    #[arg(short, long, value_name = "N")]
    sample: Option<usize>,

    /// Transpose the sample output (columns as rows, one record per block)
    #[arg(short, long, requires = "sample")]
    transpose: bool,

    /// Show min/max/null statistics aggregated across all row groups.
    /// Use alone to show all columns, or pass comma-separated names to filter:
    ///   pqinfo <file> --stats
    ///   pqinfo <file> --stats col1,col2
    #[arg(long = "stats", value_name = "COLUMNS", num_args = 0.., value_delimiter = ',')]
    stats_columns: Option<Vec<String>>,

    /// Output as JSON instead of human-readable text
    #[arg(long)]
    json: bool,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();

    let path = &args.file;
    if !path.exists() {
        eprintln!("Error: file '{}' not found", path.display());
        std::process::exit(1);
    }

    let file_size = std::fs::metadata(path)?.len();
    let file = File::open(path)?;
    let reader = SerializedFileReader::new(file)?;
    let metadata: &ParquetMetaData = reader.metadata();
    let file_metadata = metadata.file_metadata();
    let row_groups = metadata.row_groups();
    let total_rows: i64 = row_groups.iter().map(|rg| rg.num_rows()).sum();
    let schema = file_metadata.schema();

    if args.json {
        let mut out = json!({
            "file": path.display().to_string(),
            "size_bytes": file_size,
            "size": format_size(file_size, DECIMAL),
            "format_version": file_metadata.version(),
            "row_groups": row_groups.len(),
            "total_rows": total_rows,
        });

        if let Some(created_by) = file_metadata.created_by() {
            out["created_by"] = json!(created_by);
        }

        // Schema
        let schema_fields: Vec<Value> = schema.get_fields().iter().map(|field| {
            json!({
                "name": field.name(),
                "type": format_field_type(field),
                "optional": field.is_optional(),
            })
        }).collect();
        out["schema"] = json!(schema_fields);

        // Column statistics (row group 0)
        if let Some(rg) = row_groups.first() {
            let col_stats: Vec<Value> = rg.columns().iter().map(|col| {
                let encodings: Vec<String> = col.encodings().map(|e| format!("{:?}", e)).collect();
                json!({
                    "column": col.column_path().string(),
                    "compressed_bytes": col.compressed_size(),
                    "uncompressed_bytes": col.uncompressed_size(),
                    "compressed": format_size(col.compressed_size() as u64, DECIMAL),
                    "uncompressed": format_size(col.uncompressed_size() as u64, DECIMAL),
                    "encodings": encodings,
                })
            }).collect();
            out["column_stats_row_group_0"] = json!(col_stats);
        }

        // Row group details
        if row_groups.len() > 1 {
            let rg_details: Vec<Value> = row_groups.iter().enumerate().map(|(i, rg)| {
                let rg_size: i64 = rg.columns().iter().map(|c| c.compressed_size()).sum();
                json!({
                    "group": i,
                    "rows": rg.num_rows(),
                    "size_bytes": rg_size,
                    "size": format_size(rg_size as u64, DECIMAL),
                })
            }).collect();
            out["row_group_details"] = json!(rg_details);
        }

        // Min/max statistics
        if let Some(ref filter_cols) = args.stats_columns {
            let filter: Option<HashSet<&str>> = if filter_cols.is_empty() {
                None
            } else {
                Some(filter_cols.iter().map(|s| s.as_str()).collect())
            };

            let num_cols = row_groups.first().map(|rg| rg.num_columns()).unwrap_or(0);
            let col_names: Vec<String> = row_groups.first().map(|rg| {
                rg.columns().iter().map(|c| c.column_path().string()).collect()
            }).unwrap_or_default();

            let mut min_max: Vec<Value> = Vec::new();
            for col_idx in 0..num_cols {
                let col_name = col_names.get(col_idx).map(|s| s.as_str()).unwrap_or("");
                if let Some(ref f) = filter {
                    if !f.contains(col_name) { continue; }
                }

                let stats_list: Vec<Statistics> = row_groups
                    .iter()
                    .filter_map(|rg| rg.column(col_idx).statistics().cloned())
                    .collect();

                if stats_list.is_empty() {
                    min_max.push(json!({ "column": col_name, "min": null, "max": null, "null_count": null }));
                    continue;
                }

                let (min_str, max_str, null_count, _) = aggregate_stats(&stats_list);
                let logical_type = schema.get_fields().get(col_idx)
                    .and_then(|f| f.get_basic_info().logical_type_ref());
                let (min_str, max_str) = match &logical_type {
                    Some(lt @ (LogicalType::Timestamp { .. } | LogicalType::Date | LogicalType::Time { .. })) => (
                        format_int64_stat(&min_str, lt),
                        format_int64_stat(&max_str, lt),
                    ),
                    _ => (min_str, max_str),
                };

                min_max.push(json!({
                    "column": col_name,
                    "min": min_str,
                    "max": max_str,
                    "null_count": null_count,
                }));
            }
            out["min_max_stats"] = json!(min_max);
        }

        // Sample
        if let Some(n) = args.sample {
            let n = n.max(1);
            let file2 = File::open(path)?;
            let builder = ParquetRecordBatchReaderBuilder::try_new(file2)?.with_batch_size(n);
            let mut reader = builder.build()?;

            if let Some(batch_result) = reader.next() {
                let batch = batch_result?;
                let schema = batch.schema();
                let num_rows = batch.num_rows().min(n);
                let fmt_options = FormatOptions::default().with_null("NULL");
                let formatters: Vec<ArrayFormatter> = batch
                    .columns()
                    .iter()
                    .map(|col| ArrayFormatter::try_new(col.as_ref(), &fmt_options))
                    .collect::<Result<_, _>>()?;

                let rows: Vec<Value> = (0..num_rows).map(|row| {
                    let mut obj = serde_json::Map::new();
                    for (col_idx, formatter) in formatters.iter().enumerate() {
                        obj.insert(
                            schema.field(col_idx).name().clone(),
                            json!(formatter.value(row).to_string()),
                        );
                    }
                    Value::Object(obj)
                }).collect();

                out["sample"] = json!(rows);
            }
        }

        println!("{}", serde_json::to_string_pretty(&out)?);
        return Ok(());
    }

    // ── Human-readable output ────────────────────────────────────────────────

    // ── File info ───────────────────────────────────────────────────────────
    println!("File:          {}", path.display());
    println!("Size:          {}", format_size(file_size, DECIMAL));
    if let Some(created_by) = file_metadata.created_by() {
        println!("Created by:    {}", created_by);
    }
    println!("Format ver:    {}", file_metadata.version());
    println!();

    // ── Row groups ──────────────────────────────────────────────────────────
    println!("Row groups:    {}", row_groups.len());
    println!("Total rows:    {}", total_rows);
    println!();

    // ── Schema ──────────────────────────────────────────────────────────────
    println!("Schema");
    println!("{}", "─".repeat(60));
    for field in schema.get_fields() {
        println!(
            "  {:<30} {}{}",
            field.name(),
            format_field_type(field),
            if field.is_optional() { " (optional)" } else { "" }
        );
    }
    println!();

    // ── Column statistics ───────────────────────────────────────────────────
    println!("Column statistics (row group 0)");
    println!("{}", "─".repeat(60));
    if let Some(rg) = row_groups.first() {
        for col in rg.columns() {
            let col_path = col.column_path().string();
            let compressed = format_size(col.compressed_size() as u64, DECIMAL);
            let uncompressed = format_size(col.uncompressed_size() as u64, DECIMAL);
            let encoding: Vec<String> = col
                .encodings()
                .map(|e| format!("{:?}", e))
                .collect();
            println!(
                "  {:<28} {} → {} [{}]",
                col_path,
                uncompressed,
                compressed,
                encoding.join(", ")
            );
        }
    }
    println!();

    // ── Row group details ───────────────────────────────────────────────────
    if row_groups.len() > 1 {
        println!("Row group details");
        println!("{}", "─".repeat(60));
        for (i, rg) in row_groups.iter().enumerate() {
            let rg_size: i64 = rg.columns().iter().map(|c| c.compressed_size()).sum();
            println!(
                "  Group {:>3}   rows: {:>10}   size: {}",
                i,
                rg.num_rows(),
                format_size(rg_size as u64, DECIMAL)
            );
        }
        println!();
    }

    // ── Min/max statistics ──────────────────────────────────────────────────
    if let Some(ref filter_cols) = args.stats_columns {
        let filter: Option<HashSet<&str>> = if filter_cols.is_empty() {
            None // show all
        } else {
            Some(filter_cols.iter().map(|s| s.as_str()).collect())
        };

        let num_cols = row_groups.first().map(|rg| rg.num_columns()).unwrap_or(0);

        let col_names: Vec<String> = row_groups.first().map(|rg| {
            rg.columns().iter().map(|c| c.column_path().string()).collect()
        }).unwrap_or_default();

        let label = if row_groups.len() == 1 {
            "Min/max statistics (1 row group)".to_string()
        } else {
            format!("Min/max statistics (aggregated across {} row groups)", row_groups.len())
        };
        println!("{}", label);
        println!("{}", "─".repeat(80));

        let name_w = 28usize;
        let val_w = 24usize;
        println!(
            "  {:<name_w$}  {:<val_w$}  {:<val_w$}  {}",
            "Column", "Min", "Max", "Nulls",
            name_w = name_w, val_w = val_w
        );
        println!("  {}", "─".repeat(name_w + val_w * 2 + 12));

        for col_idx in 0..num_cols {
            let col_name = col_names.get(col_idx).map(|s| s.as_str()).unwrap_or("");

            if let Some(ref f) = filter {
                if !f.contains(col_name) {
                    continue;
                }
            }

            let stats_list: Vec<Statistics> = row_groups
                .iter()
                .filter_map(|rg| rg.column(col_idx).statistics().cloned())
                .collect();

            if stats_list.is_empty() {
                println!(
                    "  {:<name_w$}  {:<val_w$}  {:<val_w$}  (no statistics)",
                    col_name, "—", "—",
                    name_w = name_w, val_w = val_w
                );
                continue;
            }

            let (min_str, max_str, null_count, _) = aggregate_stats(&stats_list);

            // Apply temporal formatting if the schema field has a relevant logical type
            let logical_type = schema.get_fields().get(col_idx)
                .and_then(|f| f.get_basic_info().logical_type_ref());
            let (min_str, max_str) = match &logical_type {
                Some(lt @ (LogicalType::Timestamp { .. } | LogicalType::Date | LogicalType::Time { .. })) => (
                    format_int64_stat(&min_str, lt),
                    format_int64_stat(&max_str, lt),
                ),
                _ => (min_str, max_str),
            };

            let truncate = |s: String, w: usize| -> String {
                if s.len() > w { format!("{}…", &s[..w - 1]) } else { s }
            };

            println!(
                "  {:<name_w$}  {:<val_w$}  {:<val_w$}  {}",
                col_name,
                truncate(min_str, val_w),
                truncate(max_str, val_w),
                null_count,
                name_w = name_w, val_w = val_w
            );
        }
        println!();
    }

    // ── Data sample ─────────────────────────────────────────────────────────
    if let Some(n) = args.sample {
        let n = n.max(1);
        println!("Sample ({} row{})", n, if n == 1 { "" } else { "s" });
        println!("{}", "─".repeat(60));

        let file2 = File::open(path)?;
        let builder = ParquetRecordBatchReaderBuilder::try_new(file2)?.with_batch_size(n);
        let mut reader = builder.build()?;

        if let Some(batch_result) = reader.next() {
            let batch = batch_result?;
            let schema = batch.schema();
            let num_cols = batch.num_columns();
            let num_rows = batch.num_rows().min(n);

            let fmt_options = FormatOptions::default().with_null("NULL");
            let formatters: Vec<ArrayFormatter> = batch
                .columns()
                .iter()
                .map(|col| ArrayFormatter::try_new(col.as_ref(), &fmt_options))
                .collect::<Result<_, _>>()?;

            if args.transpose {
                let col_name_width = schema.fields().iter().map(|f| f.name().len()).max().unwrap_or(10);

                for row in 0..num_rows {
                    println!("  Row {}", row);
                    println!("  {}", "─".repeat(60));
                    for (col_idx, formatter) in formatters.iter().enumerate() {
                        println!(
                            "  {:<width$}  {}",
                            schema.field(col_idx).name(),
                            formatter.value(row),
                            width = col_name_width
                        );
                    }
                    println!();
                }
            } else {
                let col_width = 20usize;
                let header: Vec<String> = schema.fields().iter()
                    .map(|f| format!("{:<width$}", f.name(), width = col_width))
                    .collect();
                println!("  {}", header.join(" │ "));
                println!("  {}", "─".repeat((col_width + 3) * num_cols));

                for row in 0..num_rows {
                    let values: Vec<String> = formatters.iter()
                        .map(|f| format!("{:<width$}", f.value(row), width = col_width))
                        .collect();
                    println!("  {}", values.join(" │ "));
                }
            }
        }
        println!();
    }

    Ok(())
}
