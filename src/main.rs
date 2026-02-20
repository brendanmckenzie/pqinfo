use std::fs::File;
use std::path::PathBuf;

use arrow::util::display::{ArrayFormatter, FormatOptions};
use clap::Parser;
use humansize::{DECIMAL, format_size};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::basic::{LogicalType, TimeUnit};
use parquet::file::metadata::ParquetMetaData;
use parquet::file::reader::{FileReader, SerializedFileReader};
use parquet::schema::types::Type;

#[derive(Parser)]
#[command(name = "pqinfo", about = "Display information about a Parquet file")]
struct Args {
    /// Path to the Parquet file
    file: PathBuf,

    /// Print a sample of the data (number of rows to show)
    #[arg(short, long, value_name = "N")]
    sample: Option<usize>,

    /// Transpose the sample output (columns as rows, one record per block)
    #[arg(short, long, requires = "sample")]
    transpose: bool,
}

fn format_logical_type(lt: &LogicalType) -> String {
    match lt {
        LogicalType::String => "STRING".to_string(),
        LogicalType::Map => "MAP".to_string(),
        LogicalType::List => "LIST".to_string(),
        LogicalType::Enum => "ENUM".to_string(),
        LogicalType::Decimal { scale, precision } => format!("DECIMAL({},{})", precision, scale),
        LogicalType::Date => "DATE".to_string(),
        LogicalType::Time { is_adjusted_to_u_t_c, unit } => {
            let u = match unit {
                TimeUnit::MILLIS(_) => "MILLIS",
                TimeUnit::MICROS(_) => "MICROS",
                TimeUnit::NANOS(_) => "NANOS",
            };
            let tz = if *is_adjusted_to_u_t_c { "UTC" } else { "LOCAL" };
            format!("TIME({},{})", u, tz)
        }
        LogicalType::Timestamp { is_adjusted_to_u_t_c, unit } => {
            let u = match unit {
                TimeUnit::MILLIS(_) => "MILLIS",
                TimeUnit::MICROS(_) => "MICROS",
                TimeUnit::NANOS(_) => "NANOS",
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
    }
}

fn format_field_type(field: &Type) -> String {
    let physical = field.get_physical_type().to_string();
    match field.get_basic_info().logical_type() {
        Some(lt) => format!("{} [{}]", physical, format_logical_type(&lt)),
        None => physical,
    }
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

    // ── File info ───────────────────────────────────────────────────────────
    println!("File:          {}", path.display());
    println!("Size:          {}", format_size(file_size, DECIMAL));
    if let Some(created_by) = file_metadata.created_by() {
        println!("Created by:    {}", created_by);
    }
    println!("Format ver:    {}", file_metadata.version());
    println!();

    // ── Row groups ──────────────────────────────────────────────────────────
    let row_groups = metadata.row_groups();
    let total_rows: i64 = row_groups.iter().map(|rg| rg.num_rows()).sum();
    println!("Row groups:    {}", row_groups.len());
    println!("Total rows:    {}", total_rows);
    println!();

    // ── Schema ──────────────────────────────────────────────────────────────
    println!("Schema");
    println!("{}", "─".repeat(60));
    let schema = file_metadata.schema();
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
                .iter()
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
                let col_name_width = schema
                    .fields()
                    .iter()
                    .map(|f| f.name().len())
                    .max()
                    .unwrap_or(10);

                for row in 0..num_rows {
                    println!("  Row {}", row);
                    println!("  {}", "─".repeat(60));
                    for (col_idx, formatter) in formatters.iter().enumerate() {
                        let name = schema.field(col_idx).name();
                        println!(
                            "  {:<width$}  {}",
                            name,
                            formatter.value(row),
                            width = col_name_width
                        );
                    }
                    println!();
                }
            } else {
                let col_width = 20usize;
                let header: Vec<String> = schema
                    .fields()
                    .iter()
                    .map(|f| format!("{:<width$}", f.name(), width = col_width))
                    .collect();
                println!("  {}", header.join(" │ "));
                println!("  {}", "─".repeat((col_width + 3) * num_cols));

                for row in 0..num_rows {
                    let values: Vec<String> = formatters
                        .iter()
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
