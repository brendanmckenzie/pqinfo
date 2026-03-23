# pqinfo

A fast command-line tool for inspecting [Apache Parquet](https://parquet.apache.org/) files. Displays file metadata, schema, row group details, column statistics, min/max stats, and optional data samples — in either human-readable or JSON format.

## Features

- File metadata: size, format version, creator
- Schema with physical and logical types
- Per-column compression and encoding info (row group 0)
- Row group breakdown (when multiple row groups exist)
- Aggregated min/max/null statistics across all row groups
- Data sampling with optional transposed view
- JSON output mode for scripting and pipelines

## Installation

### From source (Git)

Requires [Rust](https://rustup.rs/) (edition 2024, stable toolchain).

```sh
cargo install --git git@github.com:brendanmckenzie/pqinfo.git
```

### From a local clone

```sh
git clone git@github.com:brendanmckenzie/pqinfo.git
cd pqinfo
cargo install --path .
```

## Usage

```
pqinfo <FILE> [OPTIONS]
```

### Options

| Flag | Description |
|------|-------------|
| `--sample <N>`, `-s <N>` | Print the first N rows of data |
| `--transpose`, `-t` | Show sample rows transposed (one field per line). Requires `--sample` |
| `--stats [COLUMNS]` | Show aggregated min/max/null statistics. Pass comma-separated column names to filter, or omit for all columns |
| `--json` | Output all information as JSON instead of human-readable text |
| `--help`, `-h` | Print help |

### Examples

```sh
# Basic file info and schema
pqinfo data.parquet

# Sample 5 rows
pqinfo data.parquet --sample 5

# Sample 5 rows, transposed layout
pqinfo data.parquet --sample 5 --transpose

# Min/max stats for all columns
pqinfo data.parquet --stats

# Min/max stats for specific columns
pqinfo data.parquet --stats col1,col2

# JSON output (works with any combination of flags)
pqinfo data.parquet --json
pqinfo data.parquet --json --sample 5
pqinfo data.parquet --json --stats
pqinfo data.parquet --json --stats col1,col2
```

> **Note:** When filtering `--stats` columns, the file path must come before `--stats`, otherwise column names may be parsed as positional arguments.

## Output

### Human-readable

```
File:          data.parquet
Size:          1.23 MB
Created by:    parquet-mr version 2.12.0
Format ver:    2

Row groups:    4
Total rows:    100000

Schema
────────────────────────────────────────────────────────────
  id                             INT64
  name                           BYTE_ARRAY [STRING] (optional)
  created_at                     INT64 [TIMESTAMP(MICROS,UTC)]
  amount                         DOUBLE

Column statistics (row group 0)
────────────────────────────────────────────────────────────
  id                           1.23 KB → 987 B [PLAIN, RLE]
  ...

Min/max statistics (aggregated across 4 row groups)
────────────────────────────────────────────────────────────
  Column                         Min                       Max                       Nulls
  ──────────────────────────────────────────────────────────────────────────
  id                             1                         100000                    0
  created_at                     2024-01-01 00:00:00       2024-12-31 23:59:59       0
```

### JSON

```json
{
  "file": "data.parquet",
  "size_bytes": 1234567,
  "size": "1.23 MB",
  "format_version": 2,
  "row_groups": 4,
  "total_rows": 100000,
  "created_by": "parquet-mr version 2.12.0",
  "schema": [
    { "name": "id", "type": "INT64", "optional": false },
    { "name": "name", "type": "BYTE_ARRAY [STRING]", "optional": true }
  ],
  "column_stats_row_group_0": [
    {
      "column": "id",
      "compressed_bytes": 987,
      "uncompressed_bytes": 1260,
      "compressed": "987 B",
      "uncompressed": "1.26 KB",
      "encodings": ["PLAIN", "RLE"]
    }
  ],
  "min_max_stats": [
    { "column": "id", "min": "1", "max": "100000", "null_count": 0 }
  ],
  "sample": [
    { "id": "1", "name": "Alice" }
  ]
}
```

## License

MIT
