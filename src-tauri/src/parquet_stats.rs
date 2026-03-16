use parquet::file::reader::{FileReader, SerializedFileReader};
use parquet::file::statistics::Statistics;
use std::fs::File;
use std::path::Path;

use crate::util::{any_to_opt_string, any_to_u32};
use polars::prelude::*;
use serde::Serialize;

#[derive(Serialize, Clone, Debug)]
pub struct ColumnStats {
    pub min: Option<String>,
    pub max: Option<String>,
    pub null_count: u32,
    pub unique_estimate: u32,
    pub dtype: String,
    pub is_numeric: bool,
}

#[derive(Debug, Clone)]
pub struct ParquetMetadataStats {
    pub min: Option<String>,
    pub max: Option<String>,
    pub null_count: u32,
    pub distinct_count: Option<u64>,
}

pub fn read_column_stats(
    path: &str,
    col_name: &str,
) -> Result<Option<ParquetMetadataStats>, String> {
    let file = File::open(Path::new(path)).map_err(|e| e.to_string())?;
    let reader = SerializedFileReader::new(file).map_err(|e| e.to_string())?;
    let metadata = reader.metadata();

    let schema_descr = metadata.file_metadata().schema_descr();
    let col_idx = match schema_descr
        .columns()
        .iter()
        .position(|c| c.name() == col_name)
    {
        Some(i) => i,
        None => return Ok(None),
    };

    let mut _total_nulls: u64 = 0;

    // Track global min/max as strings for simplicity
    let mut global_min: Option<String> = None;
    let num_row_groups = metadata.num_row_groups();

    for rg in metadata.row_groups() {
        if let Some(chunk) = rg.columns().get(col_idx) {
            if let Some(stats) = chunk.statistics() {
                _total_nulls += stats.null_count_opt().unwrap_or(0);

                // Min Aggregation
                let (chunk_min, _chunk_max) = match stats {
                    Statistics::Boolean(s) => (
                        s.min_opt().map(|v| v.to_string()),
                        s.max_opt().map(|v| v.to_string()),
                    ),
                    Statistics::Int32(s) => (
                        s.min_opt().map(|v| v.to_string()),
                        s.max_opt().map(|v| v.to_string()),
                    ),
                    Statistics::Int64(s) => (
                        s.min_opt().map(|v| v.to_string()),
                        s.max_opt().map(|v| v.to_string()),
                    ),
                    Statistics::Float(s) => (
                        s.min_opt().map(|v| v.to_string()),
                        s.max_opt().map(|v| v.to_string()),
                    ),
                    Statistics::Double(s) => (
                        s.min_opt().map(|v| v.to_string()),
                        s.max_opt().map(|v| v.to_string()),
                    ),
                    Statistics::ByteArray(s) => (
                        s.min_opt()
                            .and_then(|v| String::from_utf8(v.data().to_vec()).ok()),
                        s.max_opt()
                            .and_then(|v| String::from_utf8(v.data().to_vec()).ok()),
                    ),
                    Statistics::FixedLenByteArray(_s) => (
                        // Often used for decimals/int96, printing as bytes or ignored for now
                        None, None,
                    ),
                    _ => (None, None),
                };

                if let Some(v_min) = chunk_min {
                    if global_min.is_none() {
                        global_min = Some(v_min);
                    }
                    // Note: multi-row-group min/max comparison requires typed logic
                    // For now, we only use the first row group's stats
                }
            } else {
                // If any chunk lacks stats, we cannot return valid global stats
                return Ok(None);
            }
        }
    }

    // Simplified Strategy: Only support Single Row Group for Min/Max
    // AND summing nulls is always valid.
    if num_row_groups == 1 {
        // If single row group, global min/max = chunk min/max
        let rg = metadata.row_groups().get(0).unwrap();
        if let Some(chunk) = rg.columns().get(col_idx) {
            if let Some(stats) = chunk.statistics() {
                let (min_s, max_s) = stat_to_string(stats);
                return Ok(Some(ParquetMetadataStats {
                    min: min_s,
                    max: max_s,
                    null_count: stats.null_count_opt().unwrap_or(0) as u32,
                    distinct_count: stats.distinct_count_opt(),
                }));
            }
        }
    } else {
        // Multi-row-group min/max aggregation not yet implemented
    }

    Ok(None)
}

fn stat_to_string(stats: &Statistics) -> (Option<String>, Option<String>) {
    match stats {
        Statistics::Boolean(s) => (
            s.min_opt().map(|v| v.to_string()),
            s.max_opt().map(|v| v.to_string()),
        ),
        Statistics::Int32(s) => (
            s.min_opt().map(|v| v.to_string()),
            s.max_opt().map(|v| v.to_string()),
        ),
        Statistics::Int64(s) => (
            s.min_opt().map(|v| v.to_string()),
            s.max_opt().map(|v| v.to_string()),
        ),
        Statistics::Float(s) => (
            s.min_opt().map(|v| v.to_string()),
            s.max_opt().map(|v| v.to_string()),
        ),
        Statistics::Double(s) => (
            s.min_opt().map(|v| v.to_string()),
            s.max_opt().map(|v| v.to_string()),
        ),
        Statistics::ByteArray(s) => (
            s.min_opt()
                .and_then(|v| String::from_utf8(v.data().to_vec()).ok()),
            s.max_opt()
                .and_then(|v| String::from_utf8(v.data().to_vec()).ok()),
        ),
        _ => (None, None),
    }
}

pub fn compute_lf_stats(
    lf: LazyFrame,
    col_name: &str,
    total_rows: usize,
    dtype_str: String,
    is_numeric: bool,
) -> Result<ColumnStats, String> {
    // Build the unique count expression
    let sample_threshold: u32 = 1_000_000;
    let unique_expr = if total_rows > (sample_threshold as usize) * 2 {
        // optimize: only scan the first N rows for uniqueness on large files
        col(col_name)
            .slice(0, sample_threshold)
            .approx_n_unique()
            .alias("uniques")
    } else {
        col(col_name).approx_n_unique().alias("uniques")
    };

    // Single pass aggregation
    let base_df = lf
        .select([
            col(col_name).min().alias("min"),
            col(col_name).max().alias("max"),
            col(col_name).null_count().alias("nulls"),
            unique_expr,
        ])
        .collect()
        .map_err(|e| e.to_string())?;

    let row = base_df.get_row(0).map_err(|e| e.to_string())?;

    let min_val = any_to_opt_string(&row.0[0]);
    let max_val = any_to_opt_string(&row.0[1]);
    let nulls = any_to_u32(&row.0[2]);
    let unique_estimate = any_to_u32(&row.0[3]);

    Ok(ColumnStats {
        min: min_val,
        max: max_val,
        null_count: nulls,
        unique_estimate,
        dtype: dtype_str,
        is_numeric,
    })
}

/// Compute unique count from LazyFrame if missing in metadata
pub fn compute_unique_count(lf: LazyFrame, col_name: &str) -> Result<u32, String> {
    lf.select([col(col_name).approx_n_unique()])
        .collect()
        .map_err(|e| e.to_string())?
        .get_row(0)
        .map_err(|e| e.to_string())?
        .0[0]
        .try_extract::<u32>()
        .map_err(|e| e.to_string())
}
