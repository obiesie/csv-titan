//! Common utility functions to reduce code duplication
//!
//! This module contains shared helpers used across multiple modules.

use polars::prelude::*;

// ============================================================================
// Centralized Constants
// ============================================================================

/// Maximum rows to load in preview/sample operations (1 million)
pub const PREVIEW_LIMIT: usize = 1_000_000;

/// Internal column name for row IDs (used for filter index / sparse access)
pub const ROW_ID_COLUMN: &str = "_row_id";

/// Max rows to cache in memory for filter counts (2 million)
pub const CACHE_ROW_LIMIT: usize = 2_000_000;

/// Extract a count value from a Polars Column (handles multiple numeric types)
///
/// Polars can return counts as u64, u32, i64, or i32 depending on context.

#[inline]
pub fn series_to_count(col: &Column) -> u64 {
    if let Ok(ca) = col.u64() {
        ca.get(0).unwrap_or(0)
    } else if let Ok(ca) = col.u32() {
        ca.get(0).unwrap_or(0) as u64
    } else if let Ok(ca) = col.i64() {
        ca.get(0).unwrap_or(0) as u64
    } else if let Ok(ca) = col.i32() {
        ca.get(0).unwrap_or(0) as u64
    } else {
        0
    }
}


/// Check if a Polars DataType is numeric
#[inline]
pub fn is_numeric_dtype(dtype: &DataType) -> bool {
    matches!(
        dtype,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Float32
            | DataType::Float64
    )
}

/// Convert an AnyValue to an optional String representation
#[inline]
pub fn any_to_opt_string(val: &AnyValue) -> Option<String> {
    if val.is_null() {
        None
    } else {
        Some(val.to_string())
    }
}

/// Convert an AnyValue to u32, handling various numeric types safely
#[inline]
pub fn any_to_u32(val: &AnyValue) -> u32 {
    match val {
        AnyValue::UInt32(v) => *v,
        AnyValue::UInt64(v) => (*v).min(u64::from(u32::MAX)) as u32,
        AnyValue::Int32(v) => (*v).max(0) as u32,
        AnyValue::Int64(v) => (*v).max(0) as u32,
        AnyValue::Float64(v) => {
            if *v < 0.0 {
                0
            } else {
                *v as u32
            }
        }
        AnyValue::Float32(v) => {
            if *v < 0.0 {
                0
            } else {
                *v as u32
            }
        }
        _ => 0,
    }
}

/// Get a human-readable name for a delimiter byte
#[inline]
pub fn delimiter_name(d: u8) -> &'static str {
    match d {
        b'|' => "pipe",
        b'\t' => "tab",
        b';' => "semicolon",
        _ => "comma",
    }
}

/// Paginate a LazyFrame with slice (offset + limit)
#[inline]
pub fn paginate(lf: LazyFrame, start: u32, limit: u32) -> LazyFrame {
    lf.slice(start as i64, limit)
}

/// Project specific columns from a LazyFrame
#[inline]
pub fn project_columns(lf: LazyFrame, columns: &Option<Vec<String>>) -> LazyFrame {
    if let Some(cols) = columns {
        if !cols.is_empty() {
            let exprs: Vec<Expr> = cols.iter().map(|c| col(c.as_str())).collect();
            return lf.select(exprs);
        }
    }
    lf
}

/// Result of a row quality check
pub enum RowQuality {
    Valid,
    Empty,
    Ragged(usize), // actual length
}

/// Check if a CSV row is valid according to the schema width
#[inline]
pub fn check_row_quality(record: &csv::ByteRecord, expected_width: usize) -> RowQuality {
    if record.is_empty() {
        return RowQuality::Empty;
    }
    if record.len() != expected_width {
        return RowQuality::Ragged(record.len());
    }
    RowQuality::Valid
}
