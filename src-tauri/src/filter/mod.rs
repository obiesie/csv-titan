//! Filter types and expression building logic
//!
//! This module contains the core filter types (`Filter`, `FilterOperator`) and
//! the logic to convert filter definitions into Polars expressions.

mod expr;
pub mod index;
pub mod job;

pub use expr::{apply_filters, build_filter_expr};
pub use index::{build_filter_index, FilterIndex};
pub use job::ensure_filter_job;

use serde::{Deserialize, Serialize};

/// Allowed filter operator string representations (for error messages)
use crate::util::ROW_ID_COLUMN;
use polars::prelude::*;
use tracing::info;

/// Extract row IDs from a filtered LazyFrame.
/// Returns sorted Vec<u64> of matching row IDs.
///
/// This handles:
/// 1. Using `_row_id` column if available (accurate sparse mapping)
/// 2. Fallback to Parquet row indices + offset if `_row_id` missing
pub fn extract_matching_row_ids(
    lf: LazyFrame,
    filtered_lf: LazyFrame,
    filters: &[Filter],
    schema: &Schema,
) -> Result<Vec<u64>, String> {
    // Use _row_id column (original CSV line numbers) if available.
    // Matches the sparse index row numbering: header = row 1, first data = row 2, etc.
    let has_row_id = schema.get(ROW_ID_COLUMN).is_some();

    let row_ids_lf = if has_row_id {
        info!("Filter Index: Using _row_id column (matches sparse index)");
        filtered_lf.select([col(ROW_ID_COLUMN)])
    } else {
        // Fallback: use with_row_index (Parquet row indices 0, 1, 2, ...)
        // These need to be adjusted to match sparse index convention.
        // For files with header: Parquet row 0 = sparse row 2 (first data row)
        // For files without header: Parquet row 0 = sparse row 1
        // We add 2 assuming files have headers (most common case).
        info!("Filter Index: WARNING - No _row_id column, using Parquet row indices + offset");
        let lf_with_idx = lf.with_row_index("_fallback_row_idx", Some(0));
        let fallback_filtered = apply_filters(lf_with_idx, filters, schema);
        fallback_filtered.select([(col("_fallback_row_idx").cast(DataType::UInt64)
            + lit(2).cast(DataType::UInt64))
        .alias(ROW_ID_COLUMN)])
    };

    // Collect all matching row indices
    let df = row_ids_lf.collect().map_err(|e| {
        info!("Filter index build failed: {}", e);
        e.to_string()
    })?;

    let count = df.height();

    // Extract row IDs into Vec<u64>
    let matching_rows: Vec<u64> = if count > 0 {
        let col = df.column(ROW_ID_COLUMN).map_err(|e| e.to_string())?;
        // Handle both u32 and u64 (depending on Polars version)
        if let Ok(u64_arr) = col.u64() {
            u64_arr.into_no_null_iter().collect()
        } else if let Ok(u32_arr) = col.u32() {
            u32_arr.into_no_null_iter().map(|v| v as u64).collect()
        } else {
            return Err("Row index has unexpected type".to_string());
        }
    } else {
        Vec::new()
    };

    // Sort to maintain stable order
    let mut matching_rows = matching_rows;
    matching_rows.sort_unstable();

    Ok(matching_rows)
}

const ALLOWED_FILTER_OPERATORS: &[&str] = &[
    "==",
    "=",
    "eq",
    "!=",
    "neq",
    ">",
    "gt",
    "<",
    "lt",
    ">=",
    "gte",
    "<=",
    "lte",
    "contains",
    "not_contains",
    "starts_with",
    "ends_with",
    "is_null",
    "is_not_null",
];

fn default_as_true() -> bool {
    true
}

/// A user-defined filter on a column
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct Filter {
    pub id: String,
    pub column: String,
    pub value: String,
    pub operator: FilterOperator,
    #[serde(default = "default_as_true")]
    pub enabled: bool,
}

/// Comparison operators for filter expressions
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum FilterOperator {
    Eq,
    Neq,
    Gt,
    Lt,
    Gte,
    Lte,
    Contains,
    NotContains,
    StartsWith,
    EndsWith,
    IsNull,
    IsNotNull,
}

impl std::fmt::Display for FilterOperator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        use FilterOperator::*;
        let s = match self {
            Eq => "eq",
            Neq => "neq",
            Gt => "gt",
            Lt => "lt",
            Gte => "gte",
            Lte => "lte",
            Contains => "contains",
            NotContains => "not_contains",
            StartsWith => "starts_with",
            EndsWith => "ends_with",
            IsNull => "is_null",
            IsNotNull => "is_not_null",
        };
        f.write_str(s)
    }
}

impl<'de> Deserialize<'de> for FilterOperator {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct VisitorImpl;
        impl<'de> serde::de::Visitor<'de> for VisitorImpl {
            type Value = FilterOperator;
            fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
                formatter.write_str("a filter operator string")
            }
            fn visit_str<E>(self, v: &str) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                let v_lc = v.trim().to_ascii_lowercase();
                let op = match v_lc.as_str() {
                    "==" | "=" | "eq" => FilterOperator::Eq,
                    "!=" | "neq" => FilterOperator::Neq,
                    ">" | "gt" => FilterOperator::Gt,
                    "<" | "lt" => FilterOperator::Lt,
                    ">=" | "gte" => FilterOperator::Gte,
                    "<=" | "lte" => FilterOperator::Lte,
                    "contains" => FilterOperator::Contains,
                    "not_contains" => FilterOperator::NotContains,
                    "starts_with" => FilterOperator::StartsWith,
                    "ends_with" => FilterOperator::EndsWith,
                    "is_null" => FilterOperator::IsNull,
                    "is_not_null" => FilterOperator::IsNotNull,
                    other => {
                        return Err(E::unknown_variant(other, ALLOWED_FILTER_OPERATORS));
                    }
                };
                Ok(op)
            }
        }
        deserializer.deserialize_any(VisitorImpl)
    }
}

impl Serialize for FilterOperator {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        serializer.serialize_str(&self.to_string())
    }
}

impl FilterOperator {
    #[inline]
    pub(crate) fn is_string_predicate(&self) -> bool {
        matches!(
            self,
            Self::Contains | Self::NotContains | Self::StartsWith | Self::EndsWith
        )
    }

    #[inline]
    pub(crate) fn is_null_predicate(&self) -> bool {
        matches!(self, Self::IsNull | Self::IsNotNull)
    }

    #[inline]
    pub(crate) fn invert_result(&self) -> bool {
        matches!(self, Self::NotContains)
    }
}
