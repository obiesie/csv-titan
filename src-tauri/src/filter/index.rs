//! Filter Index for efficient filtered pagination
//!
//! This module provides a pre-computed index of matching row IDs for a given filter set.
//! Instead of scanning the entire dataset for every pagination request, we:
//! 1. Build the index once (scan only filter columns + _row_id)
//! 2. Use the index for O(1) pagination lookups
//! 3. Fetch only the needed rows using _row_id IN (...) query

use crate::filter::{apply_filters, extract_matching_row_ids, Filter};
use polars::prelude::*;
use std::sync::Arc;
use tracing::info;

/// A pre-computed index of row IDs matching a specific filter set.
///
/// Memory usage: ~8 bytes per matching row (e.g., 80MB for 10M matches)
#[derive(Clone)]
pub struct FilterIndex {
    /// The filter key this index was built for
    pub filter_key: String,
    /// All matching row IDs in order (physical row numbers from _row_id column)
    pub matching_rows: Arc<Vec<u64>>,
    /// Total count of matching rows
    pub count: usize,
}

impl FilterIndex {
    /// Create a new empty filter index (for no-filter case)
    pub fn empty() -> Self {
        Self {
            filter_key: String::new(),
            matching_rows: Arc::new(Vec::new()),
            count: 0,
        }
    }

    /// Get a slice of row IDs for a specific page
    pub fn get_page_row_ids(&self, start: usize, limit: usize) -> Option<&[u64]> {
        if start >= self.count {
            return None;
        }
        let end = (start + limit).min(self.count);
        Some(&self.matching_rows[start..end])
    }

    /// Check if this index matches the given filter key
    pub fn matches_key(&self, key: &str) -> bool {
        self.filter_key == key
    }
}

/// Build a filter index by scanning only the filter columns + row index.
/// This is much faster than scanning all columns because:
/// 1. We use _row_id column (original CSV line numbers) for accurate mapping
/// 2. We only collect u64 row IDs, not full row data
pub fn build_filter_index(
    lf: LazyFrame,
    filters: &[Filter],
    schema: &Schema,
    filter_key: String,
) -> Result<FilterIndex, String> {
    info!("Building filter index for key: {}", filter_key);
    let start = std::time::Instant::now();

    // Apply filters first
    let filtered_lf = apply_filters(lf.clone(), filters, schema);

    let matching_rows = extract_matching_row_ids(lf.clone(), filtered_lf, filters, schema)?;
    let count = matching_rows.len();

    info!(
        "Filter index built: {} matching rows in {:?}",
        count,
        start.elapsed()
    );

    Ok(FilterIndex {
        filter_key,
        matching_rows: Arc::new(matching_rows),
        count,
    })
}
