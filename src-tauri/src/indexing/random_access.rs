//! Sparse index utilities for random access row fetching
//!
//! This module provides functions to fetch specific rows by ID using
//! the sparse index for O(1) random access.

use crate::io::csv_reader_builder;
use csv::ByteRecord;
use std::io::Cursor;

/// Find the anchor point in the sparse index for a given row number.
/// Returns (byte_offset, anchor_row_number).
pub fn find_anchor_for_row(sparse_index: &[(usize, u64)], row_number: u64) -> (usize, u64) {
    // Binary search for the largest anchor <= row_number
    let idx = sparse_index
        .partition_point(|(_, rn)| *rn <= row_number)
        .saturating_sub(1);

    if sparse_index.is_empty() {
        return (0, 0);
    }

    let idx = idx.min(sparse_index.len() - 1);
    let (offset, anchor_row) = sparse_index[idx];
    (offset, anchor_row)
}

/// Extract a single row from mmap'd data at a specific row number.
/// Uses the sparse index for efficient seeking.
///
/// Returns the row as a Vec<String> of fields, or None if row not found.
pub fn extract_row_at_index(
    mmap: &[u8],
    sparse_index: &[(usize, u64)],
    target_row: u64,
    delimiter: u8,
    header_byte_width: usize,
) -> Option<Vec<String>> {
    let (base_offset, anchor_row) = find_anchor_for_row(sparse_index, target_row);
    let rows_to_skip = (target_row - anchor_row) as usize;

    // Start from the anchor point
    let start_offset = base_offset.max(header_byte_width);
    if start_offset >= mmap.len() {
        return None;
    }

    let data_slice = &mmap[start_offset..];

    // Check if we need to skip partial row at anchor
    let needs_boundary_skip = if base_offset == 0 || start_offset != base_offset {
        false
    } else if base_offset >= 2 && mmap[base_offset - 2] == b'\r' && mmap[base_offset - 1] == b'\n' {
        false
    } else if base_offset >= 1 && mmap[base_offset - 1] == b'\n' {
        false
    } else {
        true
    };

    let total_skip = if needs_boundary_skip {
        rows_to_skip + 1
    } else {
        rows_to_skip
    };

    // If header was skipped (anchor at 0), adjust skip count accordingly.
    let total_skip = if base_offset == 0 && anchor_row == 0 && header_byte_width > 0 {
        total_skip.saturating_sub(1)
    } else {
        total_skip
    };

    // Advance to the target row
    // set has_headers=false because start_offset is already past the file header (if any),
    // pointing directly at data. If we set true, it consumes the first data row as a header!
    let mut rdr = csv_reader_builder(delimiter, false, true).from_reader(Cursor::new(data_slice));
    let mut rec = ByteRecord::new();

    // Skip rows until we reach the target
    for _ in 0..total_skip {
        if !rdr.read_byte_record(&mut rec).unwrap_or(false) {
            return None;
        }
    }

    // Read the target row
    if rdr.read_byte_record(&mut rec).unwrap_or(false) {
        Some(
            rec.iter()
                .map(|f| String::from_utf8_lossy(f).to_string())
                .collect(),
        )
    } else {
        None
    }
}

/// Fetch multiple rows by their row numbers, using sparse index for efficient access.
/// Returns rows in the order of the input row_ids.
///
/// OPTIMIZED: Sorts row_ids and streams through the file once, picking out needed rows.
pub fn fetch_rows_by_ids(
    mmap: &[u8],
    sparse_index: &[(usize, u64)],
    row_ids: &[u64],
    delimiter: u8,
    header_byte_width: usize,
    num_columns: usize,
) -> Vec<Vec<String>> {
    if row_ids.is_empty() {
        return Vec::new();
    }

    // Create sorted version with original indices for reordering
    let mut indexed_ids: Vec<(usize, u64)> = row_ids.iter().copied().enumerate().collect();
    indexed_ids.sort_by_key(|(_, id)| *id);

    // Prepare result vector
    let mut results: Vec<Option<Vec<String>>> = vec![None; row_ids.len()];

    // Find the anchor for the first row
    let (first_anchor_offset, first_anchor_row) =
        find_anchor_for_row(sparse_index, indexed_ids[0].1);

    // Start from the anchor point (but never before header)
    let start_offset = first_anchor_offset.max(header_byte_width);
    if start_offset >= mmap.len() {
        return vec![vec![String::new(); num_columns]; row_ids.len()];
    }

    let data_slice = &mmap[start_offset..];
    let mut rdr = csv_reader_builder(delimiter, true, true).from_reader(Cursor::new(data_slice));
    let mut rec = ByteRecord::new();

    // Current row number we're about to read.
    // The sparse index stores (position, rows_read) where position is AFTER reading.
    // So (0, 0) is BEFORE row 1, but (100, 50) is AFTER row 50 (START of row 51).
    //
    // The sparse index counts all rows including header (built with has_headers=false).
    // Header = row 1, first data = row 2, etc.
    //
    // After positioning at start_offset, what row are we about to read?
    let mut current_row = if first_anchor_offset == 0 {
        // (0, 0) anchor - we're at byte 0 initially
        if start_offset > 0 {
            // We skipped header bytes, so we're at the START of row 2 (first data row)
            2
        } else {
            // No header, we're at START of row 1
            1
        }
    } else {
        // For non-zero anchors, position is AFTER anchor_row, so we're at START of anchor_row + 1
        first_anchor_row + 1
    };

    // Check if we need to skip partial row at anchor
    let needs_boundary_skip = if first_anchor_offset == 0 || start_offset != first_anchor_offset {
        false
    } else if first_anchor_offset >= 2
        && mmap[first_anchor_offset - 2] == b'\r'
        && mmap[first_anchor_offset - 1] == b'\n'
    {
        false
    } else if first_anchor_offset >= 1 && mmap[first_anchor_offset - 1] == b'\n' {
        false
    } else {
        true
    };

    // Skip boundary row if needed
    if needs_boundary_skip {
        if rdr.read_byte_record(&mut rec).unwrap_or(false) {
            current_row += 1;
        }
    }

    // Stream through, picking out the rows we need
    let mut id_idx = 0;
    while id_idx < indexed_ids.len() {
        let (orig_idx, target_row) = indexed_ids[id_idx];

        // Skip rows until we reach the target
        while current_row < target_row {
            if !rdr.read_byte_record(&mut rec).unwrap_or(false) {
                // EOF - fill remaining with empty rows
                for (orig_idx, _) in &indexed_ids[id_idx..] {
                    results[*orig_idx] = Some(vec![String::new(); num_columns]);
                }
                // Flatten results
                return results
                    .into_iter()
                    .map(|opt| opt.unwrap_or_else(|| vec![String::new(); num_columns]))
                    .collect();
            }
            current_row += 1;
        }

        // Now we're at the target row - read it
        if rdr.read_byte_record(&mut rec).unwrap_or(false) {
            let mut row: Vec<String> = rec
                .iter()
                .map(|f| String::from_utf8_lossy(f).to_string())
                .collect();
            row.resize(num_columns, String::new());
            results[orig_idx] = Some(row);
            current_row += 1;
        } else {
            results[orig_idx] = Some(vec![String::new(); num_columns]);
        }

        // Move to next requested row
        id_idx += 1;
    }

    // Flatten results
    results
        .into_iter()
        .map(|opt| opt.unwrap_or_else(|| vec![String::new(); num_columns]))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_find_anchor() {
        let index = vec![(0, 0), (1000, 100), (2000, 200), (3000, 300)];

        assert_eq!(find_anchor_for_row(&index, 50), (0, 0));
        assert_eq!(find_anchor_for_row(&index, 100), (1000, 100));
        assert_eq!(find_anchor_for_row(&index, 150), (1000, 100));
        assert_eq!(find_anchor_for_row(&index, 300), (3000, 300));
        assert_eq!(find_anchor_for_row(&index, 500), (3000, 300));
    }
}
